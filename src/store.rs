use crate::allocator::{ScopeId, ScopeRecord, ScopeTransfer, ScopeUsage};
use crate::journal::{inactive_slot, read_selected, Checkpoint, RootEntry};
use crate::mapping::{FaultPlan, Mapping, PersistEvent};
use crate::object::{self, Object, ObjectRef};
use crate::proof::{self, AuditReport};
use crate::reclaim::{self, ReclaimPlan, ReclaimResult};
use crate::{Error, Result, CHECKPOINT_A, CHECKPOINT_SIZE};
use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub arena_len: u64,
}

impl Default for StoreOptions {
    fn default() -> Self { Self { arena_len: 4 * 1024 * 1024 } }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    pub previous_epoch: u64,
    pub committed_epoch: u64,
    pub checkpoint_slot: u64,
    pub persisted_object_lines: u64,
    pub roots: Vec<RootEntry>,
    /// Usage of each scope after this commit, with the charge of every new
    /// object already included.  Unscoped allocations are not listed.
    pub scopes: Vec<ScopeUsage>,
    /// Bytes charged to scopes by the objects this transaction created.
    pub charged_scopes: Vec<ScopeCharge>,
}

/// The exact quota charge a single allocation made, for explanation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeCharge {
    pub reference: ObjectRef,
    pub scope: ScopeId,
    pub scope_name: Option<String>,
    pub bytes: u64,
    /// The charge includes the encoded object's cache-line-aligned extent, not
    /// merely its payload bytes.
    pub used_before: u64,
    pub used_after: u64,
    pub limit_bytes: Option<u64>,
    pub remaining_bytes: Option<u64>,
}

pub struct Store {
    mapping: Mapping,
    checkpoint: Checkpoint,
    active_slot: u64,
    poisoned: bool,
}

impl Store {
    pub fn create(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self> {
        let mut mapping = Mapping::create(path, options.arena_len)?;
        let checkpoint = Checkpoint::empty(options.arena_len)?;
        let bytes = checkpoint.encode_v2()?;
        mapping.write(CHECKPOINT_A, &bytes)?;
        mapping.flush_range(CHECKPOINT_A, CHECKPOINT_SIZE)?;
        mapping.drain()?;
        Ok(Self { mapping, checkpoint, active_slot: CHECKPOINT_A, poisoned: false })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mapping = Mapping::open(path)?;
        let selected = read_selected(&mapping)?;
        Ok(Self { mapping, checkpoint: selected.checkpoint, active_slot: selected.slot_offset, poisoned: false })
    }

    pub fn path(&self) -> &Path { self.mapping.path() }
    pub fn epoch(&self) -> u64 { self.checkpoint.epoch }
    pub fn format_version(&self) -> u16 { self.checkpoint.format_version }
    pub fn arena_len(&self) -> u64 { self.mapping.len() }
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }
    pub fn is_poisoned(&self) -> bool { self.poisoned }

    pub fn set_fault_plan(&mut self, plan: FaultPlan) -> Result<()> {
        self.ensure_usable()?;
        self.mapping.set_fault_plan(plan);
        Ok(())
    }

    pub fn persist_events(&self) -> &[PersistEvent] { self.mapping.events() }

    pub fn roots(&self) -> impl Iterator<Item = RootEntry> + '_ { self.checkpoint.roots() }

    pub fn root(&self, name: &str) -> Result<ObjectRef> {
        self.checkpoint.root(name).ok_or_else(|| Error::UnknownRoot(name.to_owned()))
    }

    pub fn get(&self, reference: ObjectRef) -> Result<Object> {
        self.ensure_usable()?;
        let extent = self.checkpoint.allocations.find(reference)?;
        object::decode(&self.mapping, reference, extent.len)
    }

    pub fn get_root(&self, name: &str) -> Result<Object> { self.get(self.root(name)?) }

    /// Define a persistent, non-borrowable byte budget for a business scope.
    pub fn define_scope(&mut self, name: &str, limit_bytes: u64) -> Result<ScopeRecord> {
        self.ensure_usable()?;
        let mut tx = self.begin()?;
        let record = tx.define_scope(name, limit_bytes)?;
        let mut receipt = tx.commit()?;
        receipt.charged_scopes.clear();
        Ok(record)
    }

    pub fn scopes(&self) -> &[ScopeRecord] { self.checkpoint.allocations.scopes() }

    pub fn scope_id(&self, name: &str) -> Result<ScopeId> {
        self.checkpoint.allocations.scope_id(name)
    }

    pub fn scope_usage(&self, scope: ScopeId) -> Result<ScopeUsage> {
        self.checkpoint.allocations.usage(scope)
    }

    /// Usage of every defined scope plus the unscoped pool (id 0).
    pub fn scope_usages(&self) -> Result<Vec<ScopeUsage>> {
        let mut out = vec![self.checkpoint.allocations.unscoped_usage()];
        for record in self.checkpoint.allocations.scopes() {
            out.push(self.checkpoint.allocations.usage(record.id)?);
        }
        Ok(out)
    }

    /// Which scope currently pays for an object, and its size.
    pub fn object_scope(&self, reference: ObjectRef) -> Result<(ScopeId, u64)> {
        self.ensure_usable()?;
        let extent = self.checkpoint.allocations.find(reference)?;
        Ok((extent.scope, extent.len))
    }

    /// Move an existing object between scopes without changing its bytes or
    /// reference.  The old scope is credited and the new one charged exactly
    /// once, and the move commits atomically with the checkpoint.
    pub fn move_to_scope(&mut self, reference: ObjectRef, scope: ScopeId) -> Result<(ScopeTransfer, CommitReceipt)> {
        self.ensure_usable()?;
        let mut tx = self.begin()?;
        let transfer = tx.move_to_scope(reference, scope)?;
        let receipt = tx.commit()?;
        Ok((transfer, receipt))
    }

    pub fn begin(&mut self) -> Result<Transaction<'_>> {
        self.ensure_usable()?;
        let base_epoch = self.checkpoint.epoch;
        let working = self.checkpoint.clone();
        Ok(Transaction {
            store: self,
            base_epoch,
            working,
            new_objects: Vec::new(),
            charges: Vec::new(),
            closed: false,
        })
    }

    pub fn put_and_publish(&mut self, name: &str, payload: &[u8], children: &[ObjectRef]) -> Result<(ObjectRef, CommitReceipt)> {
        let mut tx = self.begin()?;
        let reference = tx.allocate(payload, children)?;
        tx.set_root(name, reference)?;
        let receipt = tx.commit()?;
        Ok((reference, receipt))
    }

    pub fn plan_reclaim(&self) -> Result<ReclaimPlan> {
        self.ensure_usable()?;
        reclaim::plan(&self.mapping, &self.checkpoint)
    }

    pub fn apply_reclaim(&mut self, plan: ReclaimPlan) -> Result<ReclaimResult> {
        self.ensure_usable()?;
        if plan.epoch != self.checkpoint.epoch {
            return Err(Error::StalePlan { planned_epoch: plan.epoch, actual_epoch: self.checkpoint.epoch });
        }
        // Recompute reachability at the application boundary. A caller cannot
        // manufacture a plan that frees objects reachable at this epoch.
        let current = self.plan_reclaim()?;
        if current.reclaim != plan.reclaim || current.roots != plan.roots {
            return Err(Error::StalePlan { planned_epoch: plan.epoch, actual_epoch: self.checkpoint.epoch });
        }
        let previous_epoch = self.checkpoint.epoch;
        let mut next = self.checkpoint.clone();
        let released = next.allocations.release_many(&plan.reclaim)?;
        // Freed extents are not referenced by the checkpoint we are about to
        // publish, so their data lines are left untouched.  Zeroing them before
        // the checkpoint were durable would corrupt the still-valid older
        // double-buffered slot that a crash may fall back to.
        let result = (|| {
            next.epoch = next.epoch.checked_add(1).ok_or(Error::LimitExceeded("checkpoint epoch"))?;
            next.format_version = 2;
            self.persist_checkpoint(&next)?;
            Ok(())
        })();
        if let Err(err) = result {
            self.poisoned = true;
            return Err(err);
        }
        self.checkpoint = next;
        // Fill in the post-commit usage now that the released bytes have left
        // the table; each scope is credited exactly once for each owned object.
        let mut credited_scopes = reclaim::credit_scopes(&released, self.checkpoint.allocations.scopes());
        for credit in &mut credited_scopes {
            let used_after = self.checkpoint.allocations.used_bytes(credit.scope);
            credit.used_after = used_after;
            credit.remaining_bytes = credit.limit_bytes.map(|limit| limit.saturating_sub(used_after));
        }
        Ok(ReclaimResult {
            previous_epoch,
            committed_epoch: self.checkpoint.epoch,
            reclaimed: plan.reclaim,
            reclaimed_bytes: plan.reclaim_bytes,
            credited_scopes,
        })
    }

    pub fn migrate_to_v2(&mut self) -> Result<Option<CommitReceipt>> {
        self.ensure_usable()?;
        if self.checkpoint.format_version == 2 { return Ok(None); }
        let previous_epoch = self.checkpoint.epoch;
        let mut next = self.checkpoint.clone();
        next.format_version = 2;
        next.epoch = next.epoch.checked_add(1).ok_or(Error::LimitExceeded("checkpoint epoch"))?;
        if let Err(err) = self.persist_checkpoint(&next) {
            self.poisoned = true;
            return Err(err);
        }
        let slot = self.active_slot;
        self.checkpoint = next;
        let scopes = self.checkpoint.allocations.scopes().iter()
            .map(|record| self.checkpoint.allocations.usage(record.id))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(CommitReceipt {
            previous_epoch,
            committed_epoch: self.checkpoint.epoch,
            checkpoint_slot: slot,
            persisted_object_lines: 0,
            roots: self.checkpoint.roots().collect(),
            scopes,
            charged_scopes: Vec::new(),
        }))
    }

    pub fn audit(&self) -> Result<AuditReport> {
        self.ensure_usable()?;
        proof::audit_mapping(&self.mapping)
    }

    fn persist_checkpoint(&mut self, checkpoint: &Checkpoint) -> Result<()> {
        let target = inactive_slot(self.active_slot);
        let bytes = checkpoint.encode_v2()?;
        self.mapping.write(target, &bytes)?;
        self.mapping.flush_range(target, CHECKPOINT_SIZE)?;
        self.mapping.drain()?;
        self.active_slot = target;
        Ok(())
    }

    fn validate_graph(&self, checkpoint: &Checkpoint) -> Result<()> {
        checkpoint.validate()?;
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<ObjectRef> = checkpoint.roots.values().chain(checkpoint.pins.iter()).copied().collect();
        while let Some(reference) = queue.pop_front() {
            if !visited.insert(reference) { continue; }
            let extent = checkpoint.allocations.find(reference)?;
            let object = object::decode(&self.mapping, reference, extent.len)
                .map_err(|err| Error::Corruption(format!("published graph contains invalid object {reference}: {err}")))?;
            queue.extend(object.children);
        }
        Ok(())
    }

    fn ensure_usable(&self) -> Result<()> {
        if self.poisoned { Err(Error::StorePoisoned) } else { Ok(()) }
    }
}

pub struct Transaction<'a> {
    store: &'a mut Store,
    base_epoch: u64,
    working: Checkpoint,
    new_objects: Vec<(ObjectRef, u64)>,
    charges: Vec<ScopeCharge>,
    closed: bool,
}

impl Transaction<'_> {
    pub fn base_epoch(&self) -> u64 { self.base_epoch }

    /// Allocate into the unscoped pool (no business quota is charged).
    pub fn allocate(&mut self, payload: &[u8], children: &[ObjectRef]) -> Result<ObjectRef> {
        self.allocate_in(crate::allocator::UNSCOPED, payload, children)
    }

    /// Allocate an object whose bytes are charged to `scope`.
    ///
    /// The charge is checked against that scope's own budget before any
    /// mutation.  An exhausted scope fails with [`Error::QuotaExceeded`] even
    /// if other scopes (or the physical arena) have room.
    pub fn allocate_in(&mut self, scope: ScopeId, payload: &[u8], children: &[ObjectRef]) -> Result<ObjectRef> {
        self.ensure_open()?;
        for child in children { self.working.allocations.find(*child)?; }
        let needed = object::encoded_len(payload.len(), children.len())?;
        let used_before = self.working.allocations.used_bytes(scope);
        let extent = self.working.allocations.allocate_in(scope, needed)?;
        let reference = ObjectRef::new(extent.offset, extent.generation)?;
        let encoded = object::encode(reference, children, payload)?;
        if encoded.total_len > extent.len {
            return Err(Error::Corruption("allocator returned an extent smaller than the encoded object".into()));
        }
        self.store.mapping.write(extent.offset, &encoded.bytes)?;
        self.new_objects.push((reference, extent.len));
        if scope != crate::allocator::UNSCOPED {
            let record = self.working.allocations.scope(scope)?.clone();
            let used_after = self.working.allocations.used_bytes(scope);
            self.charges.push(ScopeCharge {
                reference,
                scope,
                scope_name: Some(record.name),
                bytes: extent.len,
                used_before,
                used_after,
                limit_bytes: Some(record.limit_bytes),
                remaining_bytes: Some(record.limit_bytes.saturating_sub(used_after)),
            });
        }
        Ok(reference)
    }

    pub fn define_scope(&mut self, name: &str, limit_bytes: u64) -> Result<ScopeRecord> {
        self.ensure_open()?;
        self.working.allocations.define_scope(name, limit_bytes)
    }

    /// Reassigns an object's single quota charge to a different scope.
    pub fn move_to_scope(&mut self, reference: ObjectRef, scope: ScopeId) -> Result<ScopeTransfer> {
        self.ensure_open()?;
        self.working.allocations.reassign_scope(reference, scope)
    }

    pub fn set_root(&mut self, name: &str, reference: ObjectRef) -> Result<Option<ObjectRef>> {
        self.ensure_open()?;
        self.working.allocations.find(reference)?;
        // Root name validation happens through the checkpoint encoder and is
        // intentionally performed now as well, before any persistence work.
        if name.is_empty() || name.len() > crate::journal::MAX_ROOT_NAME || name.as_bytes().iter().any(|b| *b == 0 || b.is_ascii_control()) {
            return Err(Error::InvalidFormat(format!("invalid root name {name:?}")));
        }
        Ok(self.working.roots.insert(name.to_owned(), reference))
    }

    pub fn compare_and_set_root(&mut self, name: &str, expected: Option<ObjectRef>, replacement: ObjectRef) -> Result<()> {
        let actual = self.working.roots.get(name).copied();
        if actual != expected {
            return Err(Error::Conflict { expected_epoch: self.base_epoch, actual_epoch: self.store.checkpoint.epoch });
        }
        self.set_root(name, replacement)?;
        Ok(())
    }

    pub fn remove_root(&mut self, name: &str) -> Result<Option<ObjectRef>> {
        self.ensure_open()?;
        Ok(self.working.roots.remove(name))
    }

    pub fn pin(&mut self, reference: ObjectRef) -> Result<bool> {
        self.ensure_open()?;
        self.working.allocations.find(reference)?;
        Ok(self.working.pins.insert(reference))
    }

    pub fn unpin(&mut self, reference: ObjectRef) -> Result<bool> {
        self.ensure_open()?;
        Ok(self.working.pins.remove(&reference))
    }

    pub fn object(&self, reference: ObjectRef) -> Result<Object> {
        let extent = self.working.allocations.find(reference)?;
        object::decode(&self.store.mapping, reference, extent.len)
    }

    pub fn commit(mut self) -> Result<CommitReceipt> {
        self.ensure_open()?;
        if self.store.checkpoint.epoch != self.base_epoch {
            return Err(Error::Conflict { expected_epoch: self.base_epoch, actual_epoch: self.store.checkpoint.epoch });
        }
        self.store.validate_graph(&self.working)?;
        self.working.epoch = self.base_epoch.checked_add(1).ok_or(Error::LimitExceeded("checkpoint epoch"))?;
        self.working.format_version = 2;
        let previous_epoch = self.base_epoch;
        let mut persisted_object_lines = 0;
        self.closed = true;
        let outcome = (|| {
            for (reference, extent_len) in &self.new_objects {
                persisted_object_lines += self.store.mapping.flush_range(reference.offset, *extent_len)?;
            }
            // Data reaches a persistence barrier before the new root table.
            self.store.mapping.drain()?;
            self.store.persist_checkpoint(&self.working)?;
            Ok(())
        })();
        if let Err(err) = outcome {
            self.store.poisoned = true;
            return Err(err);
        }
        self.store.checkpoint = self.working.clone();
        let scopes = self.working.allocations.scopes().iter()
            .map(|record| self.working.allocations.usage(record.id))
            .collect::<Result<Vec<_>>>()?;
        Ok(CommitReceipt {
            previous_epoch,
            committed_epoch: self.store.checkpoint.epoch,
            checkpoint_slot: self.store.active_slot,
            persisted_object_lines,
            roots: self.store.checkpoint.roots().collect(),
            scopes,
            charged_scopes: std::mem::take(&mut self.charges),
        })
    }

    pub fn abort(mut self) {
        if !self.closed {
            self.store.mapping.rollback_volatile();
            self.closed = true;
        }
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closed { Err(Error::TransactionClosed) } else { self.store.ensure_usable() }
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.closed { self.store.mapping.rollback_volatile(); }
    }
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("path", &PathBuf::from(self.path()))
            .field("epoch", &self.epoch())
            .field("format_version", &self.format_version())
            .field("active_slot", &self.active_slot)
            .field("poisoned", &self.poisoned)
            .finish()
    }
}

