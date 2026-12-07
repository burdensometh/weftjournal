use crate::journal::{inactive_slot, read_selected, Checkpoint, RootEntry};
use crate::mapping::{FaultPlan, Mapping, PersistEvent};
use crate::object::{self, Object, ObjectRef};
use crate::proof::{self, AuditReport};
use crate::reclaim::{self, ReclaimPlan, ReclaimResult};
use crate::recovery::{self, RetirementRecovery};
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
}

pub struct Store {
    mapping: Mapping,
    checkpoint: Checkpoint,
    active_slot: u64,
    poisoned: bool,
    last_retirement_recovery: RetirementRecovery,
}

impl Store {
    pub fn create(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self> {
        let mut mapping = Mapping::create(path, options.arena_len)?;
        let checkpoint = Checkpoint::empty(options.arena_len)?;
        let bytes = checkpoint.encode_v2()?;
        mapping.write(CHECKPOINT_A, &bytes)?;
        mapping.flush_range(CHECKPOINT_A, CHECKPOINT_SIZE)?;
        mapping.drain()?;
        Ok(Self { mapping, checkpoint, active_slot: CHECKPOINT_A, poisoned: false, last_retirement_recovery: RetirementRecovery::default() })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut mapping = Mapping::open(path)?;
        let selected = read_selected(&mapping)?;
        // Resume any interrupted post-commit header scrub before the store
        // becomes usable.  Nothing here can decide ownership: the selected
        // checkpoint is already the sole source of truth for allocation.
        let recovery_report = recovery::recover(&mut mapping, &selected.checkpoint)?;
        Ok(Self {
            mapping,
            checkpoint: selected.checkpoint,
            active_slot: selected.slot_offset,
            poisoned: false,
            last_retirement_recovery: recovery_report,
        })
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

    /// Report of the retirement recovery performed (or resumed) at open, or
    /// of the most recent explicit [`Store::recover_retirements`] call.
    pub fn retirement_recovery(&self) -> &RetirementRecovery { &self.last_retirement_recovery }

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

    pub fn begin(&mut self) -> Result<Transaction<'_>> {
        self.ensure_usable()?;
        let base_epoch = self.checkpoint.epoch;
        let working = self.checkpoint.clone();
        Ok(Transaction {
            store: self,
            base_epoch,
            working,
            new_objects: Vec::new(),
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
        next.allocations.release_many(&plan.reclaim)?;

        // Phase 1 — commit the free table first.  No retired object header is
        // touched yet, so every address keeps an explainable owner: a stop at
        // any point before this checkpoint is durable simply reopens the old
        // graph, with the old headers intact and the extents still allocated.
        // The inactive-slot CRC makes the allocated-to-free transition atomic.
        next.epoch = next.epoch.checked_add(1).ok_or(Error::LimitExceeded("checkpoint epoch"))?;
        next.format_version = 2;
        if let Err(err) = self.persist_checkpoint(&next) {
            self.poisoned = true;
            return Err(err);
        }
        self.checkpoint = next;

        // Phase 2 — scrub stale headers from extents the committed table now
        // considers free.  This is a best-effort cleanup of obsolete records,
        // not a state transition: the free table is already the durable
        // source of truth.  A stop here is resumed idempotently on reopen,
        // and the generation guard inside the routine protects any object
        // newly allocated at the same address.
        let recovery_report = match recovery::recover(&mut self.mapping, &self.checkpoint) {
            Ok(report) => report,
            Err(err) => {
                self.poisoned = true;
                return Err(err);
            }
        };
        self.last_retirement_recovery = recovery_report;
        Ok(ReclaimResult {
            previous_epoch,
            committed_epoch: self.checkpoint.epoch,
            reclaimed: plan.reclaim,
            reclaimed_bytes: plan.reclaim_bytes,
        })
    }

    /// Explicitly resume retirement recovery against the current committed
    /// checkpoint.  [`Store::open`] already runs this automatically; the
    /// method exists so callers can verify idempotence or re-run the sweep
    /// without reopening the image.
    pub fn recover_retirements(&mut self) -> Result<RetirementRecovery> {
        self.ensure_usable()?;
        let report = recovery::recover(&mut self.mapping, &self.checkpoint)?;
        self.last_retirement_recovery = report.clone();
        Ok(report)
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
        Ok(Some(CommitReceipt {
            previous_epoch,
            committed_epoch: self.checkpoint.epoch,
            checkpoint_slot: slot,
            persisted_object_lines: 0,
            roots: self.checkpoint.roots().collect(),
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
    closed: bool,
}

impl Transaction<'_> {
    pub fn base_epoch(&self) -> u64 { self.base_epoch }

    pub fn allocate(&mut self, payload: &[u8], children: &[ObjectRef]) -> Result<ObjectRef> {
        self.ensure_open()?;
        for child in children { self.working.allocations.find(*child)?; }
        let needed = object::encoded_len(payload.len(), children.len())?;
        let extent = self.working.allocations.allocate(needed)?;
        let reference = ObjectRef::new(extent.offset, extent.generation)?;
        let encoded = object::encode(reference, children, payload)?;
        if encoded.total_len > extent.len {
            return Err(Error::Corruption("allocator returned an extent smaller than the encoded object".into()));
        }
        self.store.mapping.write(extent.offset, &encoded.bytes)?;
        self.new_objects.push((reference, extent.len));
        Ok(reference)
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
        Ok(CommitReceipt {
            previous_epoch,
            committed_epoch: self.store.checkpoint.epoch,
            checkpoint_slot: self.store.active_slot,
            persisted_object_lines,
            roots: self.store.checkpoint.roots().collect(),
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

