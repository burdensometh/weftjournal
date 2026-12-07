use crate::journal::{inactive_slot, read_selected, Checkpoint, RootEntry};
use crate::mapping::{FaultPlan, Mapping, PersistEvent};
use crate::object::{self, Object, ObjectRef};
use crate::proof::{self, AuditReport};
use crate::reclaim::{self, ReclaimPlan, ReclaimResult};
use crate::view::{ReadView, ViewRegistry};
use crate::{Error, Result, CACHE_LINE, CHECKPOINT_A, CHECKPOINT_SIZE};
use std::collections::{BTreeSet, VecDeque};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
    views: Arc<ViewRegistry>,
}

impl Store {
    pub fn create(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self> {
        let mut mapping = Mapping::create(path, options.arena_len)?;
        let checkpoint = Checkpoint::empty(options.arena_len)?;
        let bytes = checkpoint.encode_v2()?;
        mapping.write(CHECKPOINT_A, &bytes)?;
        mapping.flush_range(CHECKPOINT_A, CHECKPOINT_SIZE)?;
        mapping.drain()?;
        Ok(Self {
            mapping,
            checkpoint,
            active_slot: CHECKPOINT_A,
            poisoned: false,
            views: ViewRegistry::new(),
        })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mapping = Mapping::open(path)?;
        let selected = read_selected(&mapping)?;
        Ok(Self {
            mapping,
            checkpoint: selected.checkpoint,
            active_slot: selected.slot_offset,
            poisoned: false,
            views: ViewRegistry::new(),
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

    /// Open a read view pinned to the checkpoint epoch currently committed in
    /// this store.
    ///
    /// The returned [`ReadView`] owns a frozen copy of that epoch's root
    /// table and allocation map plus an independent handle to the image
    /// file. It also registers an ephemeral reader lease so reclaim through
    /// this store cannot free identities the view may still read. The lease
    /// is released when the view is closed or dropped; other views are
    /// unaffected.
    pub fn read_view(&self) -> Result<ReadView> {
        self.ensure_usable()?;
        let checkpoint = self.checkpoint.clone();
        // Protect the whole pinned allocation universe: the view's frozen
        // table can name any of these identities, not only current roots.
        let protected: BTreeSet<ObjectRef> = checkpoint
            .allocations
            .allocated()
            .map(|extent| ObjectRef { offset: extent.offset, generation: extent.generation })
            .collect();
        let image = OpenOptions::new().read(true).open(self.mapping.path())?;
        let id = self.views.register(checkpoint.epoch, protected);
        Ok(ReadView::new(
            id,
            checkpoint,
            self.mapping.path().to_path_buf(),
            image,
            Arc::clone(&self.views),
        ))
    }

    /// Alias for [`Store::read_view`].
    pub fn view(&self) -> Result<ReadView> { self.read_view() }

    /// Alias for [`Store::read_view`].
    pub fn open_view(&self) -> Result<ReadView> { self.read_view() }

    /// Alias for [`Store::read_view`].
    pub fn snapshot(&self) -> Result<ReadView> { self.read_view() }

    /// Alias for [`Store::read_view`].
    pub fn read_snapshot(&self) -> Result<ReadView> { self.read_view() }

    /// Number of currently open read views holding leases on this store.
    pub fn active_read_views(&self) -> usize { self.views.active_views() }

    /// Epochs with at least one open read-view lease, sorted and deduplicated.
    pub fn read_view_epochs(&self) -> Vec<u64> { self.views.lease_epochs() }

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
        let reader_seeds = self.views.protected_refs();
        reclaim::plan(&self.mapping, &self.checkpoint, &reader_seeds)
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
        for extent in &released {
            self.mapping.zero(extent.offset, CACHE_LINE)?;
        }
        let result = (|| {
            for extent in &released { self.mapping.flush_range(extent.offset, CACHE_LINE)?; }
            self.mapping.drain()?;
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
        Ok(ReclaimResult {
            previous_epoch,
            committed_epoch: self.checkpoint.epoch,
            reclaimed: plan.reclaim,
            reclaimed_bytes: plan.reclaim_bytes,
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

