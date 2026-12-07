//! Epoch-pinned read views.
//!
//! A [`ReadView`] is an independent reader handle fixed to the checkpoint
//! epoch that was current when [`Store::read_view`](crate::Store::read_view)
//! was created. Its root map and allocation table are frozen clones, so all
//! named roots and every child reached through the view belong to the same
//! epoch — commits (in this store or in another process opening the same
//! file) only ever advance newer epochs and are invisible to the view's
//! metadata. Roots added later are served by new views.
//!
//! While a view is open it registers an ephemeral reader lease in the
//! store's process-local `ViewRegistry`. Reclaim planning unions leased
//! identities into its reachable seeds, so cooperative reclamation cannot
//! overwrite objects an open view may still name. Closing a view (or dropping
//! the last handle to it) releases exactly its own lease; other views keep
//! their leases and old generations become reclaimable once every view
//! holding them is gone. The lease is never persisted, so a closed view can
//! never block old-generation reclamation forever.
//!
//! Object bytes are read live from the image file through the view's own
//! file handle rather than through the store's mutable volatile image. An
//! uncooperative writer — another process replacing the root and reclaiming
//! the old generation — may therefore invalidate a pinned identity while the
//! view is open. The generational and checksum checks then fail and the read
//! returns [`Error::ViewInvalidated`] carrying the exact `(offset,
//! generation)` identity (plus the root name when the read went through one).

use crate::error::{ViewInvalidation, ViewInvalidationKind};
use crate::journal::{Checkpoint, RootEntry};
use crate::object::{self, Object, ObjectRef};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Process-local registry of open read-view leases.
///
/// The registry is shared between a [`Store`](crate::Store) and every view it
/// created through an [`Arc`]; views created via [`ReadView::open`] carry
/// their own (otherwise unreachable) registry.
#[derive(Debug)]
pub(crate) struct ViewRegistry {
    next_id: AtomicU64,
    leases: Mutex<BTreeMap<u64, ViewLease>>,
}

#[derive(Debug)]
struct ViewLease {
    epoch: u64,
    /// Every identity in the pinned epoch's allocation universe. Taking the
    /// whole frozen table (rather than only its reachable graph) lets a view
    /// serve any reference its caller holds from that epoch and keeps the
    /// lease independent of later graph changes.
    protected: BTreeSet<ObjectRef>,
}

impl ViewRegistry {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU64::new(1),
            leases: Mutex::new(BTreeMap::new()),
        })
    }

    pub(crate) fn register(&self, epoch: u64, protected: BTreeSet<ObjectRef>) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.leases
            .lock()
            .expect("view registry lock poisoned")
            .insert(id, ViewLease { epoch, protected });
        id
    }

    pub(crate) fn release(&self, id: u64) {
        self.leases
            .lock()
            .expect("view registry lock poisoned")
            .remove(&id);
    }

    /// Union of all identities protected by any currently open view.
    pub(crate) fn protected_refs(&self) -> BTreeSet<ObjectRef> {
        self.leases
            .lock()
            .expect("view registry lock poisoned")
            .values()
            .flat_map(|lease| lease.protected.iter().copied())
            .collect()
    }

    pub(crate) fn active_views(&self) -> usize {
        self.leases
            .lock()
            .expect("view registry lock poisoned")
            .len()
    }

    /// Epochs with at least one open lease, sorted for diagnostics.
    pub(crate) fn lease_epochs(&self) -> Vec<u64> {
        let mut epochs: Vec<u64> = self
            .leases
            .lock()
            .expect("view registry lock poisoned")
            .values()
            .map(|lease| lease.epoch)
            .collect();
        epochs.sort_unstable();
        epochs.dedup();
        epochs
    }
}

/// An independent, epoch-pinned read handle.
///
/// Cloning a `ReadView` shares the same underlying pinned snapshot and lease
/// (handle semantics); closing any clone closes the shared view. Call
/// [`Store::read_view`](crate::Store::read_view) to obtain a fresh,
/// independent view.
#[derive(Clone)]
pub struct ReadView {
    inner: Arc<ViewInner>,
}

struct ViewInner {
    id: u64,
    epoch: u64,
    path: PathBuf,
    checkpoint: Checkpoint,
    image: Mutex<File>,
    registry: Arc<ViewRegistry>,
    closed: AtomicBool,
}

impl Drop for ViewInner {
    fn drop(&mut self) {
        // Idempotent: an explicit close already released the lease.
        self.registry.release(self.id);
    }
}

impl ReadView {
    pub(crate) fn new(
        id: u64,
        checkpoint: Checkpoint,
        path: PathBuf,
        image: File,
        registry: Arc<ViewRegistry>,
    ) -> Self {
        let epoch = checkpoint.epoch;
        Self {
            inner: Arc::new(ViewInner {
                id,
                epoch,
                path,
                checkpoint,
                image: Mutex::new(image),
                registry,
                closed: AtomicBool::new(false),
            }),
        }
    }

    /// Open a read view on the image at `path` without an owning store.
    ///
    /// The view pins the epoch selected by the normal reopen path at the time
    /// of the call. It owns its own file handle and snapshot metadata.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let store = crate::Store::open(path)?;
        store.read_view()
    }

    /// Unique id of this view (and its reader lease).
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    /// Epoch this view is pinned to.
    pub fn epoch(&self) -> u64 {
        self.inner.epoch
    }

    /// Format version of the pinned checkpoint.
    pub fn format_version(&self) -> u16 {
        self.inner.checkpoint.format_version
    }

    /// Path of the backing image.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Whether [`ReadView::close`] has been called on this shared handle.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Root entries visible in the pinned epoch, in root-name order.
    pub fn roots(&self) -> impl Iterator<Item = RootEntry> + '_ {
        self.inner.checkpoint.roots()
    }

    /// Names of the roots present in the pinned epoch. Roots published by
    /// later epochs are absent.
    pub fn root_names(&self) -> impl Iterator<Item = &str> {
        self.inner.checkpoint.roots.keys().map(String::as_str)
    }

    /// Resolve a root name against the pinned epoch only.
    pub fn root(&self, name: &str) -> Result<ObjectRef> {
        self.ensure_open(None)?;
        self.inner
            .checkpoint
            .root(name)
            .ok_or_else(|| Error::UnknownRoot(name.to_owned()))
    }

    /// Read an object by reference through the pinned epoch.
    ///
    /// The reference is first validated against the frozen allocation table;
    /// the record bytes are then read from the live image and fully
    /// checksummed. If the identity was reclaimed/overwritten by another
    /// writer, the returned error is [`Error::ViewInvalidated`] and names the
    /// exact failed identity.
    pub fn get(&self, reference: ObjectRef) -> Result<Object> {
        self.read_named(reference, None)
    }

    /// Read the object named by a root in the pinned epoch. The invalidation
    /// report includes the root name when the pinned identity is dead.
    pub fn get_root(&self, name: &str) -> Result<Object> {
        let reference = self.root(name)?;
        self.read_named(reference, Some(name.to_owned()))
    }

    /// Traverse the entire graph reachable from the pinned roots and pins.
    ///
    /// Every object is read through this same view, so the returned graph is
    /// guaranteed to consist of epoch-consistent identities. Traversal is
    /// breadth-first; the first unreadable identity aborts with a structured
    /// invalidation error.
    pub fn traverse(&self) -> Result<Vec<Object>> {
        self.ensure_open(None)?;
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<ObjectRef> = self
            .inner
            .checkpoint
            .roots
            .values()
            .chain(self.inner.checkpoint.pins.iter())
            .copied()
            .collect();
        let mut objects = Vec::new();
        while let Some(reference) = queue.pop_front() {
            if !visited.insert(reference) {
                continue;
            }
            let object = self.get(reference)?;
            queue.extend(object.children.iter().copied());
            objects.push(object);
        }
        Ok(objects)
    }

    /// References of every object reachable in the pinned epoch.
    pub fn reachable_refs(&self) -> Result<BTreeSet<ObjectRef>> {
        Ok(self
            .traverse()?
            .into_iter()
            .map(|object| object.reference)
            .collect())
    }

    /// Check every identity reachable from the pinned roots and pins.
    ///
    /// Unlike [`ReadView::traverse`], this does not stop at the first dead
    /// identity: it returns one [`ViewInvalidation`] report per identity that
    /// can no longer be read (for example because another process reclaimed
    /// and reused its offset). An empty vector means the whole pinned graph is
    /// still readable. Hard I/O errors are propagated.
    pub fn check_graph(&self) -> Result<Vec<ViewInvalidation>> {
        self.ensure_open(None)?;
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<ObjectRef> = self
            .inner
            .checkpoint
            .roots
            .values()
            .chain(self.inner.checkpoint.pins.iter())
            .copied()
            .collect();
        let mut reports = Vec::new();
        while let Some(reference) = queue.pop_front() {
            if !visited.insert(reference) {
                continue;
            }
            match self.get(reference) {
                Ok(object) => queue.extend(object.children.iter().copied()),
                Err(Error::ViewInvalidated(report)) => reports.push(report),
                Err(other) => return Err(other),
            }
        }
        Ok(reports)
    }

    /// Close the view and release its reader lease.
    ///
    /// Other views and readers are unaffected. The lease is removed from the
    /// shared registry immediately, so reclamation is no longer held back by
    /// this view. Closing an already-closed view returns
    /// [`Error::ViewClosed`].
    pub fn close(&self) -> Result<()> {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return Err(Error::ViewClosed {
                view_id: self.inner.id,
                epoch: self.inner.epoch,
                reference: None,
            });
        }
        self.inner.registry.release(self.inner.id);
        Ok(())
    }

    fn ensure_open(&self, reference: Option<ObjectRef>) -> Result<()> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Error::ViewClosed {
                view_id: self.inner.id,
                epoch: self.inner.epoch,
                reference,
            });
        }
        Ok(())
    }

    fn read_named(&self, reference: ObjectRef, root: Option<String>) -> Result<Object> {
        self.ensure_open(Some(reference))?;
        let inner = &self.inner;

        // Identity metadata comes from the frozen epoch table. A reference
        // that does not match it can never belong to this view's epoch.
        let extent_len = match inner.checkpoint.allocations.find(reference) {
            Ok(extent) => extent.len,
            Err(err) => {
                return Err(Error::ViewInvalidated(ViewInvalidation {
                    view_id: inner.id,
                    view_epoch: inner.epoch,
                    reference,
                    root,
                    kind: ViewInvalidationKind::IdentityOutsideEpoch,
                    detail: err.to_string(),
                }));
            }
        };

        let record = self.read_record(reference.offset, extent_len)?;
        match object::decode_bytes(&record, reference, extent_len) {
            Ok(object) => Ok(object),
            Err(err) => Err(Self::map_invalidation(inner, reference, root, err)),
        }
    }

    fn read_record(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        let mut image = self
            .inner
            .image
            .lock()
            .expect("read-view image mutex poisoned");
        image.seek(SeekFrom::Start(offset))?;
        let mut record = vec![
            0u8;
            usize::try_from(len)
                .map_err(|_| Error::LimitExceeded("object extent length"))?
        ];
        image.read_exact(&mut record)?;
        Ok(record)
    }

    fn map_invalidation(
        inner: &ViewInner,
        reference: ObjectRef,
        root: Option<String>,
        err: Error,
    ) -> Error {
        let kind = match &err {
            Error::StaleReference {
                expected, actual, ..
            } => ViewInvalidationKind::GenerationSuperseded {
                expected_generation: *expected,
                actual_generation: *actual,
            },
            _ => ViewInvalidationKind::RecordOverwritten,
        };
        Error::ViewInvalidated(ViewInvalidation {
            view_id: inner.id,
            view_epoch: inner.epoch,
            reference,
            root,
            kind,
            detail: err.to_string(),
        })
    }
}

impl std::fmt::Debug for ReadView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadView")
            .field("id", &self.inner.id)
            .field("epoch", &self.inner.epoch)
            .field("path", &self.inner.path)
            .field("format_version", &self.inner.checkpoint.format_version)
            .field("roots", &self.inner.checkpoint.roots.len())
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// Snapshot of a pinned view's root table as an owned map, convenient for
/// tests and callers that want the whole root collection at once.
pub fn pinned_root_map(view: &ReadView) -> BTreeMap<String, ObjectRef> {
    view.roots()
        .map(|entry| (entry.name, entry.reference))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreOptions;

    fn temp_image(label: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "weftjournal-view-unit-{label}-{}-{id}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn view_is_independent_owned_snapshot() {
        let path = temp_image("owned");
        let mut store = crate::Store::create(
            &path,
            StoreOptions {
                arena_len: 1024 * 1024,
            },
        )
        .unwrap();
        let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
        let view = store.read_view().unwrap();
        assert_eq!(view.epoch(), 1);
        let (new, _) = store.put_and_publish("main", b"new", &[]).unwrap();
        assert_eq!(view.epoch(), 1);
        assert_eq!(view.root("main").unwrap(), old);
        assert_eq!(view.get_root("main").unwrap().payload, b"old");
        let fresh = store.read_view().unwrap();
        assert_eq!(fresh.epoch(), 2);
        assert_eq!(fresh.root("main").unwrap(), new);
        drop(store);
        // The owned view keeps working without the store handle.
        assert_eq!(view.get_root("main").unwrap().payload, b"old");
        let _ = std::fs::remove_file(&path);
    }
}
