//! Reachability-based reclaim planning.

use crate::journal::Checkpoint;
use crate::mapping::Mapping;
use crate::object::{decode, ObjectRef};
use crate::{Error, Result};
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimPlan {
    pub epoch: u64,
    pub roots: Vec<ObjectRef>,
    pub reachable: BTreeSet<ObjectRef>,
    pub reclaim: Vec<ObjectRef>,
    pub reclaim_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimResult {
    pub previous_epoch: u64,
    pub committed_epoch: u64,
    pub reclaimed: Vec<ObjectRef>,
    pub reclaimed_bytes: u64,
}

/// Plan reclamation for `checkpoint`.
///
/// `reader_seeds` are identities protected by open epoch read views (their
/// leases). They are treated as reachable roots for this plan only: the lease
/// set is process-local and never persisted, so closing every view releases
/// the protection again.
pub(crate) fn plan(
    mapping: &Mapping,
    checkpoint: &Checkpoint,
    reader_seeds: &BTreeSet<ObjectRef>,
) -> Result<ReclaimPlan> {
    let mut seeds: BTreeSet<ObjectRef> = checkpoint.roots.values().copied().collect();
    seeds.extend(checkpoint.pins.iter().copied());
    seeds.extend(reader_seeds.iter().copied());
    let roots: Vec<ObjectRef> = seeds.iter().copied().collect();
    let mut reachable = BTreeSet::new();
    let mut queue: VecDeque<ObjectRef> = roots.iter().copied().collect();
    while let Some(reference) = queue.pop_front() {
        if !reachable.insert(reference) { continue; }
        let extent = checkpoint.allocations.find(reference)?;
        let object = decode(mapping, reference, extent.len).map_err(|err| {
            Error::Corruption(format!("cannot traverse reachable object {reference}: {err}"))
        })?;
        for child in object.children { queue.push_back(child); }
    }
    let mut reclaim = Vec::new();
    let mut reclaim_bytes = 0u64;
    for extent in checkpoint.allocations.allocated() {
        let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
        if !reachable.contains(&reference) {
            reclaim.push(reference);
            reclaim_bytes = reclaim_bytes.checked_add(extent.len).ok_or(Error::LimitExceeded("reclaim byte total"))?;
        }
    }
    Ok(ReclaimPlan { epoch: checkpoint.epoch, roots, reachable, reclaim, reclaim_bytes })
}

