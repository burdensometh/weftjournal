//! Reachability-based reclaim planning.

use crate::allocator::{ScopeId, ScopeRecord};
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
    /// Which scope was credited for each released object, and that scope's
    /// usage after the commit.
    pub credited_scopes: Vec<ScopeCredit>,
}

/// Explanation of quota credit returned to one scope by reclaim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeCredit {
    pub scope: ScopeId,
    pub scope_name: Option<String>,
    pub bytes: u64,
    pub objects: usize,
    pub used_after: u64,
    pub limit_bytes: Option<u64>,
    pub remaining_bytes: Option<u64>,
}

/// Group released extents by the scope that owned them.  A shared object owned
/// by one scope appears once in `released`, so its bytes are credited once.
pub(crate) fn credit_scopes(released: &[crate::allocator::Extent], scopes: &[ScopeRecord]) -> Vec<ScopeCredit> {
    let mut by_scope: std::collections::BTreeMap<ScopeId, (u64, usize)> = std::collections::BTreeMap::new();
    for extent in released {
        let entry = by_scope.entry(extent.scope).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(extent.len);
        entry.1 += 1;
    }
    let mut credits = Vec::new();
    for (scope, (bytes, objects)) in by_scope {
        let record = if scope == crate::allocator::UNSCOPED {
            None
        } else {
            scopes.iter().find(|s| s.id == scope)
        };
        credits.push(ScopeCredit {
            scope,
            scope_name: record.map(|r| r.name.clone()),
            bytes,
            objects,
            used_after: 0,
            limit_bytes: record.map(|r| r.limit_bytes),
            remaining_bytes: None,
        });
    }
    credits
}

pub(crate) fn plan(mapping: &Mapping, checkpoint: &Checkpoint) -> Result<ReclaimPlan> {
    let mut seeds: BTreeSet<ObjectRef> = checkpoint.roots.values().copied().collect();
    seeds.extend(checkpoint.pins.iter().copied());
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

