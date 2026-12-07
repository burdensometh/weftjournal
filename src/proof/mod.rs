//! Independent on-disk audit.
//!
//! This module streams the durable checkpoint slot record by record through
//! [`crate::journal::scan_slot`] and then traverses objects from persisted
//! bytes.  It never materializes two full checkpoint object trees, and it does
//! not reuse the store's cached object or reachability results.

use crate::journal::{scan_slot, ScannedExtent};
use crate::mapping::Mapping;
use crate::object::{decode_persisted, ObjectRef};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AuditIssueKind {
    InvalidObject,
    DanglingReference,
    UnreachableAllocation,
    AllocationOverlap,
    AllocationGap,
    RootInvalid,
    MetadataDrift,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditIssue {
    pub kind: AuditIssueKind,
    pub offset: Option<u64>,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct AuditReport {
    pub epoch: u64,
    pub format_version: u16,
    pub slot_offset: u64,
    pub allocated_objects: usize,
    pub allocated_bytes: u64,
    pub free_bytes: u64,
    pub reachable_objects: BTreeSet<ObjectRef>,
    pub unreachable_objects: BTreeSet<ObjectRef>,
    pub edges: BTreeMap<ObjectRef, Vec<ObjectRef>>,
    pub issues: Vec<AuditIssue>,
}

impl AuditReport {
    pub fn is_clean(&self) -> bool {
        self.issues.iter().all(|i| i.kind == AuditIssueKind::UnreachableAllocation)
    }

    pub fn hard_error_count(&self) -> usize {
        self.issues.iter().filter(|i| i.kind != AuditIssueKind::UnreachableAllocation).count()
    }
}

pub fn audit_file(path: impl AsRef<Path>) -> Result<AuditReport> {
    let mapping = Mapping::open(path)?;
    audit_mapping(&mapping)
}

pub fn audit_mapping(mapping: &Mapping) -> Result<AuditReport> {
    let selected = crate::journal::read_selected(mapping)?;
    audit_stream(mapping, &selected.slot_offset)
}

/// Audit a specific slot by streaming its records directly off the persisted
/// image.  This is the streaming counterpart of the full decode path: the slot
/// is CRC-checked and reduced to flat, fixed-cap records first, so no second
/// checkpoint tree is constructed for audit.
pub(crate) fn audit_stream(mapping: &Mapping, slot_offset: &u64) -> Result<AuditReport> {
    let slot = mapping.read_persisted(*slot_offset, crate::CHECKPOINT_SIZE)?;
    let scanned = scan_slot(slot, mapping.len())?;
    audit_scanned(mapping, &scanned, *slot_offset)
}

fn audit_scanned(mapping: &Mapping, scanned: &crate::journal::ScannedSlot, slot_offset: u64) -> Result<AuditReport> {
    use crate::allocator::ExtentState;

    let mut issues = Vec::new();
    let mut edges = BTreeMap::new();
    let mut allocated_objects = 0usize;
    let mut allocated_bytes = 0u64;
    let mut free_bytes = 0u64;

    // Deterministic order for every range-coverage issue: ascending offset.
    // This flat, sorted vector is also the membership index for reachability,
    // so no separate per-object BTreeSet node set is allocated.
    let mut sorted: Vec<&ScannedExtent> = scanned.extents.iter().collect();
    sorted.sort_by_key(|e| e.offset);

    // Membership test via binary search over the flat extent vector, including
    // the generation check (an offset reused at a newer generation must fail).
    let is_live_allocation = |reference: ObjectRef| -> bool {
        match sorted.binary_search_by_key(&reference.offset, |e| e.offset) {
            Ok(index) => {
                let extent = sorted[index];
                extent.state == ExtentState::Allocated && extent.generation == reference.generation
            }
            Err(_) => false,
        }
    };

    let mut cursor = crate::DATA_START;
    for extent in &sorted {
        if extent.offset < cursor {
            issues.push(AuditIssue {
                kind: AuditIssueKind::AllocationOverlap,
                offset: Some(extent.offset),
                message: format!(
                    "extent at {} overlaps previous extent ending at {cursor}", extent.offset
                ),
            });
        } else if extent.offset > cursor {
            issues.push(AuditIssue {
                kind: AuditIssueKind::AllocationGap,
                offset: Some(cursor),
                message: format!("unaccounted bytes {cursor}..{}", extent.offset),
            });
        }
        cursor = extent.offset.saturating_add(extent.len);
        match extent.state {
            ExtentState::Free => free_bytes = free_bytes.saturating_add(extent.len),
            ExtentState::Allocated => {
                allocated_objects += 1;
                allocated_bytes = allocated_bytes.saturating_add(extent.len);
                let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
                // Each object is decoded from persisted bytes and then released;
                // only its compact edge list is retained.
                match decode_persisted(mapping, reference, extent.len) {
                    Ok(object) => { edges.insert(reference, object.children); }
                    Err(err) => issues.push(AuditIssue {
                        kind: AuditIssueKind::InvalidObject,
                        offset: Some(extent.offset),
                        message: err.to_string(),
                    }),
                }
            }
        }
    }

    // Reachability over the flat scan.  The visited set is the only per-object
    // membership structure retained; edges stay in a bounded map keyed by ref.
    let mut reachable = BTreeSet::new();
    let mut queue: VecDeque<ObjectRef> = VecDeque::new();
    for root in &scanned.roots { queue.push_back(root.reference); }
    for pin in &scanned.pins { queue.push_back(*pin); }
    while let Some(reference) = queue.pop_front() {
        if !reachable.insert(reference) { continue; }
        if !is_live_allocation(reference) {
            issues.push(AuditIssue {
                kind: AuditIssueKind::DanglingReference,
                offset: Some(reference.offset),
                message: format!("reachable reference {reference} is not allocated"),
            });
            continue;
        }
        if let Some(children) = edges.get(&reference) {
            queue.extend(children.iter().copied());
        }
    }

    // Roots are stored sorted by name inside the scan, keeping this pass
    // deterministic and independent of map iteration order.
    for root in &scanned.roots {
        if !is_live_allocation(root.reference) {
            issues.push(AuditIssue {
                kind: AuditIssueKind::RootInvalid,
                offset: Some(root.reference.offset),
                message: format!(
                    "root {:?} names missing object {}", root.name, root.reference
                ),
            });
        }
    }

    // Unreachable allocations are produced in ascending offset order from the
    // sorted extent vector rather than a BTreeSet difference, so ordering stays
    // deterministic regardless of map internals.
    let mut unreachable = BTreeSet::new();
    for extent in &sorted {
        if extent.state != ExtentState::Allocated { continue; }
        let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
        if !reachable.contains(&reference) {
            unreachable.insert(reference);
            issues.push(AuditIssue {
                kind: AuditIssueKind::UnreachableAllocation,
                offset: Some(reference.offset),
                message: format!("allocated object {reference} is unreachable and reclaimable"),
            });
        }
    }

    Ok(AuditReport {
        epoch: scanned.epoch,
        format_version: scanned.format_version,
        slot_offset,
        allocated_objects,
        allocated_bytes,
        free_bytes,
        reachable_objects: reachable,
        unreachable_objects: unreachable,
        edges,
        issues,
    })
}

pub fn scanned_allocations(report: &AuditReport, checkpoint: &crate::journal::Checkpoint) -> Result<Vec<crate::allocator::Extent>> {
    if report.hard_error_count() != 0 {
        return Err(Error::Corruption("cannot rebuild allocation metadata from an audit with hard errors".into()));
    }
    let mut extents = Vec::new();
    for extent in checkpoint.allocations.allocated() {
        let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
        if report.edges.contains_key(&reference) {
            extents.push(extent.clone());
        }
    }
    Ok(extents)
}

/// Test-only entry: audit an in-memory slot plus mapping through the streaming
/// scanner directly, without going through slot selection.
#[cfg(test)]
pub(crate) fn audit_slot_bytes(mapping: &Mapping, slot_offset: u64, slot: &[u8]) -> Result<AuditReport> {
    let scanned = crate::journal::scan_slot(slot, mapping.len())?;
    audit_scanned(mapping, &scanned, slot_offset)
}

/// Reference audit built the old way: fully decode the slot into a rich
/// [`Checkpoint`] tree first, then walk it.  Kept so the streaming audit can be
/// compared field-by-field and issue-by-issue.
#[cfg(test)]
pub(crate) fn audit_reference(mapping: &Mapping, slot_offset: u64, slot: &[u8]) -> Result<AuditReport> {
    use crate::allocator::{Extent, ExtentState};
    use crate::journal::decode_slot;

    let checkpoint = decode_slot(slot, mapping.len())?;
    let mut issues = Vec::new();
    let mut edges = BTreeMap::new();
    let mut objects = BTreeSet::new();
    let mut allocated_bytes = 0u64;
    let mut free_bytes = 0u64;
    let mut sorted: Vec<&Extent> = checkpoint.allocations.extents().iter().collect();
    sorted.sort_by_key(|e| e.offset);
    let mut cursor = crate::DATA_START;
    for extent in sorted {
        if extent.offset < cursor {
            issues.push(AuditIssue {
                kind: AuditIssueKind::AllocationOverlap,
                offset: Some(extent.offset),
                message: format!(
                    "extent at {} overlaps previous extent ending at {cursor}", extent.offset
                ),
            });
        } else if extent.offset > cursor {
            issues.push(AuditIssue {
                kind: AuditIssueKind::AllocationGap,
                offset: Some(cursor),
                message: format!("unaccounted bytes {cursor}..{}", extent.offset),
            });
        }
        cursor = extent.offset.saturating_add(extent.len);
        match extent.state {
            ExtentState::Free => free_bytes = free_bytes.saturating_add(extent.len),
            ExtentState::Allocated => {
                allocated_bytes = allocated_bytes.saturating_add(extent.len);
                let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
                objects.insert(reference);
                match decode_persisted(mapping, reference, extent.len) {
                    Ok(object) => { edges.insert(reference, object.children); }
                    Err(err) => issues.push(AuditIssue {
                        kind: AuditIssueKind::InvalidObject,
                        offset: Some(extent.offset),
                        message: err.to_string(),
                    }),
                }
            }
        }
    }
    let mut reachable = BTreeSet::new();
    let mut queue: VecDeque<ObjectRef> =
        checkpoint.roots.values().chain(checkpoint.pins.iter()).copied().collect();
    while let Some(reference) = queue.pop_front() {
        if !reachable.insert(reference) { continue; }
        if !objects.contains(&reference) {
            issues.push(AuditIssue {
                kind: AuditIssueKind::DanglingReference,
                offset: Some(reference.offset),
                message: format!("reachable reference {reference} is not allocated"),
            });
            continue;
        }
        if let Some(children) = edges.get(&reference) {
            queue.extend(children.iter().copied());
        }
    }
    for (name, reference) in &checkpoint.roots {
        if !objects.contains(reference) {
            issues.push(AuditIssue {
                kind: AuditIssueKind::RootInvalid,
                offset: Some(reference.offset),
                message: format!("root {name:?} names missing object {reference}"),
            });
        }
    }
    let unreachable: BTreeSet<ObjectRef> = objects.difference(&reachable).copied().collect();
    for reference in &unreachable {
        issues.push(AuditIssue {
            kind: AuditIssueKind::UnreachableAllocation,
            offset: Some(reference.offset),
            message: format!("allocated object {reference} is unreachable and reclaimable"),
        });
    }
    Ok(AuditReport {
        epoch: checkpoint.epoch,
        format_version: checkpoint.format_version,
        slot_offset,
        allocated_objects: objects.len(),
        allocated_bytes,
        free_bytes,
        reachable_objects: reachable,
        unreachable_objects: unreachable,
        edges,
        issues,
    })
}
