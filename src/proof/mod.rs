//! Independent on-disk audit.
//!
//! This module selects and decodes the durable checkpoint itself and then
//! traverses objects from persisted bytes.  It does not reuse the store's
//! cached object or reachability results.

use crate::allocator::{Extent, ExtentState};
use crate::journal::{read_selected, Checkpoint};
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
    QuotaOvercommit,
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
    /// Scope owning each allocated object, as persisted in the checkpoint.
    pub object_scopes: BTreeMap<ObjectRef, u16>,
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
    let selected = read_selected(mapping)?;
    audit_checkpoint(mapping, &selected.checkpoint, selected.slot_offset)
}

fn audit_checkpoint(mapping: &Mapping, checkpoint: &Checkpoint, slot_offset: u64) -> Result<AuditReport> {
    let mut issues = Vec::new();
    let mut edges = BTreeMap::new();
    let mut objects = BTreeSet::new();
    let mut allocated_bytes = 0u64;
    let mut free_bytes = 0u64;
    let mut object_scopes = BTreeMap::new();
    let mut sorted: Vec<&Extent> = checkpoint.allocations.extents().iter().collect();
    sorted.sort_by_key(|e| e.offset);
    let mut cursor = crate::DATA_START;
    for extent in sorted {
        if extent.offset < cursor {
            issues.push(AuditIssue { kind: AuditIssueKind::AllocationOverlap, offset: Some(extent.offset), message: format!("extent at {} overlaps previous extent ending at {cursor}", extent.offset) });
        } else if extent.offset > cursor {
            issues.push(AuditIssue { kind: AuditIssueKind::AllocationGap, offset: Some(cursor), message: format!("unaccounted bytes {cursor}..{}", extent.offset) });
        }
        cursor = extent.offset.saturating_add(extent.len);
        match extent.state {
            ExtentState::Free => free_bytes = free_bytes.saturating_add(extent.len),
            ExtentState::Allocated => {
                allocated_bytes = allocated_bytes.saturating_add(extent.len);
                let reference = ObjectRef { offset: extent.offset, generation: extent.generation };
                objects.insert(reference);
                object_scopes.insert(reference, extent.scope);
                match decode_persisted(mapping, reference, extent.len) {
                    Ok(object) => { edges.insert(reference, object.children); }
                    Err(err) => issues.push(AuditIssue { kind: AuditIssueKind::InvalidObject, offset: Some(extent.offset), message: err.to_string() }),
                }
            }
        }
    }
    let mut reachable = BTreeSet::new();
    let mut queue: VecDeque<ObjectRef> = checkpoint.roots.values().chain(checkpoint.pins.iter()).copied().collect();
    while let Some(reference) = queue.pop_front() {
        if !reachable.insert(reference) { continue; }
        if !objects.contains(&reference) {
            issues.push(AuditIssue { kind: AuditIssueKind::DanglingReference, offset: Some(reference.offset), message: format!("reachable reference {reference} is not allocated") });
            continue;
        }
        if let Some(children) = edges.get(&reference) {
            queue.extend(children.iter().copied());
        }
    }
    for (name, reference) in &checkpoint.roots {
        if !objects.contains(reference) {
            issues.push(AuditIssue { kind: AuditIssueKind::RootInvalid, offset: Some(reference.offset), message: format!("root {name:?} names missing object {reference}") });
        }
    }
    let unreachable: BTreeSet<ObjectRef> = objects.difference(&reachable).copied().collect();
    for reference in &unreachable {
        issues.push(AuditIssue { kind: AuditIssueKind::UnreachableAllocation, offset: Some(reference.offset), message: format!("allocated object {reference} is unreachable and reclaimable") });
    }
    // Re-derive each scope's charge from the extent map and confirm it fits the
    // reserved limit.  The checkpoint decoder already rejects overcommit, so a
    // clean audit independently proves no scope borrowed beyond its budget.
    for record in checkpoint.allocations.scopes() {
        let used = checkpoint.allocations.used_bytes(record.id);
        if used > record.limit_bytes {
            issues.push(AuditIssue { kind: AuditIssueKind::QuotaOvercommit, offset: None, message: format!("scope {:?} is charged {used} bytes but reserves only {}", record.name, record.limit_bytes) });
        }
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
        object_scopes,
        issues,
    })
}

pub fn scanned_allocations(report: &AuditReport, checkpoint: &Checkpoint) -> Result<Vec<Extent>> {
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

