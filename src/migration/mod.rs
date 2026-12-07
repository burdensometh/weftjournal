//! Offset-mapping driven promotion of v1 payload-only objects into v2
//! generational-edge references.
//!
//! A v1 image stores objects that carry payloads but no child edges. The
//! caller supplies a mapping from parent-object offsets to child-object
//! offsets. During migration every endpoint is resolved against the live
//! allocation table and the parent records are rewritten in place at their
//! original `(offset, generation)` identity, embedding the resolved
//! `ObjectRef`s.
//!
//! The upgrade is all-or-nothing:
//! * validation (endpoint existence, duplicate rows, duplicate edges) happens
//!   before any byte is modified and any rejection leaves the v1 image exactly
//!   as it was;
//! * a checksummed pre-image journal of every rewritten parent is persisted in
//!   the free tail immediately after the allocation append boundary before the
//!   live records are touched, so an interruption at any cache line can be
//!   repaired and the same mapping retried;
//! * the v2 checkpoint is written last into the inactive slot, so a published
//!   checkpoint always names the complete new graph.

use crate::codec::{checksum, Decoder, Encoder};
use crate::journal::Checkpoint;
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const BACKUP_MAGIC: &[u8; 8] = b"WFTBAK1\0";
const BACKUP_VERSION: u32 = 1;

/// One row of the supplied offset mapping: the object at `parent` offset gains
/// generational references to the objects at the listed `children` offsets, in
/// order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MappingRow {
    pub parent: u64,
    pub children: Vec<u64>,
}

/// The caller-supplied parent-offset → child-offsets mapping for a v1 upgrade.
///
/// The mapping is deliberately offset-only: v1 checkpoints and objects address
/// records by offset. Generations are resolved from the image's allocation
/// table during validation, so a mapping can never pin a stale generation.
///
/// Rows preserve the order in which they were supplied; the migration itself
/// applies rewrites in sorted offset order for deterministic persistence.
/// Duplicate parent rows and repeated child offsets are rejected by
/// [`crate::Store::migrate_with_edges`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EdgeMapping {
    rows: Vec<MappingRow>,
}

impl EdgeMapping {
    /// An empty mapping. Migrating with it performs the v1→v2 metadata upgrade
    /// without rewriting any object.
    pub fn new() -> Self {
        Self { rows: Vec::new() }
    }

    /// Build from explicit rows, preserving duplicates (which validation
    /// rejects as conflicts).
    pub fn from_rows(rows: Vec<MappingRow>) -> Self {
        Self { rows }
    }

    /// Build from `(parent_offset, child_offsets)` rows.
    pub fn from_offset_rows(rows: Vec<(u64, Vec<u64>)>) -> Self {
        Self {
            rows: rows
                .into_iter()
                .map(|(parent, children)| MappingRow { parent, children })
                .collect(),
        }
    }

    /// Build from a canonical map; each parent has exactly one row.
    pub fn from_map(map: BTreeMap<u64, Vec<u64>>) -> Self {
        Self::from_offset_rows(map.into_iter().collect())
    }

    /// Build from a flat `(parent_offset, child_offset)` edge list. Edges are
    /// grouped by parent in first-seen order; repeated pairs are retained so
    /// the strict validation can reject duplicate edges.
    pub fn from_edges(edges: &[(u64, u64)]) -> Self {
        let mut rows: Vec<MappingRow> = Vec::new();
        for &(parent, child) in edges {
            if let Some(row) = rows.iter_mut().find(|r| r.parent == parent) {
                row.children.push(child);
            } else {
                rows.push(MappingRow { parent, children: vec![child] });
            }
        }
        Self { rows }
    }

    /// Append a raw row.
    pub fn push_row(&mut self, parent: u64, children: Vec<u64>) {
        self.rows.push(MappingRow { parent, children });
    }

    /// Add one child offset to the row for `parent`, creating the row if needed.
    pub fn add_edge(&mut self, parent: u64, child: u64) {
        if let Some(row) = self.rows.iter_mut().find(|r| r.parent == parent) {
            row.children.push(child);
        } else {
            self.rows.push(MappingRow { parent, children: vec![child] });
        }
    }

    /// The supplied rows.
    pub fn rows(&self) -> &[MappingRow] {
        &self.rows
    }

    /// Number of parent rows.
    pub fn parent_count(&self) -> usize {
        self.rows.len()
    }

    /// Total number of child offset entries.
    pub fn edge_count(&self) -> usize {
        self.rows.iter().map(|r| r.children.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Parse the textual mapping format used by the `weftjournal migrate`
    /// command.
    ///
    /// Each non-comment line is a parent offset followed by its child offsets,
    /// separated by whitespace; `:` and `,` are also accepted as separators,
    /// so `65536: 65664, 65792` and `65536 65664 65792` are equivalent.
    pub fn parse(text: &str) -> Result<Self> {
        let mut mapping = Self::new();
        for (line_no, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let normalized = line.replace(':', " ").replace(',', " ");
            let tokens: Vec<&str> = normalized.split_whitespace().collect();
            if tokens.is_empty() {
                continue;
            }
            let parent = parse_offset(tokens[0], line_no)?;
            let mut children = Vec::with_capacity(tokens.len() - 1);
            for token in &tokens[1..] {
                children.push(parse_offset(token, line_no)?);
            }
            mapping.push_row(parent, children);
        }
        Ok(mapping)
    }

    /// Read and parse a mapping file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        Self::parse(&text)
    }
}

fn parse_offset(token: &str, line_no: usize) -> Result<u64> {
    token.parse::<u64>().map_err(|_| {
        Error::InvalidFormat(format!("invalid offset {token:?} on mapping line {}", line_no + 1))
    })
}

impl From<BTreeMap<u64, Vec<u64>>> for EdgeMapping {
    fn from(map: BTreeMap<u64, Vec<u64>>) -> Self {
        Self::from_map(map)
    }
}

impl From<Vec<(u64, Vec<u64>)>> for EdgeMapping {
    fn from(rows: Vec<(u64, Vec<u64>)>) -> Self {
        Self::from_offset_rows(rows)
    }
}

impl From<&[(u64, Vec<u64>)]> for EdgeMapping {
    fn from(rows: &[(u64, Vec<u64>)]) -> Self {
        Self::from_offset_rows(rows.to_vec())
    }
}

impl From<Vec<(u64, u64)>> for EdgeMapping {
    fn from(edges: Vec<(u64, u64)>) -> Self {
        Self::from_edges(&edges)
    }
}

impl From<&[(u64, u64)]> for EdgeMapping {
    fn from(edges: &[(u64, u64)]) -> Self {
        Self::from_edges(edges)
    }
}

impl From<&BTreeMap<u64, Vec<u64>>> for EdgeMapping {
    fn from(map: &BTreeMap<u64, Vec<u64>>) -> Self {
        Self::from_map(map.clone())
    }
}

impl From<&EdgeMapping> for EdgeMapping {
    fn from(mapping: &EdgeMapping) -> Self {
        mapping.clone()
    }
}

/// Outcome of a successful mapping migration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationReceipt {
    /// Epoch of the v1 checkpoint before the upgrade.
    pub previous_epoch: u64,
    /// Epoch of the published v2 checkpoint.
    pub committed_epoch: u64,
    /// Checkpoint slot that now holds the new graph (`CHECKPOINT_A` or `CHECKPOINT_B`).
    pub checkpoint_slot: u64,
    /// Number of parent records rewritten with promoted edges.
    pub parents_upgraded: usize,
    /// Number of edge entries promoted into generational references.
    pub edges_promoted: usize,
    /// Number of cache lines copied to the file while rewriting parents.
    pub rewritten_object_lines: u64,
    /// Offset of the durable pre-image journal, when one was written.
    pub backup_offset: Option<u64>,
}

/// One validated parent rewrite.
pub(crate) struct PromoteRewrite {
    pub reference: ObjectRef,
    pub extent_len: u64,
    pub children: Vec<ObjectRef>,
    /// New complete object record (same identity, embedded generational edges).
    pub encoded: Vec<u8>,
    /// Original extent bytes captured before overwriting, used for the retry journal.
    pub original: Vec<u8>,
}

/// Fully validated, persistence-ready migration plan.
pub(crate) struct MigrationPlan {
    pub rewrites: Vec<PromoteRewrite>,
    pub edge_count: usize,
    /// Deterministic location of the pre-image journal: immediately after the
    /// allocation append boundary, which the unmodified v1 table reports.
    pub backup_offset: u64,
}

impl MigrationPlan {
    fn empty(checkpoint: &Checkpoint) -> Self {
        Self { rewrites: Vec::new(), edge_count: 0, backup_offset: checkpoint.allocations.append_end() }
    }
}

/// Validate the mapping against the checkpoint and build the rewrite plan.
///
/// This performs no writes; a returned error means the upgrade is rejected and
/// the image is untouched.
pub(crate) fn build_plan(
    mapping: &Mapping,
    checkpoint: &Checkpoint,
    edge_map: &EdgeMapping,
) -> Result<MigrationPlan> {
    if edge_map.rows.is_empty() {
        return Ok(MigrationPlan::empty(checkpoint));
    }

    let mut seen_parents = BTreeSet::new();
    let mut rewrites = Vec::with_capacity(edge_map.parent_count());
    let mut edge_count = 0usize;

    for row in &edge_map.rows {
        if !seen_parents.insert(row.parent) {
            return Err(Error::MigrationConflict(format!(
                "parent offset {} is declared by more than one mapping row; merge the child lists or supply a canonical map",
                row.parent
            )));
        }

        let parent_extent = checkpoint.allocations.find_offset(row.parent)?;
        let parent_ref = ObjectRef::new(row.parent, parent_extent.generation)?;

        if row.children.len() > object::MAX_CHILDREN {
            return Err(Error::LimitExceeded("children per object"));
        }

        let mut child_refs = Vec::with_capacity(row.children.len());
        let mut seen_children = BTreeSet::new();
        for &child_offset in &row.children {
            if !seen_children.insert(child_offset) {
                return Err(Error::MigrationConflict(format!(
                    "parent offset {row_parent} lists child offset {child_offset} more than once",
                    row_parent = row.parent,
                )));
            }
            let child_extent = checkpoint.allocations.find_offset(child_offset)?;
            let child_ref = ObjectRef::new(child_offset, child_extent.generation)?;
            child_refs.push(child_ref);
            edge_count += 1;
        }

        // Preserve the payload already stored in the v1 parent record.
        let current = object::decode(mapping, parent_ref, parent_extent.len).map_err(|err| {
            Error::Corruption(format!(
                "cannot read mapped parent object at {parent_ref} before migration: {err}"
            ))
        })?;

        let needed = object::encoded_len(current.payload.len(), child_refs.len())?;
        if needed > parent_extent.len {
            return Err(Error::InvalidFormat(format!(
                "promoted record at parent offset {} needs {needed} bytes ({} edge refs + {} payload bytes) \
                 but its extent is {} bytes; rebuild the v1 image with larger object extents",
                row.parent, child_refs.len(), current.payload.len(), parent_extent.len
            )));
        }

        let encoded = object::encode(parent_ref, &child_refs, &current.payload)?;
        let original = mapping.read(row.parent, parent_extent.len)?.to_vec();
        rewrites.push(PromoteRewrite {
            reference: parent_ref,
            extent_len: parent_extent.len,
            children: child_refs,
            encoded: encoded.bytes,
            original,
        });
    }

    // Deterministic low-offset-first persistence order.
    rewrites.sort_by_key(|r| r.reference.offset);
    Ok(MigrationPlan { rewrites, edge_count, backup_offset: checkpoint.allocations.append_end() })
}

/// Verify that an already-v2 image carries exactly the mapping's edges. Used
/// for idempotent retry when publication completed before the interruption was
/// reported.
pub(crate) fn verify_applied(
    mapping: &Mapping,
    checkpoint: &Checkpoint,
    edge_map: &EdgeMapping,
) -> Result<()> {
    let plan = build_plan(mapping, checkpoint, edge_map)?;
    for rewrite in &plan.rewrites {
        let current = object::decode(mapping, rewrite.reference, rewrite.extent_len)?;
        if current.children != rewrite.children {
            return Err(Error::MigrationConflict(format!(
                "object at {} does not already contain the mapped generational edges",
                rewrite.reference.offset
            )));
        }
    }
    Ok(())
}

/// Write the checksummed pre-image journal for all rewrites at
/// [`MigrationPlan::backup_offset`]. Returns `None` when there is nothing to
/// back up or the journal does not fit in the file tail (the migration then
/// relies on checkpoint-last publication).
pub(crate) fn write_backup(mapping: &mut Mapping, plan: &MigrationPlan) -> Result<Option<u64>> {
    if plan.rewrites.is_empty() {
        return Ok(None);
    }
    let mut body = Encoder::new();
    body.put_bytes(BACKUP_MAGIC);
    body.put_u32(BACKUP_VERSION);
    body.put_u32(plan.rewrites.len() as u32);
    for rewrite in &plan.rewrites {
        body.put_u64(rewrite.reference.offset);
        body.put_u64(rewrite.original.len() as u64);
        body.put_bytes(&rewrite.original);
    }
    let mut journal = body.into_vec();
    let crc = checksum(&journal);
    journal.extend_from_slice(&crc.to_le_bytes());

    let offset = plan.backup_offset;
    let end = offset.checked_add(journal.len() as u64).ok_or(Error::LimitExceeded("backup journal"))?;
    if end > mapping.len() {
        return Ok(None);
    }
    mapping.write(offset, &journal)?;
    mapping.flush_range(offset, journal.len() as u64)?;
    mapping.drain()?;
    Ok(Some(offset))
}

#[derive(Clone, Debug)]
struct BackupEntry {
    offset: u64,
    bytes: Vec<u8>,
}

/// Read and validate the pre-image journal at the allocation append boundary.
/// A missing, partial, or checksum-invalid journal yields `Ok(None)`: that means
/// the live records were never overwritten (or the backup phase itself was
/// interrupted), so no restoration is needed.
fn read_backup(mapping: &Mapping, offset: u64) -> Result<Option<Vec<BackupEntry>>> {
    if offset >= mapping.len() {
        return Ok(None);
    }
    let tail = mapping.read_persisted(offset, mapping.len() - offset)?;
    Ok(parse_backup(tail))
}

/// Parse a backup journal from a raw tail slice. Any structural or checksum
/// failure means the journal is incomplete and is ignored.
fn parse_backup(tail: &[u8]) -> Option<Vec<BackupEntry>> {
    if tail.len() < 16 || &tail[..8] != BACKUP_MAGIC {
        return None;
    }
    let mut d = Decoder::new(tail);
    d.take(8).ok()?;
    let version = d.u32().ok()?;
    let count = d.u32().ok()? as usize;
    if version != BACKUP_VERSION || count > crate::journal::MAX_EXTENTS {
        return None;
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let entry_offset = d.u64().ok()?;
        let len = d.u64().ok()? as usize;
        if len == 0 || len > tail.len() {
            return None;
        }
        let bytes = d.take(len).ok()?.to_vec();
        entries.push(BackupEntry { offset: entry_offset, bytes });
    }
    let prefix_len = d.position();
    let expected_crc = d.u32().ok()?;
    if checksum(&tail[..prefix_len]) != expected_crc {
        return None;
    }
    Some(entries)
}

/// Restore live parent extents from a valid pre-image journal after an
/// interrupted rewrite phase.
pub(crate) fn restore_backup(mapping: &mut Mapping, checkpoint: &Checkpoint) -> Result<()> {
    let offset = checkpoint.allocations.append_end();
    let Some(entries) = read_backup(mapping, offset)? else {
        return Ok(());
    };
    for entry in &entries {
        mapping.write(entry.offset, &entry.bytes)?;
        mapping.flush_range(entry.offset, entry.bytes.len() as u64)?;
    }
    mapping.drain()?;
    Ok(())
}

/// Apply all validated rewrites to the volatile image and persist their lines
/// behind a durability barrier. Returns the number of cache lines flushed.
pub(crate) fn apply_rewrites(mapping: &mut Mapping, plan: &MigrationPlan) -> Result<u64> {
    for rewrite in &plan.rewrites {
        mapping.write(rewrite.reference.offset, &rewrite.encoded)?;
    }
    let mut lines = 0u64;
    for rewrite in &plan.rewrites {
        lines += mapping.flush_range(rewrite.reference.offset, rewrite.extent_len)?;
    }
    mapping.drain()?;
    Ok(lines)
}

/// Open the image at `path` and apply `mapping` as a v1→v2 edge promotion.
/// Convenience wrapper around [`crate::Store::migrate_with_edges`].
pub fn migrate_image(path: impl AsRef<Path>, mapping: &EdgeMapping) -> Result<MigrationReceipt> {
    let mut store = crate::Store::open(path)?;
    store.migrate_with_edges(mapping)
}
