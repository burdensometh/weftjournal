//! Atomic import of a batch of objects with batch-local sequence references.
//!
//! A [`BatchRequest`] is an ordered list of [`BatchEntry`] values. Each entry has
//! a client-assigned sequence number (`seq`) that is unique *within the batch*;
//! edges are either:
//!
//! - [`BatchRef::Seq`] — a reference to another entry by its sequence number.
//!   The target may appear later in the list, so forward references resolve.
//! - [`BatchRef::External`] — an "old reference" to an object already committed
//!   in the store as an `(offset, generation)`. Such an edge is accepted only
//!   when the extent is still allocated at the same generation and the record is
//!   complete (header/body checksums decode).
//!
//! The batch declares named roots ([`BatchRoot`] or per-entry
//! [`BatchEntry::root_name`]). All entries are allocated and all roots are
//! published in one checkpoint transition: a missing/ambiguous edge, a stale or
//! incomplete old reference, or a persistence failure leaves every new root
//! invisible.
//!
//! Each request carries a [`BatchRequest::batch_id`] idempotency key. The
//! committed batch ledger lives in the checkpoint, so retrying the same batch
//! id — even after reopen or after an injected crash that still made the new
//! epoch durable — returns the original report without allocating or publishing
//! the batch a second time.

use crate::codec::checksum;
use crate::journal::{
    validate_label, BatchEntryRecord, BatchRootRecord, CommittedBatch, ExternalBatchRecord,
    RootEntry, MAX_BATCH_ENTRIES, MAX_BATCH_ID_LEN,
};
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// One edge in a batch object's child list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BatchRef {
    /// A batch-local edge addressed by the target entry's unique sequence number.
    /// Forward references (target later in the entry list) are allowed.
    Seq(u64),
    /// An edge to an object already present in the store (an external old ref).
    External(ObjectRef),
}

impl BatchRef {
    /// Construct a batch-local sequence edge.
    pub fn seq(seq: u64) -> Self {
        Self::Seq(seq)
    }
    /// Alias for [`BatchRef::Seq`] using the "local" vocabulary.
    pub fn local(seq: u64) -> Self {
        Self::Seq(seq)
    }
    /// Construct an external old-reference edge.
    pub fn external(reference: ObjectRef) -> Self {
        Self::External(reference)
    }
    /// Alias for [`BatchRef::External`] using the "old reference" vocabulary.
    pub fn old(reference: ObjectRef) -> Self {
        Self::External(reference)
    }
}

impl From<u64> for BatchRef {
    fn from(seq: u64) -> Self {
        Self::Seq(seq)
    }
}

impl From<ObjectRef> for BatchRef {
    fn from(reference: ObjectRef) -> Self {
        Self::External(reference)
    }
}

/// One object entry in an import batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchEntry {
    /// Sequence number; must be unique among the batch's entries and is the
    /// namespace used by [`BatchRef::Seq`] edges.
    pub seq: u64,
    /// Raw object payload.
    pub payload: Vec<u8>,
    /// Child edges, in order.
    pub children: Vec<BatchRef>,
    /// Optional named root anchored at this entry (sugar for a [`BatchRoot`]).
    pub root_name: Option<String>,
}

impl BatchEntry {
    /// Create an entry with the given sequence number, payload and edges.
    pub fn new(seq: u64, payload: &[u8], children: Vec<BatchRef>) -> Self {
        Self {
            seq,
            payload: payload.to_vec(),
            children,
            root_name: None,
        }
    }

    /// Create an entry whose sequence number is its zero-based list position
    /// (see [`BatchEntry::at`]); with entries numbered `0..n-1`,
    /// `BatchRef::Seq(i)` addresses the `i`-th entry, including later entries.
    pub fn at(position: usize, payload: &[u8], children: Vec<BatchRef>) -> Self {
        Self::new(position as u64, payload, children)
    }

    /// Attach a named root anchored at this entry.
    pub fn with_root_name(mut self, name: impl Into<String>) -> Self {
        self.root_name = Some(name.into());
        self
    }
}

/// A named root formed from a batch entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRoot {
    pub name: String,
    /// Sequence number of the entry the root points at.
    pub seq: u64,
}

impl BatchRoot {
    pub fn new(name: impl Into<String>, seq: u64) -> Self {
        Self {
            name: name.into(),
            seq,
        }
    }
}

impl From<(String, u64)> for BatchRoot {
    fn from((name, seq): (String, u64)) -> Self {
        Self { name, seq }
    }
}

impl From<(&str, u64)> for BatchRoot {
    fn from((name, seq): (&str, u64)) -> Self {
        Self {
            name: name.to_owned(),
            seq,
        }
    }
}

/// The complete request for one atomic batch import.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRequest {
    /// Client-supplied idempotency key. Retrying the same id with the same
    /// content replays the original publication; reusing it with different
    /// content is an error.
    pub batch_id: String,
    /// Entries in list order. List order determines allocation order; edge
    /// resolution uses [`BatchEntry::seq`], so forward references are valid.
    pub entries: Vec<BatchEntry>,
    /// Named roots published by this batch.
    pub roots: Vec<BatchRoot>,
}

impl BatchRequest {
    /// Start an empty request with the given batch id.
    pub fn new(batch_id: impl Into<String>) -> Self {
        Self {
            batch_id: batch_id.into(),
            entries: Vec::new(),
            roots: Vec::new(),
        }
    }

    /// Append an entry (builder style).
    pub fn with_entry(mut self, entry: BatchEntry) -> Self {
        self.entries.push(entry);
        self
    }

    /// Append a named root (builder style).
    pub fn with_root(mut self, root: BatchRoot) -> Self {
        self.roots.push(root);
        self
    }

    /// Append an entry built from its parts (builder style).
    pub fn entry(mut self, seq: u64, payload: &[u8], children: Vec<BatchRef>) -> Self {
        self.entries.push(BatchEntry::new(seq, payload, children));
        self
    }

    /// Append a named root binding (builder style).
    pub fn root(mut self, name: impl Into<String>, seq: u64) -> Self {
        self.roots.push(BatchRoot::new(name, seq));
        self
    }

    /// Deterministic content fingerprint used for idempotency conflict checks.
    pub fn fingerprint(&self) -> u32 {
        fingerprint(self)
    }
}

/// Information about one external old reference wired into a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalRefReport {
    /// The `(offset, generation)` as supplied by the caller and verified.
    pub reference: ObjectRef,
    /// Current generation of the extent (equals `reference.generation`).
    pub generation: u64,
    /// Allocated extent length in bytes.
    pub extent_len: u64,
    /// Always `true` for a successful import: the record decoded with valid
    /// checksums.
    pub complete: bool,
    /// Batch sequence numbers whose edges reference this old object.
    pub referenced_by: Vec<u64>,
}

/// Result of a batch import, or the durable replay of a committed batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchImportReport {
    pub batch_id: String,
    /// `true` when this call replayed a previously committed batch instead of
    /// publishing a new epoch.
    pub replayed: bool,
    /// Epoch of the checkpoint that contains the batch.
    pub epoch: u64,
    /// Checkpoint slot holding that epoch.
    pub checkpoint_slot: u64,
    /// Cache lines flushed for the batch's new objects on publication.
    pub persisted_object_lines: u64,
    pub entry_count: usize,
    /// The unique interpretation of every sequence number: `seq -> published
    /// object reference` for every entry in the batch.
    pub sequences: BTreeMap<u64, ObjectRef>,
    /// The named roots this batch published.
    pub roots: Vec<RootEntry>,
    /// Sequence numbers of entries unreachable from the batch's own roots via
    /// batch-local edges (reported separately from external old references).
    pub unreachable_sequences: Vec<u64>,
    /// Alias of [`BatchImportReport::unreachable_sequences`].
    pub unreachable: Vec<u64>,
    /// Published references of the unreachable entries, in sequence order.
    pub unreachable_references: Vec<ObjectRef>,
    /// Every distinct external old reference the batch wired in, with its
    /// verification result and owning entries.
    pub external_refs: Vec<ExternalRefReport>,
    /// Flat list of distinct external old references (alias view).
    pub external_references: Vec<ObjectRef>,
}

/// The staged, not-yet-committed result of the batch staging performed by
/// [`crate::Transaction::import_batch`].
///
/// Returned by [`crate::Transaction::import_batch`]; the caller still commits
/// the transaction to make the roots visible.
#[derive(Clone, Debug)]
pub struct BatchStage {
    pub fingerprint: u32,
    pub sequences: BTreeMap<u64, ObjectRef>,
    pub roots: Vec<BatchRootOut>,
    pub unreachable_sequences: Vec<u64>,
    pub external_refs: Vec<ExternalRefReport>,
    /// New object `(reference, extent_len)` pairs to flush at commit.
    pub new_objects: Vec<(ObjectRef, u64)>,
}

/// A resolved root binding carried by a [`BatchStage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRootOut {
    pub name: String,
    pub seq: u64,
    pub reference: ObjectRef,
}

impl BatchStage {
    /// Sequence-number to published-reference map.
    pub fn sequence_map(&self) -> &BTreeMap<u64, ObjectRef> {
        &self.sequences
    }
    /// The resolved root entries.
    pub fn root_entries(&self) -> Vec<RootEntry> {
        self.roots
            .iter()
            .map(|r| RootEntry {
                name: r.name.clone(),
                reference: r.reference,
            })
            .collect()
    }
}

/// Compute the deterministic fingerprint of a request's content.
pub(crate) fn fingerprint(request: &BatchRequest) -> u32 {
    let mut e = crate::codec::Encoder::new();
    e.put_bytes(b"WFTBFP1\0");
    e.put_u32(request.entries.len() as u32);
    for entry in &request.entries {
        e.put_u64(entry.seq);
        e.put_u32(entry.payload.len() as u32);
        e.put_bytes(&entry.payload);
        e.put_u32(entry.children.len() as u32);
        for edge in &entry.children {
            match edge {
                BatchRef::Seq(seq) => {
                    e.put_u8(1);
                    e.put_u64(*seq);
                }
                BatchRef::External(reference) => {
                    e.put_u8(2);
                    e.put_u64(reference.offset);
                    e.put_u64(reference.generation);
                }
            }
        }
        match &entry.root_name {
            Some(name) => {
                e.put_u8(1);
                e.put_u16(name.len() as u16);
                e.put_bytes(name.as_bytes());
            }
            None => e.put_u8(0),
        }
    }
    e.put_u32(request.roots.len() as u32);
    for root in &request.roots {
        e.put_u16(root.name.len() as u16);
        e.put_bytes(root.name.as_bytes());
        e.put_u64(root.seq);
    }
    checksum(&e.into_vec())
}

/// Normalized root binding: explicit request roots plus per-entry root names.
fn normalized_roots(request: &BatchRequest) -> Result<Vec<BatchRoot>> {
    let mut roots = request.roots.clone();
    for entry in &request.entries {
        if let Some(name) = &entry.root_name {
            roots.push(BatchRoot::new(name.clone(), entry.seq));
        }
    }
    Ok(roots)
}

/// Validate the request and stage every batch object into the allocation table
/// and volatile image.
///
/// All purely structural and reference validation happens before any allocation
/// or write, so a rejected batch leaves the transaction's working state and the
/// volatile image untouched.
pub(crate) fn stage_batch(
    allocations: &mut crate::allocator::AllocationTable,
    mapping: &mut Mapping,
    request: &BatchRequest,
) -> Result<BatchStage> {
    validate_label(&request.batch_id, MAX_BATCH_ID_LEN)?;
    if request.entries.is_empty() {
        return Err(Error::BatchEmpty);
    }
    if request.entries.len() > MAX_BATCH_ENTRIES {
        return Err(Error::LimitExceeded("batch entries"));
    }

    // Sequence numbers must each have exactly one explanation in this batch.
    let mut seq_set: BTreeSet<u64> = BTreeSet::new();
    for entry in &request.entries {
        if !seq_set.insert(entry.seq) {
            return Err(Error::BatchDuplicateSeq { seq: entry.seq });
        }
    }

    let roots = normalized_roots(request)?;
    let mut root_names: BTreeSet<&str> = BTreeSet::new();
    for root in &roots {
        crate::journal::validate_root_name(&root.name)?;
        if !root_names.insert(root.name.as_str()) {
            return Err(Error::BatchDuplicateRoot {
                name: root.name.clone(),
            });
        }
        if !seq_set.contains(&root.seq) {
            return Err(Error::BatchMissingSeq {
                batch_id: request.batch_id.clone(),
                seq: root.seq,
            });
        }
    }

    // Every batch-local edge must name an existing entry ("no missing edges").
    for entry in &request.entries {
        for edge in &entry.children {
            if let BatchRef::Seq(seq) = edge {
                if !seq_set.contains(seq) {
                    return Err(Error::BatchMissingSeq {
                        batch_id: request.batch_id.clone(),
                        seq: *seq,
                    });
                }
            }
        }
    }

    // External old references must still be the original generation and must be
    // complete records before any batch object is allocated or written.
    let mut external_owners: BTreeMap<ObjectRef, BTreeSet<u64>> = BTreeMap::new();
    let mut external_lengths: BTreeMap<ObjectRef, u64> = BTreeMap::new();
    for entry in &request.entries {
        for edge in &entry.children {
            if let BatchRef::External(reference) = edge {
                let extent = allocations.find(*reference)?;
                let extent_len = extent.len;
                let current_generation = extent.generation;
                object::decode(mapping, *reference, extent_len).map_err(|err| {
                    Error::Corruption(format!(
                        "batch {0:?} external old reference {reference} is not complete at generation {current_generation}: {err}",
                        request.batch_id
                    ))
                })?;
                external_lengths.insert(*reference, extent_len);
                external_owners
                    .entry(*reference)
                    .or_default()
                    .insert(entry.seq);
            }
        }
    }

    // Allocate every entry first (in list order) so forward edges have refs.
    let mut sequences: BTreeMap<u64, ObjectRef> = BTreeMap::new();
    let mut extent_lengths: BTreeMap<u64, u64> = BTreeMap::new();
    for entry in &request.entries {
        let needed = object::encoded_len(entry.payload.len(), entry.children.len())?;
        let extent = allocations.allocate(needed)?;
        let reference = ObjectRef::new(extent.offset, extent.generation)?;
        sequences.insert(entry.seq, reference);
        extent_lengths.insert(entry.seq, extent.len);
    }

    // Encode and write each object with fully resolved child references.
    let mut new_objects: Vec<(ObjectRef, u64)> = Vec::with_capacity(request.entries.len());
    for entry in &request.entries {
        let my_reference = sequences[&entry.seq];
        let mut children = Vec::with_capacity(entry.children.len());
        for edge in &entry.children {
            match edge {
                BatchRef::Seq(seq) => children.push(sequences[seq]),
                BatchRef::External(reference) => children.push(*reference),
            }
        }
        let encoded = object::encode(my_reference, &children, &entry.payload)?;
        let extent_len = extent_lengths[&entry.seq];
        if encoded.total_len > extent_len {
            return Err(Error::Corruption(format!(
                "allocator extent for batch entry {} is smaller than its encoded object",
                entry.seq
            )));
        }
        mapping.write(my_reference.offset, &encoded.bytes)?;
        new_objects.push((my_reference, extent_len));
    }

    let root_outs = roots
        .iter()
        .map(|root| BatchRootOut {
            name: root.name.clone(),
            seq: root.seq,
            reference: sequences[&root.seq],
        })
        .collect();

    // Reachability of batch entries from the declared roots via local edges.
    let mut reachable_seqs: BTreeSet<u64> = BTreeSet::new();
    let mut queue: VecDeque<u64> = roots.iter().map(|r| r.seq).collect();
    while let Some(seq) = queue.pop_front() {
        if !reachable_seqs.insert(seq) {
            continue;
        }
        if let Some(entry) = request.entries.iter().find(|e| e.seq == seq) {
            for edge in &entry.children {
                if let BatchRef::Seq(next) = edge {
                    queue.push_back(*next);
                }
            }
        }
    }
    let mut unreachable_sequences: Vec<u64> = request
        .entries
        .iter()
        .map(|e| e.seq)
        .filter(|seq| !reachable_seqs.contains(seq))
        .collect();
    unreachable_sequences.sort_unstable();

    let mut external_refs: Vec<ExternalRefReport> = external_owners
        .into_iter()
        .map(|(reference, owners)| ExternalRefReport {
            reference,
            generation: reference.generation,
            extent_len: external_lengths.get(&reference).copied().unwrap_or(0),
            complete: true,
            referenced_by: owners.into_iter().collect(),
        })
        .collect();
    external_refs.sort_by_key(|r| (r.reference.offset, r.reference.generation));

    Ok(BatchStage {
        fingerprint: fingerprint(request),
        sequences,
        roots: root_outs,
        unreachable_sequences,
        external_refs,
        new_objects,
    })
}

/// Build the durable ledger record for a staged batch.
pub(crate) fn build_record(
    request: &BatchRequest,
    stage: &BatchStage,
    epoch: u64,
    lines: u64,
) -> CommittedBatch {
    CommittedBatch {
        batch_id: request.batch_id.clone(),
        epoch,
        persisted_object_lines: lines,
        fingerprint: stage.fingerprint,
        entries: stage
            .sequences
            .iter()
            .map(|(seq, reference)| BatchEntryRecord {
                seq: *seq,
                reference: *reference,
            })
            .collect(),
        roots: stage
            .roots
            .iter()
            .map(|root| BatchRootRecord {
                name: root.name.clone(),
                seq: root.seq,
                reference: root.reference,
            })
            .collect(),
        unreachable_seqs: stage.unreachable_sequences.clone(),
        external: stage
            .external_refs
            .iter()
            .map(|report| ExternalBatchRecord {
                reference: report.reference,
                extent_len: report.extent_len,
                referenced_by: report.referenced_by.clone(),
            })
            .collect(),
    }
}

/// Build the public report for a freshly committed batch.
pub(crate) fn report_from_stage(
    request: &BatchRequest,
    stage: &BatchStage,
    epoch: u64,
    checkpoint_slot: u64,
    persisted_object_lines: u64,
    replayed: bool,
) -> BatchImportReport {
    let unreachable_references = stage
        .unreachable_sequences
        .iter()
        .filter_map(|seq| stage.sequences.get(seq).copied())
        .collect();
    BatchImportReport {
        batch_id: request.batch_id.clone(),
        replayed,
        epoch,
        checkpoint_slot,
        persisted_object_lines,
        entry_count: request.entries.len(),
        sequences: stage.sequences.clone(),
        roots: stage.root_entries(),
        unreachable_sequences: stage.unreachable_sequences.clone(),
        unreachable: stage.unreachable_sequences.clone(),
        unreachable_references,
        external_refs: stage.external_refs.clone(),
        external_references: stage.external_refs.iter().map(|r| r.reference).collect(),
    }
}

/// Build the public report from a durable ledger record (retry path).
pub(crate) fn report_from_record(
    record: &CommittedBatch,
    checkpoint_slot: u64,
) -> BatchImportReport {
    let sequences: BTreeMap<u64, ObjectRef> = record
        .entries
        .iter()
        .map(|e| (e.seq, e.reference))
        .collect();
    let roots = record
        .roots
        .iter()
        .map(|r| RootEntry {
            name: r.name.clone(),
            reference: r.reference,
        })
        .collect();
    let unreachable_references = record
        .unreachable_seqs
        .iter()
        .filter_map(|seq| sequences.get(seq).copied())
        .collect();
    let external_refs = record
        .external
        .iter()
        .map(|e| ExternalRefReport {
            reference: e.reference,
            generation: e.reference.generation,
            extent_len: e.extent_len,
            complete: true,
            referenced_by: e.referenced_by.clone(),
        })
        .collect();
    BatchImportReport {
        batch_id: record.batch_id.clone(),
        replayed: true,
        epoch: record.epoch,
        checkpoint_slot,
        persisted_object_lines: record.persisted_object_lines,
        entry_count: record.entries.len(),
        sequences,
        roots,
        unreachable_sequences: record.unreachable_seqs.clone(),
        unreachable: record.unreachable_seqs.clone(),
        unreachable_references,
        external_refs,
        external_references: record.external.iter().map(|e| e.reference).collect(),
    }
}

/// A parallel, vocabulary-variant request shape (`items`/`id`/`refs`).
///
/// This exists so callers and tests using the "import item" naming can express
/// the same operation; [`ImportRequest::into_batch`] converts it to the
/// canonical [`BatchRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportItem {
    pub id: u64,
    pub payload: Vec<u8>,
    pub refs: Vec<ImportRef>,
    pub root: Option<String>,
}

impl ImportItem {
    pub fn new(id: u64, payload: &[u8], refs: Vec<ImportRef>) -> Self {
        Self {
            id,
            payload: payload.to_vec(),
            refs,
            root: None,
        }
    }
}

/// Edge notation for [`ImportItem`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ImportRef {
    /// Local edge to item `id`.
    Local(u64),
    /// External old reference.
    Existing(ObjectRef),
}

impl ImportRef {
    pub fn local(id: u64) -> Self {
        Self::Local(id)
    }
    pub fn existing(reference: ObjectRef) -> Self {
        Self::Existing(reference)
    }
}

impl From<u64> for ImportRef {
    fn from(id: u64) -> Self {
        Self::Local(id)
    }
}

impl From<ObjectRef> for ImportRef {
    fn from(reference: ObjectRef) -> Self {
        Self::Existing(reference)
    }
}

/// Vocabulary-variant batch request with a name -> item-id root map.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportRequest {
    pub batch_id: String,
    pub items: Vec<ImportItem>,
    pub roots: BTreeMap<String, u64>,
}

impl ImportRequest {
    pub fn new(batch_id: impl Into<String>) -> Self {
        Self {
            batch_id: batch_id.into(),
            items: Vec::new(),
            roots: BTreeMap::new(),
        }
    }

    pub fn with_item(mut self, item: ImportItem) -> Self {
        self.items.push(item);
        self
    }

    pub fn with_root(mut self, name: impl Into<String>, item_id: u64) -> Self {
        self.roots.insert(name.into(), item_id);
        self
    }

    /// Convert to the canonical batch request.
    pub fn into_batch(self) -> BatchRequest {
        let entries = self
            .items
            .into_iter()
            .map(|item| BatchEntry {
                seq: item.id,
                payload: item.payload,
                children: item
                    .refs
                    .into_iter()
                    .map(|r| match r {
                        ImportRef::Local(id) => BatchRef::Seq(id),
                        ImportRef::Existing(reference) => BatchRef::External(reference),
                    })
                    .collect(),
                root_name: item.root,
            })
            .collect();
        let roots = self
            .roots
            .into_iter()
            .map(|(name, seq)| BatchRoot { name, seq })
            .collect();
        BatchRequest {
            batch_id: self.batch_id,
            entries,
            roots,
        }
    }
}

/// Alias vocabulary for the canonical types.
pub type ImportEdge = ImportRef;
pub type BatchEdge = BatchRef;
pub type BatchChild = BatchRef;
pub type BatchReport = BatchImportReport;
pub type ImportReport = BatchImportReport;
pub type BatchImportRequest = BatchRequest;
pub type BatchImport = BatchRequest;
pub type Batch = BatchRequest;
pub type BatchObject = BatchEntry;
pub type BatchItem = BatchEntry;
pub type BatchNode = BatchEntry;

/// Parse the small line-oriented batch text format used by the CLI and tests.
///
/// Lines (UTF-8), blank lines and `#` comments are ignored:
///
/// ```text
/// id <batch-id>
/// entry <seq> [hex-payload]
/// local <owner-seq> <target-seq>
/// external <owner-seq> <offset> <generation>
/// root <seq> <root-name>   (or: root <root-name> <seq>)
/// ```
///
/// Payloads are lowercase/uppercase hex; omitting the hex token means empty
/// payload. Root names are the remainder of the line after the sequence number
/// and may contain spaces.
pub fn parse_text_request(text: &str) -> Result<BatchRequest> {
    let mut request = BatchRequest::new("");
    let mut have_id = false;
    let mut entries: BTreeMap<u64, BatchEntry> = BTreeMap::new();

    for (line_no, raw_line) in text.lines().enumerate() {
        let line = raw_line.trim_end();
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (keyword, rest) = trimmed.split_once(' ').unwrap_or((trimmed, ""));
        let rest = rest.trim_start();
        let fail =
            |msg: &str| Error::InvalidFormat(format!("batch text line {}: {msg}", line_no + 1));
        match keyword {
            "id" => {
                let id = rest.trim();
                if id.is_empty() {
                    return Err(fail("missing batch id"));
                }
                request.batch_id = id.to_owned();
                have_id = true;
            }
            "entry" => {
                let mut parts = rest.splitn(2, ' ');
                let seq: u64 = parts
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid entry seq"))?;
                let hex = parts.next().unwrap_or("").trim();
                let payload = if hex.is_empty() {
                    Vec::new()
                } else {
                    decode_hex(hex).map_err(|e| fail(&format!("invalid hex payload: {e}")))?
                };
                if entries.contains_key(&seq) {
                    return Err(Error::BatchDuplicateSeq { seq });
                }
                entries.insert(seq, BatchEntry::new(seq, &payload, Vec::new()));
            }
            "local" => {
                let mut it = rest.split_whitespace();
                let owner: u64 = it
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid owner seq"))?;
                let target: u64 = it
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid target seq"))?;
                let entry = entries
                    .get_mut(&owner)
                    .ok_or_else(|| fail("edge references unknown owner entry"))?;
                entry.children.push(BatchRef::Seq(target));
            }
            "external" => {
                let mut it = rest.split_whitespace();
                let owner: u64 = it
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid owner seq"))?;
                let offset: u64 = it
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid offset"))?;
                let generation: u64 = it
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| fail("invalid generation"))?;
                let reference =
                    ObjectRef::new(offset, generation).map_err(|e| fail(&e.to_string()))?;
                let entry = entries
                    .get_mut(&owner)
                    .ok_or_else(|| fail("edge references unknown owner entry"))?;
                entry.children.push(BatchRef::External(reference));
            }
            "root" => {
                // Accept both `root <seq> <name...>` (preferred) and
                // `root <name...> <seq>` for human-written batch files.
                let tokens: Vec<&str> = rest.split_whitespace().collect();
                if tokens.len() < 2 {
                    return Err(fail("root directive needs a sequence number and a name"));
                }
                if let Ok(seq) = tokens[0].parse::<u64>() {
                    let name = rest[tokens[0].len()..].trim();
                    if name.is_empty() {
                        return Err(fail("missing root name"));
                    }
                    request.roots.push(BatchRoot::new(name.to_owned(), seq));
                } else {
                    let seq = tokens[tokens.len() - 1]
                        .parse::<u64>()
                        .map_err(|_| fail("invalid root seq"))?;
                    let last = tokens[tokens.len() - 1];
                    let pos = rest.rfind(last).ok_or_else(|| fail("invalid root directive"))?;
                    let name = rest[..pos].trim();
                    if name.is_empty() {
                        return Err(fail("missing root name"));
                    }
                    request.roots.push(BatchRoot::new(name.to_owned(), seq));
                }
            }
            other => return Err(fail(&format!("unknown directive {other:?}"))),
        }
    }

    if !have_id {
        return Err(Error::InvalidFormat(
            "batch text is missing an `id` directive".into(),
        ));
    }
    request.entries = entries.into_values().collect();
    // Keep submission/parse order deterministic: BTreeMap yields seq order;
    // the canonical API allows arbitrary list order, and seq resolution is
    // order-independent.
    request.entries.sort_by_key(|e| e.seq);
    Ok(request)
}

fn decode_hex(hex: &str) -> std::result::Result<Vec<u8>, String> {
    if hex.len() % 2 != 0 {
        return Err("odd hex length".into());
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let high = hex_digit(pair[0])?;
        let low = hex_digit(pair[1])?;
        out.push((high << 4) | low);
    }
    Ok(out)
}

fn hex_digit(b: u8) -> std::result::Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("non-hex digit {}", b as char)),
    }
}
