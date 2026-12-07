//! Double-buffered checkpoint journal.

use crate::allocator::{AllocationTable, Extent, ExtentState};
use crate::codec::{checksum, Decoder, Encoder};
use crate::mapping::Mapping;
use crate::object::ObjectRef;
use crate::{Error, Result, CHECKPOINT_A, CHECKPOINT_B, CHECKPOINT_SIZE};
use std::collections::{BTreeMap, BTreeSet};

pub const CHECKPOINT_MAGIC_V2: &[u8; 8] = b"WFTCP2\0\0";
pub const CHECKPOINT_MAGIC_V1: &[u8; 8] = b"WFTCP1\0\0";
/// Trailing v2 extension carrying committed import-batch ledger records.
pub const BATCH_EXT_MAGIC: &[u8; 8] = b"WFTBATH1";
pub const MAX_ROOTS: usize = 128;
pub const MAX_PINS: usize = 512;
pub const MAX_EXTENTS: usize = 768;
pub const MAX_ROOT_NAME: usize = 128;
pub const MAX_BATCH_ID_LEN: usize = 128;
pub const MAX_BATCHES: usize = 256;
pub const MAX_BATCH_ENTRIES: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootEntry {
    pub name: String,
    pub reference: ObjectRef,
}

/// One `(sequence number, resolved reference)` pair inside a committed batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchEntryRecord {
    pub seq: u64,
    pub reference: ObjectRef,
}

/// A root declaration carried by a committed batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRootRecord {
    pub name: String,
    pub seq: u64,
    pub reference: ObjectRef,
}

/// An external (pre-existing) old reference wired into a committed batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalBatchRecord {
    pub reference: ObjectRef,
    pub extent_len: u64,
    /// Batch sequence numbers whose edges pointed at this old reference.
    pub referenced_by: Vec<u64>,
}

/// Durable exactly-once record for one imported batch.
///
/// The ledger lives inside the checkpoint, so a batch is recorded atomically
/// with the new roots that publish it. Replaying the same batch id returns this
/// record instead of allocating or publishing anything again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedBatch {
    pub batch_id: String,
    pub epoch: u64,
    pub persisted_object_lines: u64,
    /// Deterministic CRC of the request content (excluding the batch id key).
    pub fingerprint: u32,
    pub entries: Vec<BatchEntryRecord>,
    pub roots: Vec<BatchRootRecord>,
    /// Sequence numbers of entries not reachable from the batch's own roots.
    pub unreachable_seqs: Vec<u64>,
    pub external: Vec<ExternalBatchRecord>,
}

#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub format_version: u16,
    pub epoch: u64,
    pub allocations: AllocationTable,
    pub roots: BTreeMap<String, ObjectRef>,
    pub pins: BTreeSet<ObjectRef>,
    /// Committed import batches keyed by client-supplied batch id.
    pub batches: BTreeMap<String, CommittedBatch>,
}

impl Checkpoint {
    pub fn empty(arena_len: u64) -> Result<Self> {
        Ok(Self {
            format_version: 2,
            epoch: 0,
            allocations: AllocationTable::empty(arena_len)?,
            roots: BTreeMap::new(),
            pins: BTreeSet::new(),
            batches: BTreeMap::new(),
        })
    }

    pub fn root(&self, name: &str) -> Option<ObjectRef> { self.roots.get(name).copied() }
    pub fn roots(&self) -> impl Iterator<Item = RootEntry> + '_ {
        self.roots.iter().map(|(name, reference)| RootEntry { name: name.clone(), reference: *reference })
    }

    pub fn validate(&self) -> Result<()> {
        self.allocations.validate()?;
        if self.roots.len() > MAX_ROOTS { return Err(Error::LimitExceeded("checkpoint roots")); }
        if self.pins.len() > MAX_PINS { return Err(Error::LimitExceeded("checkpoint pins")); }
        if self.allocations.extents().len() > MAX_EXTENTS { return Err(Error::LimitExceeded("checkpoint extents")); }
        if self.batches.len() > MAX_BATCHES { return Err(Error::LimitExceeded("checkpoint batches")); }
        for (name, r) in &self.roots {
            validate_root_name(name)?;
            self.allocations.find(*r)?;
        }
        for r in &self.pins { self.allocations.find(*r)?; }
        for batch in self.batches.values() {
            validate_label(&batch.batch_id, MAX_BATCH_ID_LEN)?;
            if batch.entries.len() > MAX_BATCH_ENTRIES {
                return Err(Error::LimitExceeded("batch entries"));
            }
            if batch.roots.len() > MAX_ROOTS {
                return Err(Error::LimitExceeded("batch roots"));
            }
            for root in &batch.roots { validate_root_name(&root.name)?; }
        }
        Ok(())
    }

    pub(crate) fn encode_v2(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let batch_ext = encode_batch_extension(&self.batches)?;
        let mut e = Encoder::new();
        e.put_bytes(CHECKPOINT_MAGIC_V2);
        e.put_u16(2);
        e.put_u16(0);
        e.put_u32(CHECKPOINT_SIZE as u32);
        e.put_u64(self.epoch);
        e.put_u64(self.allocations.next_generation());
        e.put_u64(self.allocations.append_end());
        e.put_u32(self.allocations.extents().len() as u32);
        e.put_u32(self.roots.len() as u32);
        e.put_u32(self.pins.len() as u32);
        // Reserved header word now frames the trailing batch-extension length.
        e.put_u32(batch_ext.len() as u32);
        for extent in self.allocations.extents() {
            e.put_u64(extent.offset);
            e.put_u64(extent.len);
            e.put_u64(extent.generation);
            e.put_u8(extent.state as u8);
            e.put_bytes(&[0u8; 7]);
        }
        for (name, reference) in &self.roots {
            validate_root_name(name)?;
            e.put_u16(name.len() as u16);
            e.put_bytes(name.as_bytes());
            e.put_u64(reference.offset);
            e.put_u64(reference.generation);
        }
        for reference in &self.pins {
            e.put_u64(reference.offset);
            e.put_u64(reference.generation);
        }
        e.put_bytes(&batch_ext);
        let used = e.len();
        if used + 4 > CHECKPOINT_SIZE as usize { return Err(Error::LimitExceeded("checkpoint slot bytes")); }
        let mut slot = vec![0u8; CHECKPOINT_SIZE as usize];
        slot[..used].copy_from_slice(&e.into_vec());
        let crc = checksum(&slot[..slot.len() - 4]);
        let end = slot.len();
        slot[end - 4..].copy_from_slice(&crc.to_le_bytes());
        Ok(slot)
    }
}

pub(crate) fn validate_label(name: &str, max_len: usize) -> Result<()> {
    if name.is_empty() || name.len() > max_len || name.as_bytes().iter().any(|b| *b == 0 || b.is_ascii_control()) {
        return Err(Error::InvalidFormat(format!("invalid label {name:?}")));
    }
    Ok(())
}

pub(crate) fn validate_root_name(name: &str) -> Result<()> {
    validate_label(name, MAX_ROOT_NAME)
}

pub(crate) fn encode_batch_extension(batches: &BTreeMap<String, CommittedBatch>) -> Result<Vec<u8>> {
    if batches.len() > MAX_BATCHES { return Err(Error::LimitExceeded("checkpoint batches")); }
    let mut e = Encoder::new();
    e.put_bytes(BATCH_EXT_MAGIC);
    e.put_u32(batches.len() as u32);
    for (batch_id, batch) in batches {
        validate_label(batch_id, MAX_BATCH_ID_LEN)?;
        if batch.entries.len() > MAX_BATCH_ENTRIES { return Err(Error::LimitExceeded("batch entries")); }
        if batch.roots.len() > MAX_ROOTS { return Err(Error::LimitExceeded("batch roots")); }
        e.put_u16(batch_id.len() as u16);
        e.put_bytes(batch_id.as_bytes());
        e.put_u64(batch.epoch);
        e.put_u64(batch.persisted_object_lines);
        e.put_u32(batch.fingerprint);
        e.put_u32(batch.entries.len() as u32);
        for entry in &batch.entries {
            e.put_u64(entry.seq);
            e.put_u64(entry.reference.offset);
            e.put_u64(entry.reference.generation);
        }
        e.put_u32(batch.roots.len() as u32);
        for root in &batch.roots {
            validate_root_name(&root.name)?;
            e.put_u16(root.name.len() as u16);
            e.put_bytes(root.name.as_bytes());
            e.put_u64(root.seq);
            e.put_u64(root.reference.offset);
            e.put_u64(root.reference.generation);
        }
        e.put_u32(batch.unreachable_seqs.len() as u32);
        for seq in &batch.unreachable_seqs { e.put_u64(*seq); }
        e.put_u32(batch.external.len() as u32);
        for external in &batch.external {
            e.put_u64(external.reference.offset);
            e.put_u64(external.reference.generation);
            e.put_u64(external.extent_len);
            e.put_u32(external.referenced_by.len() as u32);
            for seq in &external.referenced_by { e.put_u64(*seq); }
        }
    }
    Ok(e.into_vec())
}

pub(crate) fn decode_batch_extension(bytes: &[u8]) -> Result<BTreeMap<String, CommittedBatch>> {
    if bytes.is_empty() { return Ok(BTreeMap::new()); }
    let mut d = Decoder::new(bytes);
    if d.take(8)? != BATCH_EXT_MAGIC {
        return Err(Error::Corruption("checkpoint batch extension magic is not recognized".into()));
    }
    let count = d.u32()? as usize;
    if count > MAX_BATCHES { return Err(Error::Corruption("checkpoint batch count exceeds limit".into())); }
    let mut batches = BTreeMap::new();
    for _ in 0..count {
        let id_len = d.u16()? as usize;
        if id_len == 0 || id_len > MAX_BATCH_ID_LEN {
            return Err(Error::Corruption("invalid batch id length".into()));
        }
        let batch_id = std::str::from_utf8(d.take(id_len)?)
            .map_err(|_| Error::Corruption("batch id is not UTF-8".into()))?
            .to_owned();
        validate_label(&batch_id, MAX_BATCH_ID_LEN)?;
        let epoch = d.u64()?;
        let persisted_object_lines = d.u64()?;
        let fingerprint = d.u32()?;

        let entry_count = d.u32()? as usize;
        if entry_count > MAX_BATCH_ENTRIES { return Err(Error::Corruption("batch entry count exceeds limit".into())); }
        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            let seq = d.u64()?;
            let reference = ObjectRef::new(d.u64()?, d.u64()?)?;
            entries.push(BatchEntryRecord { seq, reference });
        }

        let root_count = d.u32()? as usize;
        if root_count > MAX_ROOTS { return Err(Error::Corruption("batch root count exceeds limit".into())); }
        let mut roots = Vec::with_capacity(root_count);
        for _ in 0..root_count {
            let name_len = d.u16()? as usize;
            if name_len == 0 || name_len > MAX_ROOT_NAME { return Err(Error::Corruption("invalid batch root name length".into())); }
            let name = std::str::from_utf8(d.take(name_len)?)
                .map_err(|_| Error::Corruption("batch root name is not UTF-8".into()))?
                .to_owned();
            validate_root_name(&name)?;
            let seq = d.u64()?;
            let reference = ObjectRef::new(d.u64()?, d.u64()?)?;
            roots.push(BatchRootRecord { name, seq, reference });
        }

        let unreachable_count = d.u32()? as usize;
        let mut unreachable_seqs = Vec::with_capacity(unreachable_count);
        for _ in 0..unreachable_count { unreachable_seqs.push(d.u64()?); }

        let external_count = d.u32()? as usize;
        if external_count > MAX_EXTENTS { return Err(Error::Corruption("batch external reference count exceeds limit".into())); }
        let mut external = Vec::with_capacity(external_count);
        for _ in 0..external_count {
            let reference = ObjectRef::new(d.u64()?, d.u64()?)?;
            let extent_len = d.u64()?;
            let by_count = d.u32()? as usize;
            if by_count > MAX_BATCH_ENTRIES { return Err(Error::Corruption("external reference owner count exceeds limit".into())); }
            let mut referenced_by = Vec::with_capacity(by_count);
            for _ in 0..by_count { referenced_by.push(d.u64()?); }
            external.push(ExternalBatchRecord { reference, extent_len, referenced_by });
        }

        if batches.insert(batch_id.clone(), CommittedBatch {
            batch_id: batch_id.clone(),
            epoch,
            persisted_object_lines,
            fingerprint,
            entries,
            roots,
            unreachable_seqs,
            external,
        }).is_some() {
            return Err(Error::Corruption(format!("duplicate committed batch id {batch_id:?}")));
        }
    }
    if d.remaining() != 0 {
        return Err(Error::Corruption("batch extension has trailing bytes".into()));
    }
    Ok(batches)
}

#[derive(Clone, Debug)]
pub(crate) struct SelectedCheckpoint {
    pub checkpoint: Checkpoint,
    pub slot_offset: u64,
}

pub(crate) fn read_selected(mapping: &Mapping) -> Result<SelectedCheckpoint> {
    let a = decode_slot(mapping.read_persisted(CHECKPOINT_A, CHECKPOINT_SIZE)?, mapping.len());
    let b = decode_slot(mapping.read_persisted(CHECKPOINT_B, CHECKPOINT_SIZE)?, mapping.len());
    match (a, b) {
        (Ok(a), Ok(b)) => {
            if b.epoch > a.epoch { Ok(SelectedCheckpoint { checkpoint: b, slot_offset: CHECKPOINT_B }) }
            else { Ok(SelectedCheckpoint { checkpoint: a, slot_offset: CHECKPOINT_A }) }
        }
        (Ok(a), Err(_)) => Ok(SelectedCheckpoint { checkpoint: a, slot_offset: CHECKPOINT_A }),
        (Err(_), Ok(b)) => Ok(SelectedCheckpoint { checkpoint: b, slot_offset: CHECKPOINT_B }),
        (Err(ae), Err(be)) => Err(Error::Corruption(format!("neither checkpoint is valid: slot A: {ae}; slot B: {be}"))),
    }
}

pub(crate) fn decode_slot(slot: &[u8], arena_len: u64) -> Result<Checkpoint> {
    if slot.len() != CHECKPOINT_SIZE as usize { return Err(Error::Corruption("checkpoint slot has wrong length".into())); }
    let expected = u32::from_le_bytes(slot[slot.len() - 4..].try_into().unwrap());
    let actual = checksum(&slot[..slot.len() - 4]);
    if expected != actual { return Err(Error::Corruption(format!("checkpoint checksum mismatch ({expected:#x} != {actual:#x})"))); }
    let magic = &slot[..8];
    if magic == CHECKPOINT_MAGIC_V2 { decode_v2(slot, arena_len) }
    else if magic == CHECKPOINT_MAGIC_V1 { decode_v1(slot, arena_len) }
    else { Err(Error::Corruption("checkpoint magic is not recognized".into())) }
}

fn decode_v2(slot: &[u8], arena_len: u64) -> Result<Checkpoint> {
    let mut d = Decoder::new(slot);
    d.take(8)?;
    let version = d.u16()?;
    d.u16()?;
    let slot_len = d.u32()? as u64;
    if version != 2 || slot_len != CHECKPOINT_SIZE { return Err(Error::Corruption("invalid v2 checkpoint header".into())); }
    let epoch = d.u64()?;
    let next_generation = d.u64()?;
    let append_end = d.u64()?;
    let extent_count = d.u32()? as usize;
    let root_count = d.u32()? as usize;
    let pin_count = d.u32()? as usize;
    let batch_ext_len = d.u32()? as usize;
    if extent_count > MAX_EXTENTS || root_count > MAX_ROOTS || pin_count > MAX_PINS {
        return Err(Error::Corruption("checkpoint count exceeds format limit".into()));
    }
    let extents = decode_extents(&mut d, extent_count)?;
    let mut roots = BTreeMap::new();
    for _ in 0..root_count {
        let name_len = d.u16()? as usize;
        if name_len == 0 || name_len > MAX_ROOT_NAME { return Err(Error::Corruption("invalid root name length".into())); }
        let name = std::str::from_utf8(d.take(name_len)?).map_err(|_| Error::Corruption("root name is not UTF-8".into()))?.to_owned();
        validate_root_name(&name)?;
        let r = ObjectRef::new(d.u64()?, d.u64()?)?;
        if roots.insert(name.clone(), r).is_some() { return Err(Error::Corruption(format!("duplicate root name {name:?}"))); }
    }
    let mut pins = BTreeSet::new();
    for _ in 0..pin_count { pins.insert(ObjectRef::new(d.u64()?, d.u64()?)?); }
    let batch_ext = d.take(batch_ext_len)?;
    let batches = decode_batch_extension(batch_ext)?;
    let allocations = AllocationTable::from_parts(arena_len, append_end, next_generation, extents)?;
    let checkpoint = Checkpoint { format_version: 2, epoch, allocations, roots, pins, batches };
    checkpoint.validate()?;
    Ok(checkpoint)
}

fn decode_v1(slot: &[u8], arena_len: u64) -> Result<Checkpoint> {
    let mut d = Decoder::new(slot);
    d.take(8)?;
    let version = d.u16()?;
    d.u16()?;
    let epoch = d.u64()?;
    let next_generation = d.u64()?;
    let append_end = d.u64()?;
    let extent_count = d.u32()? as usize;
    if version != 1 || extent_count > MAX_EXTENTS { return Err(Error::Corruption("invalid v1 checkpoint header".into())); }
    let root_offset = d.u64()?;
    let root_generation = d.u64()?;
    let extents = decode_extents(&mut d, extent_count)?;
    let allocations = AllocationTable::from_parts(arena_len, append_end, next_generation, extents)?;
    let mut roots = BTreeMap::new();
    if root_offset != 0 || root_generation != 0 {
        let root = ObjectRef::new(root_offset, root_generation)?;
        allocations.find(root)?;
        roots.insert("legacy".to_string(), root);
    }
    let checkpoint = Checkpoint { format_version: 1, epoch, allocations, roots, pins: BTreeSet::new(), batches: BTreeMap::new() };
    checkpoint.validate()?;
    Ok(checkpoint)
}

fn decode_extents(d: &mut Decoder<'_>, count: usize) -> Result<Vec<Extent>> {
    let mut extents = Vec::with_capacity(count);
    for _ in 0..count {
        let offset = d.u64()?;
        let len = d.u64()?;
        let generation = d.u64()?;
        let state = ExtentState::decode(d.u8()?)?;
        d.take(7)?;
        extents.push(Extent { offset, len, generation, state });
    }
    Ok(extents)
}

pub(crate) fn inactive_slot(active: u64) -> u64 {
    if active == CHECKPOINT_A { CHECKPOINT_B } else { CHECKPOINT_A }
}

