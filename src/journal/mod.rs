//! Double-buffered checkpoint journal.

use crate::allocator::{AllocationTable, Extent, ExtentState};
use crate::codec::{checksum, Decoder, Encoder};
use crate::mapping::Mapping;
use crate::object::ObjectRef;
use crate::{Error, Result, CHECKPOINT_A, CHECKPOINT_B, CHECKPOINT_SIZE, DATA_START};
use std::collections::{BTreeMap, BTreeSet};

pub const CHECKPOINT_MAGIC_V2: &[u8; 8] = b"WFTCP2\0\0";
pub const CHECKPOINT_MAGIC_V1: &[u8; 8] = b"WFTCP1\0\0";
pub const MAX_ROOTS: usize = 128;
pub const MAX_PINS: usize = 512;
pub const MAX_EXTENTS: usize = 768;
pub const MAX_ROOT_NAME: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootEntry {
    pub name: String,
    pub reference: ObjectRef,
}

#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub format_version: u16,
    pub epoch: u64,
    pub allocations: AllocationTable,
    pub roots: BTreeMap<String, ObjectRef>,
    pub pins: BTreeSet<ObjectRef>,
}

impl Checkpoint {
    pub fn empty(arena_len: u64) -> Result<Self> {
        Ok(Self {
            format_version: 2,
            epoch: 0,
            allocations: AllocationTable::empty(arena_len)?,
            roots: BTreeMap::new(),
            pins: BTreeSet::new(),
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
        for (name, r) in &self.roots {
            validate_root_name(name)?;
            self.allocations.find(*r)?;
        }
        for r in &self.pins { self.allocations.find(*r)?; }
        Ok(())
    }

    pub(crate) fn encode_v2(&self) -> Result<Vec<u8>> {
        self.validate()?;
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
        e.put_u32(0);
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

fn validate_root_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_ROOT_NAME || name.as_bytes().iter().any(|b| *b == 0 || b.is_ascii_control()) {
        return Err(Error::InvalidFormat(format!("invalid root name {name:?}")));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub(crate) struct SelectedCheckpoint {
    pub checkpoint: Checkpoint,
    pub slot_offset: u64,
}

/// One extent record copied out of a slot with no per-record allocation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ScannedExtent {
    pub offset: u64,
    pub len: u64,
    pub generation: u64,
    pub state: ExtentState,
}

/// One root record in the order it is stored on disk.
#[derive(Clone, Debug)]
pub(crate) struct ScannedRoot {
    pub name: String,
    pub reference: ObjectRef,
}

/// Compact, streaming view of one checkpoint slot.
///
/// Every collection is pre-sized to the format cap and stores flat records, so
/// peak retained memory is bounded by the fixed format limits rather than by
/// two fully materialized [`Checkpoint`] trees (which allocate a
/// `BTreeMap`/`BTreeSet` node per entry).
#[derive(Clone, Debug)]
pub(crate) struct ScannedSlot {
    pub format_version: u16,
    pub epoch: u64,
    pub append_end: u64,
    pub next_generation: u64,
    pub extents: Vec<ScannedExtent>,
    pub roots: Vec<ScannedRoot>,
    pub pins: Vec<ObjectRef>,
}

impl ScannedSlot {
    /// Rebuild the rich [`Checkpoint`] for the single winning slot.  Only one
    /// of these exists at a time, and it re-runs the full structural contract.
    pub(crate) fn into_checkpoint(self, arena_len: u64) -> Result<Checkpoint> {
        let extents = self.extents.iter()
            .map(|e| Extent { offset: e.offset, len: e.len, generation: e.generation, state: e.state })
            .collect();
        let allocations = AllocationTable::from_parts(arena_len, self.append_end, self.next_generation, extents)?;
        let mut roots = BTreeMap::new();
        for root in self.roots {
            if roots.insert(root.name.clone(), root.reference).is_some() {
                return Err(Error::Corruption(format!("duplicate root name {:?}", root.name)));
            }
        }
        let pins: BTreeSet<ObjectRef> = self.pins.into_iter().collect();
        let checkpoint = Checkpoint { format_version: self.format_version, epoch: self.epoch, allocations, roots, pins };
        checkpoint.validate()?;
        Ok(checkpoint)
    }
}

/// Stream a single slot: full-slot CRC first, then each record is pulled from
/// the [`Decoder`] and checked as it arrives without building an object tree.
pub(crate) fn scan_slot(slot: &[u8], arena_len: u64) -> Result<ScannedSlot> {
    if slot.len() != CHECKPOINT_SIZE as usize {
        return Err(Error::Corruption("checkpoint slot has wrong length".into()));
    }
    let expected = u32::from_le_bytes(slot[slot.len() - 4..].try_into().unwrap());
    let actual = checksum(&slot[..slot.len() - 4]);
    if expected != actual {
        return Err(Error::Corruption(format!("checkpoint checksum mismatch ({expected:#x} != {actual:#x})")));
    }
    let magic = &slot[..8];
    if magic == CHECKPOINT_MAGIC_V2 { scan_v2(slot, arena_len) }
    else if magic == CHECKPOINT_MAGIC_V1 { scan_v1(slot, arena_len) }
    else { Err(Error::Corruption("checkpoint magic is not recognized".into())) }
}

/// Select the newest durable checkpoint by streaming both slots.
///
/// Each slot is reduced to a compact [`ScannedSlot`]; the losing slot is
/// dropped before the winner is expanded into a [`Checkpoint`], so two full
/// checkpoint trees are never resident at once.
pub(crate) fn read_selected(mapping: &Mapping) -> Result<SelectedCheckpoint> {
    let a = scan_slot(mapping.read_persisted(CHECKPOINT_A, CHECKPOINT_SIZE)?, mapping.len());
    let b = scan_slot(mapping.read_persisted(CHECKPOINT_B, CHECKPOINT_SIZE)?, mapping.len());
    match (a, b) {
        (Ok(a), Ok(b)) => {
            if b.epoch > a.epoch {
                let slot_offset = CHECKPOINT_B;
                Ok(SelectedCheckpoint { checkpoint: b.into_checkpoint(mapping.len())?, slot_offset })
            } else {
                let slot_offset = CHECKPOINT_A;
                Ok(SelectedCheckpoint { checkpoint: a.into_checkpoint(mapping.len())?, slot_offset })
            }
        }
        (Ok(a), Err(_)) => {
            let slot_offset = CHECKPOINT_A;
            Ok(SelectedCheckpoint { checkpoint: a.into_checkpoint(mapping.len())?, slot_offset })
        }
        (Err(_), Ok(b)) => {
            let slot_offset = CHECKPOINT_B;
            Ok(SelectedCheckpoint { checkpoint: b.into_checkpoint(mapping.len())?, slot_offset })
        }
        (Err(ae), Err(be)) => {
            Err(Error::Corruption(format!("neither checkpoint is valid: slot A: {ae}; slot B: {be}")))
        }
    }
}

fn scan_extents(d: &mut Decoder<'_>, count: usize) -> Result<Vec<ScannedExtent>> {
    let mut extents = Vec::with_capacity(count);
    for _ in 0..count {
        let offset = d.u64()?;
        let len = d.u64()?;
        let generation = d.u64()?;
        let state = ExtentState::decode(d.u8()?)?;
        d.take(7)?;
        extents.push(ScannedExtent { offset, len, generation, state });
    }
    Ok(extents)
}

/// Validate extents against the data region in on-disk order, so a gap or
/// overlap is reported while streaming rather than after a full sort/tree
/// build.  Mirrors the contract enforced by [`AllocationTable::validate`].
fn validate_extent_coverage(extents: &[ScannedExtent], append_end: u64, arena_len: u64) -> Result<()> {
    if append_end < DATA_START || append_end > arena_len || append_end % crate::CACHE_LINE != 0 {
        return Err(Error::Corruption("invalid allocation append boundary".into()));
    }
    let mut cursor = DATA_START;
    for extent in extents {
        if extent.offset % crate::CACHE_LINE != 0 || extent.len == 0 || extent.len % crate::CACHE_LINE != 0 {
            return Err(Error::Corruption(format!(
                "unaligned extent at {} length {}", extent.offset, extent.len
            )));
        }
        if extent.offset != cursor {
            return Err(Error::Corruption(format!("extent map has a gap or overlap at {cursor}")));
        }
        if extent.state == ExtentState::Allocated && extent.generation == 0 {
            return Err(Error::Corruption(format!(
                "allocated extent at {} has generation zero", extent.offset
            )));
        }
        if extent.state == ExtentState::Free && extent.generation != 0 {
            return Err(Error::Corruption(format!("free extent at {} retains a generation", extent.offset)));
        }
        cursor = cursor.checked_add(extent.len).ok_or_else(|| Error::Corruption("extent end overflow".into()))?;
    }
    if cursor != append_end {
        return Err(Error::Corruption(format!(
            "extent map ends at {cursor}, append boundary is {append_end}"
        )));
    }
    Ok(())
}

/// Look up an extent purely from the flat, sorted scan vector and verify both
/// allocation state and the reference generation (no tree, no hashing).
fn find_scanned_extent<'a>(extents: &'a [ScannedExtent], r: ObjectRef) -> Result<&'a ScannedExtent> {
    match extents.binary_search_by_key(&r.offset, |e| e.offset) {
        Ok(index) => {
            let extent = &extents[index];
            if extent.state != ExtentState::Allocated {
                return Err(Error::InvalidReference { offset: r.offset, generation: r.generation });
            }
            if extent.generation != r.generation {
                return Err(Error::StaleReference {
                    offset: r.offset,
                    expected: r.generation,
                    actual: extent.generation,
                });
            }
            Ok(extent)
        }
        Err(_) => Err(Error::InvalidReference { offset: r.offset, generation: r.generation }),
    }
}

fn scan_v2(slot: &[u8], arena_len: u64) -> Result<ScannedSlot> {
    let mut d = Decoder::new(slot);
    d.take(8)?;
    let version = d.u16()?;
    d.u16()?;
    let slot_len = d.u32()? as u64;
    if version != 2 || slot_len != CHECKPOINT_SIZE {
        return Err(Error::Corruption("invalid v2 checkpoint header".into()));
    }
    let epoch = d.u64()?;
    let next_generation = d.u64()?;
    let append_end = d.u64()?;
    let extent_count = d.u32()? as usize;
    let root_count = d.u32()? as usize;
    let pin_count = d.u32()? as usize;
    d.u32()?;
    if extent_count > MAX_EXTENTS || root_count > MAX_ROOTS || pin_count > MAX_PINS {
        return Err(Error::Corruption("checkpoint count exceeds format limit".into()));
    }
    let mut extents = scan_extents(&mut d, extent_count)?;
    validate_extent_coverage(&extents, append_end, arena_len)?;
    extents.sort_by_key(|e| e.offset);

    let mut roots = Vec::with_capacity(root_count);
    for _ in 0..root_count {
        let name_len = d.u16()? as usize;
        if name_len == 0 || name_len > MAX_ROOT_NAME {
            return Err(Error::Corruption("invalid root name length".into()));
        }
        let name = std::str::from_utf8(d.take(name_len)?)
            .map_err(|_| Error::Corruption("root name is not UTF-8".into()))?
            .to_owned();
        validate_root_name(&name)?;
        let reference = ObjectRef::new(d.u64()?, d.u64()?)?;
        if roots.iter().any(|r: &ScannedRoot| r.name == name) {
            return Err(Error::Corruption(format!("duplicate root name {name:?}")));
        }
        // Every published root must name a live, generation-matching extent.
        find_scanned_extent(&extents, reference)?;
        roots.push(ScannedRoot { name, reference });
    }

    let mut pins = Vec::with_capacity(pin_count);
    for _ in 0..pin_count {
        let reference = ObjectRef::new(d.u64()?, d.u64()?)?;
        find_scanned_extent(&extents, reference)?;
        pins.push(reference);
    }

    Ok(ScannedSlot {
        format_version: 2,
        epoch,
        append_end,
        next_generation,
        extents,
        roots,
        pins,
    })
}

fn scan_v1(slot: &[u8], arena_len: u64) -> Result<ScannedSlot> {
    let mut d = Decoder::new(slot);
    d.take(8)?;
    let version = d.u16()?;
    d.u16()?;
    let epoch = d.u64()?;
    let next_generation = d.u64()?;
    let append_end = d.u64()?;
    let extent_count = d.u32()? as usize;
    if version != 1 || extent_count > MAX_EXTENTS {
        return Err(Error::Corruption("invalid v1 checkpoint header".into()));
    }
    let root_offset = d.u64()?;
    let root_generation = d.u64()?;
    let mut extents = scan_extents(&mut d, extent_count)?;
    validate_extent_coverage(&extents, append_end, arena_len)?;
    extents.sort_by_key(|e| e.offset);

    let mut roots = Vec::with_capacity(1);
    if root_offset != 0 || root_generation != 0 {
        let reference = ObjectRef::new(root_offset, root_generation)?;
        find_scanned_extent(&extents, reference)?;
        roots.push(ScannedRoot { name: "legacy".to_string(), reference });
    }
    Ok(ScannedSlot {
        format_version: 1,
        epoch,
        append_end,
        next_generation,
        extents,
        roots,
        pins: Vec::new(),
    })
}

/// Legacy full-tree decoder retained as the reference implementation.  The
/// streaming path is cross-checked against it field-by-field in the in-crate
/// test module; production code only uses [`scan_slot`].
#[cfg(test)]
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

#[cfg(test)]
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
    d.u32()?;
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
    let allocations = AllocationTable::from_parts(arena_len, append_end, next_generation, extents)?;
    let checkpoint = Checkpoint { format_version: 2, epoch, allocations, roots, pins };
    checkpoint.validate()?;
    Ok(checkpoint)
}

#[cfg(test)]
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
    let checkpoint = Checkpoint { format_version: 1, epoch, allocations, roots, pins: BTreeSet::new() };
    checkpoint.validate()?;
    Ok(checkpoint)
}

#[cfg(test)]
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

#[cfg(test)]
mod tests;

