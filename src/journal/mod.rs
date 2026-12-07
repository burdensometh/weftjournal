//! Double-buffered checkpoint journal.

use crate::allocator::{AllocationTable, Extent, ExtentState, ScopeRecord, MAX_SCOPES, MAX_SCOPE_NAME};
use crate::codec::{checksum, Decoder, Encoder};
use crate::mapping::Mapping;
use crate::object::ObjectRef;
use crate::{Error, Result, CHECKPOINT_A, CHECKPOINT_B, CHECKPOINT_SIZE};
use std::collections::{BTreeMap, BTreeSet};

pub const CHECKPOINT_MAGIC_V2: &[u8; 8] = b"WFTCP2\0\0";
pub const CHECKPOINT_MAGIC_V1: &[u8; 8] = b"WFTCP1\0\0";
pub const MAX_ROOTS: usize = 128;
pub const MAX_PINS: usize = 512;
// Checkpoint v2 spends 32 bytes per extent (8 offset, 8 length, 8 generation,
// 1 state, 2 scope, 5 reserved) plus a variable scope table.  The encoder also
// enforces the fixed slot byte budget, so pathological root/pin/scope tables
// fail with LimitExceeded rather than a torn slot.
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
        e.put_u32(self.allocations.scopes().len() as u32);
        for scope in self.allocations.scopes() {
            e.put_u16(scope.id);
            e.put_u16(scope.name.len() as u16);
            e.put_bytes(scope.name.as_bytes());
            e.put_u64(scope.limit_bytes);
        }
        for extent in self.allocations.extents() {
            e.put_u64(extent.offset);
            e.put_u64(extent.len);
            e.put_u64(extent.generation);
            e.put_u8(extent.state as u8);
            e.put_u16(extent.scope);
            e.put_bytes(&[0u8; 5]);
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
    let scope_count = d.u32()? as usize;
    if extent_count > MAX_EXTENTS || root_count > MAX_ROOTS || pin_count > MAX_PINS || scope_count > MAX_SCOPES {
        return Err(Error::Corruption("checkpoint count exceeds format limit".into()));
    }
    let mut scopes = Vec::with_capacity(scope_count);
    for _ in 0..scope_count {
        let id = d.u16()?;
        let name_len = d.u16()? as usize;
        if name_len == 0 || name_len > MAX_SCOPE_NAME { return Err(Error::Corruption("invalid scope name length".into())); }
        let name = std::str::from_utf8(d.take(name_len)?).map_err(|_| Error::Corruption("scope name is not UTF-8".into()))?.to_owned();
        let limit_bytes = d.u64()?;
        scopes.push(ScopeRecord { id, name, limit_bytes });
    }
    let extents = decode_extents(&mut d, extent_count, true)?;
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
    let allocations = AllocationTable::from_parts(arena_len, append_end, next_generation, extents, scopes)?;
    let checkpoint = Checkpoint { format_version: 2, epoch, allocations, roots, pins };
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
    let extents = decode_extents(&mut d, extent_count, false)?;
    let allocations = AllocationTable::from_parts(arena_len, append_end, next_generation, extents, Vec::new())?;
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

fn decode_extents(d: &mut Decoder<'_>, count: usize, scoped: bool) -> Result<Vec<Extent>> {
    let mut extents = Vec::with_capacity(count);
    for _ in 0..count {
        let offset = d.u64()?;
        let len = d.u64()?;
        let generation = d.u64()?;
        let state = ExtentState::decode(d.u8()?)?;
        // V1 images predate scopes: every extent is unscoped.
        let scope = if scoped { d.u16()? } else { 0 };
        d.take(if scoped { 5 } else { 7 })?;
        extents.push(Extent { offset, len, generation, state, scope });
    }
    Ok(extents)
}

pub(crate) fn inactive_slot(active: u64) -> u64 {
    if active == CHECKPOINT_A { CHECKPOINT_B } else { CHECKPOINT_A }
}

