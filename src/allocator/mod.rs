//! Persistent allocation-table model.

use crate::codec::align_up;
use crate::object::ObjectRef;
use crate::{Error, Result, CACHE_LINE, DATA_START};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ExtentState {
    Allocated = 1,
    Free = 2,
}

impl ExtentState {
    pub(crate) fn decode(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Allocated),
            2 => Ok(Self::Free),
            _ => Err(Error::Corruption(format!("unknown extent state {value}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    pub offset: u64,
    pub len: u64,
    pub generation: u64,
    pub state: ExtentState,
}

impl Extent {
    pub fn end(&self) -> Result<u64> {
        self.offset.checked_add(self.len).ok_or_else(|| Error::Corruption("extent end overflow".into()))
    }
    pub fn contains(&self, r: ObjectRef) -> bool {
        self.state == ExtentState::Allocated && self.offset == r.offset && self.generation == r.generation
    }
}

#[derive(Clone, Debug)]
pub struct AllocationTable {
    arena_len: u64,
    append_end: u64,
    next_generation: u64,
    extents: Vec<Extent>,
    /// Highest generation ever handed out at each offset this table has seen.
    /// The durable guarantee is the monotonic `next_generation` persisted in
    /// every checkpoint; this map adds an in-memory check that an offset that
    /// has completed retirement can only be reused at a strictly higher
    /// generation.  Entries survive `release` on purpose.
    offset_generations: BTreeMap<u64, u64>,
}

impl AllocationTable {
    pub fn empty(arena_len: u64) -> Result<Self> {
        if arena_len <= DATA_START { return Err(Error::InvalidFormat("arena has no data region".into())); }
        Ok(Self { arena_len, append_end: DATA_START, next_generation: 1, extents: Vec::new(), offset_generations: BTreeMap::new() })
    }

    pub(crate) fn from_parts(arena_len: u64, append_end: u64, next_generation: u64, extents: Vec<Extent>) -> Result<Self> {
        let table = Self {
            arena_len,
            append_end,
            next_generation,
            offset_generations: extents
                .iter()
                .filter(|e| e.state == ExtentState::Allocated)
                .map(|e| (e.offset, e.generation))
                .collect(),
            extents,
        };
        table.validate()?;
        Ok(table)
    }

    pub fn arena_len(&self) -> u64 { self.arena_len }
    pub fn append_end(&self) -> u64 { self.append_end }
    pub fn next_generation(&self) -> u64 { self.next_generation }
    pub fn extents(&self) -> &[Extent] { &self.extents }

    pub fn allocated(&self) -> impl Iterator<Item = &Extent> {
        self.extents.iter().filter(|e| e.state == ExtentState::Allocated)
    }

    pub fn free(&self) -> impl Iterator<Item = &Extent> {
        self.extents.iter().filter(|e| e.state == ExtentState::Free)
    }

    pub fn find(&self, r: ObjectRef) -> Result<&Extent> {
        let Some(extent) = self.extents.iter().find(|e| e.offset == r.offset) else {
            return Err(Error::InvalidReference { offset: r.offset, generation: r.generation });
        };
        if extent.state != ExtentState::Allocated {
            return Err(Error::InvalidReference { offset: r.offset, generation: r.generation });
        }
        if extent.generation != r.generation {
            return Err(Error::StaleReference { offset: r.offset, expected: r.generation, actual: extent.generation });
        }
        Ok(extent)
    }

    fn take_generation(&mut self) -> Result<u64> {
        let generation = self.next_generation;
        if generation == 0 || generation == u64::MAX {
            return Err(Error::LimitExceeded("object generation counter"));
        }
        self.next_generation += 1;
        Ok(generation)
    }

    pub fn allocate(&mut self, requested: u64) -> Result<Extent> {
        let len = align_up(requested.max(CACHE_LINE), CACHE_LINE)?;
        let generation = self.take_generation()?;
        let candidate = self.extents.iter().enumerate()
            .filter(|(_, e)| e.state == ExtentState::Free && e.len >= len)
            .min_by_key(|(_, e)| (e.len, e.offset))
            .map(|(i, _)| i);

        let allocated = if let Some(index) = candidate {
            let free = self.extents.remove(index);
            // Reuse is only allowed after the offset has been retired, and
            // the new tenant must outrank every generation this table has
            // previously observed at this address.
            if let Some(&previous) = self.offset_generations.get(&free.offset) {
                if generation <= previous {
                    return Err(Error::Corruption(format!(
                        "reuse of {} would regress generation {previous} -> {generation}",
                        free.offset
                    )));
                }
            }
            let allocated = Extent { offset: free.offset, len, generation, state: ExtentState::Allocated };
            self.offset_generations.insert(allocated.offset, generation);
            self.extents.push(allocated.clone());
            if free.len > len {
                self.extents.push(Extent {
                    offset: free.offset + len,
                    len: free.len - len,
                    generation: 0,
                    state: ExtentState::Free,
                });
            }
            allocated
        } else {
            let end = self.append_end.checked_add(len).ok_or_else(|| Error::OutOfSpace { requested: len, available: 0 })?;
            if end > self.arena_len {
                return Err(Error::OutOfSpace { requested: len, available: self.arena_len.saturating_sub(self.append_end) });
            }
            let allocated = Extent { offset: self.append_end, len, generation, state: ExtentState::Allocated };
            self.offset_generations.insert(allocated.offset, generation);
            self.append_end = end;
            self.extents.push(allocated.clone());
            allocated
        };
        self.sort_and_validate()?;
        Ok(allocated)
    }

    pub fn release(&mut self, r: ObjectRef) -> Result<Extent> {
        let index = self.extents.iter().position(|e| e.offset == r.offset)
            .ok_or(Error::InvalidReference { offset: r.offset, generation: r.generation })?;
        let current_state = self.extents[index].state;
        let current_generation = self.extents[index].generation;
        let current_len = self.extents[index].len;
        if current_state != ExtentState::Allocated {
            return Err(Error::InvalidReference { offset: r.offset, generation: r.generation });
        }
        if current_generation != r.generation {
            return Err(Error::StaleReference { offset: r.offset, expected: r.generation, actual: current_generation });
        }
        self.extents[index].state = ExtentState::Free;
        self.extents[index].generation = 0;
        self.coalesce()?;
        Ok(Extent { offset: r.offset, len: current_len, generation: r.generation, state: ExtentState::Free })
    }

    pub fn release_many(&mut self, refs: &[ObjectRef]) -> Result<Vec<Extent>> {
        let mut seen = BTreeSet::new();
        let mut released = Vec::new();
        for &r in refs {
            if seen.insert(r) { released.push(self.release(r)?); }
        }
        Ok(released)
    }

    pub fn replace_with_scanned(&mut self, allocated: Vec<Extent>, append_end: u64) -> Result<()> {
        if append_end < DATA_START || append_end > self.arena_len || append_end % CACHE_LINE != 0 {
            return Err(Error::InvalidFormat("scanned append end is outside the aligned data region".into()));
        }
        let mut sorted = allocated;
        sorted.sort_by_key(|e| e.offset);
        let mut rebuilt = Vec::new();
        let mut cursor = DATA_START;
        for mut extent in sorted {
            if extent.state != ExtentState::Allocated || extent.offset < cursor || extent.end()? > append_end {
                return Err(Error::Corruption("invalid scanned allocation map".into()));
            }
            if extent.offset > cursor {
                rebuilt.push(Extent { offset: cursor, len: extent.offset - cursor, generation: 0, state: ExtentState::Free });
            }
            extent.len = align_up(extent.len, CACHE_LINE)?;
            cursor = extent.end()?;
            rebuilt.push(extent);
        }
        if cursor < append_end {
            rebuilt.push(Extent { offset: cursor, len: append_end - cursor, generation: 0, state: ExtentState::Free });
        }
        self.offset_generations = rebuilt
            .iter()
            .filter(|e| e.state == ExtentState::Allocated)
            .map(|e| (e.offset, e.generation))
            .collect();
        self.extents = rebuilt;
        self.append_end = append_end;
        self.validate()
    }

    pub fn validate(&self) -> Result<()> {
        if self.append_end < DATA_START || self.append_end > self.arena_len || self.append_end % CACHE_LINE != 0 {
            return Err(Error::Corruption("invalid allocation append boundary".into()));
        }
        let mut sorted: Vec<&Extent> = self.extents.iter().collect();
        sorted.sort_by_key(|e| e.offset);
        let mut cursor = DATA_START;
        for extent in sorted {
            if extent.offset % CACHE_LINE != 0 || extent.len == 0 || extent.len % CACHE_LINE != 0 {
                return Err(Error::Corruption(format!("unaligned extent at {} length {}", extent.offset, extent.len)));
            }
            if extent.offset != cursor {
                return Err(Error::Corruption(format!("extent map has a gap or overlap at {cursor}")));
            }
            if extent.state == ExtentState::Allocated && extent.generation == 0 {
                return Err(Error::Corruption(format!("allocated extent at {} has generation zero", extent.offset)));
            }
            if extent.state == ExtentState::Free && extent.generation != 0 {
                return Err(Error::Corruption(format!("free extent at {} retains a generation", extent.offset)));
            }
            cursor = extent.end()?;
        }
        if cursor != self.append_end {
            return Err(Error::Corruption(format!("extent map ends at {cursor}, append boundary is {}", self.append_end)));
        }
        Ok(())
    }

    fn sort_and_validate(&mut self) -> Result<()> {
        self.extents.sort_by_key(|e| e.offset);
        self.validate()
    }

    fn coalesce(&mut self) -> Result<()> {
        self.extents.sort_by_key(|e| e.offset);
        let mut merged: Vec<Extent> = Vec::with_capacity(self.extents.len());
        for extent in self.extents.drain(..) {
            if let Some(last) = merged.last_mut() {
                if last.state == ExtentState::Free && extent.state == ExtentState::Free && last.end()? == extent.offset {
                    last.len = last.len.checked_add(extent.len).ok_or_else(|| Error::Corruption("free extent overflow".into()))?;
                    continue;
                }
            }
            merged.push(extent);
        }
        self.extents = merged;
        self.validate()
    }
}

