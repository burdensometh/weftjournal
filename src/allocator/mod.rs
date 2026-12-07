//! Persistent allocation-table model with per-scope reservations.
//!
//! Every allocated extent records the business scope that owns (and pays for)
//! it.  A scope has a persistent byte budget; allocations charged to a scope
//! are refused once that budget is exhausted, even when the arena still has
//! unused bytes.  Usage is always *derived* from the extent map rather than
//! stored in a mutable counter, so reopen, abort, and interrupted commits can
//! never lose quota or credit released bytes twice.

use crate::codec::align_up;
use crate::object::ObjectRef;
use crate::{Error, Result, CACHE_LINE, DATA_START};
use std::collections::BTreeSet;

/// Identifier of a reserved business scope.  Zero means "unscoped".
pub type ScopeId = u16;
pub const UNSCOPED: ScopeId = 0;
pub const MAX_SCOPES: usize = 64;
pub const MAX_SCOPE_NAME: usize = 128;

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
    /// Owning scope for an allocated extent; always [`UNSCOPED`] while free.
    pub scope: ScopeId,
}

impl Extent {
    pub fn end(&self) -> Result<u64> {
        self.offset.checked_add(self.len).ok_or_else(|| Error::Corruption("extent end overflow".into()))
    }
    pub fn contains(&self, r: ObjectRef) -> bool {
        self.state == ExtentState::Allocated && self.offset == r.offset && self.generation == r.generation
    }
}

/// A durable, non-borrowable byte budget for one business scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeRecord {
    pub id: ScopeId,
    pub name: String,
    pub limit_bytes: u64,
}

/// Derived accounting snapshot for a scope (or for all unscoped objects).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeUsage {
    pub id: ScopeId,
    pub name: Option<String>,
    pub limit_bytes: Option<u64>,
    pub used_bytes: u64,
    pub object_count: usize,
    pub remaining_bytes: Option<u64>,
}

/// Explanation of an ownership transfer between scopes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeTransfer {
    pub reference: ObjectRef,
    pub from_scope: ScopeId,
    pub from_name: Option<String>,
    pub to_scope: ScopeId,
    pub to_name: Option<String>,
    pub bytes: u64,
    pub from_used_after: u64,
    pub to_used_before: u64,
    pub to_used_after: u64,
    pub to_limit_bytes: Option<u64>,
    pub to_remaining_bytes: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct AllocationTable {
    arena_len: u64,
    append_end: u64,
    next_generation: u64,
    extents: Vec<Extent>,
    scopes: Vec<ScopeRecord>,
}

impl AllocationTable {
    pub fn empty(arena_len: u64) -> Result<Self> {
        if arena_len <= DATA_START { return Err(Error::InvalidFormat("arena has no data region".into())); }
        Ok(Self { arena_len, append_end: DATA_START, next_generation: 1, extents: Vec::new(), scopes: Vec::new() })
    }

    pub(crate) fn from_parts(
        arena_len: u64,
        append_end: u64,
        next_generation: u64,
        extents: Vec<Extent>,
        scopes: Vec<ScopeRecord>,
    ) -> Result<Self> {
        let table = Self { arena_len, append_end, next_generation, extents, scopes };
        table.validate()?;
        Ok(table)
    }

    pub fn arena_len(&self) -> u64 { self.arena_len }
    pub fn append_end(&self) -> u64 { self.append_end }
    pub fn next_generation(&self) -> u64 { self.next_generation }
    pub fn extents(&self) -> &[Extent] { &self.extents }
    pub fn scopes(&self) -> &[ScopeRecord] { &self.scopes }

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

    // ----- scope definitions and derived accounting -------------------------

    pub fn scope(&self, id: ScopeId) -> Result<&ScopeRecord> {
        if id == UNSCOPED || id as usize > self.scopes.len() {
            return Err(Error::InvalidScope(id));
        }
        Ok(&self.scopes[id as usize - 1])
    }

    pub fn find_scope(&self, name: &str) -> Option<ScopeId> {
        self.scopes.iter().find(|s| s.name == name).map(|s| s.id)
    }

    pub fn scope_id(&self, name: &str) -> Result<ScopeId> {
        self.find_scope(name).ok_or_else(|| Error::UnknownScope(name.to_owned()))
    }

    /// Reserve a durable byte budget for a new scope.
    ///
    /// Quotas are independent: one scope's unused budget is never available to
    /// another scope.  The total of reservations may exceed the physical arena;
    /// that is reported as quota exhaustion at allocation time, never by
    /// silently borrowing from a sibling scope.
    pub fn define_scope(&mut self, name: &str, limit_bytes: u64) -> Result<ScopeRecord> {
        validate_scope_name(name)?;
        if limit_bytes == 0 {
            return Err(Error::InvalidFormat("scope quota must be positive".into()));
        }
        if self.scopes.len() >= MAX_SCOPES {
            return Err(Error::LimitExceeded("scopes per checkpoint"));
        }
        if self.find_scope(name).is_some() {
            return Err(Error::DuplicateScope(name.to_owned()));
        }
        let id = u16::try_from(self.scopes.len() + 1).map_err(|_| Error::LimitExceeded("scope identifier"))?;
        let record = ScopeRecord { id, name: name.to_owned(), limit_bytes };
        self.scopes.push(record.clone());
        self.validate()?;
        Ok(record)
    }

    /// Bytes currently charged to `scope` (derived from allocated extents).
    pub fn used_bytes(&self, scope: ScopeId) -> u64 {
        self.extents.iter()
            .filter(|e| e.state == ExtentState::Allocated && e.scope == scope)
            .map(|e| e.len)
            .sum()
    }

    pub fn object_count(&self, scope: ScopeId) -> usize {
        self.extents.iter()
            .filter(|e| e.state == ExtentState::Allocated && e.scope == scope)
            .count()
    }

    /// Accounting snapshot for a scope.  `UNSCOPED` yields the unscoped pool.
    pub fn usage(&self, scope: ScopeId) -> Result<ScopeUsage> {
        let record = if scope == UNSCOPED { None } else { Some(self.scope(scope)?) };
        let used_bytes = self.used_bytes(scope);
        Ok(ScopeUsage {
            id: scope,
            name: record.map(|r| r.name.clone()),
            limit_bytes: record.map(|r| r.limit_bytes),
            used_bytes,
            object_count: self.object_count(scope),
            remaining_bytes: record.map(|r| r.limit_bytes.saturating_sub(used_bytes)),
        })
    }

    pub fn unscoped_usage(&self) -> ScopeUsage {
        self.usage(UNSCOPED).expect("unscoped usage is always valid")
    }

    fn ensure_quota(&self, scope: ScopeId, len: u64) -> Result<()> {
        if scope == UNSCOPED { return Ok(()); }
        let record = self.scope(scope)?;
        let used = self.used_bytes(scope);
        let after = used.checked_add(len).ok_or_else(|| Error::QuotaExceeded {
            scope: record.name.clone(), requested: len, used, limit: record.limit_bytes,
        })?;
        if after > record.limit_bytes {
            return Err(Error::QuotaExceeded {
                scope: record.name.clone(), requested: len, used, limit: record.limit_bytes,
            });
        }
        Ok(())
    }

    // ----- allocation -------------------------------------------------------

    fn take_generation(&mut self) -> Result<u64> {
        let generation = self.next_generation;
        if generation == 0 || generation == u64::MAX {
            return Err(Error::LimitExceeded("object generation counter"));
        }
        self.next_generation += 1;
        Ok(generation)
    }

    pub fn allocate(&mut self, requested: u64) -> Result<Extent> {
        self.allocate_in(UNSCOPED, requested)
    }

    /// Allocate an extent charged to `scope`.
    ///
    /// The quota check happens before any table mutation: a refused allocation
    /// consumes neither a generation nor a byte of the scope's budget.
    pub fn allocate_in(&mut self, scope: ScopeId, requested: u64) -> Result<Extent> {
        let len = align_up(requested.max(CACHE_LINE), CACHE_LINE)?;
        self.ensure_quota(scope, len)?;

        let candidate = self.extents.iter().enumerate()
            .filter(|(_, e)| e.state == ExtentState::Free && e.len >= len)
            .min_by_key(|(_, e)| (e.len, e.offset))
            .map(|(i, _)| i);

        // Decide the physical placement before touching the generation counter.
        let (offset, append_end_after) = if let Some(index) = candidate {
            (self.extents[index].offset, None)
        } else {
            let end = self.append_end.checked_add(len).ok_or(Error::OutOfSpace { requested: len, available: 0 })?;
            if end > self.arena_len {
                return Err(Error::OutOfSpace { requested: len, available: self.arena_len.saturating_sub(self.append_end) });
            }
            (self.append_end, Some(end))
        };

        let generation = self.take_generation()?;
        let allocated = if let Some(index) = candidate {
            let free = self.extents.remove(index);
            let allocated = Extent { offset, len, generation, state: ExtentState::Allocated, scope };
            self.extents.push(allocated.clone());
            if free.len > len {
                self.extents.push(Extent {
                    offset: free.offset + len,
                    len: free.len - len,
                    generation: 0,
                    state: ExtentState::Free,
                    scope: UNSCOPED,
                });
            }
            allocated
        } else {
            self.append_end = append_end_after.expect("append placement records the new frontier");
            let allocated = Extent { offset, len, generation, state: ExtentState::Allocated, scope };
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
        let released_scope = self.extents[index].scope;
        self.extents[index].state = ExtentState::Free;
        self.extents[index].generation = 0;
        self.extents[index].scope = UNSCOPED;
        self.coalesce()?;
        // The returned record keeps the owning scope so callers can explain
        // exactly which budget was credited.
        Ok(Extent { offset: r.offset, len: current_len, generation: r.generation, state: ExtentState::Free, scope: released_scope })
    }

    pub fn release_many(&mut self, refs: &[ObjectRef]) -> Result<Vec<Extent>> {
        let mut seen = BTreeSet::new();
        let mut released = Vec::new();
        for &r in refs {
            if seen.insert(r) { released.push(self.release(r)?); }
        }
        Ok(released)
    }

    /// Move an existing object's ownership (and its single charge) to another
    /// scope.  The old scope is credited exactly once and the target scope is
    /// charged exactly once, with the target's quota checked before mutation.
    pub fn reassign_scope(&mut self, r: ObjectRef, target: ScopeId) -> Result<ScopeTransfer> {
        let index = self.extents.iter().position(|e| e.offset == r.offset)
            .ok_or(Error::InvalidReference { offset: r.offset, generation: r.generation })?;
        let extent = self.extents[index].clone();
        if extent.state != ExtentState::Allocated {
            return Err(Error::InvalidReference { offset: r.offset, generation: r.generation });
        }
        if extent.generation != r.generation {
            return Err(Error::StaleReference { offset: r.offset, expected: r.generation, actual: extent.generation });
        }
        let from_scope = extent.scope;
        let from_used_before = self.used_bytes(from_scope);
        let to_used_before = if target == from_scope {
            from_used_before
        } else {
            self.used_bytes(target)
        };
        if target != from_scope {
            self.ensure_quota(target, extent.len)?;
            self.extents[index].scope = target;
            self.validate()?;
        }
        let from_used_after = self.used_bytes(from_scope);
        let to_used_after = self.used_bytes(target);
        let target_record = if target == UNSCOPED { None } else { Some(self.scope(target)?) };
        let from_record = if from_scope == UNSCOPED { None } else { Some(self.scope(from_scope)?) };
        Ok(ScopeTransfer {
            reference: r,
            from_scope,
            from_name: from_record.map(|r| r.name.clone()),
            to_scope: target,
            to_name: target_record.map(|r| r.name.clone()),
            bytes: extent.len,
            from_used_after,
            to_used_before,
            to_used_after,
            to_limit_bytes: target_record.map(|r| r.limit_bytes),
            to_remaining_bytes: target_record.map(|r| r.limit_bytes.saturating_sub(to_used_after)),
        })
    }

    /// Scope owning a live object; [`UNSCOPED`] means it has no business quota.
    pub fn object_scope(&self, r: ObjectRef) -> Result<ScopeId> {
        Ok(self.find(r)?.scope)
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
                rebuilt.push(Extent { offset: cursor, len: extent.offset - cursor, generation: 0, state: ExtentState::Free, scope: UNSCOPED });
            }
            extent.len = align_up(extent.len, CACHE_LINE)?;
            cursor = extent.end()?;
            rebuilt.push(extent);
        }
        if cursor < append_end {
            rebuilt.push(Extent { offset: cursor, len: append_end - cursor, generation: 0, state: ExtentState::Free, scope: UNSCOPED });
        }
        self.extents = rebuilt;
        self.append_end = append_end;
        self.validate()
    }

    pub fn validate(&self) -> Result<()> {
        if self.append_end < DATA_START || self.append_end > self.arena_len || self.append_end % CACHE_LINE != 0 {
            return Err(Error::Corruption("invalid allocation append boundary".into()));
        }
        if self.scopes.len() > MAX_SCOPES {
            return Err(Error::Corruption("scope table exceeds format limit".into()));
        }
        for (index, record) in self.scopes.iter().enumerate() {
            if record.id != (index + 1) as ScopeId {
                return Err(Error::Corruption(format!("scope identifier {} is out of order", record.id)));
            }
            validate_scope_name(&record.name).map_err(|e| Error::Corruption(e.to_string()))?;
            if record.limit_bytes == 0 {
                return Err(Error::Corruption(format!("scope {:?} has a zero quota", record.name)));
            }
            if self.scopes[..index].iter().any(|s| s.name == record.name) {
                return Err(Error::Corruption(format!("duplicate scope name {:?}", record.name)));
            }
            let used = self.used_bytes(record.id);
            if used > record.limit_bytes {
                return Err(Error::Corruption(format!(
                    "scope {:?} is charged {used} bytes but only reserves {}",
                    record.name, record.limit_bytes
                )));
            }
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
            if extent.state == ExtentState::Free {
                if extent.generation != 0 {
                    return Err(Error::Corruption(format!("free extent at {} retains a generation", extent.offset)));
                }
                if extent.scope != UNSCOPED {
                    return Err(Error::Corruption(format!("free extent at {} retains a scope", extent.offset)));
                }
            } else if extent.scope != UNSCOPED && extent.scope as usize > self.scopes.len() {
                return Err(Error::Corruption(format!("allocated extent at {} names unknown scope {}", extent.offset, extent.scope)));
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

fn validate_scope_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_SCOPE_NAME || name.as_bytes().iter().any(|b| *b == 0 || b.is_ascii_control()) {
        return Err(Error::InvalidFormat(format!("invalid scope name {name:?}")));
    }
    Ok(())
}
