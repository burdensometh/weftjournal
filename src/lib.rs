//! WeftJournal is a small persistent byte-address space for experiments with
//! allocation, offset references, publication barriers, reopen, and reclaim.
//!
//! The public API deliberately exposes object references as `(offset,
//! generation)`.  An offset may be reused after reclaim, but a stale reference
//! can never name the new object at that offset.

mod codec;
mod error;
pub mod allocator;
pub mod journal;
pub mod legacy;
pub mod mapping;
pub mod object;
pub mod proof;
pub mod reclaim;
mod store;

pub use crate::allocator::{ScopeId, ScopeRecord, ScopeTransfer, ScopeUsage, UNSCOPED};
pub use crate::error::{Error, Result};
pub use crate::journal::{Checkpoint, RootEntry};
pub use crate::mapping::{FaultPlan, PersistEvent};
pub use crate::object::{Object, ObjectRef};
pub use crate::proof::{AuditIssue, AuditIssueKind, AuditReport};
pub use crate::reclaim::{ReclaimPlan, ReclaimResult, ScopeCredit};
pub use crate::store::{CommitReceipt, ScopeCharge, Store, StoreOptions, Transaction};

/// Every externally addressable record begins on a simulated cache line.
pub const CACHE_LINE: u64 = 64;
/// Checkpoint copies are deliberately large enough for a useful allocation map.
pub const CHECKPOINT_SIZE: u64 = 32 * 1024;
pub const CHECKPOINT_A: u64 = 0;
pub const CHECKPOINT_B: u64 = CHECKPOINT_SIZE;
pub const DATA_START: u64 = CHECKPOINT_SIZE * 2;

