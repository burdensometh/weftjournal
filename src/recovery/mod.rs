//! Recoverable object retirement.
//!
//! Retirement is split across the checkpoint commit boundary:
//!
//! 1. The free table is published in a new checkpoint while every retired
//!    object header is still on disk and readable.  Until that commit is
//!    durable, the selected checkpoint still describes the extents as
//!    allocated at their original generation, so reopening explains the
//!    ownership of every address and the old graph stays traversable.
//! 2. After the commit, stale headers living in *free* extents are scrubbed.
//!    Scrubbing is idempotent and may be resumed by [`recover`] on every
//!    reopen: a header is erased only when it still parses, belongs to the
//!    free extent it sits in, and carries a generation older than the
//!    checkpoint's `next_generation`.  A freshly allocated (even merely
//!    flushed, not yet committed) object uses a generation at or above
//!    `next_generation`, so recovery can never erase a new object at the
//!    same address.

use crate::allocator::ExtentState;
use crate::journal::Checkpoint;
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::{Result, CACHE_LINE};

/// Outcome of one pass over the free extents.
///
/// The report distinguishes headers that were retired and scrubbed from
/// intact headers that were deliberately preserved because their
/// generation belongs to an allocation newer than the committed table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RetirementRecovery {
    /// Number of free extents inspected for stale headers.
    pub scanned_free_extents: usize,
    /// Retired object references whose header line was scrubbed.
    pub scrubbed: Vec<ObjectRef>,
    /// Total number of bytes scrubbed (one header line per object).
    pub scrubbed_bytes: u64,
    /// Valid headers left untouched because their generation is at or
    /// above the checkpoint's next generation (an in-flight new object).
    pub preserved_in_flight: Vec<ObjectRef>,
}

/// Scan the free extents of `checkpoint` and scrub stale retired headers.
///
/// This routine only ever writes the first cache line of extents that the
/// committed checkpoint already considers free.  It is safe to run after
/// every reopen and any number of times: already-scrubbed lines no longer
/// parse as headers and are therefore skipped.
pub(crate) fn recover(mapping: &mut Mapping, checkpoint: &Checkpoint) -> Result<RetirementRecovery> {
    let mut report = RetirementRecovery::default();
    let next_generation = checkpoint.allocations.next_generation();
    let mut scrubbed_offsets = Vec::new();
    for extent in checkpoint.allocations.extents() {
        if extent.state != ExtentState::Free {
            continue;
        }
        report.scanned_free_extents += 1;
        let Some(header) = object::peek_header(mapping, extent.offset)? else {
            // Zeroed line (already scrubbed) or bytes that are not an
            // object header: there is nothing recoverable to do.
            continue;
        };
        if header.recorded_offset != extent.offset || header.total_len > extent.len {
            // The record does not belong to this free extent; leave it alone.
            continue;
        }
        let Ok(reference) = ObjectRef::new(extent.offset, header.generation) else {
            continue;
        };
        if header.generation >= next_generation {
            // The header was written by an allocation newer than the
            // committed free table (a transaction whose data lines reached
            // disk before its checkpoint). Erasing it would destroy a new
            // object, so preserve it and let the owner finish publishing.
            report.preserved_in_flight.push(reference);
            continue;
        }
        mapping.zero(extent.offset, CACHE_LINE)?;
        scrubbed_offsets.push(extent.offset);
        report.scrubbed.push(reference);
        report.scrubbed_bytes = report.scrubbed_bytes.saturating_add(CACHE_LINE);
    }
    for offset in scrubbed_offsets {
        mapping.flush_range(offset, CACHE_LINE)?;
    }
    if !report.scrubbed.is_empty() {
        mapping.drain()?;
    }
    Ok(report)
}
