//! A real v1 image writer used to create compatibility fixtures.
//!
//! V1 has a single unnamed root in its checkpoint.  Opening it through
//! [`Store`](crate::Store) exposes that object as the `legacy` root.  The next
//! successful commit writes a v2 checkpoint without rewriting the object.
//!
//! [`create_v1_graph`] writes several payload-only objects (the shape a v1
//! file has before an offset mapping promotes parent/child relationships);
//! the caller keeps the returned offsets and supplies them to
//! [`crate::Store::migrate_with_edges`].

use crate::allocator::AllocationTable;
use crate::codec::{checksum, Encoder};
use crate::journal::CHECKPOINT_MAGIC_V1;
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::{Error, Result, CHECKPOINT_A, CHECKPOINT_SIZE};
use std::path::Path;

fn write_v1_checkpoint(
    mapping: &mut Mapping,
    allocations: &AllocationTable,
    root: ObjectRef,
) -> Result<()> {
    let mut e = Encoder::new();
    e.put_bytes(CHECKPOINT_MAGIC_V1);
    e.put_u16(1);
    e.put_u16(0);
    e.put_u64(1);
    e.put_u64(allocations.next_generation());
    e.put_u64(allocations.append_end());
    e.put_u32(allocations.extents().len() as u32);
    e.put_u64(root.offset);
    e.put_u64(root.generation);
    for item in allocations.extents() {
        e.put_u64(item.offset);
        e.put_u64(item.len);
        e.put_u64(item.generation);
        e.put_u8(item.state as u8);
        e.put_bytes(&[0u8; 7]);
    }
    let used = e.len();
    let mut slot = vec![0u8; CHECKPOINT_SIZE as usize];
    slot[..used].copy_from_slice(&e.into_vec());
    let crc = checksum(&slot[..slot.len() - 4]);
    let end = slot.len();
    slot[end - 4..].copy_from_slice(&crc.to_le_bytes());
    mapping.write(CHECKPOINT_A, &slot)?;
    mapping.flush_range(CHECKPOINT_A, CHECKPOINT_SIZE)?;
    mapping.drain()?;
    Ok(())
}

pub fn create_v1_image(path: impl AsRef<Path>, arena_len: u64, payload: &[u8]) -> Result<ObjectRef> {
    let references = create_v1_graph(path, arena_len, &[payload])?;
    Ok(references[0])
}

/// Create a v1 image containing `payloads.len()` payload-only objects.
///
/// Objects are allocated and written in argument order; the first object is
/// published as the single v1 `legacy` root. The returned references are in
/// the same order and carry the current generations, so a mapping built from
/// their offsets resolves to exactly these `(offset, generation)` identities.
pub fn create_v1_graph(
    path: impl AsRef<Path>,
    arena_len: u64,
    payloads: &[&[u8]],
) -> Result<Vec<ObjectRef>> {
    if payloads.is_empty() {
        return Err(Error::InvalidFormat("a v1 graph needs at least one object".into()));
    }
    let mut mapping = Mapping::create(path, arena_len)?;
    let mut allocations = AllocationTable::empty(arena_len)?;
    let mut references = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let needed = object::encoded_len(payload.len(), 0)?;
        let extent = allocations.allocate(needed)?;
        let reference = ObjectRef::new(extent.offset, extent.generation)?;
        let object = object::encode(reference, &[], payload)?;
        mapping.write(reference.offset, &object.bytes)?;
        mapping.flush_range(reference.offset, extent.len)?;
        references.push(reference);
    }
    mapping.drain()?;
    let root = references[0];
    write_v1_checkpoint(&mut mapping, &allocations, root)?;
    Ok(references)
}
