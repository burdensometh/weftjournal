//! A real v1 image writer used to create compatibility fixtures.
//!
//! V1 has a single unnamed root in its checkpoint.  Opening it through
//! [`Store`](crate::Store) exposes that object as the `legacy` root.  The next
//! successful commit writes a v2 checkpoint without rewriting the object.

use crate::allocator::AllocationTable;
use crate::codec::{checksum, Encoder};
use crate::journal::CHECKPOINT_MAGIC_V1;
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::{Result, CHECKPOINT_A, CHECKPOINT_SIZE};
use std::path::Path;

pub fn create_v1_image(path: impl AsRef<Path>, arena_len: u64, payload: &[u8]) -> Result<ObjectRef> {
    let mut mapping = Mapping::create(path, arena_len)?;
    let mut allocations = AllocationTable::empty(arena_len)?;
    let needed = object::encoded_len(payload.len(), 0)?;
    let extent = allocations.allocate(needed)?;
    let reference = ObjectRef::new(extent.offset, extent.generation)?;
    let object = object::encode(reference, &[], payload)?;
    mapping.write(reference.offset, &object.bytes)?;
    mapping.flush_range(reference.offset, extent.len)?;
    mapping.drain()?;

    let mut e = Encoder::new();
    e.put_bytes(CHECKPOINT_MAGIC_V1);
    e.put_u16(1);
    e.put_u16(0);
    e.put_u64(1);
    e.put_u64(allocations.next_generation());
    e.put_u64(allocations.append_end());
    e.put_u32(allocations.extents().len() as u32);
    e.put_u64(reference.offset);
    e.put_u64(reference.generation);
    for item in allocations.extents() {
        e.put_u64(item.offset);
        e.put_u64(item.len);
        e.put_u64(item.generation);
        e.put_u8(item.state as u8);
        // V1 has no scope field; the original 7 reserved bytes are preserved.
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
    Ok(reference)
}

