//! Object record codec and generational references.

use crate::codec::{align_up, checksum, Decoder, Encoder};
use crate::mapping::Mapping;
use crate::{Error, Result, CACHE_LINE};
use std::fmt::{Display, Formatter};

pub const OBJECT_MAGIC_V2: &[u8; 8] = b"WFTOBJ2\0";
pub const OBJECT_MAGIC_V1: &[u8; 8] = b"WFTOBJ1\0";
pub const OBJECT_HEADER_LEN: u64 = CACHE_LINE;
pub const MAX_CHILDREN: usize = 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectRef {
    pub offset: u64,
    pub generation: u64,
}

impl ObjectRef {
    pub const NULL: Self = Self { offset: 0, generation: 0 };
    pub fn new(offset: u64, generation: u64) -> Result<Self> {
        if offset < crate::DATA_START || offset % CACHE_LINE != 0 || generation == 0 {
            return Err(Error::InvalidReference { offset, generation });
        }
        Ok(Self { offset, generation })
    }
    pub fn is_null(self) -> bool { self == Self::NULL }
}

impl Display for ObjectRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.offset, self.generation)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub reference: ObjectRef,
    pub children: Vec<ObjectRef>,
    pub payload: Vec<u8>,
    pub encoded_len: u64,
    pub format_version: u16,
}

#[derive(Clone, Debug)]
pub(crate) struct EncodedObject {
    pub bytes: Vec<u8>,
    pub total_len: u64,
}

pub(crate) fn encoded_len(payload_len: usize, child_count: usize) -> Result<u64> {
    if child_count > MAX_CHILDREN { return Err(Error::LimitExceeded("children per object")); }
    let refs_len = (child_count as u64).checked_mul(16).ok_or(Error::LimitExceeded("object references"))?;
    let raw = OBJECT_HEADER_LEN.checked_add(refs_len)
        .and_then(|n| n.checked_add(payload_len as u64))
        .ok_or(Error::LimitExceeded("object record length"))?;
    align_up(raw, CACHE_LINE)
}

pub(crate) fn encode(reference: ObjectRef, children: &[ObjectRef], payload: &[u8]) -> Result<EncodedObject> {
    ObjectRef::new(reference.offset, reference.generation)?;
    if children.len() > MAX_CHILDREN { return Err(Error::LimitExceeded("children per object")); }
    for child in children {
        if child.is_null() { return Err(Error::InvalidReference { offset: child.offset, generation: child.generation }); }
        ObjectRef::new(child.offset, child.generation)?;
    }
    let total_len = encoded_len(payload.len(), children.len())?;
    let mut body = Encoder::new();
    for child in children {
        body.put_u64(child.offset);
        body.put_u64(child.generation);
    }
    body.put_bytes(payload);
    let body = body.into_vec();
    let body_checksum = checksum(&body);

    let mut header = Encoder::new();
    header.put_bytes(OBJECT_MAGIC_V2);
    header.put_u16(2);
    header.put_u16(0);
    header.put_u32(OBJECT_HEADER_LEN as u32);
    header.put_u64(total_len);
    header.put_u64(reference.generation);
    header.put_u64(payload.len() as u64);
    header.put_u32(children.len() as u32);
    header.put_u32(body_checksum);
    header.put_u64(reference.offset);
    let prefix_checksum = checksum(&header.into_vec());

    let mut bytes = vec![0u8; total_len as usize];
    let mut full_header = Encoder::new();
    full_header.put_bytes(OBJECT_MAGIC_V2);
    full_header.put_u16(2);
    full_header.put_u16(0);
    full_header.put_u32(OBJECT_HEADER_LEN as u32);
    full_header.put_u64(total_len);
    full_header.put_u64(reference.generation);
    full_header.put_u64(payload.len() as u64);
    full_header.put_u32(children.len() as u32);
    full_header.put_u32(body_checksum);
    full_header.put_u64(reference.offset);
    full_header.put_u32(prefix_checksum);
    full_header.put_u32(0);
    let header_bytes = full_header.into_vec();
    debug_assert_eq!(header_bytes.len(), OBJECT_HEADER_LEN as usize);
    bytes[..OBJECT_HEADER_LEN as usize].copy_from_slice(&header_bytes);
    bytes[OBJECT_HEADER_LEN as usize..OBJECT_HEADER_LEN as usize + body.len()].copy_from_slice(&body);
    Ok(EncodedObject { bytes, total_len })
}

/// Fields of an object header that can be inspected without trusting that
/// the surrounding extent is still allocated.
///
/// Only bytes inside the fixed-size header line are read.  A value is
/// returned only when the magic and header checksum verify, so arbitrary
/// garbage in free space is never mistaken for a retired object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HeaderSummary {
    pub generation: u64,
    pub recorded_offset: u64,
    pub total_len: u64,
    pub format_version: u16,
}

/// Inspect the first cache line at `offset` for a valid object header.
///
/// Returns `Ok(None)` when the line is zeroed or does not parse as an
/// object record.  This is the only decode path allowed to target a free
/// extent: it neither follows references nor reads the object body.
pub(crate) fn peek_header(mapping: &Mapping, offset: u64) -> Result<Option<HeaderSummary>> {
    let header = match mapping.read(offset, OBJECT_HEADER_LEN) {
        Ok(bytes) => bytes,
        // The line may sit beyond the volatile image of a torn store; treat
        // it as unreadable rather than as a candidate header.
        Err(Error::OutOfSpace { .. }) => return Ok(None),
        Err(other) => return Err(other),
    };
    if header.iter().all(|b| *b == 0) {
        return Ok(None);
    }
    let mut d = Decoder::new(header);
    let magic = d.take(8)?;
    let format_version = match magic {
        m if m == OBJECT_MAGIC_V2 => 2u16,
        m if m == OBJECT_MAGIC_V1 => 1u16,
        _ => return Ok(None),
    };
    let version = d.u16()?;
    if version != format_version {
        return Ok(None);
    }
    let _flags = d.u16()?;
    let header_len = d.u32()? as u64;
    let total_len = d.u64()?;
    let generation = d.u64()?;
    let _payload_len = d.u64()?;
    let _child_count = d.u32()?;
    let _body_checksum = d.u32()?;
    let recorded_offset = d.u64()?;
    let header_checksum = d.u32()?;
    let _reserved = d.u32()?;
    if header_len != OBJECT_HEADER_LEN || total_len < OBJECT_HEADER_LEN || total_len % CACHE_LINE != 0 {
        return Ok(None);
    }
    if generation == 0 {
        return Ok(None);
    }
    // The checksum covers the first 56 bytes, matching `decode_from_bytes`.
    let prefix_len = 56;
    if checksum(&header[..prefix_len]) != header_checksum {
        return Ok(None);
    }
    Ok(Some(HeaderSummary { generation, recorded_offset, total_len, format_version }))
}

pub(crate) fn decode(mapping: &Mapping, reference: ObjectRef, extent_len: u64) -> Result<Object> {
    if extent_len < OBJECT_HEADER_LEN { return Err(Error::Corruption(format!("extent for {reference} is smaller than an object header"))); }
    let header = mapping.read(reference.offset, OBJECT_HEADER_LEN)?;
    decode_from_bytes(header, |total_len| mapping.read(reference.offset, total_len), reference, extent_len)
}

pub(crate) fn decode_persisted(mapping: &Mapping, reference: ObjectRef, extent_len: u64) -> Result<Object> {
    let header = mapping.read_persisted(reference.offset, OBJECT_HEADER_LEN)?;
    decode_from_bytes(header, |total_len| mapping.read_persisted(reference.offset, total_len), reference, extent_len)
}

fn decode_from_bytes<'a, F>(header: &[u8], read_all: F, reference: ObjectRef, extent_len: u64) -> Result<Object>
where F: FnOnce(u64) -> Result<&'a [u8]> {
    let mut d = Decoder::new(header);
    let magic = d.take(8)?;
    let format_version = match magic {
        m if m == OBJECT_MAGIC_V2 => 2,
        m if m == OBJECT_MAGIC_V1 => 1,
        _ => return Err(Error::Corruption(format!("object at {} has invalid magic", reference.offset))),
    };
    let version = d.u16()?;
    if version != format_version { return Err(Error::Corruption(format!("object version {version} disagrees with magic"))); }
    let _flags = d.u16()?;
    let header_len = d.u32()? as u64;
    let total_len = d.u64()?;
    let generation = d.u64()?;
    let payload_len = d.u64()?;
    let child_count = d.u32()? as usize;
    let body_checksum = d.u32()?;
    let recorded_offset = d.u64()?;
    let header_checksum = d.u32()?;
    let _reserved = d.u32()?;
    if header_len != OBJECT_HEADER_LEN || total_len < header_len || total_len > extent_len || total_len % CACHE_LINE != 0 {
        return Err(Error::Corruption(format!("object at {} has invalid lengths", reference.offset)));
    }
    if generation != reference.generation {
        return Err(Error::StaleReference { offset: reference.offset, expected: reference.generation, actual: generation });
    }
    if recorded_offset != reference.offset {
        return Err(Error::Corruption(format!("object moved: stored offset {recorded_offset}, actual {}", reference.offset)));
    }
    if child_count > MAX_CHILDREN { return Err(Error::Corruption("object has too many child references".into())); }
    let prefix_len = 56;
    if checksum(&header[..prefix_len]) != header_checksum {
        return Err(Error::Corruption(format!("object header checksum mismatch at {}", reference.offset)));
    }
    let refs_len = child_count.checked_mul(16).ok_or(Error::LimitExceeded("object child bytes"))?;
    let body_len = refs_len.checked_add(payload_len as usize).ok_or(Error::LimitExceeded("object body bytes"))?;
    if OBJECT_HEADER_LEN as usize + body_len > total_len as usize {
        return Err(Error::Corruption(format!("object body exceeds record at {}", reference.offset)));
    }
    let all = read_all(total_len)?;
    let body = &all[OBJECT_HEADER_LEN as usize..OBJECT_HEADER_LEN as usize + body_len];
    if checksum(body) != body_checksum {
        return Err(Error::Corruption(format!("object body checksum mismatch at {}", reference.offset)));
    }
    let mut body_decoder = Decoder::new(body);
    let mut children = Vec::with_capacity(child_count);
    for _ in 0..child_count {
        let child = ObjectRef { offset: body_decoder.u64()?, generation: body_decoder.u64()? };
        ObjectRef::new(child.offset, child.generation)?;
        children.push(child);
    }
    let payload = body_decoder.take(payload_len as usize)?.to_vec();
    Ok(Object { reference, children, payload, encoded_len: total_len, format_version })
}

