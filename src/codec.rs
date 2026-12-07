use crate::{Error, Result};

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    // IEEE CRC-32, written without a dependency so frozen images remain easy
    // to build in an offline container.
    let mut crc = 0xffff_ffffu32;
    for &byte in bytes {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

pub(crate) fn align_up(value: u64, alignment: u64) -> Result<u64> {
    if alignment == 0 || !alignment.is_power_of_two() {
        return Err(Error::InvalidFormat("alignment must be a power of two".into()));
    }
    value
        .checked_add(alignment - 1)
        .map(|v| v & !(alignment - 1))
        .ok_or_else(|| Error::InvalidFormat("aligned length overflow".into()))
}

#[derive(Default)]
pub(crate) struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    pub(crate) fn new() -> Self { Self::default() }
    pub(crate) fn put_u8(&mut self, v: u8) { self.bytes.push(v); }
    pub(crate) fn put_u16(&mut self, v: u16) { self.bytes.extend_from_slice(&v.to_le_bytes()); }
    pub(crate) fn put_u32(&mut self, v: u32) { self.bytes.extend_from_slice(&v.to_le_bytes()); }
    pub(crate) fn put_u64(&mut self, v: u64) { self.bytes.extend_from_slice(&v.to_le_bytes()); }
    pub(crate) fn put_bytes(&mut self, v: &[u8]) { self.bytes.extend_from_slice(v); }
    pub(crate) fn len(&self) -> usize { self.bytes.len() }
    pub(crate) fn into_vec(self) -> Vec<u8> { self.bytes }
}

pub(crate) struct Decoder<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self { Self { bytes, pos: 0 } }
    #[allow(dead_code)]
    pub(crate) fn position(&self) -> usize { self.pos }
    #[allow(dead_code)]
    pub(crate) fn remaining(&self) -> usize { self.bytes.len().saturating_sub(self.pos) }
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(len).ok_or_else(|| Error::Corruption("decoder overflow".into()))?;
        if end > self.bytes.len() {
            return Err(Error::Corruption(format!("record truncated at {} while reading {len} bytes", self.pos)));
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    pub(crate) fn u8(&mut self) -> Result<u8> { Ok(self.take(1)?[0]) }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
}

