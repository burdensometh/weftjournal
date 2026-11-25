//! A deterministic file-backed persistence model.
//!
//! Writes first modify a volatile image. `flush_range` copies complete cache
//! lines to the file, while `drain` requests an OS durability barrier.  Fault
//! injection can stop after any persisted line or barrier.  Reopening the file
//! therefore observes a real partial image rather than a mocked return value.

use crate::codec::align_up;
use crate::{Error, Result, CACHE_LINE};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultPlan {
    Never,
    AfterPersistedLines(u64),
    BeforeDrain(u64),
    AfterDrain(u64),
}

impl Default for FaultPlan {
    fn default() -> Self { Self::Never }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistEvent {
    Line { offset: u64 },
    DrainStarted { ordinal: u64 },
    DrainFinished { ordinal: u64 },
}

pub struct Mapping {
    path: PathBuf,
    file: File,
    volatile: Vec<u8>,
    persisted: Vec<u8>,
    dirty: Vec<bool>,
    fault: FaultPlan,
    persisted_lines: u64,
    drains: u64,
    events: Vec<PersistEvent>,
}

impl Mapping {
    pub fn create(path: impl AsRef<Path>, len: u64) -> Result<Self> {
        if len < crate::DATA_START + CACHE_LINE {
            return Err(Error::InvalidFormat("arena is smaller than the metadata and one data line".into()));
        }
        if len % CACHE_LINE != 0 {
            return Err(Error::InvalidFormat("arena size must be a multiple of the cache-line size".into()));
        }
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().read(true).write(true).create_new(true).open(&path)?;
        file.set_len(len)?;
        let bytes = vec![0u8; usize::try_from(len).map_err(|_| Error::LimitExceeded("arena addressable by this process"))?];
        let line_count = usize::try_from(len / CACHE_LINE).unwrap();
        Ok(Self {
            path,
            file,
            volatile: bytes.clone(),
            persisted: bytes,
            dirty: vec![false; line_count],
            fault: FaultPlan::Never,
            persisted_lines: 0,
            drains: 0,
            events: Vec::new(),
        })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len();
        if len < crate::DATA_START + CACHE_LINE || len % CACHE_LINE != 0 {
            return Err(Error::InvalidFormat(format!("invalid arena length {len}")));
        }
        let mut persisted = vec![0u8; usize::try_from(len).map_err(|_| Error::LimitExceeded("arena addressable by this process"))?];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut persisted)?;
        let line_count = persisted.len() / CACHE_LINE as usize;
        Ok(Self {
            path,
            file,
            volatile: persisted.clone(),
            persisted,
            dirty: vec![false; line_count],
            fault: FaultPlan::Never,
            persisted_lines: 0,
            drains: 0,
            events: Vec::new(),
        })
    }

    pub fn path(&self) -> &Path { &self.path }
    pub fn len(&self) -> u64 { self.volatile.len() as u64 }
    pub fn is_empty(&self) -> bool { self.volatile.is_empty() }

    pub fn set_fault_plan(&mut self, plan: FaultPlan) {
        self.fault = plan;
        self.persisted_lines = 0;
        self.drains = 0;
        self.events.clear();
    }

    pub fn fault_plan(&self) -> &FaultPlan { &self.fault }
    pub fn events(&self) -> &[PersistEvent] { &self.events }

    fn checked_range(&self, offset: u64, len: u64) -> Result<std::ops::Range<usize>> {
        let end = offset.checked_add(len).ok_or_else(|| Error::InvalidFormat("address overflow".into()))?;
        if end > self.len() {
            return Err(Error::OutOfSpace { requested: end, available: self.len() });
        }
        Ok(offset as usize..end as usize)
    }

    pub fn read(&self, offset: u64, len: u64) -> Result<&[u8]> {
        let range = self.checked_range(offset, len)?;
        Ok(&self.volatile[range])
    }

    pub fn read_persisted(&self, offset: u64, len: u64) -> Result<&[u8]> {
        let range = self.checked_range(offset, len)?;
        Ok(&self.persisted[range])
    }

    pub fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        let range = self.checked_range(offset, bytes.len() as u64)?;
        self.volatile[range.clone()].copy_from_slice(bytes);
        if !bytes.is_empty() {
            let first = range.start / CACHE_LINE as usize;
            let last = (range.end - 1) / CACHE_LINE as usize;
            self.dirty[first..=last].fill(true);
        }
        Ok(())
    }

    pub fn zero(&mut self, offset: u64, len: u64) -> Result<()> {
        let range = self.checked_range(offset, len)?;
        self.volatile[range.clone()].fill(0);
        if !range.is_empty() {
            let first = range.start / CACHE_LINE as usize;
            let last = (range.end - 1) / CACHE_LINE as usize;
            self.dirty[first..=last].fill(true);
        }
        Ok(())
    }

    pub fn flush_range(&mut self, offset: u64, len: u64) -> Result<u64> {
        if len == 0 { return Ok(0); }
        let end = offset.checked_add(len).ok_or_else(|| Error::InvalidFormat("flush range overflow".into()))?;
        if end > self.len() { return Err(Error::OutOfSpace { requested: end, available: self.len() }); }
        let start_line = offset / CACHE_LINE;
        let end_line = align_up(end, CACHE_LINE)? / CACHE_LINE;
        let mut count = 0;
        for line in start_line..end_line {
            if !self.dirty[line as usize] { continue; }
            if matches!(self.fault, FaultPlan::AfterPersistedLines(n) if self.persisted_lines >= n) {
                return Err(Error::InjectedCrash(format!("before cache line at byte {}", line * CACHE_LINE)));
            }
            let start = (line * CACHE_LINE) as usize;
            let finish = start + CACHE_LINE as usize;
            self.file.seek(SeekFrom::Start(line * CACHE_LINE))?;
            self.file.write_all(&self.volatile[start..finish])?;
            self.persisted[start..finish].copy_from_slice(&self.volatile[start..finish]);
            self.dirty[line as usize] = false;
            self.persisted_lines += 1;
            count += 1;
            self.events.push(PersistEvent::Line { offset: line * CACHE_LINE });
        }
        Ok(count)
    }

    pub fn flush_dirty(&mut self) -> Result<u64> {
        self.flush_range(0, self.len())
    }

    pub fn drain(&mut self) -> Result<()> {
        let ordinal = self.drains + 1;
        self.events.push(PersistEvent::DrainStarted { ordinal });
        if matches!(self.fault, FaultPlan::BeforeDrain(n) if ordinal == n) {
            return Err(Error::InjectedCrash(format!("before persistence drain {ordinal}")));
        }
        self.file.sync_data()?;
        self.drains = ordinal;
        self.events.push(PersistEvent::DrainFinished { ordinal });
        if matches!(self.fault, FaultPlan::AfterDrain(n) if ordinal == n) {
            return Err(Error::InjectedCrash(format!("after persistence drain {ordinal}")));
        }
        Ok(())
    }

    pub fn rollback_volatile(&mut self) {
        self.volatile.copy_from_slice(&self.persisted);
        self.dirty.fill(false);
    }

    pub fn durable_bytes(&self) -> &[u8] { &self.persisted }
}

