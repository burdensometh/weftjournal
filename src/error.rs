use std::fmt::{Display, Formatter};
use std::io;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    InvalidFormat(String),
    Corruption(String),
    OutOfSpace { requested: u64, available: u64 },
    InvalidReference { offset: u64, generation: u64 },
    StaleReference { offset: u64, expected: u64, actual: u64 },
    UnknownRoot(String),
    Conflict { expected_epoch: u64, actual_epoch: u64 },
    StalePlan { planned_epoch: u64, actual_epoch: u64 },
    InjectedCrash(String),
    TransactionClosed,
    StorePoisoned,
    LimitExceeded(&'static str),
    BatchDuplicateSeq { seq: u64 },
    BatchMissingSeq { batch_id: String, seq: u64 },
    BatchDuplicateRoot { name: String },
    BatchIdConflict { batch_id: String },
    BatchEmpty,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(err) => write!(f, "I/O error: {err}"),
            Error::InvalidFormat(msg) => write!(f, "invalid format: {msg}"),
            Error::Corruption(msg) => write!(f, "corruption: {msg}"),
            Error::OutOfSpace { requested, available } => {
                write!(f, "out of space: requested {requested} bytes, {available} available")
            }
            Error::InvalidReference { offset, generation } => {
                write!(f, "invalid object reference {offset}@{generation}")
            }
            Error::StaleReference { offset, expected, actual } => write!(
                f,
                "stale object reference at {offset}: expected generation {expected}, current generation is {actual}"
            ),
            Error::UnknownRoot(name) => write!(f, "unknown root {name:?}"),
            Error::Conflict { expected_epoch, actual_epoch } => write!(
                f,
                "checkpoint conflict: expected epoch {expected_epoch}, current epoch is {actual_epoch}"
            ),
            Error::StalePlan { planned_epoch, actual_epoch } => write!(
                f,
                "stale reclaim plan from epoch {planned_epoch}; current epoch is {actual_epoch}"
            ),
            Error::InjectedCrash(point) => write!(f, "injected crash at {point}"),
            Error::TransactionClosed => write!(f, "transaction is already closed"),
            Error::StorePoisoned => write!(f, "store must be reopened after an interrupted commit"),
            Error::LimitExceeded(limit) => write!(f, "format limit exceeded: {limit}"),
            Error::BatchDuplicateSeq { seq } => {
                write!(f, "batch sequence number {seq} is explained by more than one entry")
            }
            Error::BatchMissingSeq { batch_id, seq } => write!(
                f,
                "batch {batch_id:?} references sequence number {seq} which has no entry in the batch"
            ),
            Error::BatchDuplicateRoot { name } => {
                write!(f, "batch declares root name {name:?} more than once")
            }
            Error::BatchIdConflict { batch_id } => write!(
                f,
                "batch id {batch_id:?} was already committed with different content; retry the original batch or use a new id"
            ),
            Error::BatchEmpty => write!(f, "import batch must contain at least one object entry"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Error::Io(value)
    }
}

