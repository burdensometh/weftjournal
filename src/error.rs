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
    UnknownScope(String),
    DuplicateScope(String),
    InvalidScope(u16),
    QuotaExceeded { scope: String, requested: u64, used: u64, limit: u64 },
    Conflict { expected_epoch: u64, actual_epoch: u64 },
    StalePlan { planned_epoch: u64, actual_epoch: u64 },
    InjectedCrash(String),
    TransactionClosed,
    StorePoisoned,
    LimitExceeded(&'static str),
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
            Error::UnknownScope(name) => write!(f, "unknown scope {name:?}"),
            Error::DuplicateScope(name) => write!(f, "scope {name:?} already exists"),
            Error::InvalidScope(id) => write!(f, "invalid scope identifier {id}"),
            Error::QuotaExceeded { scope, requested, used, limit } => write!(
                f,
                "scope {scope:?} quota exhausted: requested {requested} bytes, {used} of {limit} already used"
            ),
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

