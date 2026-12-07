use crate::object::ObjectRef;
use std::fmt::{Display, Formatter};
use std::io;

/// Why a pinned read view can no longer resolve a named identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewInvalidationKind {
    /// The offset still holds a record, but its generation is newer than the
    /// one pinned by the view's epoch (the extent was reclaimed and reused).
    GenerationSuperseded { expected_generation: u64, actual_generation: u64 },
    /// The bytes at the pinned offset no longer decode as the original record
    /// (the header/body checksum or magic failed, typically because an
    /// uncooperative writer reclaimed and overwrote the line).
    RecordOverwritten,
    /// The requested reference is not present in the allocation table frozen
    /// for the view's epoch.
    IdentityOutsideEpoch,
}

/// Structured report of the exact identity that a read view could not serve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewInvalidation {
    /// Handle id of the affected view.
    pub view_id: u64,
    /// Epoch the view is pinned to.
    pub view_epoch: u64,
    /// The concrete `(offset, generation)` identity that failed.
    pub reference: ObjectRef,
    /// Root name the read was issued through, when the failure came from a
    /// named root lookup.
    pub root: Option<String>,
    pub kind: ViewInvalidationKind,
    /// Human-readable detail from the underlying decode/check.
    pub detail: String,
}

impl Display for ViewInvalidation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "read view {} pinned at epoch {} cannot read {} (root {}): {:?}; {}",
            self.view_id,
            self.view_epoch,
            self.reference,
            self.root.as_deref().unwrap_or("<anonymous>"),
            self.kind,
            self.detail,
        )
    }
}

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
    /// A pinned read view could not continue serving a specific identity.
    ViewInvalidated(ViewInvalidation),
    /// A read view was closed and must not be used anymore.
    ViewClosed { view_id: u64, epoch: u64, reference: Option<ObjectRef> },
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Returns the structured view-invalidation report when this error is one.
    pub fn view_invalidation(&self) -> Option<&ViewInvalidation> {
        match self {
            Error::ViewInvalidated(report) => Some(report),
            _ => None,
        }
    }

    /// The object identity named by this error, for every variant that carries
    /// one (stale/invalid references, view invalidation, closed-view reads).
    pub fn invalidated_reference(&self) -> Option<ObjectRef> {
        match self {
            Error::InvalidReference { offset, generation }
            | Error::StaleReference { offset, expected: generation, .. } => {
                ObjectRef::new(*offset, *generation).ok()
            }
            Error::ViewInvalidated(report) => Some(report.reference),
            Error::ViewClosed { reference, .. } => *reference,
            _ => None,
        }
    }
}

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
            Error::ViewInvalidated(report) => write!(f, "{report}"),
            Error::ViewClosed { view_id, epoch, reference } => match reference {
                Some(reference) => write!(
                    f,
                    "read view {view_id} pinned at epoch {epoch} is closed; cannot read {reference}"
                ),
                None => write!(f, "read view {view_id} pinned at epoch {epoch} is closed"),
            },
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

