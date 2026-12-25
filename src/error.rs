//! Error types. Every one is `#[non_exhaustive]`, implements
//! [`std::error::Error`], carries its cause as the source where it has one,
//! and says in its message what to do.

use std::fmt;
use std::time::Duration;

use crate::job::JobId;

/// Any error a [`Pool`](crate) call can return, for callers that do not need
/// to tell them apart.
///
/// ```
/// use task_io::{Error, SubmitError};
///
/// let e: Error = SubmitError::ShuttingDown.into();
/// assert!(e.to_string().contains("shutting down"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Building the pool failed.
    Build(BuildError),
    /// Registering a handler failed.
    Register(RegisterError),
    /// Submitting a job failed.
    Submit(SubmitError),
    /// Shutting the pool down failed.
    Shutdown(ShutdownError),
    /// The operating system refused a thread or memory.
    Os(std::io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Build(e) => write!(f, "building the pool: {e}"),
            Error::Register(e) => write!(f, "registering a handler: {e}"),
            Error::Submit(e) => write!(f, "submitting a job: {e}"),
            Error::Shutdown(e) => write!(f, "shutting down: {e}"),
            Error::Os(e) => write!(f, "the operating system refused a thread or memory: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Build(e) => Some(e),
            Error::Register(e) => Some(e),
            Error::Submit(e) => Some(e),
            Error::Shutdown(e) => Some(e),
            Error::Os(e) => Some(e),
        }
    }
}

impl From<BuildError> for Error {
    fn from(e: BuildError) -> Self {
        Error::Build(e)
    }
}

impl From<RegisterError> for Error {
    fn from(e: RegisterError) -> Self {
        Error::Register(e)
    }
}

impl From<SubmitError> for Error {
    fn from(e: SubmitError) -> Self {
        Error::Submit(e)
    }
}

impl From<ShutdownError> for Error {
    fn from(e: ShutdownError) -> Self {
        Error::Shutdown(e)
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Os(e)
    }
}

/// Why a job was not accepted.
///
/// ```
/// use task_io::SubmitError;
///
/// let e = SubmitError::TooLarge { size: 70_000, limit: 65_536 };
/// assert!(e.to_string().contains("65536"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum SubmitError {
    /// The lane stayed full until the job's deadline. Wait and retry, or
    /// raise the lane's capacity.
    Full {
        /// The lane that was full.
        lane: String,
    },
    /// The payload is larger than the pool's payload limit.
    TooLarge {
        /// The payload's size in bytes.
        size: usize,
        /// The limit in bytes.
        limit: usize,
    },
    /// No handler is registered under this name.
    UnknownHandler {
        /// The name that was submitted.
        name: String,
    },
    /// The pool has no lane by this name; lanes are declared with
    /// [`Builder::lane`](crate::Builder::lane).
    UnknownLane {
        /// The name that was given.
        lane: String,
    },
    /// The idempotency key is empty or longer than the limit.
    BadKey {
        /// The key's length in bytes.
        len: usize,
        /// The longest key accepted, in bytes.
        limit: usize,
    },
    /// A job with the same idempotency key completed or is in flight within
    /// the dedupe window.
    Duplicate {
        /// The job that holds the key.
        existing: JobId,
    },
    /// The tenant already has its quota of queued jobs.
    Quota {
        /// The tenant.
        tenant: String,
    },
    /// The pool already holds its limit of delayed jobs and retries, and
    /// none fell due before the job's deadline. Wait and retry, or raise
    /// [`Builder::delayed_capacity`](crate::Builder::delayed_capacity).
    DelayedFull {
        /// The limit.
        limit: usize,
    },
    /// The pool is shutting down and accepts no more jobs.
    ShuttingDown,
    /// The store failed; see the cause for whether a retry can help.
    Store(StoreError),
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitError::Full { lane } => write!(
                f,
                "lane {lane:?} stayed full until the job's deadline; retry later or raise its capacity"
            ),
            SubmitError::TooLarge { size, limit } => write!(
                f,
                "payload of {size} bytes is over the limit of {limit} bytes; send a reference instead or raise the limit"
            ),
            SubmitError::UnknownHandler { name } => {
                write!(f, "no handler is registered as {name:?}; register it first")
            }
            SubmitError::UnknownLane { lane } => write!(
                f,
                "the pool has no lane {lane:?}; declare it with Builder::lane"
            ),
            SubmitError::BadKey { len, limit } => write!(
                f,
                "idempotency key of {len} bytes; a key is 1 to {limit} bytes (hash a longer one)"
            ),
            SubmitError::Duplicate { existing } => write!(
                f,
                "a job with this idempotency key is already accepted ({existing}); it was not submitted again"
            ),
            SubmitError::Quota { tenant } => write!(
                f,
                "tenant {tenant:?} has its quota of queued jobs; retry later or raise the quota"
            ),
            SubmitError::DelayedFull { limit } => write!(
                f,
                "the pool already holds {limit} delayed jobs and retries, its limit; retry later or raise delayed_capacity"
            ),
            SubmitError::ShuttingDown => write!(f, "the pool is shutting down and accepts no jobs"),
            SubmitError::Store(e) => write!(f, "the store refused the job: {e}"),
        }
    }
}

impl std::error::Error for SubmitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SubmitError::Store(e) => Some(e),
            _ => None,
        }
    }
}

impl From<StoreError> for SubmitError {
    fn from(e: StoreError) -> Self {
        SubmitError::Store(e)
    }
}

/// Why a handler was not registered.
///
/// ```
/// use task_io::RegisterError;
///
/// let e = RegisterError::InvalidName { name: "bad name".into() };
/// assert!(e.to_string().contains("bad name"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum RegisterError {
    /// A handler is already registered under this name; names are never
    /// silently replaced.
    AlreadyRegistered {
        /// The name.
        name: String,
    },
    /// Names are 1 to 64 bytes of `[a-zA-Z0-9_.-]`.
    InvalidName {
        /// The name that was refused.
        name: String,
    },
    /// Isolated workers are not available on this platform or build.
    IsolationUnavailable,
    /// The pool holds as many handlers as it can (`limit`); names are looked
    /// up without a lock in a table of fixed size (PLAN D-039).
    TooMany {
        /// The most handlers one pool holds.
        limit: usize,
    },
}

impl fmt::Display for RegisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RegisterError::AlreadyRegistered { name } => write!(
                f,
                "a handler is already registered as {name:?}; names are never replaced"
            ),
            RegisterError::InvalidName { name } => write!(
                f,
                "handler name {name:?} is invalid; use 1 to 64 bytes of letters, digits, '_', '.', or '-'"
            ),
            RegisterError::IsolationUnavailable => write!(
                f,
                "isolated workers are not available here; register the handler normally"
            ),
            RegisterError::TooMany { limit } => write!(
                f,
                "the pool already holds {limit} handlers, the most it takes; route several kinds of job through one handler"
            ),
        }
    }
}

impl std::error::Error for RegisterError {}

/// Why a cron schedule was refused or not found.
///
/// ```
/// use task_io::CronError;
///
/// let e = CronError::Parse { at: 3, reason: "expected a number" };
/// assert!(e.to_string().contains("byte 3"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum CronError {
    /// The expression does not parse.
    Parse {
        /// The byte offset of the problem.
        at: usize,
        /// What was expected there.
        reason: &'static str,
    },
    /// The expression parses but can never fire (for example the 30th of
    /// February).
    NeverFires,
    /// No schedule has this id.
    UnknownSchedule,
    /// The pool already holds `limit` schedules, the most it takes.
    TooMany {
        /// The most schedules one pool holds.
        limit: usize,
    },
    /// The schedule's jobs could not be submitted: its handler is not
    /// registered, its payload is over the limit, or the pool is shutting
    /// down.
    Submit(SubmitError),
}

impl fmt::Display for CronError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CronError::Parse { at, reason } => {
                write!(f, "cron expression invalid at byte {at}: {reason}")
            }
            CronError::NeverFires => write!(f, "cron expression can never fire; check its fields"),
            CronError::UnknownSchedule => write!(f, "no schedule has this id"),
            CronError::TooMany { limit } => write!(
                f,
                "the pool already holds {limit} schedules, the most it takes; remove one with `unschedule` first"
            ),
            CronError::Submit(e) => write!(f, "the schedule was refused: {e}"),
        }
    }
}

impl std::error::Error for CronError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CronError::Submit(e) => Some(e),
            _ => None,
        }
    }
}

/// Why a job could not be cancelled.
///
/// ```
/// use task_io::CancelError;
///
/// assert!(CancelError::UnknownJob.to_string().contains("no job"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum CancelError {
    /// No job has this id in the store.
    UnknownJob,
    /// The store failed.
    Store(StoreError),
}

impl fmt::Display for CancelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CancelError::UnknownJob => write!(f, "no job has this id"),
            CancelError::Store(e) => write!(f, "the store failed: {e}"),
        }
    }
}

impl std::error::Error for CancelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CancelError::Store(e) => Some(e),
            CancelError::UnknownJob => None,
        }
    }
}

/// Why [`Pool::abandon`](crate::Pool::abandon) did nothing.
///
/// ```
/// use task_io::AbandonError;
///
/// assert!(AbandonError::NotRunning.to_string().contains("not running"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AbandonError {
    /// No worker is running a job with this id: it has not started yet,
    /// has already finished, or never existed.
    NotRunning,
}

impl fmt::Display for AbandonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AbandonError::NotRunning => write!(
                f,
                "the job is not running: it has not started, has finished, or does not exist"
            ),
        }
    }
}

impl std::error::Error for AbandonError {}

/// Why a job's lease could not be extended.
///
/// ```
/// use task_io::LeaseError;
///
/// assert!(LeaseError::Expired.to_string().contains("stop"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum LeaseError {
    /// The lease already moved to another worker; stop and return, the
    /// result will not be committed.
    Expired,
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LeaseError::Expired => write!(
                f,
                "the lease moved to another worker; stop and return, this result will not be committed"
            ),
        }
    }
}

impl std::error::Error for LeaseError {}

/// Why a dead-lettered job could not be replayed or discarded.
///
/// ```
/// use task_io::ReplayError;
///
/// assert!(ReplayError::NotInDlq.to_string().contains("dead-letter"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum ReplayError {
    /// The job is not in the dead-letter queue.
    NotInDlq,
    /// The store failed.
    Store(StoreError),
    /// The job could not be submitted again (its lane is full, the pool is
    /// shutting down, or its handler is gone); it stays in the dead-letter
    /// queue.
    Submit(SubmitError),
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplayError::NotInDlq => write!(f, "the job is not in the dead-letter queue"),
            ReplayError::Store(e) => write!(f, "the store failed: {e}"),
            ReplayError::Submit(e) => write!(
                f,
                "the job could not be submitted again and stays in the dead-letter queue: {e}"
            ),
        }
    }
}

impl std::error::Error for ReplayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ReplayError::Store(e) => Some(e),
            ReplayError::Submit(e) => Some(e),
            ReplayError::NotInDlq => None,
        }
    }
}

/// A value refused when the pool was built. Nothing is checked later on the
/// job path.
///
/// ```
/// use task_io::BuildError;
///
/// let e = BuildError::Workers { floor: 8, cap: 4 };
/// assert!(e.to_string().contains("floor 8"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum BuildError {
    /// The worker floor is above the cap, or the cap is zero.
    Workers {
        /// The floor given.
        floor: usize,
        /// The cap given.
        cap: usize,
    },
    /// A lane's weight is zero or above 1,000.
    LaneWeight {
        /// The lane.
        lane: String,
    },
    /// A lane name that is empty, longer than 64 bytes, has a character
    /// other than ASCII letters, digits, and `-_.:`, or was declared twice.
    LaneName {
        /// The name given.
        lane: String,
    },
    /// More lanes than a pool takes, `"default"` included.
    TooManyLanes {
        /// The most lanes a pool takes.
        limit: usize,
    },
    /// A lane capacity of zero, or above 16,777,216.
    LaneCapacity,
    /// A delayed capacity below 1,024 or above 16,777,216.
    DelayedCapacity,
    /// A dedupe capacity above 16,777,216 done keys.
    DedupeCapacity,
    /// A payload limit of zero, or one above what the store accepts.
    PayloadLimit,
    /// A retry policy that cannot work.
    Retries {
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The durable directory cannot be used.
    Durable(std::io::Error),
    /// The operating system refused to start a worker or timer thread.
    Threads(std::io::Error),
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BuildError::Workers { floor, cap } => write!(
                f,
                "workers floor {floor} and cap {cap}: the floor must be at most the cap, and the cap at least 1"
            ),
            BuildError::LaneWeight { lane } => write!(
                f,
                "lane {lane:?} has weight 0 or above 1,000; give it a weight from 1 to 1,000"
            ),
            BuildError::LaneName { lane } => write!(
                f,
                "lane name {lane:?} is empty, over 64 bytes, declared twice, or has a character other than ASCII letters, digits, and -_.:"
            ),
            BuildError::TooManyLanes { limit } => write!(
                f,
                "more than {limit} lanes, \"default\" included; a pool takes at most {limit}"
            ),
            BuildError::LaneCapacity => write!(
                f,
                "lane capacity is 0 or above 16,777,216 jobs; pick one in that range"
            ),
            BuildError::DelayedCapacity => write!(
                f,
                "delayed capacity is below 1,024 or above 16,777,216 jobs; pick one in that range"
            ),
            BuildError::DedupeCapacity => write!(
                f,
                "dedupe capacity is above 16,777,216 keys; pick one up to that"
            ),
            BuildError::PayloadLimit => write!(
                f,
                "payload limit is 0 or above what the store accepts; pick a limit inside the store's"
            ),
            BuildError::Retries { reason } => write!(f, "retry policy refused: {reason}"),
            BuildError::Durable(e) => write!(f, "the durable directory cannot be used: {e}"),
            BuildError::Threads(e) => write!(
                f,
                "the operating system refused to start a pool thread: {e}"
            ),
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BuildError::Durable(e) | BuildError::Threads(e) => Some(e),
            _ => None,
        }
    }
}

/// Why shutdown did not complete cleanly.
///
/// ```
/// use task_io::ShutdownError;
///
/// assert!(ShutdownError::FromHandler.to_string().contains("handler"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum ShutdownError {
    /// `shutdown` was called from inside a handler, which would wait on
    /// itself.
    FromHandler,
    /// The store failed while unstarted jobs were handed back.
    Store(StoreError),
}

impl fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShutdownError::FromHandler => write!(
                f,
                "shutdown was called from inside a handler; call it from outside the pool"
            ),
            ShutdownError::Store(e) => {
                write!(f, "the store failed while jobs were handed back: {e}")
            }
        }
    }
}

impl std::error::Error for ShutdownError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ShutdownError::Store(e) => Some(e),
            ShutdownError::FromHandler => None,
        }
    }
}

/// A store's failure. [`StoreError::is_transient`] says whether task-io
/// retries the call ([`Unavailable`](StoreError::Unavailable) and
/// [`Timeout`](StoreError::Timeout)) or surfaces it.
///
/// ```
/// use task_io::StoreError;
///
/// assert!(StoreError::Timeout.is_transient());
/// assert!(!StoreError::Full.is_transient());
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError {
    /// The backend is unreachable for now (a network error, a failover, a
    /// rate limit). Transient: task-io retries with backoff.
    Unavailable {
        /// How long the backend asked callers to wait, if it said.
        retry_after: Option<Duration>,
    },
    /// The call passed the store's own call timeout. Transient.
    Timeout,
    /// An I/O error that is not known to pass.
    Io(std::io::Error),
    /// A record failed its check.
    Corrupt {
        /// Where, in the store's own terms (an offset or a record number).
        at: u64,
    },
    /// The store is at its job limit.
    Full,
    /// The sealer refused (a tampered record or an unknown key).
    Sealer(String),
    /// A backend-specific failure, treated as permanent.
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl StoreError {
    /// True for failures task-io retries ([`Unavailable`](Self::Unavailable)
    /// and [`Timeout`](Self::Timeout)); false for those it surfaces.
    pub fn is_transient(&self) -> bool {
        matches!(self, StoreError::Unavailable { .. } | StoreError::Timeout)
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Unavailable {
                retry_after: Some(d),
            } => {
                write!(f, "store unavailable for now; retry after {d:?}")
            }
            StoreError::Unavailable { retry_after: None } => {
                write!(f, "store unavailable for now; retry with backoff")
            }
            StoreError::Timeout => write!(f, "store call passed its timeout; retry with backoff"),
            StoreError::Io(e) => write!(f, "store I/O error: {e}"),
            StoreError::Corrupt { at } => write!(f, "store record at {at} failed its check"),
            StoreError::Full => write!(f, "store is at its job limit; drain it or raise the limit"),
            StoreError::Sealer(why) => write!(f, "sealer refused a record: {why}"),
            StoreError::Other(e) => write!(f, "store failed: {e}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Io(e) => Some(e),
            StoreError::Other(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        StoreError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io() -> std::io::Error {
        std::io::Error::other("disk")
    }

    /// Every variant has a message that names what happened, and every
    /// variant with a cause exposes it as the source.
    #[test]
    fn every_variant_says_what_happened_and_keeps_its_cause() {
        let id = JobId::from_bytes([7; 16]);
        let cases: Vec<(Box<dyn std::error::Error>, &str, bool)> = vec![
            (
                Box::new(Error::Build(BuildError::LaneCapacity)),
                "building",
                true,
            ),
            (
                Box::new(Error::Register(RegisterError::IsolationUnavailable)),
                "registering",
                true,
            ),
            (
                Box::new(Error::Submit(SubmitError::ShuttingDown)),
                "submitting",
                true,
            ),
            (
                Box::new(Error::Shutdown(ShutdownError::FromHandler)),
                "shutting",
                true,
            ),
            (Box::new(Error::Os(io())), "operating system", true),
            (
                Box::new(SubmitError::Full { lane: "a".into() }),
                "full",
                false,
            ),
            (
                Box::new(SubmitError::TooLarge { size: 2, limit: 1 }),
                "over the limit",
                false,
            ),
            (
                Box::new(SubmitError::UnknownHandler { name: "x".into() }),
                "register it",
                false,
            ),
            (
                Box::new(SubmitError::UnknownLane { lane: "x".into() }),
                "declare it",
                false,
            ),
            (
                Box::new(SubmitError::Duplicate { existing: id }),
                "idempotency",
                false,
            ),
            (
                Box::new(SubmitError::Quota { tenant: "t".into() }),
                "quota",
                false,
            ),
            (
                Box::new(SubmitError::DelayedFull { limit: 1024 }),
                "delayed_capacity",
                false,
            ),
            (Box::new(SubmitError::ShuttingDown), "shutting down", false),
            (
                Box::new(SubmitError::Store(StoreError::Full)),
                "store",
                true,
            ),
            (
                Box::new(RegisterError::AlreadyRegistered { name: "x".into() }),
                "never replaced",
                false,
            ),
            (
                Box::new(RegisterError::InvalidName { name: "x".into() }),
                "invalid",
                false,
            ),
            (
                Box::new(RegisterError::IsolationUnavailable),
                "isolated",
                false,
            ),
            (
                Box::new(RegisterError::TooMany { limit: 1024 }),
                "1024 handlers",
                false,
            ),
            (
                Box::new(CronError::Parse { at: 1, reason: "r" }),
                "byte 1",
                false,
            ),
            (Box::new(CronError::NeverFires), "never fire", false),
            (Box::new(CronError::UnknownSchedule), "schedule", false),
            (
                Box::new(CronError::TooMany { limit: 65_536 }),
                "65536 schedules",
                false,
            ),
            (
                Box::new(CronError::Submit(SubmitError::ShuttingDown)),
                "schedule was refused",
                true,
            ),
            (Box::new(CancelError::UnknownJob), "no job", false),
            (Box::new(AbandonError::NotRunning), "not running", false),
            (
                Box::new(CancelError::Store(StoreError::Timeout)),
                "store",
                true,
            ),
            (Box::new(LeaseError::Expired), "lease moved", false),
            (
                Box::new(ReplayError::Submit(SubmitError::ShuttingDown)),
                "stays in the dead-letter",
                true,
            ),
            (Box::new(ReplayError::NotInDlq), "dead-letter", false),
            (
                Box::new(ReplayError::Store(StoreError::Full)),
                "store",
                true,
            ),
            (
                Box::new(BuildError::Workers { floor: 2, cap: 1 }),
                "floor 2",
                false,
            ),
            (
                Box::new(BuildError::LaneWeight { lane: "l".into() }),
                "weight 0",
                false,
            ),
            (
                Box::new(BuildError::LaneName { lane: "a b".into() }),
                "declared twice",
                false,
            ),
            (
                Box::new(BuildError::TooManyLanes { limit: 64 }),
                "at most 64",
                false,
            ),
            (
                Box::new(BuildError::LaneCapacity),
                "lane capacity is 0",
                false,
            ),
            (
                Box::new(BuildError::DelayedCapacity),
                "delayed capacity is below",
                false,
            ),
            (Box::new(BuildError::PayloadLimit), "payload limit", false),
            (
                Box::new(BuildError::DedupeCapacity),
                "dedupe capacity",
                false,
            ),
            (
                Box::new(SubmitError::BadKey { len: 0, limit: 128 }),
                "1 to 128 bytes",
                false,
            ),
            (
                Box::new(BuildError::Retries { reason: "r" }),
                "retry policy",
                false,
            ),
            (Box::new(BuildError::Durable(io())), "durable", true),
            (Box::new(BuildError::Threads(io())), "thread", true),
            (
                Box::new(ShutdownError::FromHandler),
                "inside a handler",
                false,
            ),
            (
                Box::new(ShutdownError::Store(StoreError::Full)),
                "handed back",
                true,
            ),
            (
                Box::new(StoreError::Unavailable {
                    retry_after: Some(Duration::from_millis(5)),
                }),
                "retry after",
                false,
            ),
            (
                Box::new(StoreError::Unavailable { retry_after: None }),
                "backoff",
                false,
            ),
            (Box::new(StoreError::Timeout), "timeout", false),
            (Box::new(StoreError::Io(io())), "I/O", true),
            (Box::new(StoreError::Corrupt { at: 9 }), "at 9", false),
            (Box::new(StoreError::Full), "job limit", false),
            (
                Box::new(StoreError::Sealer("tampered".into())),
                "tampered",
                false,
            ),
            (
                Box::new(StoreError::Other(Box::new(io()))),
                "store failed",
                true,
            ),
        ];
        for (e, needle, has_source) in cases {
            let msg = e.to_string();
            assert!(msg.contains(needle), "{msg:?} lacks {needle:?}");
            assert_eq!(e.source().is_some(), has_source, "{msg:?}");
        }
    }

    #[test]
    fn only_unavailable_and_timeout_are_transient() {
        assert!(StoreError::Unavailable { retry_after: None }.is_transient());
        assert!(StoreError::Timeout.is_transient());
        for e in [
            StoreError::Io(io()),
            StoreError::Corrupt { at: 0 },
            StoreError::Full,
            StoreError::Sealer(String::new()),
            StoreError::Other(Box::new(io())),
        ] {
            assert!(!e.is_transient(), "{e}");
        }
    }

    #[test]
    fn conversions_keep_the_inner_error() {
        let e: Error = BuildError::LaneCapacity.into();
        assert!(matches!(e, Error::Build(BuildError::LaneCapacity)));
        let e: Error = RegisterError::IsolationUnavailable.into();
        assert!(matches!(e, Error::Register(_)));
        let e: Error = SubmitError::ShuttingDown.into();
        assert!(matches!(e, Error::Submit(SubmitError::ShuttingDown)));
        let e: Error = ShutdownError::FromHandler.into();
        assert!(matches!(e, Error::Shutdown(_)));
        let e: Error = io().into();
        assert!(matches!(e, Error::Os(_)));
        let e: SubmitError = StoreError::Full.into();
        assert!(matches!(e, SubmitError::Store(StoreError::Full)));
        let e: StoreError = io().into();
        assert!(matches!(e, StoreError::Io(_)));
    }
}
