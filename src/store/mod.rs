//! The `Store` seam: where every job state change goes (PLAN D-005), shaped
//! for in-process, durable, remote, and shared backends alike (D-032, D-035,
//! ARCHITECTURE 2.1 and 8.1).
//!
//! Every call can fail, every value crosses as owned data, ids, tokens, and
//! owners are opaque, lanes are named, and every call returns within the
//! store's own `call_timeout`. The contract each implementation keeps is in
//! ARCHITECTURE 8.1, and [`conformance`] checks it; [`ReferenceStore`] is
//! the contract written out plainly, for tests and as the suite's oracle.

pub mod conformance;
mod model;

pub use model::ReferenceStore;

use std::time::Duration;

use crate::error::StoreError;
use crate::job::JobId;

/// The pool that holds a lease: its random 8-byte instance id.
///
/// ```
/// use task_io::store::Owner;
///
/// assert_eq!(Owner::from_u64(7).to_u64(), 7);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Owner(u64);

impl Owner {
    /// An owner from the 8 bytes a store kept.
    pub fn from_u64(v: u64) -> Owner {
        Owner(v)
    }

    /// The owner as 8 bytes, for a store to keep.
    pub fn to_u64(self) -> u64 {
        self.0
    }
}

/// A lease's fencing token. Opaque; it only grows within a store, across
/// restarts too, so a result from a worker whose lease moved is always
/// stale.
///
/// ```
/// use task_io::store::Token;
///
/// assert!(Token::from_u64(2) > Token::from_u64(1));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Token(u64);

impl Token {
    /// A token from the 8 bytes a store kept.
    pub fn from_u64(v: u64) -> Token {
        Token(v)
    }

    /// The token as 8 bytes, for a store to keep.
    pub fn to_u64(self) -> u64 {
        self.0
    }
}

/// A lease taken together with a `Put`: the job is leased to `owner` until
/// `until_ms` as soon as it is stored (ARCHITECTURE 2.1).
///
/// ```
/// use task_io::store::{Grant, Owner};
///
/// let g = Grant { owner: Owner::from_u64(1), until_ms: 30_000 };
/// assert_eq!(g.until_ms, 30_000);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grant {
    /// The pool the job is leased to.
    pub owner: Owner,
    /// When the lease lapses, in wall-clock ms since the Unix epoch.
    pub until_ms: u64,
}

/// A job as a store keeps it.
///
/// ```
/// use task_io::JobId;
/// use task_io::store::JobRecord;
///
/// let r = JobRecord::new(JobId::from_bytes([1; 16]), "send_email", "default", b"hi".to_vec());
/// assert_eq!(r.max_attempts, 10);
/// assert_eq!(r.attempts, 0);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRecord {
    /// The job's id.
    pub id: JobId,
    /// The handler's registered name.
    pub handler: String,
    /// The lane's name.
    pub lane: String,
    /// The idempotency key, if any.
    pub key: Option<Vec<u8>>,
    /// The payload, never changed by the pipeline.
    pub payload: Vec<u8>,
    /// When the job is due, in wall-clock ms since the Unix epoch; 0 = now.
    pub due_ms: u64,
    /// Attempts so far (counted when the job is leased).
    pub attempts: u32,
    /// Attempts allowed in all, the first run included.
    pub max_attempts: u32,
    /// The tenant, if any.
    pub tenant: Option<String>,
}

impl JobRecord {
    /// A record due now, with no key or tenant and the default 10 attempts.
    pub fn new(id: JobId, handler: &str, lane: &str, payload: Vec<u8>) -> JobRecord {
        JobRecord {
            id,
            handler: handler.to_owned(),
            lane: lane.to_owned(),
            key: None,
            payload,
            due_ms: 0,
            attempts: 0,
            max_attempts: 10,
            tenant: None,
        }
    }

    /// The bytes this record holds, for a store's size limit.
    pub fn size(&self) -> usize {
        self.handler.len()
            + self.lane.len()
            + self.key.as_ref().map_or(0, Vec::len)
            + self.payload.len()
            + self.tenant.as_ref().map_or(0, String::len)
    }
}

/// One job state change, applied by [`Store::apply`].
///
/// ```
/// use task_io::JobId;
/// use task_io::store::{JobRecord, Transition};
///
/// let t = Transition::Put {
///     record: JobRecord::new(JobId::from_bytes([1; 16]), "h", "default", vec![]),
///     lease: None,
/// };
/// assert!(matches!(t, Transition::Put { .. }));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transition {
    /// Adds a job: pending (or delayed until `due_ms`), or leased to `lease`'s
    /// owner at once. A second `Put` of the same id returns `Duplicate`.
    Put {
        /// The job.
        record: JobRecord,
        /// A lease to take with it, if any.
        lease: Option<Grant>,
    },
    /// The handler succeeded.
    Complete {
        /// The job.
        id: JobId,
        /// The lease's token.
        token: Token,
    },
    /// A temporary failure: back to pending at `at_ms`.
    Retry {
        /// The job.
        id: JobId,
        /// The lease's token.
        token: Token,
        /// When the job is due again, wall-clock ms.
        at_ms: u64,
        /// Why it failed.
        reason: String,
    },
    /// A permanent failure, or attempts used up: into the dead-letter queue.
    DeadLetter {
        /// The job.
        id: JobId,
        /// The lease's token.
        token: Token,
        /// Why.
        reason: String,
    },
    /// Controller repair: the lease is taken back, the job is pending again
    /// (or dead-lettered if its attempts are used up).
    Expire {
        /// The job.
        id: JobId,
        /// The lease's token.
        token: Token,
    },
    /// A long handler moves its lease's lapse time.
    Extend {
        /// The job.
        id: JobId,
        /// The lease's token.
        token: Token,
        /// The new lapse time, wall-clock ms.
        until_ms: u64,
    },
    /// Removes a job that has not been leased.
    Cancel {
        /// The job.
        id: JobId,
    },
    /// A dead-lettered job back to pending as a fresh job, its history kept.
    Replay {
        /// The dead job.
        id: JobId,
        /// The id of the fresh job.
        new_id: JobId,
    },
    /// Removes a dead-lettered job.
    Discard {
        /// The dead job.
        id: JobId,
    },
}

/// What happened to one transition.
///
/// ```
/// use task_io::store::Outcome;
///
/// assert_eq!(Outcome::Applied, Outcome::Applied);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// Applied.
    Applied,
    /// A `Put` with a lease: applied, and leased with this token.
    Leased {
        /// The new lease's token.
        token: Token,
    },
    /// The token is no longer the job's current one: the lease moved.
    Stale,
    /// A `Put` whose id, or whose key inside the dedupe window, is taken.
    Duplicate {
        /// The job that holds it.
        existing: JobId,
    },
    /// No such job.
    NotFound,
    /// The store is at its job limit.
    Full,
    /// Not allowed from the job's state (or a record past the size limit).
    Illegal,
}

/// A job a lease handed out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leased {
    /// The job, with its attempt counted.
    pub record: JobRecord,
    /// The lease's token.
    pub token: Token,
}

/// One failed attempt in a job's history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
    /// Which attempt (1 for the first run).
    pub attempt: u32,
    /// When it was recorded, wall-clock ms.
    pub at_ms: u64,
    /// Why it failed.
    pub reason: String,
}

/// A dead-lettered job, for [`Store::dead`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadJob {
    /// The job's id.
    pub id: JobId,
    /// The handler's name.
    pub name: String,
    /// Every failed attempt, oldest first.
    pub attempts: Vec<Attempt>,
    /// The last reason.
    pub final_reason: String,
}

/// What a recovery found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Non-terminal jobs passed to the callback.
    pub jobs: u64,
    /// Of those, the owner's leases returned to pending.
    pub returned: u64,
}

/// The limits a store enforces, and whether pools share it.
///
/// ```
/// use task_io::store::StoreLimits;
///
/// assert!(!StoreLimits::DEFAULT.shared);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreLimits {
    /// Non-terminal jobs held at most.
    pub max_jobs: usize,
    /// Bytes per record at most ([`JobRecord::size`]).
    pub max_record_bytes: usize,
    /// How long a completed job's key stays taken.
    pub dedupe_window: Duration,
    /// The longest any call takes before it returns `StoreError::Timeout`.
    pub call_timeout: Duration,
    /// Several pools use this store (ARCHITECTURE 2.1).
    pub shared: bool,
}

impl StoreLimits {
    /// 1,048,576 jobs, 1 MiB records, a 24-hour dedupe window, a 5 s call
    /// timeout, not shared.
    pub const DEFAULT: StoreLimits = StoreLimits {
        max_jobs: 1 << 20,
        max_record_bytes: 1 << 20,
        dedupe_window: Duration::from_secs(24 * 3600),
        call_timeout: Duration::from_secs(5),
        shared: false,
    };
}

/// Where every job state change goes. See the module docs and ARCHITECTURE
/// 8.1 for the contract.
pub trait Store: Send + Sync + 'static {
    /// Applies `batch` in order at wall-clock time `now_ms`, writing one
    /// outcome per transition. An `Err` means none of the batch can be
    /// assumed applied, and sending the same batch again must be safe.
    fn apply(
        &self,
        now_ms: u64,
        batch: &[Transition],
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), StoreError>;

    /// Leases up to `max` jobs of `lane` to `owner` until `until_ms`: pending
    /// jobs due at `now_ms`, oldest first, then jobs whose lease lapsed. Each
    /// gets a fresh token and its attempt counted; a lapsed job with no
    /// attempts left is dead-lettered instead.
    fn lease(
        &self,
        lane: &str,
        now_ms: u64,
        max: usize,
        owner: Owner,
        until_ms: u64,
        out: &mut Vec<Leased>,
    ) -> Result<(), StoreError>;

    /// After a restart: passes every non-terminal job to `each`, with
    /// `owner`'s leases returned to pending first.
    fn recover(
        &self,
        owner: Owner,
        each: &mut dyn FnMut(JobRecord),
    ) -> Result<RecoveryReport, StoreError>;

    /// Dead-lettered jobs after `after` (exclusive), oldest first, up to
    /// `limit`.
    fn dead(
        &self,
        after: Option<JobId>,
        limit: usize,
        out: &mut Vec<DeadJob>,
    ) -> Result<(), StoreError>;

    /// Asks to be told when `lane` may have new work. A store that cannot
    /// returns `false` and is polled instead.
    fn watch(&self, lane: &str, notify: Box<dyn Fn() + Send + Sync>) -> bool {
        let _ = (lane, notify);
        false
    }

    /// The limits this store enforces.
    fn limits(&self) -> StoreLimits;
}
