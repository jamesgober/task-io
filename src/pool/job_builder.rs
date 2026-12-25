//! `JobBuilder`: one job with options (API.md, Tier 2).

use std::fmt;
use std::time::{Duration, SystemTime};

use crate::error::SubmitError;
use crate::job::JobId;
use crate::pool::{KEY_LIMIT, Opts, Pool};

/// When the job becomes due.
#[derive(Clone, Copy, Debug)]
enum When {
    Now,
    After(Duration),
    At(SystemTime),
}

/// One job with options, from [`Pool::job`]: a lane, a deadline, a delay
/// or a wall-clock time, and an attempt limit. Nothing is submitted until
/// [`submit`](Self::submit) or [`try_submit`](Self::try_submit).
///
/// A job with options and a payload of up to 48 bytes carries them in its
/// ring cell, at the cost of one clock read for a deadline. A larger
/// payload goes outside the cell with its options, as a payload over 64
/// bytes always does: one allocation and one short lock on submit, and
/// again when a worker takes it.
///
/// A lane rides in the job's header, so it costs no clock read and no room
/// in the cell. Tenants and idempotency keys join the builder with tenant
/// quotas and the dedupe window (`docs/API.md`).
///
/// ```
/// # use std::time::Duration;
/// use task_io::{Job, Pool};
/// let pool = Pool::builder().workers(1..=1).build()?;
/// pool.register("charge_card", |_: &Job| Ok(()))?;
/// let id = pool
///     .job("charge_card", b"order-1042")
///     .deadline(Duration::from_secs(5))
///     .max_attempts(3)
///     .submit()?;
/// println!("submitted {id}");
/// # pool.shutdown(Duration::from_secs(5))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use = "a JobBuilder does nothing until `submit` or `try_submit`"]
pub struct JobBuilder<'a> {
    pool: &'a Pool,
    name: &'a str,
    payload: &'a [u8],
    when: When,
    opts: Opts,
    /// A lane name the pool does not have, reported by `submit`.
    unknown_lane: Option<String>,
    /// The length of a key that was refused, reported by `send`.
    bad_key: Option<usize>,
}

impl<'a> JobBuilder<'a> {
    pub(crate) fn new(pool: &'a Pool, name: &'a str, payload: &'a [u8]) -> Self {
        JobBuilder {
            pool,
            name,
            payload,
            when: When::Now,
            opts: Opts::NONE,
            unknown_lane: None,
            bad_key: None,
        }
    }

    /// The lane the job waits in (default `"default"`), one of those
    /// declared with [`Builder::lane`](crate::Builder::lane). Workers share
    /// their time among the lanes by weight. Retries and replays keep it.
    ///
    /// A name the pool does not have makes [`submit`](Self::submit) and
    /// [`try_submit`](Self::try_submit) return
    /// [`SubmitError::UnknownLane`] before anything else is checked.
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool, SubmitError};
    /// let pool = Pool::builder()
    ///     .workers(1..=1)
    ///     .lane("critical", 8)
    ///     .lane("bulk", 1)
    ///     .build()?;
    /// pool.register("charge_card", |job: &Job| {
    ///     assert_eq!(job.lane(), "critical");
    ///     Ok(())
    /// })?;
    /// pool.job("charge_card", b"order-1042").lane("critical").submit()?;
    /// assert!(matches!(
    ///     pool.job("charge_card", b"").lane("urgent").submit(),
    ///     Err(SubmitError::UnknownLane { .. })
    /// ));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn lane(mut self, lane: &str) -> Self {
        match self.pool.shared.lanes.index(lane) {
            Some(i) => {
                self.opts.lane = i;
                self.unknown_lane = None;
            }
            None => {
                self.opts.lane = 0;
                self.unknown_lane = Some(lane.to_string());
            }
        }
        self
    }

    /// How long after it is due the job should be done by. It also bounds
    /// how long [`submit`](Self::submit) waits for room (1 second without
    /// one). The handler reads it as [`Job::deadline`](crate::Job::deadline);
    /// a job whose deadline passes before it runs still runs, and its
    /// handler decides what a late run is worth.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("notify", |job: &Job| {
    ///     assert!(job.deadline().is_some());
    ///     Ok(())
    /// })?;
    /// pool.job("notify", b"").deadline(Duration::from_millis(500)).submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn deadline(mut self, d: Duration) -> Self {
        self.opts.deadline = Some(d);
        self
    }

    /// Runs the job once `d` has passed, never before, as
    /// [`Pool::submit_after`]. Replaces an earlier [`at`](Self::at).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("follow_up", |_: &Job| Ok(()))?;
    /// pool.job("follow_up", b"").after(Duration::from_millis(20)).submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn after(mut self, d: Duration) -> Self {
        self.when = When::After(d);
        self
    }

    /// Runs the job at wall-clock time `t` or later, never before, as
    /// [`Pool::submit_at`]. Replaces an earlier [`after`](Self::after).
    ///
    /// ```
    /// # use std::time::{Duration, SystemTime};
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("digest", |_: &Job| Ok(()))?;
    /// let t = SystemTime::now() + Duration::from_millis(20);
    /// pool.job("digest", b"").at(t).submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn at(mut self, t: SystemTime) -> Self {
        self.when = When::At(t);
        self
    }

    /// Attempts allowed for this job, the first run included, in place of
    /// the pool's [`RetryPolicy::max_attempts`](crate::RetryPolicy::max_attempts);
    /// backoff and budget still come from the pool's policy. 0 counts as 1:
    /// a job always runs once.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Fail, Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("once", |_: &Job| Err(Fail::retry("down")))?;
    /// let id = pool.job("once", b"").max_attempts(1).submit()?;
    /// // No retry: it goes to the dead-letter queue after one attempt.
    /// # let t = std::time::Instant::now();
    /// # while pool.dlq().is_empty() && t.elapsed() < Duration::from_secs(5) {
    /// #     std::thread::sleep(Duration::from_millis(1));
    /// # }
    /// let dead = pool.dlq().list(None, 1);
    /// assert_eq!((dead[0].id, dead[0].attempts.len()), (id, 1));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.opts.max_attempts = n.max(1);
        self
    }

    /// Gives the job an idempotency key, 1 to 128 bytes: while a job with
    /// the same key is in flight, or completed within the pool's dedupe
    /// window ([`Builder::dedupe_window`](crate::Builder::dedupe_window)),
    /// this one is refused with [`SubmitError::Duplicate`] naming that job.
    /// A job that does not complete (dead-lettered, abandoned, refused, or
    /// handed back at shutdown) frees its key. Hash a longer natural key
    /// first. Keys are compared whole, so only the same key refuses a job.
    ///
    /// The key is checked when the job is sent; one out of range makes
    /// `submit` return [`SubmitError::BadKey`]. A keyed job keeps its
    /// payload out of its ring cell, with the key: one allocation and one
    /// short lock more than a plain submit, plus the index's own lock.
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool, SubmitError};
    ///
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("charge", |_: &Job| Ok(()))?;
    /// let first = pool.job("charge", b"order 77").key("order-77").submit()?;
    /// // The same order again, while the first is queued or after it ran.
    /// match pool.job("charge", b"order 77").key("order-77").submit() {
    ///     Err(SubmitError::Duplicate { existing }) => assert_eq!(existing, first),
    ///     other => panic!("{other:?}"),
    /// }
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn key(mut self, key: impl AsRef<[u8]>) -> Self {
        let key = key.as_ref();
        if key.is_empty() || key.len() > KEY_LIMIT {
            self.bad_key = Some(key.len());
            self.opts.key = None;
        } else {
            self.bad_key = None;
            self.opts.key = Some(key.into());
        }
        self
    }

    /// Submits the job. When its lane (or, for a delayed job, the timer) is
    /// full, waits for room up to the job's deadline, or 1 second without
    /// one.
    ///
    /// # Errors
    ///
    /// [`SubmitError::UnknownLane`] for a lane the pool does not have;
    /// [`SubmitError::BadKey`] for a key out of range;
    /// [`SubmitError::Duplicate`] when the key is taken; then
    /// as [`Pool::submit`] and [`Pool::submit_after`]:
    /// [`SubmitError::UnknownHandler`], [`SubmitError::TooLarge`],
    /// [`SubmitError::Full`], [`SubmitError::DelayedFull`], or
    /// [`SubmitError::ShuttingDown`].
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("index", |_: &Job| Ok(()))?;
    /// pool.job("index", b"doc-7").submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn submit(self) -> Result<JobId, SubmitError> {
        let wait = self.opts.deadline.unwrap_or(self.pool.shared.submit_wait);
        self.send(Some(wait))
    }

    /// As [`submit`](Self::submit), but never waits for room.
    ///
    /// # Errors
    ///
    /// As [`submit`](Self::submit).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("index", |_: &Job| Ok(()))?;
    /// pool.job("index", b"doc-8").max_attempts(2).try_submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn try_submit(self) -> Result<JobId, SubmitError> {
        self.send(None)
    }

    fn send(self, wait: Option<Duration>) -> Result<JobId, SubmitError> {
        if let Some(lane) = self.unknown_lane {
            return Err(SubmitError::UnknownLane { lane });
        }
        if let Some(len) = self.bad_key {
            return Err(SubmitError::BadKey {
                len,
                limit: KEY_LIMIT,
            });
        }
        let s = &self.pool.shared;
        match self.when {
            When::Now => s.submit_with(self.name, self.payload, wait, self.opts),
            When::After(d) => s.submit_after(self.name, self.payload, d, wait, self.opts),
            When::At(t) => s.submit_at(self.name, self.payload, t, wait, self.opts),
        }
    }
}

impl fmt::Debug for JobBuilder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The payload is left out: it can be sensitive.
        f.debug_struct("JobBuilder")
            .field("name", &self.name)
            .field("payload_len", &self.payload.len())
            .field("lane", &self.pool.shared.lanes.name(self.opts.lane))
            .field("when", &self.when)
            .field("deadline", &self.opts.deadline)
            .field("max_attempts", &self.opts.max_attempts)
            // The key is left out too; only whether there is one.
            .field("keyed", &self.opts.key.is_some())
            .finish()
    }
}
