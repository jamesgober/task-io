//! `Builder`: every setting checked once, at `build`.

use std::ops::RangeInclusive;
use std::time::Duration;

use crate::error::BuildError;
use crate::pool::{Pool, lane};
use crate::retry::RetryPolicy;

/// The largest lane capacity `build` accepts: a lane's ring is allocated up
/// front (96 bytes a job), so this bounds one lane at 1.5 GiB.
pub(crate) const MAX_LANE_CAPACITY: usize = 1 << 24;
/// The largest payload limit `build` accepts.
pub(crate) const MAX_PAYLOAD_LIMIT: usize = 1 << 30;
/// The smallest delayed capacity `build` accepts: room for the intake's
/// 16 rings and a wheel beside them.
pub(crate) const MIN_DELAYED_CAPACITY: usize = 1024;
/// The largest delayed capacity `build` accepts.
pub(crate) const MAX_DELAYED_CAPACITY: usize = 1 << 24;
/// How long a completed idempotency key is remembered by default: a day of
/// client retries.
const DEFAULT_DEDUPE_WINDOW: Duration = Duration::from_secs(24 * 3_600);
/// Completed keys remembered by default: about 34 MiB at 128-byte keys (an
/// estimate), allocated only as keys arrive.
const DEFAULT_DEDUPE_CAPACITY: usize = 1 << 18;
/// The most completed keys a pool remembers.
const MAX_DEDUPE_CAPACITY: usize = 1 << 24;

/// Settings for a [`Pool`], each with a safe default; [`build`](Self::build)
/// checks them all, so nothing is checked later on the job path.
///
/// ```
/// use std::time::Duration;
/// use task_io::{Pool, RetryPolicy};
///
/// let pool = Pool::builder()
///     .workers(2..=16)
///     .lane_capacity(10_000)
///     .payload_limit(1 << 20)
///     .delayed_capacity(100_000)
///     .retries(RetryPolicy { max_attempts: 5, ..RetryPolicy::DEFAULT })
///     .build()?;
/// # pool.shutdown(Duration::from_secs(5))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
#[must_use = "a builder does nothing until `build` is called"]
pub struct Builder {
    pub(crate) workers: Option<RangeInclusive<usize>>,
    /// Lanes as declared, checked at `build`.
    pub(crate) lanes: Vec<(String, u32)>,
    pub(crate) lane_capacity: usize,
    pub(crate) payload_limit: usize,
    pub(crate) delayed_capacity: usize,
    pub(crate) retries: RetryPolicy,
    pub(crate) dedupe_window: Duration,
    pub(crate) dedupe_capacity: usize,
}

impl Default for Builder {
    fn default() -> Self {
        Builder {
            workers: None,
            lanes: Vec::new(),
            lane_capacity: 65_536,
            payload_limit: 64 * 1024,
            delayed_capacity: 1 << 20,
            retries: RetryPolicy::DEFAULT,
            dedupe_window: DEFAULT_DEDUPE_WINDOW,
            dedupe_capacity: DEFAULT_DEDUPE_CAPACITY,
        }
    }
}

/// Logical CPUs, at least 1.
pub(crate) fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

impl Builder {
    /// The pool's worker count, from a floor to a cap; `n..=n` fixes it.
    /// The default is 1 to 8 times the CPUs, starting at the CPU count.
    ///
    /// Until the controller lands, the pool runs the starting count (the CPU
    /// count, kept within the range) and does not scale.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool};
    /// let pool = Pool::builder().workers(4..=4).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(
    ///     Pool::builder().workers(8..=2).build(),
    ///     Err(BuildError::Workers { floor: 8, cap: 2 })
    /// ));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn workers(mut self, range: RangeInclusive<usize>) -> Self {
        self.workers = Some(range);
        self
    }

    /// Declares a lane: a bounded queue that workers serve in proportion to
    /// its `weight` (1 to 1,000) by deficit round robin. With lanes
    /// `"critical"` at 8 and `"bulk"` at 1, a busy pool runs about eight
    /// critical jobs for each bulk one, and bulk jobs still run: each worker
    /// takes at most `weight` jobs in a row from one lane, so a lane with
    /// work waits at most one round (the other lanes' weights, in jobs, per
    /// worker). An idle lane's share goes to the others. A lane keeps no
    /// credit while it is empty, so it cannot save up a burst.
    ///
    /// Every pool has `"default"`, where a job that names no lane goes,
    /// with weight 1 unless it is declared here. A name is 1 to 64 bytes of
    /// ASCII letters, digits, and `-_.:`. A pool has at most 64 lanes, and
    /// each lane's ring of [`lane_capacity`](Self::lane_capacity) jobs is
    /// allocated at `build` (88 bytes a job, 5.5 MiB a lane at the default).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool};
    /// let pool = Pool::builder()
    ///     .lane("critical", 8)
    ///     .lane("bulk", 1)
    ///     .build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(
    ///     Pool::builder().lane("bulk", 0).build(),
    ///     Err(BuildError::LaneWeight { .. })
    /// ));
    /// assert!(matches!(
    ///     Pool::builder().lane("no spaces", 1).build(),
    ///     Err(BuildError::LaneName { .. })
    /// ));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn lane(mut self, name: &str, weight: u32) -> Self {
        self.lanes.push((name.to_string(), weight));
        self
    }

    /// The most jobs that wait in each lane (default 65,536). A submit that
    /// finds its lane full waits for room until its deadline, then returns
    /// [`SubmitError::Full`](crate::SubmitError::Full). At most 16,777,216.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool};
    /// let pool = Pool::builder().lane_capacity(1_024).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(Pool::builder().lane_capacity(0).build(), Err(BuildError::LaneCapacity)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn lane_capacity(mut self, jobs: usize) -> Self {
        self.lane_capacity = jobs;
        self
    }

    /// The largest payload a submit accepts (default 64 KiB, at most 1 GiB).
    /// Payloads up to 64 bytes ride inside the job with no allocation.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool};
    /// let pool = Pool::builder().payload_limit(1 << 20).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(Pool::builder().payload_limit(0).build(), Err(BuildError::PayloadLimit)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn payload_limit(mut self, bytes: usize) -> Self {
        self.payload_limit = bytes;
        self
    }

    /// The most delayed jobs and retries waiting at once (default
    /// 1,048,576; from 1,024 to 16,777,216). A delayed submit that finds no
    /// room waits until its deadline, then returns
    /// [`SubmitError::DelayedFull`](crate::SubmitError::DelayedFull).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool};
    /// let pool = Pool::builder().delayed_capacity(10_000).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(
    ///     Pool::builder().delayed_capacity(10).build(),
    ///     Err(BuildError::DelayedCapacity)
    /// ));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn delayed_capacity(mut self, jobs: usize) -> Self {
        self.delayed_capacity = jobs;
        self
    }

    /// How temporary failures are retried (default [`RetryPolicy::DEFAULT`]).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{BuildError, Pool, RetryPolicy};
    /// let pool = Pool::builder().retries(RetryPolicy::never()).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// let bad = RetryPolicy { max_attempts: 0, ..RetryPolicy::DEFAULT };
    /// assert!(matches!(Pool::builder().retries(bad).build(), Err(BuildError::Retries { .. })));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn retries(mut self, policy: RetryPolicy) -> Self {
        self.retries = policy;
        self
    }

    /// How long a completed idempotency key refuses a job with the same
    /// key (default 24 hours). A key in flight refuses duplicates until its
    /// job completes, whatever the window; 0 keeps only those.
    ///
    /// ```
    /// # use std::time::Duration;
    /// let pool = task_io::Pool::builder()
    ///     .dedupe_window(Duration::from_secs(3_600))
    ///     .build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn dedupe_window(mut self, window: Duration) -> Self {
        self.dedupe_window = window;
        self
    }

    /// How many completed idempotency keys the pool remembers (default
    /// 262,144; at most 16,777,216). Past it, the oldest is forgotten before
    /// its window ends, so the window holds for the most recent keys only.
    /// Keys of jobs in flight are not counted and never forgotten. Each
    /// remembered key costs about 130 bytes plus the key (an estimate).
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{BuildError, Pool};
    ///
    /// let pool = Pool::builder().dedupe_capacity(1 << 20).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// assert!(matches!(
    ///     Pool::builder().dedupe_capacity(1 << 30).build(),
    ///     Err(BuildError::DedupeCapacity)
    /// ));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn dedupe_capacity(mut self, keys: usize) -> Self {
        self.dedupe_capacity = keys;
        self
    }

    /// Checks every setting and starts the pool's threads.
    ///
    /// # Errors
    ///
    /// A [`BuildError`] naming the first bad setting, or
    /// [`BuildError::Threads`] if the operating system refuses a thread.
    ///
    /// ```
    /// # use std::time::Duration;
    /// let pool = task_io::Pool::builder().build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn build(self) -> Result<Pool, BuildError> {
        let cores = cores();
        let range = self.workers.clone().unwrap_or(1..=cores.saturating_mul(8));
        let (floor, cap) = (*range.start(), *range.end());
        if cap == 0 || floor > cap {
            return Err(BuildError::Workers { floor, cap });
        }
        let lanes = lane::check(&self.lanes)?;
        if self.lane_capacity == 0 || self.lane_capacity > MAX_LANE_CAPACITY {
            return Err(BuildError::LaneCapacity);
        }
        if self.payload_limit == 0 || self.payload_limit > MAX_PAYLOAD_LIMIT {
            return Err(BuildError::PayloadLimit);
        }
        if !(MIN_DELAYED_CAPACITY..=MAX_DELAYED_CAPACITY).contains(&self.delayed_capacity) {
            return Err(BuildError::DelayedCapacity);
        }
        if self.dedupe_capacity > MAX_DEDUPE_CAPACITY {
            return Err(BuildError::DedupeCapacity);
        }
        self.retries.check()?;
        let start = cores.clamp(floor.max(1), cap);
        Pool::start(&self, lanes, cap, start)
    }
}
