//! The dead-letter queue: jobs that failed for good, with every attempt's
//! reason, kept for inspection, replay, or discard.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard};

use crate::error::ReplayError;
use crate::job::JobId;
use crate::pool::Pool;
use crate::pool::payload::Extra;
use crate::store::DeadJob;

/// A dead job as the pool keeps it: what [`Dlq::list`] shows, plus what a
/// replay needs.
pub(crate) struct Dead {
    pub(crate) info: DeadJob,
    pub(crate) handler: u32,
    /// The lane it ran in; a replay goes back to it.
    pub(crate) lane: u8,
    pub(crate) payload: Box<[u8]>,
    /// Its idempotency key: a replay claims it again.
    pub(crate) key: Option<std::sync::Arc<[u8]>>,
}

#[derive(Default)]
struct Inner {
    /// Arrival order: a counter to the job.
    order: BTreeMap<u64, JobId>,
    jobs: HashMap<JobId, (u64, Dead)>,
    next: u64,
}

pub(crate) struct DeadLetters {
    inner: Mutex<Inner>,
    limit: usize,
}

impl DeadLetters {
    pub(crate) fn new(limit: usize) -> Self {
        DeadLetters {
            inner: Mutex::new(Inner::default()),
            limit: limit.max(1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Every change below is made in one step after the checks, so a
        // poisoned lock (only an allocation failure could poison it, and that
        // aborts) still holds a consistent queue.
        match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Adds a dead job; when full, the oldest is dropped to make room (the
    /// limit bounds memory).
    pub(crate) fn push(&self, dead: Dead) {
        let mut q = self.lock();
        while q.jobs.len() >= self.limit {
            let Some((_, oldest)) = q.order.pop_first() else {
                break;
            };
            q.jobs.remove(&oldest);
        }
        let seq = q.next;
        q.next += 1;
        let id = dead.info.id;
        q.order.insert(seq, id);
        if let Some((old_seq, _)) = q.jobs.insert(id, (seq, dead)) {
            // The same id twice cannot happen (ids are never reused); keep
            // the order map in step if it ever did.
            q.order.remove(&old_seq);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.lock().jobs.len()
    }

    /// Takes every dead job out (for shutdown's report and tests).
    #[cfg(test)]
    pub(crate) fn ids(&self) -> Vec<JobId> {
        self.lock().order.values().copied().collect()
    }
}

/// The pool's dead-letter queue: jobs that failed permanently or ran out of
/// attempts, oldest first, each with the reason for every attempt.
///
/// It holds at most 1,048,576 jobs; when full, the oldest is dropped to
/// make room, so a failing handler cannot grow memory without bound.
///
/// ```
/// use std::time::Duration;
/// use task_io::{Fail, Job, Pool};
///
/// let pool = Pool::builder().workers(1..=1).build()?;
/// pool.register("parse", |job: &Job| {
///     std::str::from_utf8(job.payload()).map_err(Fail::permanent)?;
///     Ok(())
/// })?;
/// let id = pool.submit("parse", &[0xff, 0xfe])?;
///
/// // Wait for the job to fail.
/// let start = std::time::Instant::now();
/// while pool.dlq().len() == 0 && start.elapsed() < Duration::from_secs(5) {
///     std::thread::sleep(Duration::from_millis(1));
/// }
/// let dead = pool.dlq().list(None, 10);
/// assert_eq!(dead[0].id, id);
/// assert_eq!(dead[0].name, "parse");
/// assert!(dead[0].final_reason.contains("utf-8"));
/// pool.dlq().discard(id)?;
/// assert_eq!(pool.dlq().len(), 0);
/// # pool.shutdown(Duration::from_secs(5))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Dlq<'a> {
    pub(crate) pool: &'a Pool,
}

impl Dlq<'_> {
    fn letters(&self) -> &DeadLetters {
        &self.pool.shared.dead
    }

    /// Dead jobs held.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::Pool;
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// assert_eq!(pool.dlq().len(), 0);
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn len(&self) -> usize {
        self.letters().len()
    }

    /// True when no job is dead.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::Pool;
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// assert!(pool.dlq().is_empty());
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Up to `limit` dead jobs, oldest first, starting after `from` (or at
    /// the oldest when `from` is `None` or no longer in the queue). Page
    /// through by passing the last id of one page as `from` for the next.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Fail, Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("never", |_: &Job| Err(Fail::permanent("no")))?;
    /// for _ in 0..3 {
    ///     pool.submit("never", b"")?;
    /// }
    /// # let start = std::time::Instant::now();
    /// # while pool.dlq().len() < 3 && start.elapsed() < Duration::from_secs(5) {
    /// #     std::thread::sleep(Duration::from_millis(1));
    /// # }
    /// let first = pool.dlq().list(None, 2);
    /// let rest = pool.dlq().list(Some(first[1].id), 2);
    /// assert_eq!((first.len(), rest.len()), (2, 1));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn list(&self, from: Option<JobId>, limit: usize) -> Vec<DeadJob> {
        let q = self.letters().lock();
        let after = from.and_then(|id| q.jobs.get(&id).map(|(seq, _)| *seq));
        let range = match after {
            Some(seq) => q.order.range(seq + 1..),
            None => q.order.range(0..),
        };
        range
            .filter_map(|(_, id)| q.jobs.get(id).map(|(_, d)| d.info.clone()))
            .take(limit)
            .collect()
    }

    /// Submits a dead job again, as a new job with a new id and its
    /// attempts counted from 1, and removes it from the queue. It is tried
    /// once, without waiting for room. It runs under the pool's retry
    /// policy, without the deadline or attempt limit it was first submitted
    /// with.
    ///
    /// # Errors
    ///
    /// [`ReplayError::NotInDlq`] if the id is not dead;
    /// [`ReplayError::Submit`] if the lane is full or the pool is shutting
    /// down, and the job then stays in the queue.
    ///
    /// ```
    /// # use std::sync::atomic::{AtomicBool, Ordering};
    /// # use std::time::Duration;
    /// # use task_io::{Fail, Job, Pool};
    /// static FIXED: AtomicBool = AtomicBool::new(false);
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("call", |_: &Job| {
    ///     if FIXED.load(Ordering::Relaxed) { Ok(()) } else { Err(Fail::permanent("down")) }
    /// })?;
    /// let id = pool.submit("call", b"")?;
    /// # let start = std::time::Instant::now();
    /// # while pool.dlq().len() == 0 && start.elapsed() < Duration::from_secs(5) {
    /// #     std::thread::sleep(Duration::from_millis(1));
    /// # }
    /// FIXED.store(true, Ordering::Relaxed);
    /// let again = pool.dlq().replay(id)?;
    /// assert_ne!(again, id);
    /// assert!(pool.dlq().is_empty());
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn replay(&self, id: JobId) -> Result<JobId, ReplayError> {
        let shared = &self.pool.shared;
        let mut q = self.letters().lock();
        let Some((seq, dead)) = q.jobs.get(&id) else {
            return Err(ReplayError::NotInDlq);
        };
        let seq = *seq;
        // A keyed job claims its key again: refused if the same work was
        // submitted anew since it died.
        let (h, lane, bytes) = (dead.handler, dead.lane, &dead.payload);
        let new_id = match dead.key.clone() {
            None => shared.submit_index(h, lane, bytes, None, Extra::NONE),
            Some(key) => shared.submit_keyed(h, lane, bytes, None, Extra::NONE, key),
        }
        .map_err(ReplayError::Submit)?;
        q.jobs.remove(&id);
        q.order.remove(&seq);
        Ok(new_id)
    }

    /// Removes a dead job for good.
    ///
    /// # Errors
    ///
    /// [`ReplayError::NotInDlq`] if the id is not dead.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Pool, JobId, ReplayError};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// let missing = JobId::from_bytes([7; 16]);
    /// assert!(matches!(pool.dlq().discard(missing), Err(ReplayError::NotInDlq)));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn discard(&self, id: JobId) -> Result<(), ReplayError> {
        let mut q = self.letters().lock();
        let Some((seq, _)) = q.jobs.remove(&id) else {
            return Err(ReplayError::NotInDlq);
        };
        q.order.remove(&seq);
        Ok(())
    }
}

impl std::fmt::Debug for Dlq<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dlq").field("len", &self.len()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Attempt;

    fn dead(n: u8) -> Dead {
        Dead {
            info: DeadJob {
                id: JobId::from_bytes([n; 16]),
                name: "h".into(),
                attempts: vec![Attempt {
                    attempt: 1,
                    at_ms: 0,
                    reason: "r".into(),
                }],
                final_reason: "r".into(),
            },
            handler: 0,
            lane: 0,
            key: None,
            payload: Box::new([]),
        }
    }

    #[test]
    fn a_full_queue_drops_its_oldest() {
        let d = DeadLetters::new(2);
        d.push(dead(1));
        d.push(dead(2));
        d.push(dead(3));
        assert_eq!(d.len(), 2);
        assert_eq!(
            d.ids(),
            vec![JobId::from_bytes([2; 16]), JobId::from_bytes([3; 16])]
        );
    }
}
