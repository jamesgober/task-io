//! A worker's record of the job it runs: written by the worker, read by
//! `Pool::running`, `Pool::abandon`, shutdown, and later the controller,
//! without a lock on the job path (PLAN D-019: workers write only their own
//! records).
//!
//! Under `--cfg loom` the atomics and the lock come from loom, and the
//! models below check the read and abandon protocol in every interleaving
//! within loom's bound.

use crate::job::JobId;
use crate::pool::Disposition;
use crate::pool::cell::Words;
use crate::queue::sync::{AtomicU64, Mutex, MutexGuard, Ordering};
use std::sync::atomic::AtomicBool;

// A record's state word: the low two bits are one of these, the rest count
// the jobs this worker has started, so a reader can tell one job's run from
// the next even when both carry the same state.
const IDLE: u64 = 0;
const BUSY: u64 = 1;
const FENCED: u64 = 2;
pub(crate) const ABANDONED: u64 = 3;
const STATE: u64 = 0b11;

/// The longest reason [`Pool::abandon`](crate::Pool::abandon) keeps.
pub(crate) const ABANDON_REASON_LIMIT: usize = 256;

/// One worker's record: written by the worker, read by `running`,
/// `abandon`, shutdown (and later the controller), on its own cache lines.
///
/// The worker writes the running job's header words, then moves the state
/// from idle to busy; a reader that sees busy with the same count before
/// and after reading the words has one job's words (a sequence lock with
/// the count as its version). The words are stored with release and read
/// with acquire, so a reader that sees the next job's words also sees the
/// state move that came before them, and rejects the read.
#[repr(align(128))]
pub(crate) struct Record {
    state: AtomicU64,
    /// Words 0, 1, and 2 of the running job: its id, then its handler,
    /// lane, and attempt (see `cell`).
    job: [AtomicU64; 3],
    /// The running job's deadline, in pool microseconds; 0 for none. Set
    /// just after the job starts (its options are read then), so it counts
    /// only while `deadline_of` holds that job's start count.
    deadline: AtomicU64,
    deadline_of: AtomicU64,
    /// Jobs this worker finished (run to a result that was applied).
    pub(crate) done: AtomicU64,
    /// Set while a handler on this worker is inside `Job::submit`.
    pub(crate) submitting: AtomicBool,
    /// Set when the worker's thread has left its loop.
    pub(crate) exited: AtomicBool,
    /// Why the running job was abandoned and what becomes of it: set by
    /// `abandon` under this lock in the same step as the state move, taken
    /// by the worker when the handler returns. Never touched on the job
    /// path.
    reason: Mutex<Option<(String, Disposition)>>,
}

/// A running job as a record shows it.
pub(crate) struct Seen {
    pub(crate) words: [u64; 3],
    pub(crate) deadline: u64,
    pub(crate) abandoned: bool,
    state: u64,
}

impl Seen {
    pub(crate) fn id(&self) -> JobId {
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&self.words[0].to_be_bytes());
        b[8..].copy_from_slice(&self.words[1].to_be_bytes());
        JobId::from_bytes(b)
    }
}

/// What `Record::abandon` found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Abandon {
    /// The job was running here and is now abandoned.
    Done,
    /// The job was already abandoned; the first reason stands.
    Already,
    /// The job is not running on this worker.
    NotHere,
}

impl Record {
    pub(crate) fn new() -> Self {
        Record {
            state: AtomicU64::new(IDLE),
            job: [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
            deadline: AtomicU64::new(0),
            deadline_of: AtomicU64::new(0),
            done: AtomicU64::new(0),
            submitting: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            reason: Mutex::new(None),
        }
    }

    /// Claims the worker for the job in `w`; false once shutdown has fenced
    /// it. `started` is the worker's own count of jobs started, which only
    /// this thread changes.
    pub(crate) fn start(&self, w: &Words, started: &mut u64) -> bool {
        for (slot, word) in self.job.iter().zip(w.iter()) {
            slot.store(*word, Ordering::Release);
        }
        let idle = (*started << 2) | IDLE;
        let busy = ((*started + 1) << 2) | BUSY;
        if self
            .state
            .compare_exchange(idle, busy, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        *started += 1;
        true
    }

    /// Records the running job's deadline once its options are read.
    /// Release stores, for the same reason as the words.
    pub(crate) fn set_deadline(&self, deadline: u64, started: u64) {
        self.deadline.store(deadline, Ordering::Release);
        self.deadline_of.store(started, Ordering::Release);
    }

    /// Ends a job. `Ok` when its result is to be applied; otherwise the
    /// state that stopped it: `FENCED` (shutdown: the worker exits) or
    /// `ABANDONED` (the worker files the job as abandoned and goes on).
    pub(crate) fn finish(&self, started: u64) -> Result<(), u64> {
        let busy = (started << 2) | BUSY;
        let idle = (started << 2) | IDLE;
        // Acquire on failure: the worker then sees the reason `abandon`
        // wrote, and its next job's words come after this read.
        match self
            .state
            .compare_exchange(busy, idle, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Ok(()),
            Err(now) => Err(now & STATE),
        }
    }

    /// After an abandoned job's handler returned: takes the reason and
    /// disposition and makes the worker idle again; `None` if shutdown
    /// fenced it meanwhile.
    pub(crate) fn resume(&self, started: u64) -> Option<(String, Disposition)> {
        let reason = lock(&self.reason).take();
        let abandoned = (started << 2) | ABANDONED;
        let idle = (started << 2) | IDLE;
        self.state
            .compare_exchange(abandoned, idle, Ordering::AcqRel, Ordering::Relaxed)
            .ok()
            .map(|_| reason.unwrap_or((String::new(), Disposition::DeadLetter)))
    }

    /// Whether the running job's result will be dropped: it was abandoned,
    /// or shutdown fenced it. One relaxed load; read by the handler's own
    /// thread through `Job::is_abandoned`.
    pub(crate) fn dropping(&self) -> bool {
        let st = self.state.load(Ordering::Relaxed) & STATE;
        st == ABANDONED || st == FENCED
    }

    /// The job running here, if any, read consistently.
    pub(crate) fn seen(&self) -> Option<Seen> {
        // A worker moves on at most once per job; a handful of tries is
        // enough unless it finishes jobs as fast as this reads, and then
        // there is nothing long-running here to report.
        for _ in 0..8 {
            let before = self.state.load(Ordering::Acquire);
            let st = before & STATE;
            if st != BUSY && st != ABANDONED {
                return None;
            }
            let words = [
                self.job[0].load(Ordering::Acquire),
                self.job[1].load(Ordering::Acquire),
                self.job[2].load(Ordering::Acquire),
            ];
            // Until the worker records this job's deadline, report none
            // rather than the last job's.
            let deadline = if self.deadline_of.load(Ordering::Acquire) == before >> 2 {
                self.deadline.load(Ordering::Acquire)
            } else {
                0
            };
            let after = self.state.load(Ordering::Acquire);
            if before == after {
                return Some(Seen {
                    words,
                    deadline,
                    abandoned: st == ABANDONED,
                    state: before,
                });
            }
            std::hint::spin_loop();
        }
        None
    }

    /// Abandons job `id` if it is the one running here.
    pub(crate) fn abandon(&self, id: JobId, reason: &str, then: Disposition) -> Abandon {
        for _ in 0..8 {
            let Some(seen) = self.seen() else {
                return Abandon::NotHere;
            };
            if seen.id() != id {
                return Abandon::NotHere;
            }
            if seen.abandoned {
                return Abandon::Already;
            }
            let mut slot = lock(&self.reason);
            let marked = (seen.state & !STATE) | ABANDONED;
            if self
                .state
                .compare_exchange(seen.state, marked, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                *slot = Some((reason.to_string(), then));
                return Abandon::Done;
            }
            // The state moved: the job ended, or shutdown fenced it. Look
            // again.
        }
        Abandon::NotHere
    }

    /// Shutdown's deadline: no job may start here again. Returns the id of
    /// the job it was running, if any (that job is abandoned), whether or
    /// not `abandon` had already marked it.
    pub(crate) fn fence(&self) -> Option<JobId> {
        let was = self.state.swap(FENCED, Ordering::AcqRel);
        let st = was & STATE;
        if st != BUSY && st != ABANDONED {
            return None;
        }
        // The worker stored these words before the state the swap replaced
        // (the swap's acquire sees them), and stores no more: its `finish`
        // or `resume` now fails and it exits.
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&self.job[0].load(Ordering::Acquire).to_be_bytes());
        b[8..].copy_from_slice(&self.job[1].load(Ordering::Acquire).to_be_bytes());
        Some(JobId::from_bytes(b))
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
fn job_words(n: u64) -> Words {
    let mut w = [0u64; crate::pool::cell::WORDS];
    // Each word differs from the same word of every other job, so a read
    // that mixes two jobs is caught.
    w[0] = n;
    w[1] = n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    w[2] = (n << 32) | 7;
    w
}

#[cfg(test)]
fn id_of(n: u64) -> JobId {
    let w = job_words(n);
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&w[0].to_be_bytes());
    b[8..].copy_from_slice(&w[1].to_be_bytes());
    JobId::from_bytes(b)
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn a_job_is_seen_while_it_runs_and_not_after() {
        let r = Record::new();
        let mut started = 0;
        assert!(r.seen().is_none());
        assert!(r.start(&job_words(1), &mut started));
        assert_eq!(r.seen().map(|s| s.deadline), Some(0));
        r.set_deadline(99, started);
        let seen = r.seen().map(|s| (s.id(), s.words, s.deadline, s.abandoned));
        assert_eq!(
            seen,
            Some((id_of(1), [1, job_words(1)[1], (1 << 32) | 7], 99, false))
        );
        assert_eq!(r.finish(started), Ok(()));
        assert!(r.seen().is_none());
        assert_eq!(
            r.abandon(id_of(1), "late", Disposition::DeadLetter),
            Abandon::NotHere
        );
    }

    #[test]
    fn an_abandoned_job_keeps_its_first_reason_and_the_worker_goes_on() {
        let r = Record::new();
        let mut started = 0;
        assert!(r.start(&job_words(1), &mut started));
        assert_eq!(
            r.abandon(id_of(2), "wrong job", Disposition::DeadLetter),
            Abandon::NotHere
        );
        assert_eq!(
            r.abandon(id_of(1), "first", Disposition::Drop),
            Abandon::Done
        );
        assert_eq!(
            r.abandon(id_of(1), "second", Disposition::DeadLetter),
            Abandon::Already
        );
        assert_eq!(r.seen().map(|s| s.abandoned), Some(true));
        assert!(r.dropping());
        assert_eq!(r.finish(started), Err(ABANDONED));
        assert_eq!(
            r.resume(started),
            Some(("first".to_string(), Disposition::Drop))
        );
        assert!(!r.dropping());
        assert!(r.seen().is_none());
        // The next job starts and ends normally.
        assert!(r.start(&job_words(2), &mut started));
        assert_eq!(r.finish(started), Ok(()));
    }

    #[test]
    fn a_fence_reports_the_running_job_even_if_abandoned_and_stops_the_worker() {
        let r = Record::new();
        let mut started = 0;
        assert_eq!(r.fence(), None);
        let r = Record::new();
        assert!(r.start(&job_words(3), &mut started));
        assert_eq!(
            r.abandon(id_of(3), "x", Disposition::DeadLetter),
            Abandon::Done
        );
        assert_eq!(r.fence(), Some(id_of(3)));
        assert!(r.dropping());
        assert_eq!(r.finish(started), Err(FENCED));
        // Fenced first: the abandoned job is shutdown's to report, not the
        // worker's to dead-letter.
        assert_eq!(r.resume(started), None);
        assert!(!r.start(&job_words(4), &mut started));
    }
}

#[cfg(loom)]
mod loom_tests {
    //! The record's protocol in every interleaving within the bound: a
    //! reader never sees two jobs' words mixed; `abandon` marks only the job
    //! it names and only while it runs; a job abandoned and fenced at once
    //! is reported once, by exactly one of the two.

    use super::*;
    use loom::sync::Arc;
    use loom::thread;

    fn model(f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        if b.preemption_bound.is_none() {
            b.preemption_bound = Some(3);
        }
        b.check(f);
    }

    #[test]
    fn a_reader_sees_one_job_whole_or_none() {
        model(|| {
            let r = Arc::new(Record::new());
            let w = r.clone();
            let worker = thread::spawn(move || {
                let mut started = 0;
                for n in [1, 2] {
                    assert!(w.start(&job_words(n), &mut started));
                    w.set_deadline(n * 10, started);
                    assert_eq!(w.finish(started), Ok(()));
                }
            });
            if let Some(seen) = r.seen() {
                let n = seen.words[0];
                assert!(n == 1 || n == 2);
                assert_eq!(seen.words, [n, job_words(n)[1], job_words(n)[2]]);
                assert!(
                    seen.deadline == 0 || seen.deadline == n * 10,
                    "another job's deadline"
                );
            }
            worker.join().unwrap();
        });
    }

    #[test]
    fn abandon_marks_only_the_job_it_names() {
        model(|| {
            let r = Arc::new(Record::new());
            let w = r.clone();
            let worker = thread::spawn(move || {
                let mut started = 0;
                assert!(w.start(&job_words(1), &mut started));
                let first = match w.finish(started) {
                    Ok(()) => None,
                    Err(st) => {
                        assert_eq!(st, ABANDONED);
                        Some(w.resume(started))
                    }
                };
                assert!(w.start(&job_words(2), &mut started));
                assert_eq!(w.finish(started), Ok(()), "job 2 was never abandoned");
                first
            });
            let did = r.abandon(id_of(1), "why", Disposition::DeadLetter);
            let first = worker.join().unwrap();
            match did {
                Abandon::Done => assert_eq!(
                    first,
                    Some(Some(("why".to_string(), Disposition::DeadLetter)))
                ),
                Abandon::NotHere => assert_eq!(first, None),
                Abandon::Already => panic!("abandoned once only"),
            }
        });
    }

    #[test]
    fn abandoned_and_fenced_at_once_is_reported_once() {
        model(|| {
            let r = Arc::new(Record::new());
            let mut started = 0;
            assert!(r.start(&job_words(1), &mut started));
            let a = r.clone();
            let f = r.clone();
            let abandoner =
                thread::spawn(move || a.abandon(id_of(1), "why", Disposition::DeadLetter));
            let fencer = thread::spawn(move || f.fence());
            // The worker's side, as `settle` runs it.
            let filed_by_worker = match r.finish(started) {
                Ok(()) => false,
                Err(ABANDONED) => r.resume(started).is_some(),
                Err(_) => false,
            };
            let did = abandoner.join().unwrap();
            let fenced = fencer.join().unwrap();
            let reported_by_shutdown = fenced == Some(id_of(1));
            assert!(
                !(filed_by_worker && reported_by_shutdown),
                "dead-lettered and reported abandoned"
            );
            if did == Abandon::Done {
                assert!(
                    filed_by_worker || reported_by_shutdown,
                    "abandoned and lost"
                );
            }
        });
    }
}
