//! A worker: take a job from the lanes (deficit round robin, D-044), run
//! its handler, record the result, repeat; with nothing to do, spin a while
//! if jobs have been arriving closely (D-030), then park through the wake
//! protocol.

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::job::{Fail, JobId};
use crate::pool::cell::{self, Words};
use crate::pool::lane::Picker;
use crate::pool::{Job, STOPPING, Shared};
use crate::queue::Waiter;

/// A worker spins before parking only while its average wait for work is
/// under this (D-030).
const SPIN_CAP: Duration = Duration::from_micros(200);

thread_local! {
    /// True on the pool's own threads: `shutdown` refuses to run there.
    pub(crate) static ON_POOL_THREAD: Cell<bool> = const { Cell::new(false) };
}

const IDLE: u8 = 0;
const BUSY: u8 = 1;
const FENCED: u8 = 2;

/// One worker's record: written by the worker, read by shutdown (and later
/// the controller), on its own cache lines.
#[repr(align(128))]
pub(crate) struct Record {
    state: AtomicU8,
    id: [AtomicU64; 2],
    /// Jobs this worker finished (run to a result that was applied).
    pub(crate) done: AtomicU64,
    /// Set while a handler on this worker is inside `Job::submit`.
    pub(crate) submitting: AtomicBool,
    /// Set when the worker's thread has left its loop.
    pub(crate) exited: AtomicBool,
}

impl Record {
    pub(crate) fn new() -> Self {
        Record {
            state: AtomicU8::new(IDLE),
            id: [AtomicU64::new(0), AtomicU64::new(0)],
            done: AtomicU64::new(0),
            submitting: AtomicBool::new(false),
            exited: AtomicBool::new(false),
        }
    }

    /// Claims the worker for a job; false once shutdown has fenced it.
    fn start(&self, id: JobId) -> bool {
        let b = id.to_bytes();
        let mut hi = [0u8; 8];
        let mut lo = [0u8; 8];
        hi.copy_from_slice(&b[..8]);
        lo.copy_from_slice(&b[8..]);
        self.id[0].store(u64::from_be_bytes(hi), Ordering::Relaxed);
        self.id[1].store(u64::from_be_bytes(lo), Ordering::Relaxed);
        self.state
            .compare_exchange(IDLE, BUSY, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Ends a job; false if shutdown fenced it while it ran (its result is
    /// then dropped).
    fn finish(&self) -> bool {
        self.state
            .compare_exchange(BUSY, IDLE, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Shutdown's deadline: no job may start here again. Returns the id of
    /// the job it was running, if any (that job is abandoned).
    pub(crate) fn fence(&self) -> Option<JobId> {
        if self.state.swap(FENCED, Ordering::AcqRel) != BUSY {
            return None;
        }
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&self.id[0].load(Ordering::Relaxed).to_be_bytes());
        b[8..].copy_from_slice(&self.id[1].load(Ordering::Relaxed).to_be_bytes());
        Some(JobId::from_bytes(b))
    }
}

/// A small, fast random stream for retry jitter (not for anything that
/// needs to be unpredictable to an attacker).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// The worker thread's body.
pub(crate) fn run(shared: Arc<Shared>, slot: usize) {
    ON_POOL_THREAD.with(|c| c.set(true));
    let Some(rec) = shared.workers.get(slot) else {
        shared.worker_exited();
        return;
    };
    if let Some(mut me) = Waiter::new(&shared.wake, slot) {
        let mut job = Job::new(shared.clone(), slot);
        let mut rng = Rng(crate::job::random_u64());
        let mut avg_wait = Duration::ZERO;
        let lanes = &shared.lanes;
        let mut picker = Picker::new(slot, lanes);
        let has_work = || !lanes.is_empty();
        'jobs: loop {
            if shared.state() == STOPPING {
                break;
            }
            if let Some(w) = picker.pick(lanes) {
                me.took(has_work);
                if !execute(&shared, rec, &mut job, &mut rng, &w) {
                    break;
                }
                continue;
            }
            let idle_since = Instant::now();
            // Spin while jobs have been arriving closely (D-030): one
            // spinner at a time holds the search, so submits skip their wake.
            if !avg_wait.is_zero() && avg_wait < SPIN_CAP && me.try_spin() {
                let spin_for = avg_wait * 2;
                while idle_since.elapsed() < spin_for {
                    if let Some(w) = picker.pick(lanes) {
                        me.took(has_work);
                        avg_wait = average(avg_wait, idle_since.elapsed());
                        if !execute(&shared, rec, &mut job, &mut rng, &w) {
                            break 'jobs;
                        }
                        continue 'jobs;
                    }
                    std::hint::spin_loop();
                }
            }
            let stopping = || shared.workers_should_exit();
            match me.idle(|| picker.pick(lanes), has_work, stopping) {
                Some(w) => {
                    avg_wait = average(avg_wait, idle_since.elapsed());
                    if !execute(&shared, rec, &mut job, &mut rng, &w) {
                        break;
                    }
                }
                None => {
                    if stopping() {
                        break;
                    }
                    avg_wait = average(avg_wait, idle_since.elapsed());
                }
            }
        }
        // `me` drops here: its bit is cleared and any search handed on.
    }
    rec.exited.store(true, Ordering::Release);
    shared.worker_exited();
}

/// A worker-local moving average of the wait for work (1/8 weight).
fn average(avg: Duration, sample: Duration) -> Duration {
    avg - avg / 8 + sample / 8
}

/// Runs one job. Returns false when the worker must stop (shutdown fenced
/// it).
fn execute(shared: &Shared, rec: &Record, job: &mut Job, rng: &mut Rng, w: &Words) -> bool {
    if !rec.start(cell::read(w).id) {
        // Fenced between the pop and the start: hand the job, untouched, to
        // shutdown's report instead of running it.
        shared.hand_back(*w);
        return false;
    }
    if !job.load(w) {
        // A large payload that is not in the slab: the words were not made
        // by this pool. Nothing to run.
        return rec.finish();
    }
    let result = match shared.registry.get(job.handler()) {
        Some(entry) => match catch_unwind(AssertUnwindSafe(|| (entry.run)(job))) {
            Ok(r) => r,
            Err(panic) => Err(Fail::retry(format_args!(
                "the handler panicked: {}",
                panic_message(&*panic)
            ))),
        },
        None => Err(Fail::permanent("no handler is registered at this index")),
    };
    if !rec.finish() {
        // Shutdown's deadline passed while the handler ran: the job was
        // reported as abandoned, so its result is dropped.
        return false;
    }
    match result {
        Ok(()) => shared.completed(job),
        Err(fail) => shared.failed(job, &fail, rng.next()),
    }
    rec.done.fetch_add(1, Ordering::Relaxed);
    true
}

fn panic_message(p: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = p.downcast_ref::<&str>() {
        s
    } else if let Some(s) = p.downcast_ref::<String>() {
        s
    } else {
        "a value that is not a string"
    }
}
