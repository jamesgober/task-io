//! A worker: take a job from the lanes (deficit round robin, D-044), run
//! its handler, record the result, repeat; with nothing to do, spin a while
//! if jobs have been arriving closely (D-030), then park through the wake
//! protocol.

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::job::Fail;
use crate::pool::cell::Words;
use crate::pool::lane::Picker;
use crate::pool::record::{ABANDONED, Record};
use crate::pool::{Disposition, Job, STOPPING, Shared};
use crate::queue::Waiter;

/// A worker spins before parking only while its average wait for work is
/// under this (D-030).
const SPIN_CAP: Duration = Duration::from_micros(200);

thread_local! {
    /// True on the pool's own threads: `shutdown` refuses to run there.
    pub(crate) static ON_POOL_THREAD: Cell<bool> = const { Cell::new(false) };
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
        let mut local = Local {
            rng: Rng(crate::job::random_u64()),
            started: 0,
        };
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
                if !execute(&shared, rec, &mut job, &mut local, &w) {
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
                        if !execute(&shared, rec, &mut job, &mut local, &w) {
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
                    if !execute(&shared, rec, &mut job, &mut local, &w) {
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

/// What a worker keeps for itself between jobs.
struct Local {
    rng: Rng,
    /// Jobs this worker has started: the count in its record's state word.
    started: u64,
}

/// Runs one job. Returns false when the worker must stop (shutdown fenced
/// it).
fn execute(shared: &Shared, rec: &Record, job: &mut Job, local: &mut Local, w: &Words) -> bool {
    if !rec.start(w, &mut local.started) {
        // Fenced between the pop and the start: hand the job, untouched, to
        // shutdown's report instead of running it.
        shared.hand_back(*w);
        return false;
    }
    if !job.load(w) {
        // A large payload that is not in the slab: the words were not made
        // by this pool. Nothing to run.
        return settle(rec, local.started).is_some();
    }
    rec.set_deadline(job.extra().deadline, local.started);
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
    match settle(rec, local.started) {
        // Shutdown's deadline passed while the handler ran: the job was
        // reported as abandoned, so its result is dropped.
        None => return false,
        Some(Some((reason, then))) => {
            // `Pool::abandon` gave up on it while it ran: its result is
            // dropped, and the job is dead-lettered with the reason or
            // discarded, as the caller chose.
            shared.abandoned(job, &reason, then);
            return true;
        }
        Some(None) => {}
    }
    match result {
        Ok(()) => shared.completed(job),
        Err(fail) => shared.failed(job, &fail, local.rng.next()),
    }
    rec.done.fetch_add(1, Ordering::Relaxed);
    true
}

/// Ends the job running on `rec`: `Some(None)` to apply its result,
/// `Some(Some(..))` with the reason and disposition if it was abandoned (the
/// worker goes on), `None` if shutdown fenced the worker (it exits).
fn settle(rec: &Record, started: u64) -> Option<Option<(String, Disposition)>> {
    match rec.finish(started) {
        Ok(()) => Some(None),
        Err(ABANDONED) => rec.resume(started).map(Some),
        Err(_) => None,
    }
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
