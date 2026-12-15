//! The pool: register handlers, submit jobs, workers run them, failures are
//! retried with backoff or dead-lettered, and shutdown drains.
//!
//! So far the `0.3.0` pipeline has lanes with weights, a fixed worker
//! count, delayed submits, per-job options ([`JobBuilder`]), cron
//! schedules, retries, the dead-letter queue, and shutdown with a deadline.
//! Aging, tenant quotas, keys, leases, events, health, and the controller
//! that scales and repairs workers come in later changes (`dev/ROADMAP.md`).

mod builder;
mod cell;
mod dedupe;
mod dlq;
mod job;
mod job_builder;
mod lane;
mod payload;
mod record;
mod registry;
mod schedule;
#[cfg(test)]
mod tests;
mod timer;
mod worker;

pub use builder::Builder;
pub use dlq::Dlq;
pub use job::Job;
pub use job_builder::JobBuilder;
pub use schedule::ScheduleId;

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{JoinHandle, Thread};
use std::time::{Duration, Instant, SystemTime};

use crate::error::{
    AbandonError, BuildError, CronError, Error, RegisterError, ShutdownError, SubmitError,
};
use crate::job::{Fail, IdGen, JobId};
use crate::queue::Wake;
use crate::retry::RetryPolicy;
use crate::store::{Attempt, DeadJob};
use cell::{Body, INLINE, Words};
use dedupe::Dedupe;
pub(crate) use dedupe::KEY_LIMIT;
use dlq::{Dead, DeadLetters};
use lane::Lanes;
use payload::{Extra, Kept, Payloads};
use record::{ABANDON_REASON_LIMIT, Abandon, Record};
use registry::Registry;
use schedule::{Schedules, Tick};
use timer::{Held, Timer};
use worker::ON_POOL_THREAD;

/// Accepting and running jobs.
pub(crate) const RUNNING: u8 = 0;
/// `shutdown` called: no new jobs; workers drain the ring.
pub(crate) const CLOSING: u8 = 1;
/// Past the deadline, or dropped: workers stop after their current job.
pub(crate) const STOPPING: u8 = 2;

/// The most dead jobs kept (API.md, Defaults).
const DLQ_LIMIT: usize = 1 << 20;
/// How long `submit` waits for room by default.
const SUBMIT_WAIT: Duration = Duration::from_secs(1);
/// How often the timer first tries again to move a due job into a lane
/// that was full, in microseconds; it doubles up to [`BLOCKED_MAX_US`].
const BLOCKED_MIN_US: u64 = 50;
/// The longest the timer waits before trying a full lane again.
const BLOCKED_MAX_US: u64 = 1_000;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every change under the pool's locks is made in one step after its
    // checks, so a poisoned lock (only an allocation failure could poison
    // one, and that aborts) still holds consistent state.
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// What every thread of one pool shares.
pub(crate) struct Shared {
    pub(crate) registry: Registry,
    pub(crate) lanes: Lanes,
    pub(crate) wake: Wake,
    pub(crate) payloads: Payloads,
    /// Idempotency keys in flight and done within the window (D-048).
    dedupe: Dedupe,
    pub(crate) dead: DeadLetters,
    timer: Timer,
    /// Cron schedules: only `cron`, `unschedule`, and the timer thread
    /// take this lock.
    schedules: Mutex<Schedules>,
    ids: IdGen,
    /// Failed attempts of jobs that are waiting to retry, for the
    /// dead-letter record if they fail for good.
    history: Mutex<HashMap<JobId, Vec<Attempt>>>,
    retries: RetryPolicy,
    payload_limit: usize,
    pub(crate) submit_wait: Duration,
    state: AtomicU8,
    pub(crate) workers: Box<[Record]>,
    /// Worker threads still in their loop.
    live: AtomicUsize,
    /// Jobs a fenced worker popped but did not run, and due retries the
    /// timer could not push before it stopped: returned by `shutdown`.
    handed_back: Mutex<Vec<Words>>,
    /// The thread waiting in `shutdown`, woken as workers exit.
    waiter: Mutex<Option<Thread>>,
    epoch: Instant,
}

impl Shared {
    pub(crate) fn state(&self) -> u8 {
        self.state.load(Ordering::SeqCst)
    }

    /// Microseconds since the pool started: the timer's ticks.
    fn now_tick(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    /// A worker leaves when the pool stops, or when it is closing and
    /// every lane is empty.
    pub(crate) fn workers_should_exit(&self) -> bool {
        match self.state() {
            RUNNING => false,
            CLOSING => self.lanes.is_empty(),
            _ => true,
        }
    }

    pub(crate) fn worker_exited(&self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
        if let Some(t) = lock(&self.waiter).as_ref() {
            t.unpark();
        }
    }

    pub(crate) fn hand_back(&self, w: Words) {
        lock(&self.handed_back).push(w);
    }

    pub(crate) fn submit(
        &self,
        name: &str,
        payload: &[u8],
        wait: Option<Duration>,
    ) -> Result<JobId, SubmitError> {
        let Some(handler) = self.registry.lookup(name) else {
            return Err(SubmitError::UnknownHandler { name: name.into() });
        };
        self.submit_index(handler, 0, payload, wait, Extra::NONE)
    }

    /// A submit with options; with none it is the plain path: no clock
    /// read, and a small payload rides inline. A lane is not an option in
    /// this sense: it rides in the header, so a job for one keeps the plain
    /// path too.
    pub(crate) fn submit_with(
        &self,
        name: &str,
        payload: &[u8],
        wait: Option<Duration>,
        opts: Opts,
    ) -> Result<JobId, SubmitError> {
        let Some(handler) = self.registry.lookup(name) else {
            return Err(SubmitError::UnknownHandler { name: name.into() });
        };
        // Ticks are read by truncation: one more makes the deadline never
        // earlier than the submit call plus the job's deadline.
        let due = if opts.deadline.is_some() {
            self.now_tick().saturating_add(1)
        } else {
            0
        };
        let extra = opts.extra(due);
        match opts.key {
            None => self.submit_index(handler, opts.lane, payload, wait, extra),
            Some(key) => self.submit_keyed(handler, opts.lane, payload, wait, extra, key),
        }
    }

    /// `Job::submit`: marks the worker's record while it runs, so shutdown
    /// does not collect the ring while a follow-up job is on its way in.
    pub(crate) fn submit_from_handler(
        &self,
        slot: usize,
        name: &str,
        payload: &[u8],
    ) -> Result<JobId, SubmitError> {
        let Some(rec) = self.workers.get(slot) else {
            return self.submit(name, payload, Some(self.submit_wait));
        };
        rec.submitting.store(true, Ordering::SeqCst);
        let r = self.submit(name, payload, Some(self.submit_wait));
        rec.submitting.store(false, Ordering::SeqCst);
        r
    }

    pub(crate) fn submit_index(
        &self,
        handler: u32,
        lane: u8,
        payload: &[u8],
        wait: Option<Duration>,
        extra: Extra,
    ) -> Result<JobId, SubmitError> {
        if self.state() != RUNNING {
            return Err(SubmitError::ShuttingDown);
        }
        if payload.len() > self.payload_limit {
            return Err(SubmitError::TooLarge {
                size: payload.len(),
                limit: self.payload_limit,
            });
        }
        let id = self.ids.next();
        // The plain job first: no options, a payload that fits the cell.
        let mut words = if extra.is_none() && payload.len() <= INLINE {
            cell::inline(id, handler, 1, payload)
        } else {
            match cell::pack(id, handler, 1, payload, extra) {
                Some(w) => w,
                None => {
                    let kept = Kept {
                        bytes: payload.into(),
                        extra,
                        key: None,
                    };
                    cell::outline(id, handler, 1, self.payloads.put(kept))
                }
            }
        };
        if lane != 0 {
            cell::set_lane(&mut words, lane);
        }
        match self.push(&words, wait) {
            Ok(()) => Ok(id),
            Err(()) => {
                self.free(&words);
                if self.state() == RUNNING {
                    Err(SubmitError::Full {
                        lane: self.lanes.name(lane).into(),
                    })
                } else {
                    Err(SubmitError::ShuttingDown)
                }
            }
        }
    }

    /// [`submit_index`](Self::submit_index) for a job with an idempotency
    /// key, kept apart so the plain path carries no key.
    pub(crate) fn submit_keyed(
        &self,
        handler: u32,
        lane: u8,
        payload: &[u8],
        wait: Option<Duration>,
        extra: Extra,
        key: Arc<[u8]>,
    ) -> Result<JobId, SubmitError> {
        if self.state() != RUNNING {
            return Err(SubmitError::ShuttingDown);
        }
        if payload.len() > self.payload_limit {
            return Err(SubmitError::TooLarge {
                size: payload.len(),
                limit: self.payload_limit,
            });
        }
        let id = self.ids.next();
        self.claim(Some(&key), id)?;
        let mut words = self.encode(id, handler, 1, payload.into(), extra, Some(key));
        cell::set_lane(&mut words, lane);
        match self.push(&words, wait) {
            Ok(()) => Ok(id),
            Err(()) => Err(self.refused(&words, lane)),
        }
    }

    /// Frees a job its lane did not take, and says why.
    #[cold]
    fn refused(&self, words: &Words, lane: u8) -> SubmitError {
        self.free(words);
        if self.state() == RUNNING {
            SubmitError::Full {
                lane: self.lanes.name(lane).into(),
            }
        } else {
            SubmitError::ShuttingDown
        }
    }

    /// Pushes a job into its lane and wakes a worker; with `wait`, waits
    /// for room until it passes or the pool stops running. The first try
    /// is inlined into every submit path; waiting is not.
    #[inline(always)]
    fn push(&self, w: &Words, wait: Option<Duration>) -> Result<(), ()> {
        let lane = cell::lane(w);
        if self.lanes.push(lane, w) {
            self.wake.notify();
            return Ok(());
        }
        match wait {
            None => Err(()),
            Some(wait) => self.push_waiting(lane, w, wait),
        }
    }

    /// [`push`](Self::push) once the lane was full: retries until `wait`
    /// passes or the pool stops running.
    #[cold]
    #[inline(never)]
    fn push_waiting(&self, lane: u8, w: &Words, wait: Duration) -> Result<(), ()> {
        // `None`: no deadline (the timer waits for room until the pool stops).
        let deadline = Instant::now().checked_add(wait);
        let mut pause = Duration::from_micros(20);
        loop {
            for _ in 0..16 {
                std::thread::yield_now();
                if self.lanes.push(lane, w) {
                    self.wake.notify();
                    return Ok(());
                }
            }
            if self.state() != RUNNING {
                return Err(());
            }
            let now = Instant::now();
            let left = deadline.map_or(pause, |d| d.saturating_duration_since(now));
            if left.is_zero() {
                return Err(());
            }
            std::thread::sleep(pause.min(left));
            pause = (pause * 2).min(Duration::from_millis(1));
        }
    }

    /// Frees a job that will not run: its large payload, if it has one,
    /// and its idempotency key.
    fn free(&self, w: &Words) {
        let h = cell::read(w);
        if let Body::Outline(slot) = h.body {
            if let Some(Kept { key: Some(key), .. }) = self.payloads.take(slot) {
                self.dedupe.release(&key, h.id);
            }
        }
    }

    /// Claims an idempotency key for job `id`; nothing without one.
    fn claim(&self, key: Option<&Arc<[u8]>>, id: JobId) -> Result<(), SubmitError> {
        match key {
            None => Ok(()),
            Some(k) => self
                .dedupe
                .claim(k, id, || self.now_tick())
                .map_err(|existing| SubmitError::Duplicate { existing }),
        }
    }

    pub(crate) fn completed(&self, job: &Job) {
        if job.attempt() > 1 {
            lock(&self.history).remove(&job.id());
        }
        if let Some(key) = job.key_arc() {
            self.dedupe.complete(key, job.id(), self.now_tick());
        }
    }

    /// A failed attempt: retry after a backoff, or dead-letter.
    pub(crate) fn failed(&self, job: &mut Job, fail: &Fail, rand: u64) {
        let attempt = Attempt {
            attempt: job.attempt(),
            at_ms: wall_ms(),
            reason: fail.reason().to_string(),
        };
        let max_attempts = match job.extra().max_attempts {
            0 => self.retries.max_attempts,
            n => n,
        };
        let retry = !fail.is_permanent() && job.attempt() < max_attempts;
        if retry {
            let delay = self.retries.delay(job.attempt(), fail.delay(), rand);
            let due = self
                .now_tick()
                .saturating_add(u64::try_from(delay.as_micros()).unwrap_or(u64::MAX));
            let payload = job.take_payload();
            let mut words = self.encode(
                job.id(),
                job.handler(),
                job.attempt() + 1,
                payload,
                job.extra(),
                job.key_arc().cloned(),
            );
            cell::set_lane(&mut words, job.lane_index());
            // The attempt is recorded before the retry is filed: with a short
            // backoff the retry can run, and fail again, at once.
            lock(&self.history)
                .entry(job.id())
                .or_default()
                .push(attempt);
            if self.file_delayed(&timer::entry(due, 0, &words), Some(self.submit_wait)) {
                return;
            }
            // The timer stayed full: dead-letter rather than lose the job,
            // retry it at once, or hold the worker longer.
            let payload = self.payload_of(&words);
            let attempts = lock(&self.history).remove(&job.id()).unwrap_or_default();
            self.dead_letter(job, attempts, "the retry queue was full".into(), payload);
            return;
        }
        let mut attempts = lock(&self.history).remove(&job.id()).unwrap_or_default();
        let final_reason = attempt.reason.clone();
        attempts.push(attempt);
        let payload = job.take_payload();
        self.dead_letter(job, attempts, final_reason, payload);
    }

    fn dead_letter(
        &self,
        job: &Job,
        attempts: Vec<Attempt>,
        final_reason: String,
        payload: Box<[u8]>,
    ) {
        // It did not complete: the same work may be submitted again, and a
        // replay claims the key anew.
        if let Some(key) = job.key_arc() {
            self.dedupe.release(key, job.id());
        }
        let info = DeadJob {
            id: job.id(),
            name: job.name().to_string(),
            attempts,
            final_reason,
        };
        self.dead.push(Dead {
            info,
            handler: job.handler(),
            lane: job.lane_index(),
            payload,
            key: job.key_arc().cloned(),
        });
    }

    /// A job `Pool::abandon` gave up on, after its handler returned: its
    /// result was dropped; it goes to the dead-letter queue with the reason
    /// as its last attempt, or, for `Disposition::Drop`, nowhere.
    pub(crate) fn abandoned(&self, job: &mut Job, reason: &str, then: Disposition) {
        let mut attempts = lock(&self.history).remove(&job.id()).unwrap_or_default();
        if then == Disposition::Drop {
            // The caller keeps its own copy and handles the job itself; the
            // key is free for its next dispatch.
            if let Some(key) = job.key_arc() {
                self.dedupe.release(key, job.id());
            }
            drop(job.take_payload());
            return;
        }
        let final_reason = format!("abandoned: {reason}");
        attempts.push(Attempt {
            attempt: job.attempt(),
            at_ms: wall_ms(),
            reason: final_reason.clone(),
        });
        let payload = job.take_payload();
        self.dead_letter(job, attempts, final_reason, payload);
    }

    /// Takes a job's payload back out of its words (and the slab).
    fn payload_of(&self, w: &Words) -> Box<[u8]> {
        match cell::read(w).body {
            Body::Outline(slot) => self
                .payloads
                .take(slot)
                .map(|k| k.bytes)
                .unwrap_or_default(),
            Body::Inline(len) => {
                let mut out = [0u8; INLINE];
                let n = cell::copy_inline(w, len, &mut out);
                out[..n].into()
            }
        }
    }

    /// Words for a job, putting its payload and options in the slab when
    /// they do not fit the cell.
    fn encode(
        &self,
        id: JobId,
        handler: u32,
        attempt: u32,
        payload: Box<[u8]>,
        extra: Extra,
        key: Option<Arc<[u8]>>,
    ) -> Words {
        // A job with a key always goes out of line: its key rides with it.
        if key.is_none() {
            if let Some(w) = cell::pack(id, handler, attempt, &payload, extra) {
                return w;
            }
        }
        let kept = Kept {
            bytes: payload,
            extra,
            key,
        };
        cell::outline(id, handler, attempt, self.payloads.put(kept))
    }

    /// The timer thread's body. Returns the jobs it still holds when the
    /// pool stops, for shutdown's report.
    fn run_timer(&self) -> Vec<Words> {
        ON_POOL_THREAD.with(|c| c.set(true));
        let mut held = Held::new(self.timer.wheel_capacity());
        let mut due = Vec::new();
        let mut ticks = Vec::new();
        // Due jobs whose lane was full, oldest first in each lane: they wait
        // here rather than in front of the other lanes (PLAN D-044). A
        // delayed job or retry keeps its room in the timer's limit while it
        // waits (`Held::hold`); waiting ticks are bounded by the schedule
        // limit, since no new tick is taken while one waits.
        let mut blocked = Blocked::new(self.lanes.len());
        let mut pause = BLOCKED_MIN_US;
        while self.state() != STOPPING {
            let room = held.fill(&self.timer);
            let freed = self.retry_blocked(&mut blocked, &mut held);
            let next = held.take_due(self.now_tick(), &mut due);
            // While a tick waits for its lane, its schedule is not read
            // again, so a lane that stays full gets each schedule's tick
            // once when room appears, as a timer that waited would.
            let cron = if blocked.ticks == 0 {
                self.cron_due(&mut ticks)
            } else {
                None
            };
            let mut next = match (next, cron) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if !due.is_empty() || !ticks.is_empty() {
                for w in due.drain(..) {
                    if self.offer(&mut blocked, w, false) {
                        held.hold();
                    }
                }
                for t in ticks.drain(..) {
                    if let Some(w) = self.tick_job(&t) {
                        self.offer(&mut blocked, w, true);
                    }
                }
                // Time passed while pushing: look again before sleeping.
                continue;
            }
            if blocked.len > 0 {
                // A lane is full: try it again soon, backing off while
                // nothing moves. Overload only; with no lane full, the timer
                // stays tickless.
                pause = if freed {
                    BLOCKED_MIN_US
                } else {
                    (pause * 2).min(BLOCKED_MAX_US)
                };
                let again = self.now_tick().saturating_add(pause);
                next = Some(next.map_or(again, |n| n.min(again)));
            }
            // With the wheel full, entries left in the intake must wait for
            // room, so they do not keep the timer awake.
            if !self.timer.sleep_toward(next) && room {
                continue;
            }
            let now = self.now_tick();
            match next {
                Some(t) if t > now => std::thread::park_timeout(Duration::from_micros(t - now)),
                Some(_) => {}
                None => std::thread::park(),
            }
        }
        let mut left = held.into_jobs();
        left.extend(blocked.drain());
        left
    }

    /// Gives a due job to its lane, or, if the lane is full (or older jobs
    /// of that lane are already waiting), keeps it in `blocked`; true if
    /// kept. Once the pool is closing a job that finds no room is handed
    /// back for shutdown's report instead.
    fn offer(&self, blocked: &mut Blocked, w: Words, tick: bool) -> bool {
        let lane = blocked.lane_of(&w);
        let q = &mut blocked.lanes[lane];
        if q.is_empty() && self.lanes.push(lane as u8, &w) {
            self.wake.notify();
            return false;
        }
        if self.state() != RUNNING {
            self.hand_back(w);
            return false;
        }
        q.push_back((w, tick));
        blocked.len += 1;
        if tick {
            blocked.ticks += 1;
        }
        true
    }

    /// Moves waiting jobs into their lanes, oldest first, while there is
    /// room; true if any moved.
    fn retry_blocked(&self, blocked: &mut Blocked, held: &mut Held) -> bool {
        if blocked.len == 0 {
            return false;
        }
        let mut moved = false;
        let running = self.state() == RUNNING;
        for (i, q) in blocked.lanes.iter_mut().enumerate() {
            while let Some(&(w, tick)) = q.front() {
                if self.lanes.push(i as u8, &w) {
                    self.wake.notify();
                } else if running {
                    break;
                } else {
                    self.hand_back(w);
                }
                q.pop_front();
                moved = true;
                blocked.len -= 1;
                if tick {
                    blocked.ticks -= 1;
                } else {
                    held.release();
                }
            }
        }
        moved
    }

    /// A cron tick as a new job (attempt 1, the pool's retry policy, no
    /// options, lane `"default"`); `None` once the pool is shutting down.
    fn tick_job(&self, t: &Tick) -> Option<Words> {
        if self.state() != RUNNING {
            return None;
        }
        let id = self.ids.next();
        Some(self.encode(
            id,
            t.handler,
            1,
            t.payload.as_ref().into(),
            Extra::NONE,
            None,
        ))
    }

    /// Moves the due cron ticks into `out`, and returns the tick at which
    /// to look again: the next schedule's time, or sooner, so the wall clock
    /// is read at least every [`schedule::RECHECK_US`] while a schedule
    /// waits (`None` with no schedule: the timer stays tickless).
    fn cron_due(&self, out: &mut Vec<Tick>) -> Option<u64> {
        let mut s = lock(&self.schedules);
        if s.is_empty() {
            return None;
        }
        let wall = timer::wall_us();
        let next = s.take_due(wall, out)?;
        drop(s);
        // `next` is after `wall` unless it saturated at the end of the
        // clock's range; then look again after the usual pause.
        let wait = match next.saturating_sub(wall) {
            0 => schedule::RECHECK_US,
            w => w.min(schedule::RECHECK_US),
        };
        Some(self.now_tick().saturating_add(wait))
    }

    /// Hands a delayed job or retry to the timer, waiting up to `wait` for
    /// room (the timer is woken each time it is found full). Gives up early
    /// only when the pool stops.
    fn file_delayed(&self, e: &timer::Entry, wait: Option<Duration>) -> bool {
        if self.timer.submit(e) {
            return true;
        }
        let Some(wait) = wait else {
            return false;
        };
        let deadline = Instant::now().checked_add(wait);
        let mut pause = Duration::from_micros(20);
        loop {
            for _ in 0..16 {
                std::thread::yield_now();
                if self.timer.submit(e) {
                    return true;
                }
            }
            if self.state() == STOPPING {
                return false;
            }
            let left = deadline.map_or(pause, |d| d.saturating_duration_since(Instant::now()));
            if left.is_zero() {
                return false;
            }
            std::thread::sleep(pause.min(left));
            pause = (pause * 2).min(Duration::from_millis(1));
        }
    }

    /// A job for `handler` that must not run before `delay` has passed (and,
    /// with `not_before` set, before that wall-clock microsecond). Waits up
    /// to `wait` for room in the timer.
    pub(crate) fn submit_delayed(
        &self,
        name: &str,
        payload: &[u8],
        delay: Duration,
        not_before: u64,
        wait: Option<Duration>,
        opts: Opts,
    ) -> Result<JobId, SubmitError> {
        let Some(handler) = self.registry.lookup(name) else {
            return Err(SubmitError::UnknownHandler { name: name.into() });
        };
        if self.state() != RUNNING {
            return Err(SubmitError::ShuttingDown);
        }
        if payload.len() > self.payload_limit {
            return Err(SubmitError::TooLarge {
                size: payload.len(),
                limit: self.payload_limit,
            });
        }
        // Ticks are whole microseconds, read by truncation: rounding the
        // delay up and adding one tick means the job can never fire before
        // `delay` has passed.
        let due = self
            .now_tick()
            .saturating_add(micros_up(delay))
            .saturating_add(1);
        let id = self.ids.next();
        self.claim(opts.key.as_ref(), id)?;
        let extra = opts.extra(due);
        let mut words = self.encode(id, handler, 1, payload.into(), extra, opts.key);
        cell::set_lane(&mut words, opts.lane);
        if self.file_delayed(&timer::entry(due, not_before, &words), wait) {
            return Ok(id);
        }
        self.free(&words);
        if self.state() == RUNNING {
            Err(SubmitError::DelayedFull {
                limit: self.timer.limit(),
            })
        } else {
            Err(SubmitError::ShuttingDown)
        }
    }
}

impl Shared {
    /// `submit_after`: a zero delay is a plain submit.
    pub(crate) fn submit_after(
        &self,
        name: &str,
        payload: &[u8],
        delay: Duration,
        wait: Option<Duration>,
        opts: Opts,
    ) -> Result<JobId, SubmitError> {
        if delay.is_zero() {
            return self.submit_with(name, payload, wait, opts);
        }
        self.submit_delayed(name, payload, delay, 0, wait, opts)
    }

    /// `submit_at`: a time not in the future is a plain submit.
    pub(crate) fn submit_at(
        &self,
        name: &str,
        payload: &[u8],
        at: SystemTime,
        wait: Option<Duration>,
        opts: Opts,
    ) -> Result<JobId, SubmitError> {
        let delay = at
            .duration_since(SystemTime::now())
            .unwrap_or(Duration::ZERO);
        let not_before = at
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| micros_up(d).max(1));
        if delay.is_zero() || not_before == 0 {
            return self.submit_with(name, payload, wait, opts);
        }
        self.submit_delayed(name, payload, delay, not_before, wait, opts)
    }
}

/// Options for one submit, set through [`JobBuilder`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Opts {
    /// How long after it is due the job should be done by.
    pub(crate) deadline: Option<Duration>,
    /// Attempts allowed, the first run included; 0 for the pool's policy.
    pub(crate) max_attempts: u32,
    /// The lane's index; 0 is `"default"`.
    pub(crate) lane: u8,
    /// The idempotency key, checked for length when it was set.
    pub(crate) key: Option<Arc<[u8]>>,
}

impl Opts {
    /// No options: the plain submit.
    pub(crate) const NONE: Opts = Opts {
        deadline: None,
        max_attempts: 0,
        lane: 0,
        key: None,
    };

    /// What the job carries, for a job due at tick `due`.
    fn extra(&self, due: u64) -> Extra {
        Extra {
            // Never 0, which means "none".
            deadline: self
                .deadline
                .map_or(0, |d| due.saturating_add(micros_up(d)).max(1)),
            max_attempts: self.max_attempts,
        }
    }
}

/// The timer's due jobs that are waiting for room in their lane.
struct Blocked {
    /// Per lane, oldest first; `true` marks a cron tick.
    lanes: Vec<VecDeque<(Words, bool)>>,
    len: usize,
    ticks: usize,
}

impl Blocked {
    fn new(lanes: usize) -> Self {
        Blocked {
            lanes: (0..lanes.max(1)).map(|_| VecDeque::new()).collect(),
            len: 0,
            ticks: 0,
        }
    }

    /// The job's lane, as `Lanes::push` reads it: an index the pool does
    /// not have (only forged words carry one) is `"default"`.
    fn lane_of(&self, w: &Words) -> usize {
        let lane = usize::from(cell::lane(w));
        if lane < self.lanes.len() { lane } else { 0 }
    }

    fn drain(self) -> impl Iterator<Item = Words> {
        self.lanes.into_iter().flatten().map(|(w, _)| w)
    }
}

/// `d` in whole microseconds, rounded up.
/// `s` cut to at most `limit` bytes, on a character boundary.
fn cut(s: &str, limit: usize) -> &str {
    if s.len() <= limit {
        return s;
    }
    let mut end = limit;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

pub(crate) fn micros_up(d: Duration) -> u64 {
    let us = d.as_micros() + u128::from(d.subsec_nanos() % 1_000 != 0);
    u64::try_from(us).unwrap_or(u64::MAX)
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// A pool of workers that runs registered handlers on submitted jobs.
///
/// ```
/// use std::time::Duration;
/// use task_io::{Fail, Job, Pool};
///
/// fn send_email(job: &Job) -> Result<(), Fail> {
///     let to = std::str::from_utf8(job.payload()).map_err(Fail::permanent)?;
///     // ... send it; a network error would be `Err(Fail::retry(e))`.
///     let _ = to;
///     Ok(())
/// }
///
/// let pool = Pool::new()?;
/// pool.register("send_email", send_email)?;
/// pool.submit("send_email", b"someone@example.com")?;
/// let report = pool.shutdown(Duration::from_secs(10))?;
/// assert!(report.returned.is_empty() && report.abandoned.is_empty());
/// # Ok::<(), task_io::Error>(())
/// ```
pub struct Pool {
    pub(crate) shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    timer: Option<JoinHandle<Vec<Words>>>,
}

/// What [`Pool::shutdown`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShutdownReport {
    /// Jobs run to a result while draining.
    pub ran: u64,
    /// Jobs not started by the deadline, and delayed jobs and retries not
    /// yet due: handed back (with no store configured they end with the pool; the ids let a
    /// caller resubmit what matters).
    pub returned: Vec<JobId>,
    /// Jobs still running at the deadline; their results are dropped.
    pub abandoned: Vec<JobId>,
}

/// A job a worker is running, as [`Pool::running`] saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Running {
    /// The job's id.
    pub id: JobId,
    /// The name its handler was registered under.
    pub handler: String,
    /// Its lane.
    pub lane: String,
    /// Which attempt this is, from 1.
    pub attempt: u32,
    /// When it should be done by, if it was submitted with
    /// [`JobBuilder::deadline`]; the same as [`Job::deadline`].
    pub deadline: Option<Instant>,
    /// True once [`Pool::abandon`] gave up on it: its handler has not
    /// returned yet, and its result will be dropped when it does.
    pub abandoned: bool,
    /// The worker running it.
    pub worker: WorkerId,
}

/// A worker of a pool: opaque, small, and stable for the worker's life.
/// Compare it, hash it, print it; nothing else. Once the controller
/// replaces workers, a replacement gets a new id, so counts kept per worker
/// never mix a worker with the one that replaced it.
///
/// ```
/// use std::collections::HashSet;
/// use std::sync::{Arc, Barrier};
/// use std::time::Duration;
/// use task_io::{Job, Pool};
///
/// let pool = Pool::builder().workers(2..=2).build()?;
/// let both = Arc::new(Barrier::new(3));
/// let done = Arc::new(Barrier::new(3));
/// let (b, d) = (both.clone(), done.clone());
/// pool.register("hold", move |_: &Job| {
///     b.wait();
///     d.wait();
///     Ok(())
/// })?;
/// pool.submit("hold", b"")?;
/// pool.submit("hold", b"")?;
/// both.wait(); // both jobs are running, one per worker
/// let workers: HashSet<_> = pool.running().iter().map(|r| r.worker).collect();
/// assert_eq!(workers.len(), 2);
/// assert!(workers.iter().all(|w| w.to_string().starts_with('w')));
/// done.wait();
/// # pool.shutdown(Duration::from_secs(5))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkerId(u64);

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "w{}", self.0)
    }
}

/// What becomes of a job [`Pool::abandon_with`] gives up on, once its
/// handler returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Disposition {
    /// It goes to the dead-letter queue with the reason as its last
    /// attempt, where it can be inspected and replayed. What
    /// [`Pool::abandon`] does.
    DeadLetter,
    /// It is discarded: no dead-letter entry, no retry. For a caller that
    /// keeps its own copy of the work and dispatches it again itself.
    Drop,
}

impl Pool {
    /// A pool with every default: workers from the CPU count, one lane of
    /// 65,536 jobs, 64 KiB payloads, and [`RetryPolicy::DEFAULT`].
    ///
    /// # Errors
    ///
    /// [`Error::Build`] wrapping [`BuildError::Threads`] if the operating
    /// system refuses a thread.
    ///
    /// ```
    /// # use std::time::Duration;
    /// let pool = task_io::Pool::new()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), task_io::Error>(())
    /// ```
    pub fn new() -> Result<Pool, Error> {
        Builder::default().build().map_err(Error::Build)
    }

    /// A [`Builder`] to set the pool's limits.
    ///
    /// ```
    /// # use std::time::Duration;
    /// let pool = task_io::Pool::builder().workers(2..=2).build()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn builder() -> Builder {
        Builder::default()
    }

    fn start(
        b: &Builder,
        lanes: Vec<(Box<str>, u32)>,
        cap: usize,
        start: usize,
    ) -> Result<Pool, BuildError> {
        let shared = Arc::new(Shared {
            registry: Registry::new(),
            lanes: Lanes::new(lanes, b.lane_capacity),
            wake: Wake::new(cap),
            payloads: Payloads::new(),
            dedupe: Dedupe::new(micros_up(b.dedupe_window), b.dedupe_capacity),
            dead: DeadLetters::new(DLQ_LIMIT),
            timer: Timer::new(b.delayed_capacity),
            schedules: Mutex::new(Schedules::new(schedule::LIMIT)),
            ids: IdGen::new(),
            history: Mutex::new(HashMap::new()),
            retries: b.retries,
            payload_limit: b.payload_limit,
            submit_wait: SUBMIT_WAIT,
            state: AtomicU8::new(RUNNING),
            workers: (0..cap).map(|_| Record::new()).collect(),
            live: AtomicUsize::new(0),
            handed_back: Mutex::new(Vec::new()),
            waiter: Mutex::new(None),
            epoch: Instant::now(),
        });
        let mut pool = Pool {
            shared: shared.clone(),
            workers: Vec::with_capacity(start),
            timer: None,
        };
        let s = shared.clone();
        let timer = std::thread::Builder::new()
            .name("task-io-timer".into())
            .spawn(move || s.run_timer())
            .map_err(BuildError::Threads)?;
        // Before any worker exists or any caller has the pool, so no submit
        // or retry can come first (PLAN D-040).
        shared.timer.set_waker(timer.thread().clone());
        pool.timer = Some(timer);
        for slot in 0..start {
            let s = shared.clone();
            shared.live.fetch_add(1, Ordering::SeqCst);
            match std::thread::Builder::new()
                .name(format!("task-io-worker-{slot}"))
                .spawn(move || worker::run(s, slot))
            {
                Ok(h) => pool.workers.push(h),
                Err(e) => {
                    shared.live.fetch_sub(1, Ordering::SeqCst);
                    // Dropping the pool stops the threads already started.
                    return Err(BuildError::Threads(e));
                }
            }
        }
        Ok(pool)
    }

    /// Binds `name` to a handler: any `Fn(&Job) -> Result<(), Fail>`.
    ///
    /// # Errors
    ///
    /// [`RegisterError::InvalidName`] unless the name is 1 to 64 bytes of
    /// `[a-zA-Z0-9_.-]`; [`RegisterError::AlreadyRegistered`] if the name is
    /// taken (never a silent replace); [`RegisterError::TooMany`] past 1,024
    /// handlers.
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool, RegisterError};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("resize", |_: &Job| Ok(()))?;
    /// assert!(matches!(
    ///     pool.register("resize", |_: &Job| Ok(())),
    ///     Err(RegisterError::AlreadyRegistered { .. })
    /// ));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn register<H>(&self, name: &str, handler: H) -> Result<(), RegisterError>
    where
        H: Fn(&Job) -> Result<(), Fail> + Send + Sync + 'static,
    {
        self.shared
            .registry
            .register(name, Box::new(handler))
            .map(|_| ())
    }

    /// Submits a job: `payload` for the handler registered as `name`.
    /// Waits for room up to 1 second when the lane is full.
    ///
    /// # Errors
    ///
    /// [`SubmitError::UnknownHandler`], [`SubmitError::TooLarge`],
    /// [`SubmitError::Full`] (no room within the wait), or
    /// [`SubmitError::ShuttingDown`].
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool, SubmitError};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("log", |_: &Job| Ok(()))?;
    /// let id = pool.submit("log", b"line")?;
    /// println!("submitted {id}");
    /// assert!(matches!(pool.submit("nope", b""), Err(SubmitError::UnknownHandler { .. })));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError> {
        self.shared
            .submit(name, payload, Some(self.shared.submit_wait))
    }

    /// As [`submit`](Self::submit), but never waits: a full lane returns
    /// [`SubmitError::Full`] at once.
    ///
    /// # Errors
    ///
    /// As [`submit`](Self::submit).
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("ping", |_: &Job| Ok(()))?;
    /// pool.try_submit("ping", b"")?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn try_submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError> {
        self.shared.submit(name, payload, None)
    }

    /// Submits a job that runs once `delay` has passed, never before. A
    /// zero delay is a plain [`submit`](Self::submit).
    ///
    /// The job waits in the timer, which holds up to
    /// [`Builder::delayed_capacity`] delayed jobs and retries; when it is
    /// full the submit waits for room up to 1 second.
    ///
    /// # Errors
    ///
    /// [`SubmitError::UnknownHandler`], [`SubmitError::TooLarge`],
    /// [`SubmitError::DelayedFull`] (no room within the wait), or
    /// [`SubmitError::ShuttingDown`].
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("remind", |_: &Job| Ok(()))?;
    /// let id = pool.submit_after("remind", Duration::from_millis(20), b"call back")?;
    /// println!("{id} runs in 20 ms or later");
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn submit_after(
        &self,
        name: &str,
        delay: Duration,
        payload: &[u8],
    ) -> Result<JobId, SubmitError> {
        self.shared.submit_after(
            name,
            payload,
            delay,
            Some(self.shared.submit_wait),
            Opts::NONE,
        )
    }

    /// Submits a job that runs at wall-clock time `at` or later, never
    /// before, even if the system clock is set back meanwhile; a time not
    /// in the future is a plain [`submit`](Self::submit). A clock set
    /// forward does not bring the job earlier: it runs once the time left
    /// when it was submitted has passed.
    ///
    /// # Errors
    ///
    /// As [`submit_after`](Self::submit_after).
    ///
    /// ```
    /// # use std::time::{Duration, SystemTime};
    /// use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("report", |_: &Job| Ok(()))?;
    /// let at = SystemTime::now() + Duration::from_millis(20);
    /// pool.submit_at("report", at, b"daily")?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn submit_at(
        &self,
        name: &str,
        at: SystemTime,
        payload: &[u8],
    ) -> Result<JobId, SubmitError> {
        self.shared
            .submit_at(name, payload, at, Some(self.shared.submit_wait), Opts::NONE)
    }

    /// One job with options: a deadline, a delay or a wall-clock time, and
    /// an attempt limit ([`JobBuilder`]).
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("charge_card", |_: &Job| Ok(()))?;
    /// pool.job("charge_card", b"order-1042")
    ///     .deadline(Duration::from_secs(5))
    ///     .max_attempts(3)
    ///     .submit()?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn job<'a>(&'a self, name: &'a str, payload: &'a [u8]) -> JobBuilder<'a> {
        JobBuilder::new(self, name, payload)
    }

    /// Submits `payload` for the handler registered as `name` at every tick
    /// of the cron expression `expr`, by the wall clock in UTC.
    ///
    /// `expr` is five fields (minute, hour, day of month, month, day of
    /// week) or six with seconds first. Each field takes `*`, numbers,
    /// lists (`1,15`), ranges (`1-5`), and steps (`*/10`, `5-50/5`, and `a/n`
    /// from `a` to the top of the field); months and days take their names
    /// (`jan`, `mon`) in any case, and Sunday is 0 or 7. Instead of the
    /// fields: `@yearly` (or `@annually`), `@monthly`, `@weekly`, `@daily`
    /// (or `@midnight`), `@hourly`. When both day fields are restricted, a
    /// day matching either runs (the Vixie cron rule). At most 256 bytes of
    /// ASCII.
    ///
    /// A tick never runs before its second begins by the wall clock, and a
    /// clock set back never runs a tick twice. A tick missed while no pool
    /// ran is not replayed. When the pool falls behind by several ticks of
    /// one schedule (the clock was set forward, or its lane stayed full),
    /// that schedule runs once and goes on from its next tick after the
    /// present, so it never runs in a burst. The timer reads the wall clock
    /// at least once a second while any schedule waits, so a tick runs at
    /// most about a second late after such a clock change.
    ///
    /// Each tick is a new job, with the pool's retry policy. A pool holds at
    /// most 65,536 schedules.
    ///
    /// # Errors
    ///
    /// [`CronError::Parse`] with the byte offset of the problem;
    /// [`CronError::NeverFires`] for an expression that matches no date
    /// (the 30th of February); [`CronError::Submit`] wrapping
    /// [`SubmitError::UnknownHandler`], [`SubmitError::TooLarge`], or
    /// [`SubmitError::ShuttingDown`]; [`CronError::TooMany`] at the limit.
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{CronError, Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("sweep_sessions", |_: &Job| Ok(()))?;
    /// // 03:00 UTC every day.
    /// let nightly = pool.cron("0 3 * * *", "sweep_sessions", b"")?;
    /// // Every 15 seconds, on weekdays.
    /// pool.cron("*/15 * * * * mon-fri", "sweep_sessions", b"short")?;
    /// assert!(matches!(
    ///     pool.cron("0 0 30 feb *", "sweep_sessions", b""),
    ///     Err(CronError::NeverFires)
    /// ));
    /// pool.unschedule(nightly)?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn cron(&self, expr: &str, name: &str, payload: &[u8]) -> Result<ScheduleId, CronError> {
        let cron = crate::time::Cron::parse(expr)?;
        let s = &self.shared;
        let Some(handler) = s.registry.lookup(name) else {
            return Err(CronError::Submit(SubmitError::UnknownHandler {
                name: name.into(),
            }));
        };
        if payload.len() > s.payload_limit {
            return Err(CronError::Submit(SubmitError::TooLarge {
                size: payload.len(),
                limit: s.payload_limit,
            }));
        }
        if s.state() != RUNNING {
            return Err(CronError::Submit(SubmitError::ShuttingDown));
        }
        let id = lock(&s.schedules).add(cron, handler, payload.into(), timer::wall_us())?;
        // The timer may be asleep toward a later time (or with none).
        s.timer.wake();
        Ok(id)
    }

    /// Removes a schedule: no tick of it is submitted after this returns.
    /// A tick already submitted still runs.
    ///
    /// # Errors
    ///
    /// [`CronError::UnknownSchedule`] if no schedule of this pool has the
    /// id (it was removed already, or another pool made it).
    ///
    /// ```
    /// # use std::time::Duration;
    /// use task_io::{CronError, Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("digest", |_: &Job| Ok(()))?;
    /// let id = pool.cron("@weekly", "digest", b"")?;
    /// pool.unschedule(id)?;
    /// assert!(matches!(pool.unschedule(id), Err(CronError::UnknownSchedule)));
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn unschedule(&self, id: ScheduleId) -> Result<(), CronError> {
        if lock(&self.shared.schedules).remove(id) {
            Ok(())
        } else {
            Err(CronError::UnknownSchedule)
        }
    }

    /// The jobs the workers are running now, one entry per busy worker, in
    /// worker order.
    ///
    /// A snapshot: a job may finish, and another start, as soon as it is
    /// read. Reading costs nothing on the job path: each worker already
    /// keeps a record of its job on its own cache line, and this reads
    /// those records without a lock. It allocates the list. No start time
    /// is kept, since that would read the clock on every job; a watchdog
    /// compares [`Running::deadline`] with the time, or remembers when it
    /// first saw an id.
    ///
    /// ```
    /// use std::sync::mpsc;
    /// use std::time::Duration;
    /// use task_io::{Job, Pool};
    ///
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// let (started, wait) = mpsc::channel();
    /// let (release, gate) = mpsc::channel::<()>();
    /// let gate = std::sync::Mutex::new(gate);
    /// pool.register("report", move |_: &Job| {
    ///     let _ = started.send(());
    ///     let _ = gate.lock().map(|g| g.recv());
    ///     Ok(())
    /// })?;
    /// let id = pool.job("report", b"").deadline(Duration::from_secs(60)).submit()?;
    /// wait.recv()?;
    ///
    /// let running = pool.running();
    /// assert_eq!(running.len(), 1);
    /// assert_eq!(running[0].id, id);
    /// assert_eq!(running[0].handler, "report");
    /// assert_eq!(running[0].lane, "default");
    /// assert!(running[0].deadline.is_some());
    ///
    /// release.send(())?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn running(&self) -> Vec<Running> {
        self.shared
            .workers
            .iter()
            .enumerate()
            .filter_map(|(slot, rec)| Some(self.describe(slot, rec.seen()?)))
            .collect()
    }

    /// The running job with this id, if a worker is running it: what
    /// [`running`](Pool::running) would list for it, found without building
    /// the whole list. It allocates only the two names, and only when it
    /// finds the job.
    ///
    /// ```
    /// use std::time::Duration;
    /// use task_io::{Job, Pool};
    ///
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("quick", |_: &Job| Ok(()))?;
    /// let id = pool.submit("quick", b"")?;
    /// # std::thread::sleep(Duration::from_millis(50));
    /// // Long done by now: a watchdog reads `None` as "not running".
    /// assert!(pool.running_job(id).is_none());
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn running_job(&self, id: JobId) -> Option<Running> {
        self.shared
            .workers
            .iter()
            .enumerate()
            .find_map(|(slot, rec)| {
                let seen = rec.seen()?;
                (seen.id() == id).then(|| self.describe(slot, seen))
            })
    }

    fn describe(&self, slot: usize, seen: record::Seen) -> Running {
        let s = &self.shared;
        let (handler, lane, attempt) = cell::word2(seen.words[2]);
        Running {
            id: seen.id(),
            handler: s
                .registry
                .get(handler)
                .map(|e| e.name.to_string())
                .unwrap_or_default(),
            lane: s.lanes.name(lane).to_string(),
            attempt,
            deadline: match seen.deadline {
                0 => None,
                d => s.epoch.checked_add(Duration::from_micros(d)),
            },
            abandoned: seen.abandoned,
            worker: WorkerId(slot as u64),
        }
    }

    /// Gives up on a running job. Its result is dropped when its handler
    /// returns, and the job goes to the dead-letter queue with `reason` as
    /// its last attempt (`"abandoned: {reason}"`, cut to 256 bytes), so it
    /// is never retried and never counted as done, and can be replayed.
    ///
    /// The handler is not interrupted: a Rust thread cannot be stopped
    /// safely, so it runs until it returns, and its worker serves no other
    /// job until then. A handler that may never return belongs in an
    /// isolated worker, which can be killed. Abandoning a job already
    /// abandoned does nothing and keeps the first reason. A job still
    /// running when [`shutdown`](Pool::shutdown)'s deadline passes is
    /// listed in the report as abandoned instead.
    ///
    /// # Errors
    ///
    /// [`AbandonError::NotRunning`] when no worker is running `id`: it has
    /// not started, has finished, or does not exist. To stop a job that has
    /// not started, cancel it.
    ///
    /// ```
    /// use std::sync::mpsc;
    /// use std::time::Duration;
    /// use task_io::{AbandonError, Job, Pool};
    ///
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// let (started, wait) = mpsc::channel();
    /// let (release, gate) = mpsc::channel::<()>();
    /// let gate = std::sync::Mutex::new(gate);
    /// pool.register("slow", move |_: &Job| {
    ///     let _ = started.send(());
    ///     let _ = gate.lock().map(|g| g.recv());
    ///     Ok(())
    /// })?;
    /// let id = pool.submit("slow", b"")?;
    /// wait.recv()?;
    ///
    /// pool.abandon(id, "took too long")?;
    /// assert!(pool.running()[0].abandoned);
    /// release.send(())?; // the handler returns; its Ok is dropped
    /// # let report = pool.shutdown(Duration::from_secs(5))?;
    /// # assert!(report.abandoned.is_empty());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn abandon(&self, id: JobId, reason: &str) -> Result<(), AbandonError> {
        self.abandon_with(id, reason, Disposition::DeadLetter)
    }

    /// [`abandon`](Pool::abandon), choosing what becomes of the job when
    /// its handler returns: [`Disposition::DeadLetter`] (what `abandon`
    /// does) or [`Disposition::Drop`], which discards it, for a caller that
    /// keeps its own copy and dispatches the work again itself. Abandoning
    /// again keeps the first reason and disposition.
    ///
    /// # Errors
    ///
    /// [`AbandonError::NotRunning`], as for `abandon`.
    ///
    /// ```
    /// use std::sync::mpsc;
    /// use std::time::Duration;
    /// use task_io::{Disposition, Job, Pool};
    ///
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// let (started, wait) = mpsc::channel();
    /// let (release, gate) = mpsc::channel::<()>();
    /// let gate = std::sync::Mutex::new(gate);
    /// pool.register("task", move |_: &Job| {
    ///     let _ = started.send(());
    ///     let _ = gate.lock().map(|g| g.recv());
    ///     Ok(())
    /// })?;
    /// let id = pool.submit("task", b"")?;
    /// wait.recv()?;
    /// pool.abandon_with(id, "lease lapsed", Disposition::Drop)?;
    /// release.send(())?;
    /// while pool.running_job(id).is_some() {
    ///     std::thread::yield_now();
    /// }
    /// # std::thread::sleep(Duration::from_millis(20));
    /// assert_eq!(pool.dlq().len(), 0); // dropped, not dead-lettered
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn abandon_with(
        &self,
        id: JobId,
        reason: &str,
        then: Disposition,
    ) -> Result<(), AbandonError> {
        let reason = cut(reason, ABANDON_REASON_LIMIT);
        for rec in self.shared.workers.iter() {
            match rec.abandon(id, reason, then) {
                Abandon::Done | Abandon::Already => return Ok(()),
                Abandon::NotHere => {}
            }
        }
        Err(AbandonError::NotRunning)
    }

    /// The dead-letter queue.
    ///
    /// ```
    /// # use std::time::Duration;
    /// let pool = task_io::Pool::builder().workers(1..=1).build()?;
    /// assert_eq!(pool.dlq().len(), 0);
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn dlq(&self) -> Dlq<'_> {
        Dlq { pool: self }
    }

    /// Stops accepting jobs and drains: workers keep running queued jobs
    /// until none is left or `deadline` passes. Jobs not started by then,
    /// and retries not yet due, are listed as returned; jobs still running
    /// are listed as abandoned and their results dropped. Joins every
    /// thread except those still in a handler at the deadline.
    ///
    /// # Errors
    ///
    /// [`ShutdownError::FromHandler`] when called on one of the pool's own
    /// threads (the pool is then stopped without draining).
    ///
    /// ```
    /// use std::sync::atomic::{AtomicUsize, Ordering};
    /// use std::time::Duration;
    /// use task_io::{Job, Pool};
    ///
    /// static RUNS: AtomicUsize = AtomicUsize::new(0);
    /// let pool = Pool::builder().workers(2..=2).build()?;
    /// pool.register("work", |_: &Job| {
    ///     RUNS.fetch_add(1, Ordering::Relaxed);
    ///     Ok(())
    /// })?;
    /// for _ in 0..100 {
    ///     pool.submit("work", b"")?;
    /// }
    /// let report = pool.shutdown(Duration::from_secs(10))?;
    /// // Every job ran: some before `shutdown` was called, the rest
    /// // (`report.ran`) while it drained.
    /// assert_eq!(RUNS.load(Ordering::Relaxed), 100);
    /// assert!(report.ran <= 100);
    /// assert!(report.returned.is_empty() && report.abandoned.is_empty());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn shutdown(mut self, deadline: Duration) -> Result<ShutdownReport, ShutdownError> {
        if ON_POOL_THREAD.with(Cell::get) {
            return Err(ShutdownError::FromHandler);
        }
        let s = self.shared.clone();
        let started = Instant::now();
        let done_before: u64 = s
            .workers
            .iter()
            .map(|r| r.done.load(Ordering::Relaxed))
            .sum();
        *lock(&s.waiter) = Some(std::thread::current());
        s.state.store(CLOSING, Ordering::SeqCst);
        s.wake.unpark_all();
        while s.live.load(Ordering::SeqCst) > 0 {
            let left = deadline.saturating_sub(started.elapsed());
            if left.is_zero() {
                break;
            }
            std::thread::park_timeout(left.min(Duration::from_millis(10)));
        }
        s.state.store(STOPPING, Ordering::SeqCst);
        let mut report = ShutdownReport::default();
        let mut abandoned_slots = Vec::new();
        for (slot, rec) in s.workers.iter().enumerate() {
            if let Some(id) = rec.fence() {
                report.abandoned.push(id);
                abandoned_slots.push(slot);
            }
        }
        s.wake.unpark_all();
        s.timer.wake();
        // A handler that read RUNNING before the stop may still be pushing
        // a follow-up job; its push gives up quickly now the pool stops.
        for rec in s.workers.iter() {
            while rec.submitting.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
        }
        for (slot, h) in std::mem::take(&mut self.workers).into_iter().enumerate() {
            if abandoned_slots.contains(&slot) {
                // Still in a handler: left to finish on its own; its result
                // is dropped.
                drop(h);
            } else {
                let _ = h.join();
            }
        }
        let mut back: Vec<Words> = Vec::new();
        if let Some(t) = self.timer.take() {
            if let Ok(left) = t.join() {
                back.extend(left);
            }
        }
        back.append(&mut lock(&s.handed_back));
        while let Some(w) = s.lanes.pop_any() {
            back.push(w);
        }
        back.extend(s.timer.drain());
        for w in &back {
            report.returned.push(cell::read(w).id);
            s.free(w);
        }
        let done_after: u64 = s
            .workers
            .iter()
            .map(|r| r.done.load(Ordering::Relaxed))
            .sum();
        report.ran = done_after - done_before;
        lock(&s.history).clear();
        Ok(report)
    }
}

impl Drop for Pool {
    /// Dropping a pool without `shutdown` stops it at once: workers finish
    /// the job they are running and exit; queued jobs end with the pool.
    /// Nothing waits for the threads.
    fn drop(&mut self) {
        self.shared.state.store(STOPPING, Ordering::SeqCst);
        self.shared.wake.unpark_all();
        self.shared.timer.wake();
    }
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool")
            .field("workers", &self.workers.len())
            .field("dead", &self.shared.dead.len())
            .finish_non_exhaustive()
    }
}
