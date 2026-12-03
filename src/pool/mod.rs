//! The pool: register handlers, submit jobs, workers run them, failures are
//! retried with backoff or dead-lettered, and shutdown drains.
//!
//! This is the first slice of the `0.3.0` pipeline: one lane, a fixed
//! worker count, retries, the dead-letter queue, and shutdown with a
//! deadline. Lanes with weights, delayed submits, cron, keys, leases,
//! events, health, and the controller that scales and repairs workers come
//! in later changes (`dev/ROADMAP.md`).

mod builder;
mod cell;
mod dlq;
mod job;
mod payload;
mod registry;
mod timer;
mod worker;

pub use builder::Builder;
pub use dlq::Dlq;
pub use job::Job;

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{JoinHandle, Thread};
use std::time::{Duration, Instant, SystemTime};

use crate::error::{BuildError, Error, RegisterError, ShutdownError, SubmitError};
use crate::job::{Fail, IdGen, JobId};
use crate::queue::{Ring, Wake};
use crate::retry::RetryPolicy;
use crate::store::{Attempt, DeadJob};
use cell::{Body, INLINE, WORDS, Words};
use dlq::{Dead, DeadLetters};
use payload::Payloads;
use registry::Registry;
use timer::Timer;
use worker::{ON_POOL_THREAD, Record};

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
    pub(crate) ring: Ring<WORDS>,
    pub(crate) wake: Wake,
    pub(crate) payloads: Payloads,
    pub(crate) dead: DeadLetters,
    timer: Timer,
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

    /// A worker leaves when the pool stops, or when it is closing and the
    /// ring is empty.
    pub(crate) fn workers_should_exit(&self) -> bool {
        match self.state() {
            RUNNING => false,
            CLOSING => self.ring.is_empty(),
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
        self.submit_index(handler, payload, wait)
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
        payload: &[u8],
        wait: Option<Duration>,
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
        let words = if payload.len() <= INLINE {
            cell::inline(id, handler, 1, payload)
        } else {
            cell::outline(id, handler, 1, self.payloads.put(payload.into()))
        };
        match self.push(&words, wait) {
            Ok(()) => Ok(id),
            Err(()) => {
                self.free(&words);
                if self.state() == RUNNING {
                    Err(SubmitError::Full {
                        lane: "default".into(),
                    })
                } else {
                    Err(SubmitError::ShuttingDown)
                }
            }
        }
    }

    /// Pushes a job and wakes a worker; with `wait`, waits for room until
    /// it passes or the pool stops running.
    fn push(&self, w: &Words, wait: Option<Duration>) -> Result<(), ()> {
        if self.ring.push(w) {
            self.wake.notify();
            return Ok(());
        }
        let Some(wait) = wait else {
            return Err(());
        };
        // `None`: no deadline (the timer waits for room until the pool stops).
        let deadline = Instant::now().checked_add(wait);
        let mut pause = Duration::from_micros(20);
        loop {
            for _ in 0..16 {
                std::thread::yield_now();
                if self.ring.push(w) {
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

    /// Frees a job's large payload, if it has one.
    fn free(&self, w: &Words) {
        if let Body::Outline(key) = cell::read(w).body {
            let _ = self.payloads.take(key);
        }
    }

    pub(crate) fn completed(&self, job: &Job) {
        if job.attempt() > 1 {
            lock(&self.history).remove(&job.id());
        }
    }

    /// A failed attempt: retry after a backoff, or dead-letter.
    pub(crate) fn failed(&self, job: &mut Job, fail: &Fail, rand: u64) {
        let attempt = Attempt {
            attempt: job.attempt(),
            at_ms: wall_ms(),
            reason: fail.reason().to_string(),
        };
        let retry = !fail.is_permanent() && job.attempt() < self.retries.max_attempts;
        if retry {
            let delay = self.retries.delay(job.attempt(), fail.delay(), rand);
            let due = self
                .now_tick()
                .saturating_add(u64::try_from(delay.as_micros()).unwrap_or(u64::MAX));
            let payload = job.take_payload();
            let words = self.encode(job.id(), job.handler(), job.attempt() + 1, payload);
            match self.timer.schedule(due, words) {
                Ok(()) => {
                    lock(&self.history)
                        .entry(job.id())
                        .or_default()
                        .push(attempt);
                    return;
                }
                Err(words) => {
                    // The timer is full: dead-letter rather than lose the job
                    // or retry it at once.
                    let payload = self.payload_of(&words);
                    let mut attempts = lock(&self.history).remove(&job.id()).unwrap_or_default();
                    attempts.push(attempt);
                    self.dead_letter(job, attempts, "the retry queue was full".into(), payload);
                    return;
                }
            }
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
        let info = DeadJob {
            id: job.id(),
            name: job.name().to_string(),
            attempts,
            final_reason,
        };
        self.dead.push(Dead {
            info,
            handler: job.handler(),
            payload,
        });
    }

    /// Takes a job's payload back out of its words (and the slab).
    fn payload_of(&self, w: &Words) -> Box<[u8]> {
        match cell::read(w).body {
            Body::Outline(key) => self.payloads.take(key).unwrap_or_default(),
            Body::Inline(len) => {
                let mut out = [0u8; INLINE];
                let n = cell::copy_inline(w, len, &mut out);
                out[..n].into()
            }
        }
    }

    /// Words for a job, putting a large payload in the slab.
    fn encode(&self, id: JobId, handler: u32, attempt: u32, payload: Box<[u8]>) -> Words {
        if payload.len() <= INLINE {
            cell::inline(id, handler, attempt, &payload)
        } else {
            cell::outline(id, handler, attempt, self.payloads.put(payload))
        }
    }

    /// The timer thread's body.
    fn run_timer(&self) {
        ON_POOL_THREAD.with(|c| c.set(true));
        self.timer.attach(std::thread::current());
        let mut due = Vec::new();
        while self.state() != STOPPING {
            let now = self.now_tick();
            let next = self.timer.take_due(now, &mut due);
            for w in due.drain(..) {
                if self.push(&w, Some(Duration::MAX)).is_err() {
                    // Stopping: shutdown reports it as returned.
                    self.hand_back(w);
                }
            }
            match next {
                Some(t) if t > now => std::thread::park_timeout(Duration::from_micros(t - now)),
                Some(_) => {}
                None => std::thread::park(),
            }
        }
    }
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
    timer: Option<JoinHandle<()>>,
}

/// What [`Pool::shutdown`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShutdownReport {
    /// Jobs run to a result while draining.
    pub ran: u64,
    /// Jobs not started by the deadline, and retries not yet due: handed
    /// back (with no store configured they end with the pool; the ids let a
    /// caller resubmit what matters).
    pub returned: Vec<JobId>,
    /// Jobs still running at the deadline; their results are dropped.
    pub abandoned: Vec<JobId>,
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

    fn start(b: &Builder, cap: usize, start: usize) -> Result<Pool, BuildError> {
        let shared = Arc::new(Shared {
            registry: Registry::new(),
            ring: Ring::new(b.lane_capacity),
            wake: Wake::new(cap),
            payloads: Payloads::new(),
            dead: DeadLetters::new(DLQ_LIMIT),
            timer: Timer::new(b.lane_capacity),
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
        s.timer.unpark();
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
        if let Some(t) = self.timer.take() {
            let _ = t.join();
        }
        let mut back: Vec<Words> = std::mem::take(&mut *lock(&s.handed_back));
        while let Some(w) = s.ring.pop() {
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
        self.shared.timer.unpark();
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
