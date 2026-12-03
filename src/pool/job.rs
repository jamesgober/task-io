//! `Job`: what a handler sees.

use std::fmt;
use std::sync::Arc;

use crate::error::SubmitError;
use crate::job::JobId;
use crate::pool::Shared;
use crate::pool::cell::{self, Body, INLINE, Words};

/// The job a handler is running: its id, handler name, payload, and attempt
/// number, and a way to submit follow-up jobs.
///
/// A handler gets it by reference and cannot keep it; copy out what it
/// needs. Each worker reuses one `Job` for every job it runs, so running a
/// job costs no allocation for a payload of up to 64 bytes.
///
/// ```
/// use std::time::Duration;
/// use task_io::{Fail, Job, Pool};
///
/// fn greet(job: &Job) -> Result<(), Fail> {
///     let name = std::str::from_utf8(job.payload()).map_err(Fail::permanent)?;
///     assert_eq!(job.name(), "greet");
///     assert_eq!(job.attempt(), 1);
///     assert_eq!(job.lane(), "default");
///     println!("hello, {name} (job {})", job.id());
///     Ok(())
/// }
///
/// let pool = Pool::builder().workers(1..=1).build()?;
/// pool.register("greet", greet)?;
/// pool.submit("greet", b"world")?;
/// let report = pool.shutdown(Duration::from_secs(5))?;
/// assert!(report.returned.is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Job {
    shared: Arc<Shared>,
    /// The worker running it: `submit` marks its record.
    slot: usize,
    id: JobId,
    handler: u32,
    attempt: u32,
    inline: [u8; INLINE],
    len: usize,
    big: Option<Box<[u8]>>,
}

impl Job {
    pub(crate) fn new(shared: Arc<Shared>, slot: usize) -> Job {
        Job {
            shared,
            slot,
            id: JobId::from_bytes([0; 16]),
            handler: 0,
            attempt: 0,
            inline: [0; INLINE],
            len: 0,
            big: None,
        }
    }

    /// Loads a job from its ring words. A large payload is taken out of the
    /// slab; `false` if it was not there (it never is, unless the words were
    /// forged).
    pub(crate) fn load(&mut self, w: &Words) -> bool {
        let h = cell::read(w);
        self.id = h.id;
        self.handler = h.handler;
        self.attempt = h.attempt;
        match h.body {
            Body::Inline(len) => {
                self.big = None;
                self.len = cell::copy_inline(w, len, &mut self.inline);
                true
            }
            Body::Outline(key) => {
                self.len = 0;
                self.big = self.shared.payloads.take(key);
                self.big.is_some()
            }
        }
    }

    /// Hands back a large payload (for a retry or the dead-letter queue),
    /// or copies an inline one.
    pub(crate) fn take_payload(&mut self) -> Box<[u8]> {
        match self.big.take() {
            Some(b) => b,
            None => self.inline[..self.len].into(),
        }
    }

    pub(crate) fn handler(&self) -> u32 {
        self.handler
    }

    /// The job's id, the one `submit` returned.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// let (tx, rx) = std::sync::mpsc::channel();
    /// let tx = std::sync::Mutex::new(tx);
    /// pool.register("echo_id", move |job: &Job| {
    ///     let _ = tx.lock().map(|t| t.send(job.id()));
    ///     Ok(())
    /// })?;
    /// let id = pool.submit("echo_id", b"")?;
    /// assert_eq!(rx.recv_timeout(Duration::from_secs(5))?, id);
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn id(&self) -> JobId {
        self.id
    }

    /// The name the handler was registered under.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("named", |job: &Job| {
    ///     assert_eq!(job.name(), "named");
    ///     Ok(())
    /// })?;
    /// pool.submit("named", b"")?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn name(&self) -> &str {
        self.shared
            .registry
            .get(self.handler)
            .map_or("", |e| &e.name)
    }

    /// The payload, exactly as submitted.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("sum", |job: &Job| {
    ///     let total: u32 = job.payload().iter().map(|&b| u32::from(b)).sum();
    ///     assert_eq!(total, 6);
    ///     Ok(())
    /// })?;
    /// pool.submit("sum", &[1, 2, 3])?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn payload(&self) -> &[u8] {
        match &self.big {
            Some(b) => b,
            None => &self.inline[..self.len],
        }
    }

    /// Which run this is: 1 on the first, 2 on the first retry, and so on.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Fail, Job, Pool, RetryPolicy};
    /// let policy = RetryPolicy { base: Duration::from_millis(1), ..RetryPolicy::DEFAULT };
    /// let pool = Pool::builder().workers(1..=1).retries(policy).build()?;
    /// let (tx, rx) = std::sync::mpsc::channel();
    /// let tx = std::sync::Mutex::new(tx);
    /// pool.register("flaky", move |job: &Job| {
    ///     if job.attempt() < 3 {
    ///         return Err(Fail::retry("not yet"));
    ///     }
    ///     let _ = tx.lock().map(|t| t.send(job.attempt()));
    ///     Ok(())
    /// })?;
    /// pool.submit("flaky", b"")?;
    /// assert_eq!(rx.recv_timeout(Duration::from_secs(5))?, 3);
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// The lane the job came from. The pool has one lane, `"default"`, until
    /// lanes with weights land.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Job, Pool};
    /// let pool = Pool::builder().workers(1..=1).build()?;
    /// pool.register("laned", |job: &Job| {
    ///     assert_eq!(job.lane(), "default");
    ///     Ok(())
    /// })?;
    /// pool.submit("laned", b"")?;
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn lane(&self) -> &str {
        "default"
    }

    /// Submits a follow-up job from inside a handler, as
    /// [`Pool::submit`](crate::Pool::submit) does.
    ///
    /// # Errors
    ///
    /// As [`Pool::submit`](crate::Pool::submit).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use task_io::{Fail, Job, Pool};
    /// let pool = Pool::builder().workers(2..=2).build()?;
    /// let (tx, rx) = std::sync::mpsc::channel();
    /// let tx = std::sync::Mutex::new(tx);
    /// pool.register("second", move |job: &Job| {
    ///     let _ = tx.lock().map(|t| t.send(job.payload().to_vec()));
    ///     Ok(())
    /// })?;
    /// pool.register("first", |job: &Job| {
    ///     job.submit("second", b"from first").map_err(Fail::retry)?;
    ///     Ok(())
    /// })?;
    /// pool.submit("first", b"")?;
    /// assert_eq!(rx.recv_timeout(Duration::from_secs(5))?, b"from first");
    /// # pool.shutdown(Duration::from_secs(5))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError> {
        self.shared.submit_from_handler(self.slot, name, payload)
    }
}

impl fmt::Debug for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The payload is left out: it can be sensitive.
        f.debug_struct("Job")
            .field("id", &self.id)
            .field("name", &self.name())
            .field("attempt", &self.attempt)
            .field("payload_len", &self.payload().len())
            .finish()
    }
}
