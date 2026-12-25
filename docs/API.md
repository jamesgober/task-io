# task-io - API Reference

> Reference for every public item in `task-io`, with examples.
> **Status: draft for the `0.2.0` design lock, not yet approved.** Nothing below is implemented yet; `VERSION` is the only public item in `0.1.0`. Items marked *(pending I-xx)* wait on the experiment named in [`../dev/RESEARCH.md`](../dev/RESEARCH.md); defaults are proposals until the experiments confirm them. The design lock is approved by James (ROADMAP v0.2.0, step 4).
>
> **Revision of 2026-12-02:** ordered by what the first consumers need first. [What `0.3.0` ships](#what-030-ships) lists the local pipeline that is locked for `0.3.0`; the `Store` seam is shaped for remote and distributed backends (fallible calls, owned values, opaque ids, bounded calls); durability follows in `0.4.0`. Changes from the first draft: `shutdown` drains before it hands jobs back, `JobId` is an opaque 128-bit id, `RetryPolicy` is spelled out, cron ticks are deduplicated across nodes, `StoreError` separates transient from permanent failures, and the `Store` trait gains the dead-letter calls.

<sub>Copyright &copy; 2026 <strong>James Gober</strong>.</sub>

## Table of contents

- [What `0.3.0` ships](#what-030-ships)
- [Tier 1: the defaults](#tier-1-the-defaults)
- [`Pool`](#pool)
- [`Cron`](#cron)
- [Handlers, `Job`, and `Fail`](#handlers-job-and-fail)
- [`JobBuilder`](#jobbuilder)
- [`Builder`](#builder)
- [Health and events](#health-and-events)
- [Dead-letter queue](#dead-letter-queue)
- [Errors](#errors)
- [Tier 3: seams](#tier-3-seams)
- [Defaults and their reasons](#defaults-and-their-reasons)
- [What each seam gives spawn-io and adapters](#what-each-seam-gives-spawn-io-and-adapters)
- [`VERSION`](#version)

---

## What `0.3.0` ships

The local pipeline, in memory, is what `0.3.0` locks; every item below is in it unless its row says otherwise.

| Area | Items | In |
|---|---|---|
| Pool | `Pool::new`, `Pool::builder`, `register`, `shutdown` (drains), `health`, `running`, `running_job`, `abandon`, `abandon_with` (`Disposition`), `WorkerId`, `Job::is_abandoned` | 0.3.0 |
| Submitting | `submit`, `try_submit`, `submit_after`, `submit_at`, `job` (`JobBuilder`: lane, key, deadline, attempts), `cancel` | 0.3.0 |
| Schedules | `cron`, `unschedule`, `Cron` (`parse`, `next_after`, `FromStr`) | 0.3.0 |
| Failures | `Fail::retry`, `Fail::retry_after`, `Fail::permanent`, `RetryPolicy`, retry budgets, circuit breakers, `Dlq` | 0.3.0 |
| Idempotency | `JobBuilder::key`, `Job::key`, `Builder::dedupe_window`, `Builder::dedupe_capacity` | 0.3.0 |
| Seams | `Store` with the memory store and the conformance suite, `EventSink` | 0.3.0 |
| Durability | `Builder::durable`, `Sealer` | 0.4.0 |
| Isolation, async | `register_isolated`, `worker_main`, `Executor` | 0.5.0 |
| Distribution | `Transport`, `Membership` | 0.6.0 |

---

## Tier 1: the defaults

```rust
use std::time::Duration;
use task_io::{Fail, Job, Pool};

fn send_email(job: &Job) -> Result<(), Fail> {
    let msg = decode(job.payload()).map_err(Fail::permanent)?; // bad input never retries
    smtp_send(&msg).map_err(Fail::retry)?;                       // network errors retry
    Ok(())
}

fn main() -> Result<(), task_io::Error> {
    let pool = Pool::new()?;
    pool.register("send_email", send_email)?;
    pool.submit("send_email", b"...")?;
    pool.shutdown(Duration::from_secs(10))?;
    Ok(())
}
```

Four calls: create, register, submit, shut down. Every limit has a safe default, the controller sizes and repairs the pool, and the store is in memory.

---

## `Pool`

```rust
pub struct Pool { /* private */ }

impl Pool {
    pub fn new() -> Result<Pool, Error>;
    pub fn builder() -> Builder;

    pub fn register<H>(&self, name: &str, handler: H) -> Result<(), RegisterError>
    where
        H: Fn(&Job) -> Result<(), Fail> + Send + Sync + 'static;
    pub fn register_isolated<H>(&self, name: &str, handler: H) -> Result<(), RegisterError>
    where
        H: Fn(&Job) -> Result<(), Fail> + Send + Sync + 'static;

    pub fn submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError>;
    pub fn try_submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError>;
    pub fn submit_after(&self, name: &str, delay: Duration, payload: &[u8]) -> Result<JobId, SubmitError>;
    pub fn submit_at(&self, name: &str, at: SystemTime, payload: &[u8]) -> Result<JobId, SubmitError>;
    pub fn job<'a>(&'a self, name: &'a str, payload: &'a [u8]) -> JobBuilder<'a>;

    pub fn cron(&self, expr: &str, name: &str, payload: &[u8]) -> Result<ScheduleId, CronError>;
    pub fn unschedule(&self, id: ScheduleId) -> Result<(), CronError>;
    pub fn cancel(&self, id: JobId) -> Result<Cancelled, CancelError>;

    pub fn health(&self) -> Health;
    pub fn running(&self) -> Vec<Running>;
    pub fn running_job(&self, id: JobId) -> Option<Running>;
    pub fn abandon(&self, id: JobId, reason: &str) -> Result<(), AbandonError>;
    pub fn abandon_with(&self, id: JobId, reason: &str, then: Disposition) -> Result<(), AbandonError>;
    pub fn dlq(&self) -> Dlq<'_>;

    pub fn shutdown(self, deadline: Duration) -> Result<ShutdownReport, ShutdownError>;
}
```

| Method | Behavior |
|---|---|
| `new` | A pool with every default (section [Defaults](#defaults-and-their-reasons)). Fails only if the OS refuses threads or memory. |
| `register` | Binds a name to a plain function. Names are 1 to 64 bytes of `[a-zA-Z0-9_.-]`. Registering an existing name is an error, never a silent replace. |
| `register_isolated` | The same, but jobs run in child worker processes (PLAN 5.5). The application must call [`task_io::worker_main()`](#worker_main) at the start of `main`. *(pending I-25)* |
| `submit` | Accepts the job, or waits for room until the job's deadline (default 1 s), then returns `SubmitError::Full`. Never waits forever, never grows memory past the lane's limit. Returns the new `JobId`. |
| `try_submit` | As `submit`, but never waits: `SubmitError::Full` at once. |
| `submit_after` / `submit_at` | Delayed jobs. Never run early. `submit_at` takes wall-clock time; a time in the past runs now. A `submit_at` job also never runs before its time when the system clock is set back meanwhile; a clock set forward does not bring it earlier. When the pool already holds `delayed_capacity` delayed jobs and retries, the submit waits for room until the job's deadline, then returns `SubmitError::DelayedFull`. |
| `job` | The Tier 2 builder for one job (lane, key, deadline, tenant, attempts). |
| `cron` | Runs `name` on a schedule. Five fields (minute, hour, day of month, month, day of week) or six with seconds first: lists, ranges, steps, month and day names, 0 or 7 for Sunday, and `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`; at most 256 bytes of ASCII. Evaluated in UTC. A day-of-month and day-of-week both set means either matches (Vixie rule). An expression that can never fire is refused, and so are an unknown handler, a payload over the limit, and a pool that is shutting down (`CronError::Submit`); a pool holds at most 65,536 schedules (`CronError::TooMany`). A tick never runs before its second begins by the wall clock; a clock set back never runs a tick twice; a schedule several ticks behind (the clock set forward, or a lane that stayed full) runs once, then goes on from its next tick after the present. While any schedule waits, the timer reads the wall clock at least once a second, so a tick runs at most about a second late after a clock step. `unschedule` stops a schedule: no tick of it is submitted after it returns, and one already submitted still runs. With the store integration, each tick is submitted with an idempotency key made of the handler name, the expression, a hash of the payload, and the tick's time, so several pools sharing one store, each with the same schedule registered, run each tick once; one pool runs each tick once without it (D-043, D-048). A tick missed while no pool ran is not replayed; the next one runs. |
| `cancel` | Cancels a job that has not started. A job that already started is not interrupted; the result says which (`Cancelled::NotStarted`, `Cancelled::AlreadyRunning`, `Cancelled::AlreadyDone`). |
| `running` | The jobs the workers are running now, one entry per busy worker: id, handler, lane, attempt, deadline, whether it was abandoned, and the worker. A snapshot read from the workers' records without a lock and with nothing added to the job path; it allocates the list. No start time: keeping one would read the clock on every job (10 to 20 ns, about a tenth of a job's cost); a watchdog compares the deadline with the time, or remembers when it first saw an id; the controller reports a sampled start. |
| `running_job` | The entry `running` would list for one id, or `None` if no worker runs it, found without building the list; it allocates only the two names, and only when it finds the job. For a watchdog that asks about one job when its own lease or timeout fires. |
| `abandon` | Gives up on a running job: its result is dropped when the handler returns, and it goes to the DLQ with `"abandoned: {reason}"` (reason cut to 256 bytes) as its last attempt, never retried, never counted done, replayable. The handler is not interrupted (a thread cannot be stopped safely) and its worker serves nothing else until it returns; a handler that may never return belongs in an isolated worker. Abandoning again keeps the first reason. A job abandoned and still running at shutdown's deadline is listed in the report as abandoned instead of dead-lettered, never both. `AbandonError::NotRunning` when no worker runs the id; a job not yet started is cancelled instead. |
| `abandon_with` | `abandon` with a choice of what becomes of the job when its handler returns: `Disposition::DeadLetter` (what `abandon` does) or `Disposition::Drop`, which discards it, with no DLQ entry and no retry, for a caller that keeps its own copy and dispatches the work again. Abandoning again keeps the first reason and disposition. A worker held by a handler that never returns is replaced by the controller, within a configurable cap on such threads per handler (PLAN 5.4's zombie cap); until the controller ships, the worker serves nothing else until the handler returns. |
| `health` | A snapshot of the pool, lanes, workers, and controller. Never blocks the job path. |
| `shutdown` | Stops accepting jobs, then drains: workers keep running jobs that are already due, in lane order, until none is left or `deadline` passes. Jobs not started by then (and delayed jobs not yet due) go back to the store, which for the memory store means they end with the pool; the report lists them, so a caller can keep them. Joins every worker. A handler still running at the deadline is reported as abandoned (its result will be fenced off). Calling it from inside a handler returns `ShutdownError::FromHandler`. |

```rust
pub struct JobId(/* 16 bytes, opaque */);
pub struct ScheduleId(/* u64, local to the pool, never reused by it; Display prints the number */);
pub enum Cancelled { NotStarted, AlreadyRunning, AlreadyDone }

impl JobId {
    pub fn to_bytes(self) -> [u8; 16];
    pub fn from_bytes(b: [u8; 16]) -> JobId;
}
impl std::fmt::Display for JobId { /* 32 lowercase hex digits */ }
impl std::str::FromStr for JobId { /* the same 32 digits; ParseJobIdError otherwise */ }

pub struct ShutdownReport {
    pub ran: u64,                 // jobs run while draining
    pub returned: Vec<JobId>,     // not started by the deadline, handed back to the store
    pub abandoned: Vec<JobId>,    // still running at the deadline; results fenced off
}

#[non_exhaustive]
pub struct Running {
    pub id: JobId,
    pub handler: String,
    pub lane: String,
    pub attempt: u32,                 // from 1
    pub deadline: Option<Instant>,    // from JobBuilder::deadline
    pub abandoned: bool,              // abandon was called; the handler has not returned
    pub worker: WorkerId,
}

// Opaque, small, stable for the worker's life; a replacement worker gets a new one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkerId(/* private */);   // Display: "w3"

#[non_exhaustive]
pub enum Disposition { DeadLetter, Drop }
```

A `JobId` is opaque: compare it, store it, print it, parse it back, and nothing else; it carries no time and no order a caller may rely on. task-io makes it without asking anyone and without reading the clock: the first 8 bytes come from one process-wide 64-bit space that each submitting thread reserves in blocks of 2^20 ids and counts through on its own, the last 8 are a random value chosen when the pool starts (from the standard library's hasher keys, no dependency). Within a pool no two ids are equal; pools on many nodes writing to one store do not collide in practice. Making one is two plain increments on the submitting thread: no clock read, and one shared atomic add per 2^20 jobs. Stores keep the 16 bytes as they are, and keep their own order (the DLQ lists oldest first by the store's order, not by id). Cost: 8 bytes more per job than a `u64` id, in the job slot and in every durable record.

### `worker_main`

```rust
pub fn worker_main();
```

Call first thing in `main`. In a normal start it returns at once. When the process was started by task-io as an isolated worker, it serves jobs and exits without returning. *(pending I-25)*

---

## `Cron`

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cron { /* private */ }

impl Cron {
    pub fn parse(expr: &str) -> Result<Cron, CronError>;
    pub fn next_after(&self, after: i64) -> Option<i64>;
}
impl FromStr for Cron { type Err = CronError; }
```

The parser and next-fire search that `Pool::cron` uses, for callers that plan their own ticks (a store that schedules across nodes, a page that shows the next run). The grammar, the 256-byte ASCII limit, the Vixie day rule, and UTC are the same as for `Pool::cron` above; `"..".parse::<Cron>()` is `Cron::parse`. `parse` refuses an expression that can never fire (`CronError::NeverFires`) and reports the byte offset of any other problem (`CronError::Parse`). `next_after` takes and returns Unix seconds, UTC, and gives the first matching second strictly after its argument; it returns `None` only for an argument more than 2^60 seconds from 1970, so for any real time it is `Some`. It jumps field by field (at most a few hundred steps for the rarest expression), never allocates, and never panics. A `Cron` is about 40 bytes and is not `Copy`, so a time-zone option can be added later without breaking callers.

```rust
use task_io::Cron;

let cron = Cron::parse("*/15 9 * * mon-fri")?;
assert_eq!(cron.next_after(1_796_634_300), Some(1_796_634_900)); // Mon 2026-12-07 09:05 -> 09:15 UTC
```

---

## Handlers, `Job`, and `Fail`

```rust
pub struct Job { /* private */ }

impl Job {
    pub fn id(&self) -> JobId;
    pub fn name(&self) -> &str;
    pub fn payload(&self) -> &[u8];
    pub fn attempt(&self) -> u32;             // 1 on the first run
    pub fn key(&self) -> Option<&[u8]>;
    pub fn lane(&self) -> &str;
    pub fn deadline(&self) -> Option<Instant>;
    pub fn is_abandoned(&self) -> bool;       // its result will be dropped: stop early
    pub fn extend_lease(&self) -> Result<(), LeaseError>;  // long handlers keep their lease
    pub fn submit(&self, name: &str, payload: &[u8]) -> Result<JobId, SubmitError>; // follow-up jobs
}

pub struct Fail { /* private */ }

impl Fail {
    pub fn retry(reason: impl std::fmt::Display) -> Fail;
    pub fn retry_after(reason: impl std::fmt::Display, delay: Duration) -> Fail;
    pub fn permanent(reason: impl std::fmt::Display) -> Fail;
    pub fn is_permanent(&self) -> bool;
    pub fn delay(&self) -> Option<Duration>;   // the delay `retry_after` asked for
    pub fn reason(&self) -> &str;              // at most 1 KiB
}
```

`extend_lease` arrives with leases; `id`, `name`, `payload`, `attempt`, `key`, `lane`, `deadline`, `is_abandoned`, and `submit` ship now. `key` is the idempotency key the job was submitted with (`None` without one); retries keep it. `is_abandoned` is true once `Pool::abandon` gave up on the job or shutdown's deadline passed while it ran: whatever the handler returns then is ignored, so a long handler can check it between steps and stop. It is one relaxed load of the worker's own record. `deadline` is the time the job became due plus the deadline it was submitted with (`None` without one); a job whose deadline has passed still runs, and the handler decides what a late run is worth (D-041).

- A handler is any `Fn(&Job) -> Result<(), Fail> + Send + Sync + 'static`, a plain function or a closure.
- `Fail::retry` is temporary: the job is retried with exponential backoff and full jitter, inside the handler's retry budget. `Fail::permanent` sends it to the DLQ at once.
- A panic is caught and treated as `Fail::retry` with the panic message as the reason (configurable per handler in Tier 2).
- Reasons are stored up to 1 KiB; longer ones are cut and marked as cut.
- `extend_lease` is for handlers that legitimately run longer than the lease; a handler that stops calling it and runs past the lease is treated as stuck.

---

## `JobBuilder`

```rust
impl<'a> JobBuilder<'a> {
    pub fn lane(self, lane: &str) -> Self;
    pub fn tenant(self, tenant: &str) -> Self;
    pub fn key(self, key: impl AsRef<[u8]>) -> Self;        // idempotency key, up to 128 bytes
    pub fn deadline(self, d: Duration) -> Self;             // also bounds how long submit waits
    pub fn after(self, d: Duration) -> Self;
    pub fn at(self, t: SystemTime) -> Self;
    pub fn max_attempts(self, n: u32) -> Self;
    pub fn submit(self) -> Result<JobId, SubmitError>;
    pub fn try_submit(self) -> Result<JobId, SubmitError>;
}
```

```rust
pool.job("charge_card", &payload)
    .lane("critical")
    .key(order_id)
    .deadline(Duration::from_secs(5))
    .max_attempts(3)
    .submit()?;
```

A job with a key is refused (`SubmitError::Duplicate`) if the same key completed or is in flight within the dedupe window.

`lane`, `key`, `deadline`, `after`, `at`, `max_attempts`, `submit`, and `try_submit` ship now; `tenant` joins with tenant quotas. Their rules (D-041, D-044, D-048):

- `lane` names one of the pool's lanes (`Builder::lane`), `"default"` when not called. A name the pool does not have makes `submit` and `try_submit` return `SubmitError::UnknownLane` before anything else is checked. Retries and replays from the DLQ keep the job's lane. The lane rides in the job's header, so it costs no clock read and no room in the cell.

- `key` is 1 to 128 bytes (`SubmitError::BadKey` otherwise, checked after the lane); hash a longer natural key first. The key is held from the moment the job is accepted, through its delay, its runs, and its retries, and a second job with the same key is refused with `SubmitError::Duplicate` naming the first. When the job completes, the key keeps refusing for the dedupe window. When it does not complete (dead-lettered, abandoned with either `Disposition`, refused at submit, or handed back by `shutdown`), the key is free at once, so the same work can be sent again; replaying a dead job claims its key again and is refused if a new job holds it. Keys are compared whole, never by hash alone. Delivery is at-least-once with at-most-once effect per key within the window (D-007): a handler that crashes the process after its effect can run again.
- The deadline counts from when the job is due: the submit call, or the end of its delay. It also bounds how long `submit` waits for room (1 s without one); `try_submit` never waits. The handler reads it as `Job::deadline`; task-io does not drop a late job.
- `after` and `at` replace each other; they behave as `submit_after` and `submit_at`.
- `max_attempts` replaces the pool's `RetryPolicy::max_attempts` for this job; backoff and budget still come from the pool. 0 counts as 1. Retries keep the job's deadline and attempt limit; a job replayed from the DLQ is a new job under the pool's policy.
- Cost: a job whose payload is at most 48 bytes keeps its options in its ring cell, so options add one clock read for a deadline and no allocation; a larger payload goes out of line with its options, as a payload over 64 bytes always does. A job with a key always goes out of line with its key, and claims the key in a sharded index under one short lock: about 310 ns a submit with 10,000 keys held and about 620 ns with 500,000, against about 40 ns without a key (Windows, one thread; indicative runs, not the K-01 gate). A plain `submit` never touches this code.

---

## `Builder`

```rust
impl Builder {
    pub fn workers(self, range: RangeInclusive<usize>) -> Self;     // floor..=cap; n..=n fixes the size
    pub fn scale_down_when_idle(self, idle_share: f64, for_at_least: Duration) -> Self;
    pub fn lane(self, name: &str, weight: u32) -> Self;
    pub fn lane_capacity(self, jobs: usize) -> Self;
    pub fn delayed_capacity(self, jobs: usize) -> Self;              // delayed jobs and retries waiting at once
    pub fn tenant_quota(self, tenant: &str, max_queued: usize) -> Self;
    pub fn payload_limit(self, bytes: usize) -> Self;
    pub fn retries(self, policy: RetryPolicy) -> Self;
    pub fn dedupe_window(self, d: Duration) -> Self;
    pub fn dedupe_capacity(self, keys: usize) -> Self;              // completed keys remembered
    pub fn lease(self, d: Duration) -> Self;
    pub fn durable(self, dir: impl AsRef<Path>) -> Self;            // task-io's own durable log store
    pub fn store(self, store: impl Store) -> Self;                  // or any other store
    pub fn sealer(self, sealer: impl Sealer) -> Self;               // encryption at rest
    pub fn events(self, sink: impl EventSink) -> Self;
    pub fn executor(self, exec: impl Executor) -> Self;             // async handlers
    pub fn build(self) -> Result<Pool, BuildError>;
}

pub struct RetryPolicy {
    pub max_attempts: u32,     // including the first run; then the DLQ
    pub base: Duration,        // first backoff
    pub max: Duration,         // cap on any one backoff
    pub budget: f64,           // retries allowed as a share of the handler's recent attempts
}

impl RetryPolicy {
    pub const DEFAULT: RetryPolicy;              // 10 attempts, 100 ms doubling to 1 h, budget 0.1
    pub fn never() -> RetryPolicy;               // one attempt, then the DLQ
    pub fn backoff(&self, attempt: u32) -> Duration; // the upper bound before jitter, for docs and tests
}
```

The wait before attempt `n + 1` is a uniform random time between 0 and `min(max, base * 2^(n - 1))` (full jitter), so a burst of failures does not come back as a burst. `Fail::retry_after(reason, d)` waits `d` instead, within `max`. When retries pass the budget the job is not retried at once: it waits its full backoff, so a failing downstream sees at most the budget's share of extra traffic. `build` refuses `max_attempts` of 0, `base` of 0, `base` above `max`, and a budget outside 0 to 1.

Lanes (D-044): every pool has `"default"`, weight 1 unless `lane("default", w)` sets it, and up to 63 more. Each worker serves the lanes by deficit round robin with its own counters, so picking a lane writes nothing shared: it takes up to a lane's weight in jobs from it, then moves on, and a lane found empty keeps no credit. While every lane has work, each gets its weight's share of every worker; an idle lane's share goes to the others; and a lane with work waits at most one round, the sum of the other lanes' weights in jobs, per worker. A lane full of due delayed jobs or retries never holds back another lane's: the timer keeps a job that finds its lane full and moves it in when there is room, oldest first, and the job keeps its place in the delayed limit meanwhile. A cron tick that waits so is the only one taken from its schedule until it goes in. Each lane's ring is allocated at `build`: 88 bytes a job, 5.5 MiB a lane at the default capacity.

`build` checks every value and returns a `BuildError` naming the bad one (a floor above the cap, a lane weight of zero or above 1,000, a lane name that is bad or declared twice, more than 64 lanes, a lane capacity of zero, a dedupe capacity above 16,777,216, an unwritable durable directory). Nothing is checked later on the job path.

---

## Health and events

```rust
pub struct Health {
    pub workers: WorkerCounts,           // live, retiring, stuck (zombies), floor, cap
    pub lanes: Vec<LaneHealth>,          // name, depth, oldest ready age, share of the last minute
    pub delayed: usize,
    pub dlq: usize,
    pub controller: ControllerState,     // parked, sampling, scaling up, scaling down, repairing
    pub recent_actions: Vec<Action>,     // the last 32 controller actions with their reasons
}

pub trait EventSink: Send + Sync + 'static {
    fn event(&self, e: &Event<'_>);
}

// Fields borrow from the pool, so an event costs no allocation; a sink that
// keeps one copies what it needs.
#[non_exhaustive]
pub enum Event<'a> {
    Submitted { id: JobId, handler: &'a str, lane: &'a str },
    Started { id: JobId, attempt: u32, worker: WorkerId },
    Completed { id: JobId, took: Duration },
    Retrying { id: JobId, attempt: u32, after: Duration, reason: &'a str },
    DeadLettered { id: JobId, reason: &'a str },
    Stale { id: JobId, worker: WorkerId },                 // a result fenced off (lease moved)
    StoreError { during: &'static str, error: &'a StoreError },
    WorkerAdded { worker: WorkerId, reason: ScaleReason },
    WorkerRetired { worker: WorkerId, reason: ScaleReason },
    WorkerReplaced { worker: WorkerId, replacement: WorkerId, reason: RepairReason },
    BreakerOpened { handler: &'a str, failures: u32 },
    BreakerClosed { handler: &'a str },
}
```

Events never carry payloads. A sink must not block; task-io calls it from the thread where the event happens. With no sink, an event costs one predictable branch. A sink that panics is caught; it is then skipped for the rest of the pool's life and `Health` says so, so a broken sink cannot take workers down.

---

## Dead-letter queue

```rust
impl Dlq<'_> {
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn list(&self, from: Option<JobId>, limit: usize) -> Vec<DeadJob>;
    pub fn replay(&self, id: JobId) -> Result<JobId, ReplayError>;   // a new attempt record
    pub fn discard(&self, id: JobId) -> Result<(), ReplayError>;
}

pub struct DeadJob {
    pub id: JobId,
    pub name: String,
    pub attempts: Vec<Attempt>,        // each with its start time, duration, and reason
    pub final_reason: String,
}
```

---

## Errors

Every error type is `#[non_exhaustive]`, implements `std::error::Error`, and names what to do.

| Type | Variants (draft) |
|---|---|
| `Error` | `Build(BuildError)`, `Register(RegisterError)`, `Submit(SubmitError)`, `Shutdown(ShutdownError)`, `Os(std::io::Error)` |
| `SubmitError` | `Full { lane }` (wait and retry, or raise `lane_capacity`), `TooLarge { size, limit }`, `UnknownHandler { name }`, `UnknownLane { lane }` (declare it with `Builder::lane`), `BadKey { len, limit }` (a key of 0 or more than 128 bytes), `Duplicate { existing }` (the job holding the key; the key itself is not echoed back, since it can be sensitive), `Quota { tenant }`, `DelayedFull { limit }` (the pool holds its limit of delayed jobs and retries; wait, or raise `delayed_capacity`, D-040), `ShuttingDown`, `Store(StoreError)` |
| `RegisterError` | `AlreadyRegistered { name }`, `InvalidName { name }`, `IsolationUnavailable`, `TooMany { limit }` (1,024 handlers per pool, D-039) |
| `CronError` | `Parse { at, reason }`, `NeverFires`, `UnknownSchedule`, `TooMany { limit }`, `Submit(SubmitError)` |
| `CancelError` | `UnknownJob`, `Store(StoreError)` |
| `AbandonError` | `NotRunning` |
| `LeaseError` | `Expired` (the job was handed to another worker; stop and return) |
| `ReplayError` | `NotInDlq`, `Store(StoreError)`, `Submit(SubmitError)` (the lane is full or the pool is shutting down; the job stays in the DLQ) |
| `BuildError` | `Workers { floor, cap }`, `LaneWeight { lane }` (0 or above 1,000), `LaneName { lane }` (empty, over 64 bytes, a character other than ASCII letters, digits, and `-_.:`, or declared twice), `TooManyLanes { limit }` (64, `"default"` included), `LaneCapacity` (0 or above 16,777,216), `DelayedCapacity` (below 1,024 or above 16,777,216, D-040), `DedupeCapacity` (above 16,777,216, D-048), `PayloadLimit`, `Retries { reason }`, `Durable(std::io::Error)`, `Threads(std::io::Error)` (the OS refused a pool thread) |
| `ShutdownError` | `FromHandler`, `Store(StoreError)` |
| `StoreError` | `Unavailable { retry_after: Option<Duration> }` (transient: a network error, a failover, a rate limit; task-io retries the call with backoff and full jitter), `Timeout` (the call passed the store's `call_timeout`; also transient), `Io(std::io::Error)`, `Corrupt { at }`, `Full`, `Sealer(String)`, `Other(Box<dyn std::error::Error + Send + Sync>)` (backend-specific, treated as permanent). `StoreError::is_transient()` says which kind it is. |

---

## Tier 3: seams

Traits for crate authors. task-io depends on none of their implementations (PLAN D-017).

```rust
// Draft for the design lock: the contract and its conformance suite are in
// ARCHITECTURE.md sections 8.1 and 8.3.
// Shaped for remote and distributed backends as well as in-process ones:
// every call can fail, every value crosses as owned data (records, outcomes,
// and leased jobs are written into the caller's vectors), ids and tokens
// are opaque, lanes are named, and every call returns within the store's
// own `call_timeout`.
pub trait Store: Send + Sync + 'static {
    /// Applies a batch of transitions in order, at wall-clock time `now_ms`,
    /// and returns once every one is applied (memory) or on stable storage
    /// (durable). One outcome per transition; an `Err` means the store itself
    /// failed and none of the batch can be assumed applied (a retry of the
    /// same batch must be safe: `Put` is keyed by its id, and the token
    /// checks make the rest idempotent).
    fn apply(&self, now_ms: u64, batch: &[Transition], outcomes: &mut Vec<Outcome>) -> Result<(), StoreError>;
    /// Leases up to `max` pending jobs of `lane` that are due at `now_ms`,
    /// and jobs whose lease lapsed, to `owner` until `until_ms`, each with a
    /// fresh token, counting the attempt (one step per job). Used by the
    /// feeder of a shared store (ARCHITECTURE 2.1).
    fn lease(&self, lane: &str, now_ms: u64, max: usize, owner: Owner, until_ms: u64, out: &mut Vec<Leased>) -> Result<(), StoreError>;
    /// After a restart: every non-terminal job, with `owner`'s leases
    /// returned to pending; other owners' leases are left until they lapse.
    fn recover(&self, owner: Owner, each: &mut dyn FnMut(JobRecord)) -> Result<RecoveryReport, StoreError>;
    /// Dead-lettered jobs after `after` (exclusive), oldest first, up to
    /// `limit`, for `Dlq::list`.
    fn dead(&self, after: Option<JobId>, limit: usize, out: &mut Vec<DeadJob>) -> Result<(), StoreError>;
    /// Asks to be told when `lane` may have new work, by calling `notify`.
    /// A store that cannot returns `false` and is polled instead.
    fn watch(&self, lane: &str, notify: Box<dyn Fn() + Send + Sync>) -> bool { false }
    /// The limits this store enforces (jobs, record size, dedupe window,
    /// call timeout) and whether several pools share it.
    fn limits(&self) -> StoreLimits;
}

#[non_exhaustive]
pub enum Transition {
    Put { record: JobRecord, lease: Option<Grant> },            // pending (or delayed), or leased to this pool at once
    Complete { id: JobId, token: Token },
    Retry { id: JobId, token: Token, at_ms: u64, reason: String },
    DeadLetter { id: JobId, token: Token, reason: String },
    Expire { id: JobId, token: Token },                        // controller repair: back to pending
    Extend { id: JobId, token: Token, until_ms: u64 },         // `Job::extend_lease`
    Cancel { id: JobId },
    Replay { id: JobId, new_id: JobId },                       // DLQ: a fresh pending job, history kept
    Discard { id: JobId },                                     // DLQ: removed
}

pub struct Grant { pub owner: Owner, pub until_ms: u64 }       // a lease taken with the `Put`
pub struct Owner(/* u64: the pool's instance id */);

pub struct JobRecord {
    pub id: JobId,
    pub handler: String,
    pub lane: String,
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
    pub due_ms: u64,              // wall-clock ms since the Unix epoch; 0 = now
    pub attempts: u32,
    pub max_attempts: u32,
    pub tenant: Option<String>,
}

pub struct Leased { pub record: JobRecord, pub token: Token }
pub struct Token(/* u64, opaque; only grows per store, across restarts */);

#[non_exhaustive]
pub enum Outcome { Applied, Leased { token: Token }, Stale, Duplicate { existing: JobId }, NotFound, Full, Illegal }
pub trait Sealer: Send + Sync + 'static {
    /// Encrypts and authenticates `plain`, bound to `aad` (the record's job
    /// id and type, so a sealed payload cannot be moved to another record),
    /// appending to `out`. The sealed bytes carry the key id, for rotation.
    fn seal(&self, aad: &[u8], plain: &[u8], out: &mut Vec<u8>) -> Result<(), SealError>;
    /// Verifies and decrypts; any change to `sealed` or `aad` is an error.
    fn open(&self, aad: &[u8], sealed: &[u8], out: &mut Vec<u8>) -> Result<(), SealError>;
    /// Bytes `seal` adds at most, so stores size-check before allocating.
    fn overhead(&self) -> usize;
}

#[non_exhaustive]
pub enum SealError { Tampered, UnknownKey, TooLarge, Other(Box<dyn std::error::Error + Send + Sync>) }
pub trait Executor: Send + Sync + 'static {
    fn spawn(&self, job: Pin<Box<dyn Future<Output = Result<(), Fail>> + Send>>);
}
pub trait Transport: Send + Sync + 'static { /* 0.6.0 */ }
pub trait Membership: Send + Sync + 'static { /* 0.6.0 */ }
```

Each trait ships with a conformance suite that an implementation must pass. For stores:

```rust
pub mod store::conformance {
    pub fn run<S: Store>(size: Size, seed: u64, make: &dyn Fn() -> S,
                         make_limited: &dyn Fn(StoreLimits) -> S) -> Result<Report, Failure>;
    pub struct Size { pub threads: usize, pub lease_jobs: usize, pub keys: usize,
                      pub steps: usize, pub dead_jobs: usize }   // Size::FULL (ARCHITECTURE 8.3), Size::QUICK
    pub struct Report { pub passed: Vec<&'static str> }
    pub struct Failure { pub check: &'static str, pub detail: String, pub seed: Option<u64> }
}

pub struct ReferenceStore;   // the contract written out plainly behind one lock: the suite's oracle, and for tests
```

`run` never panics: it returns the first failing check with what went wrong and the seed that reproduces it. `ReferenceStore` is public so adapter authors can test against the contract; it takes one lock per call and is not meant for production. The pool does not route through any store by default (D-036): with no store configured, its own slots are the state. The `Store` methods are specified with the durable log format in the design lock (ROADMAP step 4).

What a store backend can count on, and what it must provide (the contract is in ARCHITECTURE 8.1):

- **Calls are bounded.** A store enforces its own `call_timeout` on every I/O it makes and returns `Timeout` past it. task-io never waits on a store call without a bound: the controller treats a call running past twice the timeout as a stuck worker and replaces it.
- **Transient failures are retried by task-io**, permanent ones are surfaced: a `submit` whose `Put` fails with a transient error is retried within the job's deadline, then returns `SubmitError::Store`; a worker whose `lease`, `Complete`, or `Retry` fails backs off and tries again, and never ends because of it.
- **Retries are safe.** A batch that failed may be sent again: `Put` is keyed by the job's id (a second `Put` of the same id returns `Duplicate` naming it), and every other transition is checked against the job's current token, so applying one twice changes nothing.
- **Dispatch stays local; shared stores are also pulled.** A submit `Put`s the job already leased to its pool and runs it from the pool's own ring; a store several pools share is also polled (or, with `watch`, woken) for jobs others submitted or whose lease lapsed (ARCHITECTURE 2.1).
- **Nothing in a value points back into task-io.** Records, outcomes, leased jobs, and dead jobs are owned values; ids, tokens, and lane names are plain data a backend can store as bytes and strings.
- **No store is special.** task-io's memory store, its durable log store, and every adapter (a database, a key-value service, another team's store) implement the same trait and pass the same conformance suite; no backend gets a dedicated path in task-io.

---

## Defaults and their reasons

Proposed; each is confirmed or changed by measurement in `0.2.0`.

| Setting | Default | Reason |
|---|---|---|
| workers at start | physical cores | one per core avoids SMT contention for CPU-bound handlers (I-30) |
| floor / cap | 1 / 8 x physical cores (CPU-bound pools capped at logical cores) | blocked handlers need more threads than cores; CPU-bound ones never do (I-23, I-37) |
| scale down | 50% idle for 30 s | threads are cheap to start, so retiring is safe; 30 s avoids churn on bursty loads |
| lanes | one lane, `"default"`, weight 1 | the single-lane path is one predicted branch before the ring's pop (I-08, D-044) |
| lanes per pool | 64, `"default"` included | the lane index rides in 8 bits of the job header; each lane's ring is allocated at `build` |
| lane weight | 1 to 1,000 | at most 1,000 jobs in a row from one lane per worker bounds how long the others wait |
| lane name | 1 to 64 bytes of ASCII letters, digits, and `-_.:` | safe as a store key, a metric label, or a log field |
| lane capacity | 65,536 jobs | bounds memory; admission by expected wait bounds latency (I-29) |
| submit wait | the job's deadline, default 1 s | bounded, never a silent hang |
| payload limit | 64 KiB | one job cannot hold large memory |
| delayed jobs and retries | 1,048,576 (1,024 to 16,777,216) | bounds memory under a timer flood; the wheel reserves 65,536 entries and grows to the limit, so a pool does not commit it up front (D-040) |
| inline payload | 64 bytes | allocation-free dispatch for typical payloads (I-16, I-36) |
| retries | 10 attempts, backoff 100 ms doubling to 1 h, full jitter | survives an outage of several hours without a storm |
| retry budget | 10% of a handler's recent attempts | caps retry traffic against a failing downstream (I-22) |
| dedupe window | 24 h | covers a day of client retries; 0 keeps only keys in flight |
| completed keys remembered | 262,144 (up to 16,777,216) | about 130 bytes plus the key each (an estimate), so about 34 MiB at 128-byte keys, allocated only as keys arrive; past it the oldest completed key is forgotten early. Keys in flight are bounded by the lanes and the delayed capacity, not by this |
| lease | 30 s, extendable | long enough for most handlers, short enough to repair a stuck one quickly |
| DLQ | 1,048,576 entries | bounded; oldest go to the event sink first |
| cron schedules | 65,536 per pool | bounded; far more than any one service registers |
| cron wall-clock recheck | 1 s while a schedule waits; none without one | bounds lateness after a clock step; about 36 us of timer CPU per check (D-043) until I-49 |
| controller sampling | 50 ms while jobs run, parked when idle | the I-21 simulation: 1 reversal per load step at 50 ms against 3 to 4.5 at 5 ms, with no queueing in either; zero idle wakeups (W-05) *(pending W-12 on R1)* |

---

## What each seam gives spawn-io and adapters

| Need | API item |
|---|---|
| a durable mission ledger | `Store` and `Builder::durable` |
| retries and dead letters for missions | `Fail`, `RetryPolicy`, `Dlq` |
| watching missions from outside | `EventSink`, `Health` |
| encryption at rest | `Sealer` |
| async handlers | `Executor` |
| distribution | `Transport`, `Membership` (0.6.0) |

---

## `VERSION`

```rust
pub const VERSION: &str;
```

The crate version, populated by Cargo at build time. This is the only item implemented in `0.1.0`.

```rust
println!("task-io {}", task_io::VERSION);
```
