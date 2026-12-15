<h1 align="center">
    <img width="90px" height="auto" src="https://raw.githubusercontent.com/jamesgober/jamesgober/main/media/icons/hexagon-3.svg" alt="Triple Hexagon">
    <br><b>CHANGELOG</b>
</h1>
<p>
  All notable changes to <code>task-io</code> will be documented in this file. The format is based on <a href="https://keepachangelog.com/en/1.1.0/">Keep a Changelog</a>,
  and this project adheres to <a href="https://semver.org/spec/v2.0.0.html/">Semantic Versioning</a>.
</p>

---

## [Unreleased]

### Added

- Error types for the `0.3.0` pipeline: `Error`, `SubmitError`, `RegisterError`,
  `CronError`, `CancelError`, `LeaseError`, `ReplayError`, `BuildError`,
  `ShutdownError`, and `StoreError` (with `is_transient`, so a remote store's
  network failures are retried and its permanent ones surfaced). Every one is
  `#[non_exhaustive]`, keeps its cause as the source, and says what to do.
- `Cron`: the cron parser and next-fire search, public (`Cron::parse`,
  `FromStr`, `Cron::next_after` in Unix seconds, UTC), for callers that plan
  their own ticks. The same grammar and limits as `Pool::cron`.
- `Pool::running` and `Pool::running_job`: the jobs the workers are running
  now (id, handler, lane, attempt, deadline, abandoned, and the `WorkerId`),
  read from the workers' records without a lock and with nothing added to
  the job path.
- `Pool::abandon`, `Pool::abandon_with` with `Disposition`, and
  `AbandonError`: give up on a running job; its result is dropped when the
  handler returns, and it goes to the dead-letter queue with the reason or
  is discarded, never retried. The handler is not interrupted;
  `Job::is_abandoned` lets it stop early.
- Idempotency keys: `JobBuilder::key` (1 to 128 bytes) and `Job::key`. A
  job whose key is in flight, or completed within the dedupe window, is
  refused with `SubmitError::Duplicate` naming the job that holds it; a job
  that does not complete frees its key. `Builder::dedupe_window` (24 hours by
  default) and `Builder::dedupe_capacity` (262,144 completed keys by
  default) bound it; new errors `SubmitError::BadKey` and
  `BuildError::DedupeCapacity`. Jobs without a key pay nothing for it.
- `JobId`: an opaque 16-byte id made without a clock read or a shared write
  per job, printable and parseable as 32 hexadecimal digits.
- `Fail` (`retry`, `retry_after`, `permanent`), with reasons kept to 1 KiB.
- `RetryPolicy`: attempts, base and maximum backoff, retry budget, and full
  jitter.
- `task_io::store`: the `Store` trait and its types (`Transition`, `Outcome`,
  `JobRecord`, `Grant`, `Owner`, `Token`, `Leased`, `DeadJob`, `StoreLimits`),
  shaped for in-process, durable, remote, and shared backends, and
  `ReferenceStore`, the contract written out plainly behind one lock, for
  tests and as the oracle.
- `task_io::store::conformance`: the store conformance suite (C-1 to C-8,
  C-14, C-15, C-17), returning the failing check and its seed instead of
  panicking; a store with no token fencing fails it.
- The job ring (internal): a bounded multi-producer, multi-consumer queue whose
  cells hold jobs as atomic words, so the job path needs no `unsafe`
  (PLAN D-037). loom models check every interleaving within their bound (CI
  runs them), and a property test checks it against a bounded FIFO model.
- The wake protocol (internal): idle workers park, and a submit wakes at most
  one, never leaving a job waiting while every worker sleeps; one worker at a
  time may spin before going idle (PLAN D-030). Its loom models run on this
  code and catch the lost wakeup fixed on 2026-10-19.
- The timer wheel (internal), for delayed jobs and retries: 6 levels of 64
  slots, lazy cancellation, an exact next deadline so the timer thread never
  wakes for nothing, far timers kept in order, and bounded memory under
  insert-and-cancel churn (RESEARCH I-07). Checked against a sorted model by
  seeded tests and a property test.
- The first slice of the pool: `Pool` (`new`, `builder`, `register`,
  `submit`, `try_submit`, `dlq`, `shutdown`), `Builder` (`workers`,
  `lane_capacity`, `payload_limit`, `retries`, `build`), `Job` (`id`,
  `name`, `payload`, `attempt`, `lane`, `submit`), `Dlq` (`len`,
  `is_empty`, `list`, `replay`, `discard`), and `ShutdownReport`. One lane,
  a fixed worker count, payloads up to 64 bytes inline with no allocation,
  retries with backoff and full jitter, a bounded dead-letter queue with
  every attempt's reason, handler panics caught and retried, and shutdown
  that drains and reports returned and abandoned jobs (PLAN D-039).
- `RegisterError::TooMany`, `BuildError::Threads`, and
  `ReplayError::Submit`.
- Delayed jobs: `Pool::submit_after` and `Pool::submit_at`, which never run
  a job early, `submit_at` not even when the system clock is set back.
  Delayed submits and retries reach the timer through lock-free intakes
  (RESEARCH I-43); `Builder::delayed_capacity` bounds how many wait at once
  (default 1,048,576), with `SubmitError::DelayedFull` and
  `BuildError::DelayedCapacity` (PLAN D-040).
- `Pool::job` and `JobBuilder`: one job with a deadline (which also bounds
  how long `submit` waits for room), a delay or wall-clock time, and its own
  attempt limit, kept across retries; `Job::deadline` for the handler. A
  job's options ride in its ring cell when its payload is at most 48 bytes,
  and a plain submit costs what it did (PLAN D-041).
- `Pool::cron` and `Pool::unschedule`, with `ScheduleId`: a handler runs at each
  tick of a cron expression (five fields, or six with seconds first; lists,
  ranges, steps, names, and the `@` aliases) by the wall clock in UTC. A tick
  never runs early and never twice; a schedule that falls behind runs once,
  not in a burst. The parser refuses input over 256 bytes, reports the byte
  offset of a problem, refuses expressions that can never fire, and is
  fuzzed in CI. `CronError` gains `TooMany` and `Submit`.
- Lanes with weights: `Builder::lane(name, weight)`, `JobBuilder::lane`, and
  `Job::lane`. Workers share their time among the lanes by weight (deficit
  round robin, each worker on its own counters), and a lane with work never
  waits longer than one round. Every pool has `"default"`; up to 64 lanes,
  weights 1 to 1,000. Retries and replays keep their lane. `SubmitError`
  gains `UnknownLane`; `BuildError` gains `LaneName` and `TooManyLanes`.
  A due delayed job or retry whose lane is full waits in the timer for
  room, keeping its place in the delayed limit, so one full lane never
  holds back the others' due jobs.

---

## [0.1.0] - 2026-10-13

The scaffold and the plan. No functional code yet.

### Added

- Crate manifest (edition 2024, MSRV 1.85, no dependencies), `Apache-2.0 OR MIT`
  license, README, REPS, CI (Linux, macOS, Windows on stable and 1.85; audit
  and deny), `deny.toml`, `clippy.toml`, `rustfmt.toml`, `.gitattributes`.
- `dev/PLAN.md`: purpose, consumers, the pipeline, scope, the mandates
  (performance, stability, simplicity, testing, zero dependencies), planned
  architecture (jobs, workers, the controller that scales and repairs them,
  isolated workers, lanes, delays and cron, failure handling, idempotency and
  leases, the memory and durable log stores, events, seams, simulation,
  dispatch across nodes),
  planned API, failure model, security responsibilities, ecosystem, open
  decisions, and the decision log.
- `dev/BENCHMARKS.md`: the performance contract. Workloads, competitors,
  measurement protocol, reference hosts, and the 1.20 gate.
- `dev/RESEARCH.md`: the R&D program, the idea register, and the reading list.
- `dev/DIRECTIVES.md` and `dev/ROADMAP.md`.
- `VERSION` constant and a smoke test.
- CI check that the normal dependency tree is empty in every feature combination.

[Unreleased]: https://github.com/jamesgober/task-io/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/jamesgober/task-io/releases/tag/v0.1.0
