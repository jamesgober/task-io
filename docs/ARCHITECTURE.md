# task-io - Architecture

> How task-io is built inside. **Status: draft for the `0.2.0` design lock.** Sections marked *(pending I-xx)* wait on the experiment named in [`../dev/RESEARCH.md`](../dev/RESEARCH.md); the final version is written from the measured design (ROADMAP v0.2.0, step 4). The public surface is in [`API.md`](./API.md).

<sub>Copyright &copy; 2026 <strong>James Gober</strong>.</sub>

## Contents

1. [Threads](#1-threads)
2. [The job path](#2-the-job-path)
3. [Job slots and lanes](#3-job-slots-and-lanes)
4. [Workers and parking](#4-workers-and-parking)
5. [The controller](#5-the-controller)
6. [Time: delays and cron](#6-time-delays-and-cron)
7. [Failures, retries, leases](#7-failures-retries-leases)
8. [The store and the durable log](#8-the-store-and-the-durable-log)
9. [Shutdown](#9-shutdown)
10. [Isolated workers](#10-isolated-workers)
11. [The `unsafe` map](#11-the-unsafe-map)
12. [The `sys/` surface](#12-the-sys-surface)
13. [Seam contracts](#13-seam-contracts)

---

## 1. Threads

| Thread | Count | Job |
|---|---|---|
| workers | floor to cap (default start: physical cores) | run handlers |
| controller | 1 | read health and load, scale, repair; parked when idle |
| timer | 1, only while delayed jobs or schedules exist | move due jobs to their lanes |
| durable flusher | 1, only with the durable store | group-commit appends and flush to stable storage |
| isolated children | 0 until an isolated handler is registered | separate processes, not threads |

When the pool is idle, no thread wakes: workers, the controller, and the timer all park with no timeout when there is nothing to run, watch, or wait for (W-05: zero wakeups).

## 2. The job path

```
submit(name, payload)
  -> admission: handler registered? payload <= limit? key not in dedupe window? tenant quota?
                expected wait within the job's deadline? (I-29)
  -> store.put(job)                     memory: a slot write; durable: an append, acked after flush
  -> delayed?  timer wheel : lane ring
  -> worker takes a batch from a lane (DRR across lanes)            (I-02, I-08)
  -> lease(job, token)  -> run handler (catch_unwind)
  -> Ok         : store.complete(id, token)
     Fail::retry: store.retry(id, token, at = now + backoff)  -> timer wheel
     permanent  : store.dead_letter(id, token, reasons)
```

Every step is bounded. A token mismatch at `complete`, `retry`, or `dead_letter` means the lease moved (repair or failover) and the result is dropped, with an event.

### 2.1 The store on the job path

- **Workers always dispatch from the pool's own lane rings.** No worker waits on a store call to find work, whatever the store.
- **Submit pushes.** With a store configured, a submitted job is `Put` already leased to this pool (the lease names the pool and when it lapses), and goes on the local ring once the store has acknowledged it: one store call per submit, batched by group commit in a durable or remote store.
- **With no store, the pool's own slots are the whole state** (D-036). Job state lives in the pool's lock-free slots in every mode; with no store configured (the default), nothing else is written, so a submit copies the job into a cell of its lane's ring (D-037): no lock, no allocation for an inline payload, no scan of pending jobs. A store, when there is one, is written through the trait in addition, as the record that survives a restart and that other pools share. The pool holds itself to the same job invariants the conformance suite checks a store for.
- **Shared stores are also pulled.** A store that several pools use says so in its limits (`shared`). For it, one feeder per lane calls `lease` while the ring has room, for jobs other pools submitted and for jobs whose lease lapsed, and pushes them to the ring. A store that can say when work arrives (a database's notifications, a key-value service's subscriptions) offers `watch`, and the feeder sleeps until it fires; one that cannot is polled with backoff and full jitter, at an interval the deployment sets. The zero-wakeups-when-idle rule (W-05) holds for the memory and durable stores and for any store with `watch`; a polled shared store wakes at its poll interval, which is the backend's limit, stated in its adapter's docs.
- **Leases lapse on the wall clock, in the store.** Each lease records its owner (the pool's random 8-byte instance id, the same value as the low half of its job ids) and the time it lapses, so another pool can take a job whose holder died. Within a pool, a stuck lease is still judged on the monotonic clock (section 5.2); `Job::extend_lease` moves the lapse time forward (`Extend`).
- **Recovery is per owner.** A pool that restarts recovers the jobs leased to its own owner id (returned to pending) and leaves other pools' leases alone until they lapse, so nodes sharing a store never take back each other's running jobs.

## 3. Job slots and lanes

- A job lives in a fixed **slot**: a header (the 16-byte id, attempt, lane, flags: 24 bytes) and inline payload; larger payloads are stored out of line and the slot holds a pointer. With 64 inline bytes a slot is 88 bytes; with 56 it stays at the 80 that I-36 measured. Which one is decided by measurement *(pending I-36)*. A job submitted with options (a deadline, an attempt limit) keeps them in the last two payload words when its payload is at most 48 bytes, and in the out-of-line record with its payload otherwise, so options never make the slot larger (D-041).
- Each lane is a bounded ring (Vyukov's MPMC protocol), cache-line padded head and tail *(pending I-01, I-03)*. Its cells hold the job itself as `AtomicU64` words (I-48, D-037), so pushing and popping a job is safe Rust with no `unsafe`.
- Submitters do not all write one ring tail: the lane's slots are split into per-submitter rings that workers drain in place, so no job waits on a flush. The quick `proto-shards` pass ran 32 submitters 6.1x faster than crossbeam-pool; the shard count and the ordering cost are still to be measured *(pending I-35, RESEARCH section 6)*.
- With one lane (the default), a worker's pick is one predicted branch before the ring's pop: no DRR work and nothing shared written (D-044; the plain submit and one-lane dispatch measured no different from before lanes). With several, each worker runs DRR on its own counters: up to a lane's weight in jobs from it, then the next lane, and an empty lane keeps no credit. Since every worker serves the lanes by weight, the pool does too, and no lane with work waits longer than one round per worker. Aging *(pending I-19)* would lift a job that waited past a bound; DRR already bounds the wait.
- The timer never waits on a full lane: a due job that finds its lane full waits in the timer, per lane and oldest first, keeping its room in the delayed limit, and is moved in when there is room (tried again every 50 us, backing off to 1 ms while nothing moves). So one full lane cannot hold back the due jobs of the others (D-044).

## 4. Workers and parking

- A worker loops: take a batch from its lane choice, run each job, write its health record (its own cache line), repeat. The record (D-047) holds the running job's first three words (id, handler, lane, attempt) and deadline, and a state word whose low two bits say idle, busy, fenced, or abandoned and whose rest counts the jobs started. The worker stores the words with release, then moves the state from idle to busy with a compare-and-swap it already made; a reader takes the words only if it sees busy with the same count before and after (a sequence lock), so `Pool::running` never mixes two jobs. `Pool::abandon` moves busy to abandoned under the record's reason lock; the worker's end-of-job compare-and-swap then fails, it drops the result, and files the job in the DLQ. Shutdown's fence swaps in fenced, and the worker exits instead. No clock is read per job: a start time comes from the controller's sampling (5.1). loom models in `pool/record.rs` check the read, the abandon, and abandon racing the fence.
- **Adaptive spin** *(I-05: adopted, pending the gated run and the loom model)*: each worker keeps its own average of how long it waited for its next job (read on its idle path only; nothing is added to submit). While that average is under the spin cap (default 200 us, configurable), one worker at a time spins for up to twice it before parking, holding the searching count so a submit does not also wake a parked worker. Cost, measured on R1: about one core (0.92) while jobs arrive 100 us apart, none once gaps pass the cap; an idle pool still uses no CPU. Gain: W-02's idle loop p99 0.6 to 4.9 us against 13.8 to 17 us for the competitors, which is the OS wake time (I-34).
- With nothing to do, it announces itself idle (one bit in an idle mask), re-checks the lanes, then parks through `std::thread::park` (I-34: parking on the word directly gained nothing on Windows; Linux pending). A submitter that sees idle bits after publishing wakes exactly one worker, unless a worker is already searching. The announce, re-check, and wake are ordered with sequentially consistent fences, so no wakeup is lost (loom model required).
- Placement: workers are pinned or hinted to core complexes so a lane's workers share an L3 when the load fits *(pending I-05, I-06)*.

## 5. The controller

### 5.1 Inputs, sampled every interval while jobs run *(interval pending I-21)*

| Input | From |
|---|---|
| per worker: state, current job (id, handler, lane, attempt, deadline), jobs done, failures, panics, busy time | the worker's health record; a job's start is the first sample that saw it, since workers read no clock per job (D-047) |
| per worker: CPU time | `sys/` per-thread CPU clock |
| per lane: depth, oldest ready age, arrivals, completions | lane counters |
| per handler: failure rate, mean and spread of job time | aggregated from health records |

### 5.2 Worker states and actions

```
           +---------+  job time >> peers (CUSUM)    +------+
 start --> | healthy | ----------------------------> | slow | --stays slow--> retire + replace
           +---------+ <---------- recovers --------- +------+
              |   \
  job past    |    \  failure rate high, follows the worker
  lease/deadline    \------------------------------> retire + replace
              v
           +-------+  replacement started at once; the stuck thread takes no new job,
           | stuck |  its late result is fenced off; it counts against the zombie cap
           +-------+
 heartbeat stops / thread ended outside shutdown -> dead: re-queue its leased jobs, replace, critical event
 failures follow a handler, not a worker        -> open that handler's circuit breaker
```

- **Slow** *(I-24, I-47: chosen in simulation, pending W-13 on R1)*: per handler, each sampling window adds to a per-worker CUSUM the log-likelihood ratio for "this worker's jobs take exp(delta) times its peers'" on log job times, clipped to the median +/- 3 MAD-based spreads (never tighter than delta), with the spread taken from the clipped values; an alarm above the threshold h retires the worker after its job and starts a replacement. Defaults delta = ln 1.5 and h = 20: in simulation a 1.5x to 3x slowdown was caught in 50 to 150 ms, with 0 false alarms in 24 hours at every job-time spread tried.
- **Stuck:** a job past its lease or deadline when the handler declares one, otherwise past 10 times the recent p99.9 job time (at least 10 ms). The thread cannot be killed: it takes no new job, a replacement starts at once, and its late result is fenced if the lease moved.

### 5.3 Scaling

- **Need:** from Little's law, busy workers needed = arrival rate x mean job time; from M/M/c, the smallest worker count that keeps predicted p99 wait under the target.
- **Can it help:** if the pool is at or above the core count and workers are CPU-bound (CPU time close to busy time), more workers cannot help; do not add any (I-23, I-37).
- **Act:** move toward the target by at most the rate cap per interval; never past floor or cap; never reverse within the cooldown; hysteresis between the up and down thresholds.
- **Retire:** one worker at a time, after it finishes its job; never below the floor.
- **Control law** *(I-21: chosen in simulation, pending W-12 on R1 and R2)*: model-based. Size for the larger of the arrival rate over the last 50 ms and a smoothed (0.5 s) rate: steps are met at once, lulls are not taken for the end of the load. AIMD and PID were dropped in simulation (AIMD never retired and ignored the CPU limit; PID wound up and reversed 7 to 15 times).
- **Dead band:** grow when the target is at least max(2, 10%) above the pool, or above it while a job waits past half the wait target; shrink only when the target stays at least twice that below for the shrink hold, and only down to the top of the band. The hold doubles each time the pool grows within 5 s of shrinking (up to 30 s) and halves after 10 s without that.
- **CPU-bound test** (I-23): CPU time close to busy time, *or* the pool's total CPU use at 90% of the cores or more. The first test alone fails when workers outnumber hardware threads: each gets a smaller share, so the pool looks blocked exactly when adding workers hurts.

### 5.4 Failing safe

- The controller parks with no timer when every lane is empty and no job runs; the next submit wakes it.
- If it panics, it is caught and restarted. Workers do not need it to run jobs.
- Workers check its heartbeat on their slow path (when they are about to park); a stale heartbeat makes one worker restart it *(pending I-26)*.

## 6. Time: delays and cron

- A hierarchical timing wheel per pool with occupancy bitmaps (6 levels of 64 slots), so the next due time is found without scanning, and it is the earliest live deadline exactly: the timer never wakes without a job to fire. Cancellation marks the entry and the wheel skips it; cancelled entries count against the wheel's capacity until dropped, so churn cannot grow memory. Timers further out than the wheel's span wait in a binary heap and move in when they come within it, which keeps their order exact (`proto-wheel`, RESEARCH I-07).
- Submit does not take the timer's lock: delayed jobs go to per-submitter intakes that the timer thread moves into the wheel, and a submit wakes the timer only for a deadline earlier than the one it sleeps toward. Retries take the same path. The limit is exact: the intakes (16 rings, shared round robin by submitting threads) hold up to half of it and the wheel the rest, and the timer moves an entry out of an intake only when the wheel has room, so a full timer makes submits wait, then fail, and loses nothing (D-040) *(the speed is pending the gated run, I-43: `proto-wheel-intake` submitted 1.4x to 35x faster than the heap scheduler in quick D-01 runs; the wake protocol has a loom model)*. Cancel is one store through a handle that keeps its slot from being reused (a pin count shared by the handle and the timer side; whoever lets go last frees the slot) *(pending I-44 and PLAN O-11: in D-01 the handle cancel cost 1.3 to 2.9 ns against heap-scheduler's flag loop at 0.15 to 0.21 ns, which reads no handle)*.
- The timer thread sleeps until the next due time with a high-resolution timer (on Windows, a high-resolution waitable timer, not a condvar timeout) *(I-33: adopted, pending the gated run)*.
- Cron: parsed once; the next fire time is computed field by field. Schedules sit in one table, ordered by next tick, behind a lock that only `cron`, `unschedule`, and the timer thread take; the timer submits a tick once the wall clock reaches its second, and reads the wall clock at least once a second while any schedule waits, since its own sleep runs on the monotonic clock (D-043; I-49 would replace that with clock-change notifications). Evaluated in UTC by default. A time zone is an explicit option; DST rule: a skipped local time runs once at the next valid time, a repeated one runs once.

## 7. Failures, retries, leases

- Backoff: `min(cap, base * 2^attempt)` with full jitter (a uniform draw in `[0, that]`).
- Retry budget per handler: a token bucket refilled by successful attempts; a retry spends a token; with none left, the job waits in its lane's retry set instead of running *(pending I-22)*.
- Circuit breaker per handler: closed, open after the failure threshold in the window, half-open after the cool-off with one probe job.
- Idempotency keys (D-048): 16 shards, each a mutex over a map from key to (job, completion tick) and a queue of completed keys, oldest first; the shard comes from the pool's randomly keyed SipHash of the key. A key is claimed before the job reaches a lane or the timer, marked done when the job completes, and released when it will not complete. Completed keys are swept as others complete, at the window or past the capacity; keys in flight are never swept. Only keyed submits and keyed jobs' ends take a shard's lock.
- Leases: each attempt gets a 64-bit fencing token from a per-store counter. `extend_lease` renews it. The controller expires leases of stuck jobs.

## 8. The store and the durable log

### 8.1 The `Store` contract

Transitions reach a store in batches through `apply` (so a durable store flushes once per batch: group commit), and leasing is its own call; both return only after every transition is applied (memory) or on stable storage (durable). The trait is drafted in `API.md`, Tier 3. The transitions:

| Call | Effect |
|---|---|
| `put(job)` | adds a pending job; refuses a duplicate key inside the window |
| `lease(lane, n, token_base)` | marks up to `n` pending jobs as leased with tokens; returns them |
| `complete(id, token)` | completed, if the token is current |
| `retry(id, token, at, reason)` | back to pending at `at`, attempt + 1, reason appended |
| `dead_letter(id, token, reason)` | moved to the DLQ with every reason |
| `expire(id, token)` | lease expired: back to pending (controller repair) |
| `recover()` | after a restart: every non-terminal job, leased ones returned to pending |
| `dead(after, limit)` | dead-lettered jobs, oldest first, for the DLQ's listing |
| `replay(id, new_id)` / `discard(id)` | a dead job back to pending as a fresh job (its history kept), or removed |

Every implementation, task-io's own and every adapter's, must also hold to these, and the contract tests check each one *(I-39, I-40)*:

- **A transition is one conditional step.** `lease` moves a job from pending to leased only if it is still pending, in the same operation that reads it, so two concurrent `lease` calls never return the same job. `complete`, `retry`, `dead_letter`, and `expire` apply only if the token is current.
- **A keyed `put` is one step.** The duplicate check and the insert happen together; there is no window between a lookup and an insert in which a second `put` with the same key gets in.
- **A stale token is an outcome, not an error.** A transition refused because the lease moved returns a typed `Stale` result. A worker records it as an event and moves on. No store result, error or otherwise, ends a worker; a worker that ends outside shutdown is dead to the controller and is replaced.
- **A transition touches only its own job** *(I-41)*. Every other record, and the store's counters other than the ones the transition names, are unchanged.
- **Tokens only grow, across restarts too.** The token counter is part of the store's durable state: every token issued after `recover()` is greater than every token issued before the crash, so a result from a worker that outlived the crash is always stale.
- **An attempt is counted when the job is leased**, not when its handler returns. A job whose handler crashes the process, or hangs until its lease expires, still uses up attempts and reaches the DLQ instead of being retried forever.
- **Times in the store are wall-clock milliseconds since the Unix epoch** (`u64`), so they survive a restart. Lease expiry inside a running pool is judged on the monotonic clock; after a restart every lease is expired by definition (`recover()` returns leased jobs to pending).
- **Limits are checked before anything is committed**: a `put` past the store's job limit returns `Full`, and a record past its size limit is refused before it is allocated.
- **A lease names its owner and lapses on the wall clock.** `Put` with a lease, `lease`, and `Extend` record the owning pool and the lapse time; a job whose lease lapsed may be leased again, by any pool, with a fresh token, and the old token is stale from then on. `recover(owner)` returns to pending only the jobs leased to that owner.
- **Every call is bounded and may be retried.** A store enforces its own `call_timeout` and says whether a failure is transient (`Unavailable`, `Timeout`) or permanent. task-io retries transient failures with backoff; a batch sent twice must change nothing the second time (`Put` keyed by job id, everything else checked against the token). This is what lets a remote or replicated backend drop into the same seam as the memory store.

### 8.2 The durable log format *(pending I-11, I-18)*

- A directory of segment files, `00000001.log`, `00000002.log`, ..., each up to 64 MiB.
- Each record:

  ```
  | u32 length | u32 CRC-32C of (type .. payload) | u8 type | 16-byte job id | u64 token | ... fields | payload |
  ```

  Types: `Put`, `Lease`, `Complete`, `Retry`, `DeadLetter`, `Expire`, `Checkpoint`.
- **Group commit:** submits append to an in-memory buffer; the flusher writes the buffer and calls `File::sync_data`, which is `fdatasync` on Linux, `fcntl(F_FULLFSYNC)` on macOS (where `fsync` alone does not reach stable storage), and `FlushFileBuffers` on Windows (read in the std source for 1.95; to re-check against 1.85 at the lock), then acknowledges every submit in that batch. The batch window adapts: a lone submit is flushed at once; under load, batches grow.
- **Preallocated segments:** the next segment is written full of zeros and synced before it is needed, so a flush overwrites allocated blocks and never changes the file's size; a zero length ends the scan. In the I-18 quick runs a growing file lost to SQLite at 1 submitter on Windows and the preallocated segment did not.
- **Flush method** *(pending I-46)*: `sync_data` after each batch, or a segment opened write-through (`FILE_FLAG_WRITE_THROUGH` on Windows, `O_DSYNC` on Linux) with no separate flush. Write-through was about 9x faster on Windows NVMe and 1.3x to 1.9x slower under WSL in the quick runs, so the choice is configurable, and the per-device probe (I-46) can pick it when a segment opens. The default is `sync_data` (D-046): write-through is only as durable as the device's handling of forced-unit-access writes, which only a power-loss test on that device can confirm, and none has been run. Write-through and the probe are opt-in until one has.
- **Recovery:** read segments from the last checkpoint; a record whose length runs past the end of the file, or whose CRC does not match, ends recovery for that segment (a torn tail from a crash) and is truncated; a bad record in the middle of a segment is reported, its job goes to the DLQ, and recovery continues with the next valid record.
- **Compaction:** a checkpoint record lists live jobs; segments wholly before the last checkpoint are deleted.
- **Encryption:** with a `Sealer`, the payload and fields are sealed before the CRC is computed over the sealed bytes, so corruption is caught before decryption.

### 8.3 The conformance suite *(draft for the design lock)*

`task_io::store::conformance::run(make_store)` runs every check below against a store built by `make_store` (a fresh one per check). task-io's memory and durable stores pass it in CI on every platform, and an adapter crate passes it in its own CI before it can be listed. The suite ships in the library and uses no dependency: its random cases come from a seeded SplitMix64 generator, and a failing case prints its seed so it can be replayed.

| Check | What it proves | How |
|---|---|---|
| C-1 one-step lease | two leases never return the same job | 32 threads lease from one lane of 100,000 jobs until it is empty; every job leased exactly once |
| C-2 one-step keyed put | a key inside its window is stored once | 32 threads put the same 10,000 keys; exactly one `Applied` per key, every other result `Duplicate` naming the stored job |
| C-3 stale tokens | a moved lease cannot be completed | lease, expire, lease again; `complete`, `retry`, and `dead_letter` with the first token return `Stale`, and the record is unchanged |
| C-4 isolation (I-41) | a transition touches only its job | 10^6 random transitions on random jobs; after each, every other record compares equal to a reference copy |
| C-5 state machine | only legal transitions apply | random sequences against a reference model of `Pending -> Leased -> (Completed / RetryWait -> Pending / DeadLettered)`; illegal ones return a typed outcome and change nothing |
| C-6 attempts | attempts are counted at lease | a job leased and expired `max_attempts` times without a result is dead-lettered with every reason |
| C-7 time | a job is never leased before it is due | `retry(at)` and delayed `put`; leasing at `at - 1 ms` returns nothing, at `at` returns the job |
| C-8 limits | bounded, refused before allocation | fill to the job limit, then `Full`; an oversized record is refused, and the allocation count does not grow for it (the suite ships `conformance::CountingAlloc`; a test binary that installs it as its global allocator gets the allocation check, one that does not gets the refusal check only) |
| C-9 tokens across restart (durable stores) | fencing holds through a crash | issue tokens, crash, `recover()`; every new token is greater than every old one, and a pre-crash token completes nothing |
| C-10 no lost acknowledged job (durable stores) | durability | a child process puts and transitions jobs and records each acknowledgment; it is killed at random points (10,000 seeds); after `recover()`, every acknowledged transition is present, and nothing unacknowledged is shown as completed |
| C-11 corruption (durable stores) | hostile bytes never become jobs | random bit flips, truncations, and appended garbage in the store's files; `recover()` reports each damaged record, never panics, never returns a damaged job as valid, and keeps every undamaged one |
| C-12 dedupe window across restart (durable stores) | a key stays refused inside its window after a crash | put with a key, crash, recover, put the key again inside the window: `Duplicate`; after the window: `Applied` |
| C-13 group commit (durable stores) | a batch costs one flush | `apply` with 1,000 transitions issues one flush (counted through the store's flush hook) and acknowledges all of them |
| C-14 retry safety | a batch sent twice changes nothing the second time | random batches applied, then applied again; the second application returns `Duplicate` for each `Put` and `Stale` or `NotFound` for the rest, and every record compares equal to the reference after the first |
| C-15 dead-letter listing | the DLQ can be read in pages and replayed | dead-letter 10,000 jobs; `dead` in pages of 7 returns each exactly once, oldest first; `Replay` makes a pending job with a new id and the old history, `Discard` removes it, and both are refused for a job not in the DLQ |
| C-17 leases lapse and recovery is per owner | a dead pool's jobs are taken over, a live pool's are not | owner A puts jobs leased until T; owner B's `lease` before T returns none of them, at T returns them with new tokens, and A's tokens are then stale; `recover(A)` returns A's unlapsed leases to pending and leaves B's untouched |
| C-16 bounded calls (adapters with I/O) | a store never blocks task-io without a bound | the adapter's own test double delays its backend past `call_timeout`; every call returns `Timeout` within twice the timeout, and `is_transient` is true |

## 9. Shutdown

1. Stop admission (`SubmitError::ShuttingDown`).
2. Stop the controller. The timer keeps moving delayed jobs and retries that fall due to the ring while workers drain, and stops with them.
3. Drain: workers keep running jobs that are already due, in lane order, until none is left or the deadline passes; running handlers finish until the deadline.
4. Return every job not started by the deadline, and every delayed job not yet due, to pending in the store; list them in the report (with the memory store they end with the pool).
5. Join workers; report handlers still running at the deadline as abandoned (their results will be fenced off). Each worker has a state word (idle, busy, fenced) on its own cache line: a worker starts a job with a compare-and-swap from idle to busy and ends it with one back. At the deadline shutdown swaps every worker to fenced: a busy one's job is reported abandoned and its result dropped when its handler returns; an idle one can no longer start a job, and one it already popped goes to the report as returned. So no job starts after the deadline, and none is lost between the ring and the report (D-039).
6. Flush and close the durable log.

## 10. Isolated workers

- `register_isolated` starts a child pool lazily. Each child is the same binary started with an argument that `worker_main()` recognizes.
- Parent and child talk over two pipes with length-prefixed frames (size-checked, fuzzed): `Run(job)`, `Done(id, result)`, `Heartbeat`.
- The controller treats children like workers: a hung child is killed (`TerminateProcess` / `kill`) and replaced; a crashed child's job is retried under a new lease.
- Children inherit no handles but their pipes *(pending I-25)*.

## 11. The `unsafe` map

`unsafe` lives only in `queue/` and `sys/` (DIRECTIVES section 2). Everything `std` already does safely is taken from `std`: flushing (`File::sync_data`), killing a child (`Child::kill`), the CPU count under cgroup quotas and affinity (`available_parallelism`), and raw thread and process handles (`AsRawHandle`, `JoinHandleExt::as_pthread_t`). This table is the complete planned list; anything added later is added here first, with its test.

### 11.1 `queue/`

**Superseded by I-48 (D-037): the job path needs no `unsafe`.** task-io's jobs are plain data, so a ring cell holds its job as `AtomicU64` words written with relaxed stores and published by the cell's sequence number; reading and writing them needs no raw pointer and no `UnsafeCell`. Measured: about 0.4 to 0.6 ns more per job on one uncontended thread (10.34 against 9.91 ns on Linux, 10.38 against 9.79 ns on Windows), nothing measurable under contention. The rows below are what an `UnsafeCell` design would have needed; they stay as the record of what was avoided, and are needed again only if a later measurement brings an `unsafe` cell back. The ring's protocol still has its loom model (`compare/models/tests/ring.rs`, extended to the word cells with task-io's own `queue/`).

| Id | Operation | Invariant | How the code establishes it | Proof |
|---|---|---|---|---|
| Q-1 | Read and write a ring cell (`UnsafeCell<MaybeUninit<Slot>>`) | only the thread that owns a position touches its cell: a producer after winning the tail CAS while `seq == pos`, a consumer after winning the head CAS while `seq == pos + 1`; each hands the cell over with a `Release` store of `seq` that the next owner reads with `Acquire` | Vyukov's bounded MPMC protocol, as in `compare/src/proto.rs`; a ring has at least 2 cells (with 1, a popped cell's sequence equals a published one's, and a push overwrites an unread job) | loom: the model in `compare/models/tests/ring.rs` (2 producers and 2 consumers, wrap-around, refusal when full, and the 1-cell failure) is the start of task-io's own; Miri on the unit tests |
| Q-2 | Store a closure inline (`ptr::write` into a 64-byte, 16-aligned buffer) and run or drop it through a function pointer | the `call` and `drop` pointers are instantiated for the same `F` that was written; exactly one of them runs, once; a closure that does not fit (size or alignment) is boxed and the buffer holds its pointer | `SmallJob::new` picks the path and both pointers together; `run` and `drop` consume `self` | Miri with drop-counting, panicking, zero-sized, and over-aligned closures (the boxed path); a job dropped at shutdown runs its `drop`, never its `call` |
| Q-3 | `unsafe impl Send for SmallJob`, `unsafe impl Sync` for the ring | a `SmallJob` is built only from `F: Send`; ring cells are shared only under Q-1 | the constructor's bound; Q-1 | `compile_fail` doctests: a non-`Send` closure does not submit (no dev-dependency needed) |
| Q-4 | Out-of-line payloads (`Box::into_raw`, `Box::from_raw`) | the raw pointer is owned by exactly one slot at a time and freed exactly once, by `run` or `drop` | part of Q-2's single consumption | Miri leak check over the shutdown and drop paths |

The idle mask, the searching count, the health records, and the timer wheel are plain atomics and indexes: no `unsafe`. Parking goes through `std::thread::park` unless I-04 or I-34 measures a gain from parking on a word directly; then the call is in `sys/` (S-W4, S-L4, S-M4) and the protocol keeps its loom model.

### 11.2 `sys/`

Each OS call is wrapped in a safe function that checks the return code (a failure becomes `io::Error::last_os_error()`, never a panic), sizes every buffer before the call, and never reads past the length the OS reports or past the buffer, whichever is smaller. Every `// SAFETY:` comment names the documentation listed in section 12. Each wrapper has a test on its OS in CI. A function missing on an older OS version (S-W5, S-M4) is resolved at run time and falls back; it is never assumed. The same holds for CPU instructions (section 12.4): one is `unsafe` only because the CPU may lack it, so it is reached only after the feature check, and the tests compare its result with the portable version at every length and alignment.

## 12. The `sys/` surface

Planned FFI declarations per OS, with the documentation each relies on. A pending item names the experiment that decides whether the call is needed at all.

### 12.1 Windows (`kernel32`, and the `api-ms-win-core-synch-l1-2-0` API set)

| Id | Need | Function | Reference |
|---|---|---|---|
| S-W1 | topology: cores, SMT siblings, caches, processor groups | `GetLogicalProcessorInformationEx(RelationAll, buf, &mut len)`: a first call with a null buffer returns `ERROR_INSUFFICIENT_BUFFER` and the length; records are variable-size, and each record's `Size` is bounds-checked before it is read | Microsoft Learn, "GetLogicalProcessorInformationEx", "SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX" |
| S-W2 | pin or place a worker *(pending I-06)* | `SetThreadGroupAffinity(GetCurrentThread(), &GROUP_AFFINITY, null)` (hard); `SetThreadIdealProcessorEx` (hint) | Microsoft Learn, "SetThreadGroupAffinity", "SetThreadIdealProcessorEx" |
| S-W3 | per-thread CPU time for the controller | `GetThreadTimes` on the worker's `JoinHandle` raw handle: kernel and user time in 100 ns units, updated at the scheduler tick, so coarse over short intervals; `QueryThreadCycleTime` is exact but in cycles. Which one the controller uses is decided with its sampling interval *(pending I-21)* | Microsoft Learn, "GetThreadTimes", "QueryThreadCycleTime" |
| S-W4 | park on a word *(not needed on Windows: I-34 measured no gain over `std::thread::park`, which already uses these calls; kept here in case I-04 finds a use)* | `WaitOnAddress`, `WakeByAddressSingle`, `WakeByAddressAll` (Windows 8 and later, `Synchronization.lib`) | Microsoft Learn, "WaitOnAddress" |
| S-W5 | sub-millisecond timer for due jobs (I-33: wake p50 323 µs against 13 ms for `park_timeout`; D-01 lateness p50 about 0.4 ms against 7.5 ms or more) | `CreateWaitableTimerExW` with `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`, `SetWaitableTimer` (a negative due time is relative, in 100 ns units), `WaitForMultipleObjects` with a wake event for an earlier deadline, `CloseHandle`. The flag exists from Windows 10 1803; if creation fails, a normal waitable timer is used | Microsoft Learn, "CreateWaitableTimerExW" |
| S-W6 | isolated children die with the parent (no orphans) | `CreateJobObjectW`, `SetInformationJobObject(JobObjectExtendedLimitInformation)` with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, `AssignProcessToJobObject` on the `Child`'s raw handle | Microsoft Learn, "JOBOBJECT_EXTENDED_LIMIT_INFORMATION" |

Write-through (`FILE_FLAG_WRITE_THROUGH`, 0x80000000) for the durable log (section 8.2, pending I-46) is `OpenOptionsExt::custom_flags`: safe, no FFI.

### 12.2 Linux (`libc`, which `std` already links)

| Id | Need | Function | Reference |
|---|---|---|---|
| S-L1 | topology | `/sys/devices/system/cpu/cpu*/topology/` and `cache/index*/shared_cpu_list`, read with `std::fs` (safe; size-limited reads parsed as untrusted text), restricted to the CPUs `sched_getaffinity(0, len, set)` allows; the set is grown and the call retried on `EINVAL`, for hosts past 1,024 CPUs | `sched_getaffinity(2)`; kernel `Documentation/ABI/stable/sysfs-devices-system-cpu` |
| S-L2 | pin or place a worker *(pending I-06)* | `sched_setaffinity(0, len, set)` from the worker itself (pid 0 is the calling thread) | `sched_setaffinity(2)` |
| S-L3 | per-thread CPU time | `pthread_getcpuclockid(pthread_t, &mut clockid)`, then `clock_gettime(clockid, &mut ts)`, with the `pthread_t` from the worker's `JoinHandle`; valid because the pool holds the handle until it joins the thread | `pthread_getcpuclockid(3)`, `clock_gettime(2)` |
| S-L4 | park on a word *(pending I-04, I-34)* | `syscall(SYS_futex, addr, FUTEX_WAIT_PRIVATE, expected, null, null, 0)` and `FUTEX_WAKE_PRIVATE`; `SYS_futex` is 202 on x86_64 and 98 on aarch64 and riscv64. `std::thread::park` is already futex-based on Linux, so this is added only for a measured gain | `futex(2)` |
| S-L5 | isolated children die with the parent | the child calls `prctl(PR_SET_PDEATHSIG, SIGKILL)` at start, then compares `getppid()` with the parent id it was given and exits if they differ (the parent may have died before the call) | `prctl(2)`, `getppid(2)` |

`O_DSYNC` for a write-through segment (section 8.2, pending I-46) is `OpenOptionsExt::custom_flags` with 0o10000 (`asm-generic/fcntl.h`, which x86_64 and aarch64 use; a few other architectures define it differently, so the constant is per target): safe, no FFI.

### 12.3 macOS (`libSystem`)

| Id | Need | Function | Reference |
|---|---|---|---|
| S-M1 | topology, including performance and efficiency cores | `sysctlbyname` for `hw.physicalcpu`, `hw.logicalcpu`, `hw.nperflevels`, `hw.perflevel{N}.physicalcpu`, `hw.perflevel{N}.l2cachesize`, `hw.cachelinesize` (128 on Apple silicon); every value is read into a buffer of the expected size, and a missing key (older or Intel Macs) is skipped | `sysctl(3)`; Apple, "Determining system capabilities" |
| S-M2 | placement *(pending I-06)* | macOS has no hard affinity; `pthread_set_qos_class_self_np(QOS_CLASS_USER_INITIATED, 0)` steers workers to performance cores, `QOS_CLASS_UTILITY` to efficiency cores for low-priority lanes | `pthread/qos.h` |
| S-M3 | per-thread CPU time | `thread_info(pthread_mach_thread_np(pthread_t), THREAD_BASIC_INFO, &mut info, &mut count)`: user and system time with microsecond resolution; `count` is checked on return | `mach/thread_info.h` |
| S-M4 | park on a word *(pending I-04, I-34)* | `os_sync_wait_on_address`, `os_sync_wake_by_address_any` (macOS 14.4 and later), looked up with `dlsym(RTLD_DEFAULT, ..)` at start; when missing, `std::thread::park` | `os/os_sync_wait_on_address.h` |

Flushing needs no FFI on any OS (section 8.2).

### 12.4 CPU instructions (`core::arch`, any OS)

| Id | Need | Instruction | Reference |
|---|---|---|---|
| S-C1 | CRC-32C of every durable record (section 8.2, I-28) | x86-64: `_mm_crc32_u64` and `_mm_crc32_u8` (SSE 4.2), three streams joined by table shifts from 384 bytes, one stream below that; AArch64: `__crc32cd` and `__crc32cb` (feature `crc`). Reached only after `is_x86_feature_detected!("sse4.2")` or `is_aarch64_feature_detected!("crc")` (std caches the answer), or under a compile-time `target_feature`; otherwise slicing-by-8, which is safe code. I-28 quick run: 2.6 ns per 64-byte checksum against 6.4 ns for crc-fast 1.10.0. Large payloads by carry-less-multiply folding are pending I-45 | Intel 64 and IA-32 Architectures Software Developer's Manual, Vol. 2, "CRC32"; Arm Architecture Reference Manual for A-profile, "CRC32CX" |

## 13. Seam contracts

*(Draft for the design lock.)* The `Store` contract and its suite are in section 8. Each other seam has the contract below and a conformance suite in `task_io::<seam>::conformance`, shipped in the library with no dependency, which an adapter runs in its own CI. `Transport` and `Membership` are specified in the `0.6.0` design.

### 13.1 `EventSink`

- Called on the thread where the event happens; must not block. Fields borrow from the pool (no allocation per event).
- With no sink: one predictable branch per event site, measured by W-14 against a build with events compiled out *(I-20)*.
- A panicking sink is caught, skipped from then on, and reported in `Health`.
- Suite: every event kind reaches the sink with the documented fields, in the order of the transitions that cause them per job; a sink that panics on every call leaves 1,000,000 jobs unaffected (all complete, 0 lost).

### 13.2 `Executor`

- `spawn` takes a boxed future that resolves to the handler's result; task-io wraps it so the result reaches the store through the same transitions as a sync handler (complete, retry, dead-letter, fenced if stale).
- The executor must poll every spawned future to completion or drop it; a dropped future is a failed attempt (its lease expires and is counted), never a silent loss.
- Suite: 100,000 futures that complete, fail, panic, and wake from other threads; every job ends in exactly one terminal or retry state; a dropped future is retried under a new lease.

### 13.3 `Sealer`

Known measures, and what each costs (estimates until measured; DIRECTIVES security and performance rule):

| Measure | Why | Cost |
|---|---|---|
| authenticated encryption only (an AEAD such as AES-256-GCM or ChaCha20-Poly1305, from an audited crate in the adapter) | confidentiality and tamper detection together | estimate: about 1 GB/s or more per core with hardware AES, so a 64-byte payload adds well under 1 us; measured by P-01 with a sealer |
| associated data = job id and record type | a sealed payload cannot be replayed into another record | none beyond the AEAD |
| key id in every sealed blob; several keys open, one seals | key rotation without rewriting the log | a few bytes per record |
| `overhead()` bound | stores size-check before allocating (hostile-input rule) | none |
| CRC-32C over the sealed bytes (section 8.2) | corruption is caught before decryption is attempted | already paid by the log |

New measure proposed for R&D: **sealed checkpoints with a running MAC chain** (each segment's last record carries a MAC over the previous segment's MAC and its own records), so truncating or reordering whole segments is detected at recovery, not only damage inside a record. Hypothesis, method, and cost go into RESEARCH as I-42.

Suite: round trip for sizes 0 to the record limit; every single-bit flip of a sealed blob fails to open; a changed `aad` fails; an unknown key id fails with `UnknownKey`; sealing the same plaintext twice gives different bytes (no nonce reuse); output length never exceeds `plain.len() + overhead()`.

