//! The pool's job, worker, failure, and shutdown invariants (DIRECTIVES
//! section 4), each in a test named after it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use task_io::{CronError, Fail, Job, JobId, Pool, RetryPolicy, ShutdownError, SubmitError};

/// Waits until `f` holds, for at most 10 s.
fn eventually(what: &str, f: impl Fn() -> bool) {
    // Miri runs threads many times slower; the bound only catches a hang.
    let limit = Duration::from_secs(if cfg!(miri) { 300 } else { 10 });
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < limit, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn fast_retries(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        base: Duration::from_millis(1),
        max: Duration::from_millis(5),
        ..RetryPolicy::DEFAULT
    }
}

/// A payload of `len` bytes that names job `n`.
fn payload(n: u64, len: usize) -> Vec<u8> {
    let mut p = n.to_le_bytes().to_vec();
    p.extend((0..len.saturating_sub(8)).map(|i| (n as usize).wrapping_add(i) as u8));
    p.truncate(len.max(8));
    p
}

#[test]
fn every_accepted_job_runs_exactly_once_and_its_payload_is_never_changed() {
    let jobs: u64 = if cfg!(miri) { 40 } else { 20_000 };
    let pool = Pool::builder()
        .workers(4..=4)
        .lane_capacity(256)
        .build()
        .unwrap();
    let seen: Arc<Mutex<HashMap<u64, Vec<u8>>>> = Arc::default();
    let runs = Arc::new(AtomicUsize::new(0));
    {
        let (seen, runs) = (seen.clone(), runs.clone());
        pool.register("record", move |job: &Job| {
            let p = job.payload();
            let n = u64::from_le_bytes(p[..8].try_into().map_err(Fail::permanent)?);
            let mut s = seen.lock().map_err(|_| Fail::permanent("poisoned"))?;
            assert!(s.insert(n, p.to_vec()).is_none(), "job {n} ran twice");
            runs.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    }
    // Inline and large payloads, from 4 submitting threads at once.
    let lens = [8usize, 63, 64, 65, 300];
    std::thread::scope(|s| {
        for t in 0..4u64 {
            let pool = &pool;
            s.spawn(move || {
                for n in (t..jobs).step_by(4) {
                    let p = payload(n, lens[n as usize % lens.len()]);
                    pool.submit("record", &p).unwrap();
                }
            });
        }
    });
    eventually("every job ran", || {
        runs.load(Ordering::Relaxed) == jobs as usize
    });
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty() && report.abandoned.is_empty());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len() as u64, jobs);
    for (n, p) in seen.iter() {
        assert_eq!(
            p,
            &payload(*n, lens[*n as usize % lens.len()]),
            "job {n} changed"
        );
    }
}

#[test]
fn a_job_id_is_never_reused() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    pool.register("noop", |_: &Job| Ok(())).unwrap();
    let mut ids = std::collections::HashSet::new();
    for _ in 0..2_000 {
        assert!(ids.insert(pool.submit("noop", b"").unwrap()));
    }
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn a_handler_panic_never_ends_a_worker_thread() {
    let pool = Pool::builder()
        .workers(1..=1)
        .retries(fast_retries(3))
        .build()
        .unwrap();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let other = Arc::new(AtomicBool::new(false));
    {
        let attempts = attempts.clone();
        pool.register("explode", move |job: &Job| {
            attempts.lock().unwrap().push(job.attempt());
            if job.attempt() == 1 {
                panic!("boom");
            }
            Ok(())
        })
        .unwrap();
        let other = other.clone();
        pool.register("after", move |_: &Job| {
            other.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    }
    // Keep the panic's message off the test output.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    pool.submit("explode", b"").unwrap();
    eventually("the panicked job was retried", || {
        attempts.lock().unwrap().len() == 2
    });
    std::panic::set_hook(hook);
    // The one worker is still there.
    pool.submit("after", b"").unwrap();
    eventually("the worker ran another job", || {
        other.load(Ordering::Relaxed)
    });
    assert_eq!(*attempts.lock().unwrap(), [1, 2]);
    assert!(pool.dlq().is_empty());
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn a_permanent_failure_never_retries() {
    let pool = Pool::builder().workers(2..=2).build().unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    {
        let runs = runs.clone();
        pool.register("bad_input", move |_: &Job| {
            runs.fetch_add(1, Ordering::Relaxed);
            Err(Fail::permanent("cannot parse"))
        })
        .unwrap();
    }
    let id = pool.submit("bad_input", b"x").unwrap();
    eventually("dead-lettered", || pool.dlq().len() == 1);
    let dead = pool.dlq().list(None, 10);
    assert_eq!(dead[0].id, id);
    assert_eq!(dead[0].attempts.len(), 1);
    assert_eq!(dead[0].final_reason, "cannot parse");
    // Give a retry the chance it must not take.
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn retries_never_exceed_the_configured_count_and_the_dlq_keeps_every_attempts_reason() {
    let pool = Pool::builder()
        .workers(2..=2)
        .retries(fast_retries(4))
        .build()
        .unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    {
        let runs = runs.clone();
        pool.register("always_down", move |job: &Job| {
            runs.fetch_add(1, Ordering::Relaxed);
            Err(Fail::retry(format_args!("down on try {}", job.attempt())))
        })
        .unwrap();
    }
    // A large payload too: it must survive every retry and the DLQ.
    let big = payload(7, 500);
    let id = pool.submit("always_down", &big).unwrap();
    eventually("dead-lettered", || pool.dlq().len() == 1);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(runs.load(Ordering::Relaxed), 4);
    let dead = pool.dlq().list(None, 10);
    assert_eq!(dead[0].id, id);
    let attempts: Vec<(u32, String)> = dead[0]
        .attempts
        .iter()
        .map(|a| (a.attempt, a.reason.clone()))
        .collect();
    assert_eq!(
        attempts,
        (1..=4)
            .map(|n| (n, format!("down on try {n}")))
            .collect::<Vec<_>>()
    );
    assert_eq!(dead[0].final_reason, "down on try 4");
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn a_replayed_job_runs_again_with_its_payload_and_a_new_id() {
    let pool = Pool::builder()
        .workers(1..=1)
        .retries(RetryPolicy::never())
        .build()
        .unwrap();
    let up = Arc::new(AtomicBool::new(false));
    let got = Arc::new(Mutex::new(None));
    {
        let (up, got) = (up.clone(), got.clone());
        pool.register("call", move |job: &Job| {
            if !up.load(Ordering::Relaxed) {
                return Err(Fail::retry("service down"));
            }
            *got.lock().unwrap() = Some((job.id(), job.attempt(), job.payload().to_vec()));
            Ok(())
        })
        .unwrap();
    }
    let big = payload(3, 200);
    let id = pool.submit("call", &big).unwrap();
    eventually("dead-lettered", || pool.dlq().len() == 1);
    up.store(true, Ordering::Relaxed);
    let again = pool.dlq().replay(id).unwrap();
    assert_ne!(again, id);
    eventually("replayed job ran", || got.lock().unwrap().is_some());
    assert_eq!(*got.lock().unwrap(), Some((again, 1, big)));
    assert!(pool.dlq().is_empty());
    assert!(matches!(
        pool.dlq().replay(id),
        Err(task_io::ReplayError::NotInDlq)
    ));
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn lane_size_never_exceeds_its_limit() {
    let pool = Pool::builder()
        .workers(1..=1)
        .lane_capacity(4)
        .build()
        .unwrap();
    let gate = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    {
        let (gate, started) = (gate.clone(), started.clone());
        pool.register("held", move |_: &Job| {
            started.store(true, Ordering::Relaxed);
            while !gate.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
        .unwrap();
    }
    pool.submit("held", b"").unwrap();
    eventually("the worker is busy", || started.load(Ordering::Relaxed));
    let mut accepted = 0;
    loop {
        match pool.try_submit("held", b"") {
            Ok(_) => accepted += 1,
            Err(SubmitError::Full { lane }) => {
                assert_eq!(lane, "default");
                break;
            }
            Err(e) => panic!("unexpected {e}"),
        }
        assert!(accepted <= 4, "the lane took more than its capacity");
    }
    assert_eq!(accepted, 4);
    // A waiting submit gives up after its wait, still refusing.
    let t = Instant::now();
    assert!(matches!(
        pool.submit("held", b""),
        Err(SubmitError::Full { .. })
    ));
    assert!(t.elapsed() >= Duration::from_millis(900));
    gate.store(true, Ordering::Relaxed);
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty());
}

#[test]
fn submits_are_checked_before_anything_is_queued() {
    let pool = Pool::builder()
        .workers(1..=1)
        .payload_limit(100)
        .build()
        .unwrap();
    pool.register("h", |_: &Job| Ok(())).unwrap();
    assert!(
        pool.submit("h", &[0; 100]).is_ok(),
        "a payload of exactly the limit"
    );
    assert!(matches!(
        pool.submit("h", &[0; 101]),
        Err(SubmitError::TooLarge {
            size: 101,
            limit: 100
        })
    ));
    assert!(matches!(
        pool.submit("missing", b""),
        Err(SubmitError::UnknownHandler { .. })
    ));
    assert!(pool.submit("h", b"").is_ok(), "an empty payload");
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn no_lost_wakeups_with_jobs_arriving_one_at_a_time() {
    let rounds = if cfg!(miri) { 20 } else { 2_000 };
    let pool = Pool::builder().workers(3..=3).build().unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    {
        let ran = ran.clone();
        pool.register("tick", move |_: &Job| {
            ran.fetch_add(1, Ordering::Release);
            Ok(())
        })
        .unwrap();
    }
    for i in 0..rounds {
        // Gaps from none to past the spin cap, so workers are sometimes
        // spinning, sometimes parked.
        if i % 3 == 1 {
            std::thread::sleep(Duration::from_micros((i as u64 * 37) % 400));
        }
        pool.submit("tick", b"").unwrap();
        eventually("the job ran", || ran.load(Ordering::Acquire) == i + 1);
    }
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn shutdown_drains_then_reports_returned_and_abandoned_jobs() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    let runs_after = Arc::new(AtomicUsize::new(0));
    {
        let (release, started) = (release.clone(), started.clone());
        pool.register("stuck", move |_: &Job| {
            started.store(true, Ordering::Relaxed);
            while !release.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
        .unwrap();
        let runs_after = runs_after.clone();
        pool.register("queued", move |_: &Job| {
            runs_after.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    }
    let stuck = pool.submit("stuck", b"").unwrap();
    eventually("the stuck job started", || started.load(Ordering::Relaxed));
    let queued: Vec<JobId> = (0..5)
        .map(|_| pool.submit("queued", b"").unwrap())
        .collect();
    let t = Instant::now();
    let report = pool.shutdown(Duration::from_millis(100)).unwrap();
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "shutdown overran its deadline"
    );
    assert_eq!(report.abandoned, vec![stuck]);
    let mut returned = report.returned.clone();
    returned.sort();
    let mut want = queued.clone();
    want.sort();
    assert_eq!(returned, want);
    assert_eq!(report.ran, 0);
    // The stuck handler finishes later; nothing else runs.
    release.store(true, Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(runs_after.load(Ordering::Relaxed), 0);
}

#[test]
fn shutdown_returns_retries_that_are_not_yet_due() {
    let policy = RetryPolicy {
        max_attempts: 3,
        base: Duration::from_secs(3600),
        max: Duration::from_secs(3600),
        ..RetryPolicy::DEFAULT
    };
    let pool = Pool::builder()
        .workers(1..=1)
        .retries(policy)
        .build()
        .unwrap();
    let ran = Arc::new(AtomicBool::new(false));
    {
        let ran = ran.clone();
        pool.register("later", move |_: &Job| {
            ran.store(true, Ordering::Relaxed);
            Err(Fail::retry_after("not now", Duration::from_secs(3600)))
        })
        .unwrap();
    }
    let id = pool.submit("later", b"").unwrap();
    eventually("first attempt ran", || ran.load(Ordering::Relaxed));
    // Shutdown waits for the worker to finish the attempt, which files the
    // retry, before it collects the timer.
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert_eq!(report.returned, vec![id]);
    assert!(report.abandoned.is_empty());
}

#[test]
fn shutdown_from_a_handler_is_refused() {
    let slot: Arc<Mutex<Option<Pool>>> = Arc::default();
    let result: Arc<Mutex<Option<bool>>> = Arc::default();
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    {
        let (slot, result) = (slot.clone(), result.clone());
        pool.register("stop_it", move |_: &Job| {
            if let Some(p) = slot.lock().unwrap().take() {
                let refused = matches!(
                    p.shutdown(Duration::from_secs(1)),
                    Err(ShutdownError::FromHandler)
                );
                *result.lock().unwrap() = Some(refused);
            }
            Ok(())
        })
        .unwrap();
    }
    pool.submit("stop_it", b"")
        .unwrap_or_else(|e| panic!("{e}"));
    *slot.lock().unwrap() = Some(pool);
    // The job may have run before the pool was handed over; submit another
    // through the slot until the handler has taken it.
    eventually("the handler tried to shut down", || {
        if let Some(p) = slot.lock().unwrap().as_ref() {
            let _ = p.submit("stop_it", b"");
        }
        result.lock().unwrap().is_some()
    });
    assert_eq!(*result.lock().unwrap(), Some(true));
}

#[test]
fn a_follow_up_job_from_a_handler_runs() {
    let pool = Pool::builder().workers(2..=2).build().unwrap();
    let done = Arc::new(AtomicUsize::new(0));
    {
        let done = done.clone();
        pool.register("leaf", move |job: &Job| {
            assert_eq!(job.payload(), b"from parent");
            done.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
        pool.register("parent", |job: &Job| {
            job.submit("leaf", b"from parent").map_err(Fail::retry)?;
            Ok(())
        })
        .unwrap();
    }
    for _ in 0..50 {
        pool.submit("parent", b"").unwrap();
    }
    eventually("every leaf ran", || done.load(Ordering::Relaxed) == 50);
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

/// When a delayed job was sent, and its delay.
type Sent = (Instant, Duration);

#[test]
fn a_delayed_job_never_runs_before_its_delay() {
    let jobs: usize = if cfg!(miri) { 12 } else { 400 };
    let pool = Pool::builder().workers(2..=2).build().unwrap();
    // Per job: the instant just before its submit, and its delay.
    let sent: Arc<Mutex<Vec<Option<Sent>>>> = Arc::new(Mutex::new(vec![None; jobs]));
    let early = Arc::new(AtomicUsize::new(0));
    let runs = Arc::new(AtomicUsize::new(0));
    {
        let (sent, early, runs) = (sent.clone(), early.clone(), runs.clone());
        pool.register("tick", move |job: &Job| {
            let now = Instant::now();
            let mut n = [0u8; 8];
            n.copy_from_slice(&job.payload()[..8]);
            let n = u64::from_le_bytes(n) as usize;
            let entry = sent.lock().map(|s| s[n]).ok().flatten();
            let (at, delay) = entry.ok_or_else(|| Fail::permanent("ran before it was sent"))?;
            if now.duration_since(at) < delay {
                early.fetch_add(1, Ordering::Relaxed);
            }
            runs.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    }
    for n in 0..jobs {
        // 0 to 4.9 ms, in steps of 100 us, so jobs share and cross ticks.
        let delay = Duration::from_micros((n as u64 * 37 % 50) * 100);
        let at = Instant::now();
        sent.lock().unwrap()[n] = Some((at, delay));
        pool.submit_after("tick", delay, &payload(n as u64, 8))
            .unwrap();
    }
    eventually("every delayed job ran", || {
        runs.load(Ordering::Relaxed) == jobs
    });
    assert_eq!(
        early.load(Ordering::Relaxed),
        0,
        "a job ran before its delay"
    );
    assert_eq!(pool.dlq().len(), 0);
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty() && report.abandoned.is_empty());
}

#[test]
fn a_job_at_a_wall_clock_time_never_runs_before_it() {
    use std::time::SystemTime;
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    let ran: Arc<Mutex<Vec<(u64, SystemTime)>>> = Arc::default();
    {
        let ran = ran.clone();
        pool.register("at", move |job: &Job| {
            let mut n = [0u8; 8];
            n.copy_from_slice(&job.payload()[..8]);
            ran.lock()
                .unwrap()
                .push((u64::from_le_bytes(n), SystemTime::now()));
            Ok(())
        })
        .unwrap();
    }
    let start = SystemTime::now();
    let times = [
        start - Duration::from_secs(60), // in the past: runs now
        start + Duration::from_millis(30),
        start + Duration::from_millis(5),
    ];
    for (n, at) in times.iter().enumerate() {
        pool.submit_at("at", *at, &payload(n as u64, 8)).unwrap();
    }
    eventually("all three ran", || ran.lock().unwrap().len() == 3);
    for (n, when) in ran.lock().unwrap().iter() {
        assert!(*when >= times[*n as usize], "job {n} ran before its time");
    }
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn delayed_jobs_never_exceed_their_limit_and_shutdown_returns_them() {
    let pool = Pool::builder()
        .workers(1..=1)
        .delayed_capacity(1024)
        .build()
        .unwrap();
    pool.register("later", |_: &Job| Ok(())).unwrap();
    let hour = Duration::from_secs(3600);
    let mut ids = Vec::new();
    let refused = loop {
        match pool.submit_after("later", hour, b"x") {
            Ok(id) => ids.push(id),
            Err(e) => break e,
        }
        assert!(ids.len() <= 1024, "accepted past the limit");
    };
    assert!(
        matches!(refused, SubmitError::DelayedFull { limit: 1024 }),
        "{refused:?}"
    );
    assert_eq!(ids.len(), 1024, "the limit is exact");
    // A plain submit still has room: the delayed limit is its own.
    pool.submit("later", b"now").unwrap();
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    let mut returned = report.returned.clone();
    returned.sort_unstable();
    ids.sort_unstable();
    assert_eq!(returned, ids, "every delayed job comes back, once");
}

#[test]
fn delayed_jobs_from_many_threads_each_run_once() {
    let per: u64 = if cfg!(miri) { 6 } else { 2_000 };
    let threads = 4u64;
    let pool = Arc::new(Pool::builder().workers(2..=2).build().unwrap());
    let seen: Arc<Mutex<HashMap<u64, u32>>> = Arc::default();
    {
        let seen = seen.clone();
        pool.register("count", move |job: &Job| {
            let mut n = [0u8; 8];
            n.copy_from_slice(&job.payload()[..8]);
            *seen
                .lock()
                .unwrap()
                .entry(u64::from_le_bytes(n))
                .or_default() += 1;
            Ok(())
        })
        .unwrap();
    }
    std::thread::scope(|s| {
        for t in 0..threads {
            let pool = pool.clone();
            s.spawn(move || {
                for k in 0..per {
                    let n = t * per + k;
                    let delay = Duration::from_micros(n % 7 * 300);
                    // Large and inline payloads both cross the timer.
                    let len = if n % 3 == 0 { 200 } else { 16 };
                    pool.submit_after("count", delay, &payload(n, len)).unwrap();
                }
            });
        }
    });
    eventually("every job ran", || {
        seen.lock().unwrap().len() as u64 == threads * per
    });
    assert!(
        seen.lock().unwrap().values().all(|&c| c == 1),
        "a job ran twice"
    );
    let pool = Arc::try_unwrap(pool).ok().unwrap();
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

type Runs = Vec<(u32, Option<Instant>)>;

#[test]
fn a_job_sees_its_deadline_and_keeps_its_options_across_retries() {
    let pool = Pool::builder()
        .workers(1..=1)
        .retries(fast_retries(10))
        .build()
        .unwrap();
    // Each run's attempt number and deadline.
    let seen: Arc<Mutex<Runs>> = Arc::default();
    {
        let seen = seen.clone();
        pool.register("flaky", move |job: &Job| {
            seen.lock().unwrap().push((job.attempt(), job.deadline()));
            Err(Fail::retry("down"))
        })
        .unwrap();
    }
    // Options ride in the cell up to 48 payload bytes, and outside it with
    // the payload past that: every size carries them.
    for len in [8usize, 48, 49, 64, 300] {
        seen.lock().unwrap().clear();
        let before = Instant::now();
        let id = pool
            .job("flaky", &payload(len as u64, len))
            .deadline(Duration::from_secs(30))
            .max_attempts(3)
            .submit()
            .unwrap();
        let after = Instant::now();
        eventually("the job is dead-lettered", || {
            pool.dlq().list(None, 10).iter().any(|d| d.id == id)
        });
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen.iter().map(|s| s.0).collect::<Vec<_>>(),
            vec![1, 2, 3],
            "the job's limit replaces the pool's 10"
        );
        let deadline = seen[0].1.expect("a deadline");
        assert!(deadline >= before + Duration::from_secs(30));
        assert!(deadline <= after + Duration::from_secs(30) + Duration::from_millis(1));
        assert!(
            seen.iter().all(|s| s.1 == Some(deadline)),
            "retries keep the deadline"
        );
    }
    // A plain submit has none, and uses the pool's policy.
    pool.register("plain", |job: &Job| {
        assert!(job.deadline().is_none());
        Ok(())
    })
    .unwrap();
    pool.submit("plain", b"").unwrap();
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty() && report.abandoned.is_empty());
}

#[test]
fn max_attempts_of_zero_still_runs_the_job_once() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    {
        let runs = runs.clone();
        pool.register("fails", move |_: &Job| {
            runs.fetch_add(1, Ordering::SeqCst);
            Err(Fail::retry("down"))
        })
        .unwrap();
    }
    let id = pool.job("fails", b"").max_attempts(0).submit().unwrap();
    eventually("dead-lettered", || !pool.dlq().is_empty());
    let dead = pool.dlq().list(None, 1);
    assert_eq!((dead[0].id, dead[0].attempts.len()), (id, 1));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn submit_never_waits_past_the_jobs_deadline() {
    let pool = Pool::builder()
        .workers(1..=1)
        .lane_capacity(2)
        .build()
        .unwrap();
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    {
        let (release, started) = (release.clone(), started.clone());
        pool.register("hold", move |_: &Job| {
            started.store(true, Ordering::SeqCst);
            while !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
        .unwrap();
    }
    // One job holds the worker, two fill the lane.
    pool.submit("hold", b"").unwrap();
    eventually("the worker is busy", || started.load(Ordering::SeqCst));
    pool.submit("hold", b"").unwrap();
    pool.submit("hold", b"").unwrap();

    let refused = pool.job("hold", b"").try_submit();
    assert!(
        matches!(refused, Err(SubmitError::Full { .. })),
        "{refused:?}"
    );

    let wait = Duration::from_millis(60);
    let t = Instant::now();
    let refused = pool.job("hold", b"").deadline(wait).submit();
    let waited = t.elapsed();
    assert!(
        matches!(refused, Err(SubmitError::Full { .. })),
        "{refused:?}"
    );
    assert!(waited >= wait, "gave up early: {waited:?}");
    // Well under the 1 s a submit without a deadline waits. Under Miri a
    // single pass of the wait loop can take longer than that in real time,
    // so only the lower bound is checked there.
    if !cfg!(miri) {
        assert!(waited < Duration::from_millis(900), "waited {waited:?}");
    }

    release.store(true, Ordering::SeqCst);
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty() && report.abandoned.is_empty());
}

#[test]
fn a_builder_delay_or_time_never_runs_the_job_early() {
    let pool = Pool::builder().workers(2..=2).build().unwrap();
    let ran: Arc<Mutex<HashMap<u64, Instant>>> = Arc::default();
    {
        let ran = ran.clone();
        pool.register("stamp", move |job: &Job| {
            let mut n = [0u8; 8];
            n.copy_from_slice(&job.payload()[..8]);
            ran.lock()
                .unwrap()
                .insert(u64::from_le_bytes(n), Instant::now());
            Ok(())
        })
        .unwrap();
    }
    let delay = Duration::from_millis(30);
    let jobs: u64 = if cfg!(miri) { 4 } else { 200 };
    let mut sent = Vec::new();
    for n in 0..jobs {
        let p = payload(n, if n % 2 == 0 { 16 } else { 200 });
        let start = Instant::now();
        let b = pool.job("stamp", &p).deadline(Duration::from_secs(60));
        let b = if n % 4 < 2 {
            b.after(delay)
        } else {
            b.at(std::time::SystemTime::now() + delay)
        };
        b.submit().unwrap();
        sent.push(start);
    }
    eventually("every job ran", || ran.lock().unwrap().len() as u64 == jobs);
    let ran = ran.lock().unwrap();
    for (n, start) in sent.iter().enumerate() {
        let at = ran[&(n as u64)];
        assert!(
            at - *start >= delay,
            "job {n} ran {:?} early",
            delay - (at - *start)
        );
    }
    drop(ran);
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

/// Wall-clock microseconds since 1970.
fn wall_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

#[test]
fn a_cron_tick_never_runs_before_its_second_and_each_tick_runs_once() {
    let pool = Pool::builder().workers(2..=2).build().unwrap();
    let runs: Arc<Mutex<Vec<u64>>> = Arc::default();
    {
        let runs = runs.clone();
        pool.register("tick", move |job: &Job| {
            assert_eq!(job.payload(), b"every second");
            assert_eq!(job.attempt(), 1);
            runs.lock().unwrap().push(wall_us());
            Ok(())
        })
        .unwrap();
    }
    let start = wall_us() / 1_000_000;
    let id = pool.cron("* * * * * *", "tick", b"every second").unwrap();
    eventually("three ticks", || runs.lock().unwrap().len() >= 3);
    pool.unschedule(id).unwrap();
    let end = wall_us() / 1_000_000;
    let runs = runs.lock().unwrap().clone();
    // Ticks run in rising seconds, the first after the second the schedule
    // was made in: the k-th can never run before second `start + k`.
    for (k, t) in runs.iter().enumerate() {
        let earliest = (start + 1 + k as u64) * 1_000_000;
        assert!(*t >= earliest, "tick {k} ran at {t}, before {earliest}");
    }
    // At most one tick per second that began while it was scheduled.
    assert!(
        runs.len() as u64 <= end - start,
        "{} ticks in {} seconds",
        runs.len(),
        end - start
    );
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn no_tick_is_submitted_after_unschedule_returns() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    {
        let runs = runs.clone();
        pool.register("tick", move |_: &Job| {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    }
    let id = pool.cron("* * * * * *", "tick", b"").unwrap();
    let other = pool.cron("@yearly", "tick", b"").unwrap();
    eventually("a tick", || runs.load(Ordering::SeqCst) >= 1);
    pool.unschedule(id).unwrap();
    let after = runs.load(Ordering::SeqCst);
    // Long enough for two more ticks; at most the one already submitted
    // when `unschedule` returned still runs.
    std::thread::sleep(Duration::from_millis(2_500));
    let later = runs.load(Ordering::SeqCst);
    assert!(later <= after + 1, "{after} ticks, then {later}");
    assert!(matches!(
        pool.unschedule(id),
        Err(CronError::UnknownSchedule)
    ));
    pool.unschedule(other).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_schedule_is_checked_before_it_is_taken() {
    let pool = Pool::builder()
        .workers(1..=1)
        .payload_limit(16)
        .build()
        .unwrap();
    pool.register("h", |_: &Job| Ok(())).unwrap();
    let cases: [(&str, &str, &[u8]); 5] = [
        ("0 3 * *", "h", b""),
        ("0 0 31 4 *", "h", b""),
        ("@daily", "missing", b""),
        ("@daily", "h", &[0; 17]),
        ("0 3 * * \u{e9}", "h", b""),
    ];
    let errors: Vec<CronError> = cases
        .iter()
        .map(|(expr, name, payload)| pool.cron(expr, name, payload).unwrap_err())
        .collect();
    assert!(
        matches!(errors[0], CronError::Parse { at: 7, .. }),
        "{:?}",
        errors[0]
    );
    assert!(
        matches!(errors[1], CronError::NeverFires),
        "{:?}",
        errors[1]
    );
    assert!(
        matches!(&errors[2], CronError::Submit(SubmitError::UnknownHandler { name }) if name == "missing"),
        "{:?}",
        errors[2]
    );
    assert!(
        matches!(
            errors[3],
            CronError::Submit(SubmitError::TooLarge {
                size: 17,
                limit: 16
            })
        ),
        "{:?}",
        errors[3]
    );
    assert!(
        matches!(errors[4], CronError::Parse { .. }),
        "{:?}",
        errors[4]
    );
    // A payload of exactly the limit is taken.
    let id = pool.cron("@daily", "h", &[0; 16]).unwrap();
    pool.unschedule(id).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

/// A one-worker pool held in a job until the returned flag is set.
fn held_worker(b: task_io::Builder) -> (Pool, Arc<AtomicBool>) {
    let pool = b.workers(1..=1).build().unwrap();
    let gate = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    {
        let (gate, started) = (gate.clone(), started.clone());
        pool.register("held", move |_: &Job| {
            started.store(true, Ordering::SeqCst);
            while !gate.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
        .unwrap();
    }
    pool.submit("held", b"").unwrap();
    eventually("the worker is held", || started.load(Ordering::SeqCst));
    (pool, gate)
}

#[test]
fn lanes_share_a_busy_worker_by_weight_and_none_starves() {
    let (pool, gate) = held_worker(Pool::builder().lane("a", 3).lane("b", 1).lane_capacity(64));
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    {
        let order = order.clone();
        pool.register("note", move |job: &Job| {
            order.lock().unwrap().push(job.lane().to_string());
            Ok(())
        })
        .unwrap();
    }
    for _ in 0..40 {
        pool.job("note", b"").lane("a").try_submit().unwrap();
        pool.job("note", b"").lane("b").try_submit().unwrap();
    }
    gate.store(true, Ordering::SeqCst);
    eventually("every job runs", || order.lock().unwrap().len() == 80);
    let order = order.lock().unwrap().clone();
    // While both lanes had work: three from "a" for each from "b".
    let first = &order[..40];
    assert_eq!(first.iter().filter(|l| *l == "a").count(), 30, "{first:?}");
    assert_eq!(first.iter().filter(|l| *l == "b").count(), 10, "{first:?}");
    // And "b" never waited behind more than one round of "a".
    let mut run = 0;
    for l in first {
        run = if l == "a" { run + 1 } else { 0 };
        assert!(run <= 3, "{first:?}");
    }
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn a_job_keeps_its_lane_through_retries_and_replay() {
    let pool = Pool::builder()
        .workers(2..=2)
        .lane("bulk", 1)
        .retries(fast_retries(3))
        .build()
        .unwrap();
    let lanes: Arc<Mutex<Vec<String>>> = Arc::default();
    let replayed = Arc::new(AtomicBool::new(false));
    {
        let (lanes, replayed) = (lanes.clone(), replayed.clone());
        pool.register("flaky", move |job: &Job| {
            lanes.lock().unwrap().push(job.lane().to_string());
            if replayed.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(Fail::retry("not yet"))
            }
        })
        .unwrap();
    }
    let id = pool.job("flaky", b"x").lane("bulk").submit().unwrap();
    eventually("the job is dead-lettered", || pool.dlq().len() == 1);
    replayed.store(true, Ordering::SeqCst);
    let again = pool.dlq().replay(id).unwrap();
    assert_ne!(again, id);
    eventually("the replay runs", || lanes.lock().unwrap().len() == 4);
    assert_eq!(*lanes.lock().unwrap(), ["bulk"; 4]);
    pool.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn a_lane_is_checked_on_submit_and_a_full_one_is_named() {
    let (pool, gate) = held_worker(Pool::builder().lane("bulk", 1).lane_capacity(2));
    pool.register("h", |_: &Job| Ok(())).unwrap();
    match pool.job("h", b"").lane("nope").try_submit() {
        Err(SubmitError::UnknownLane { lane }) => assert_eq!(lane, "nope"),
        other => panic!("{other:?}"),
    }
    // Checked before the handler: the lane comes first.
    assert!(matches!(
        pool.job("missing", b"").lane("nope").submit(),
        Err(SubmitError::UnknownLane { .. })
    ));
    // The last call wins.
    pool.job("h", b"")
        .lane("nope")
        .lane("bulk")
        .try_submit()
        .unwrap();
    pool.job("h", b"").lane("bulk").try_submit().unwrap();
    match pool.job("h", b"").lane("bulk").try_submit() {
        Err(SubmitError::Full { lane }) => assert_eq!(lane, "bulk"),
        other => panic!("{other:?}"),
    }
    // A full lane leaves the others open.
    pool.try_submit("h", b"").unwrap();
    pool.job("h", b"").lane("default").try_submit().unwrap();
    gate.store(true, Ordering::SeqCst);
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty());
}

#[test]
fn a_tick_waiting_for_its_lane_is_not_taken_again() {
    let (pool, gate) = held_worker(Pool::builder().lane_capacity(2));
    let runs: Arc<Mutex<Vec<u64>>> = Arc::default();
    {
        let runs = runs.clone();
        pool.register("tick", move |_: &Job| {
            runs.lock().unwrap().push(wall_us() / 1_000_000);
            Ok(())
        })
        .unwrap();
    }
    pool.register("h", |_: &Job| Ok(())).unwrap();
    while pool.try_submit("h", b"").is_ok() {}
    let id = pool.cron("* * * * * *", "tick", b"").unwrap();
    // Three ticks come due while the lane is full; one waits for it.
    std::thread::sleep(Duration::from_millis(3_500));
    gate.store(true, Ordering::SeqCst);
    eventually("the waiting tick runs", || !runs.lock().unwrap().is_empty());
    std::thread::sleep(Duration::from_millis(300));
    pool.unschedule(id).unwrap();
    pool.shutdown(Duration::from_secs(10)).unwrap();
    // The tick that waited, then the schedule's one tick for the seconds
    // it missed: at most two in any second, never the three that came due.
    let runs = runs.lock().unwrap().clone();
    for s in &runs {
        let n = runs.iter().filter(|r| *r == s).count();
        assert!(n <= 2, "{n} ticks ran in second {s}: {runs:?}");
    }
}

/// A pool of `workers` with a handler "gate" that reports each job's id as
/// it starts, then blocks until a value arrives on its gate, and returns
/// what the value says: `Ok` for `true`, a retryable failure for `false`.
#[allow(clippy::type_complexity)]
fn gated(
    workers: usize,
) -> (
    Pool,
    std::sync::mpsc::Receiver<JobId>,
    std::sync::mpsc::Sender<bool>,
    Arc<AtomicUsize>,
) {
    gated_with(workers, Pool::builder())
}

/// [`gated`], from a builder with other settings.
#[allow(clippy::type_complexity)]
fn gated_with(
    workers: usize,
    builder: task_io::Builder,
) -> (
    Pool,
    std::sync::mpsc::Receiver<JobId>,
    std::sync::mpsc::Sender<bool>,
    Arc<AtomicUsize>,
) {
    let pool = builder
        .workers(workers..=workers)
        .retries(fast_retries(5))
        .build()
        .unwrap();
    let (started_tx, started) = std::sync::mpsc::channel();
    let (gate, gate_rx) = std::sync::mpsc::channel::<bool>();
    let gate_rx = Mutex::new(gate_rx);
    let started_tx = Mutex::new(started_tx);
    let applied = Arc::new(AtomicUsize::new(0));
    let a = applied.clone();
    pool.register("gate", move |job: &Job| {
        let _ = started_tx.lock().unwrap().send(job.id());
        let ok = gate_rx.lock().unwrap().recv().unwrap_or(true);
        a.fetch_add(1, Ordering::Relaxed);
        if ok {
            Ok(())
        } else {
            Err(Fail::retry("asked to fail"))
        }
    })
    .unwrap();
    (pool, started, gate, applied)
}

#[test]
fn an_abandoned_job_is_dead_lettered_once_never_retried_and_its_worker_goes_on() {
    let (pool, started, gate, _) = gated(1);
    let id = pool.submit("gate", b"payload kept").unwrap();
    assert_eq!(started.recv().unwrap(), id);
    pool.abandon(id, "took too long").unwrap();
    // A second call keeps the first reason.
    pool.abandon(id, "second reason").unwrap();
    let running = pool.running();
    assert_eq!(running.len(), 1);
    assert!(running[0].abandoned);
    // The handler fails after being abandoned: no retry may follow.
    gate.send(false).unwrap();
    eventually("the abandoned job is dead-lettered", || {
        pool.dlq().len() == 1
    });
    let dead = pool.dlq().list(None, 10);
    assert_eq!(dead[0].id, id);
    assert_eq!(dead[0].final_reason, "abandoned: took too long");
    assert_eq!(dead[0].attempts.len(), 1);
    // The worker serves the next job.
    let next = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), next);
    gate.send(true).unwrap();
    eventually("the next job finishes", || pool.running().is_empty());
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(pool.dlq().len(), 1, "the abandoned job was retried");
    // Its payload went to the DLQ with it: a replay runs it again.
    let again = pool.dlq().replay(id).unwrap();
    assert_eq!(started.recv().unwrap(), again);
    gate.send(true).unwrap();
    let report = pool.shutdown(Duration::from_secs(5)).unwrap();
    assert!(report.abandoned.is_empty());
}

#[test]
fn abandon_refuses_a_job_that_is_not_running() {
    let (pool, started, gate, _) = gated(1);
    let first = pool.submit("gate", b"").unwrap();
    let queued = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), first);
    let unknown: JobId = "0123456789abcdef0123456789abcdef".parse().unwrap();
    assert_eq!(
        pool.abandon(unknown, "x"),
        Err(task_io::AbandonError::NotRunning)
    );
    assert_eq!(
        pool.abandon(queued, "x"),
        Err(task_io::AbandonError::NotRunning)
    );
    gate.send(true).unwrap();
    assert_eq!(started.recv().unwrap(), queued);
    eventually("the first job is no longer running", || {
        pool.running().iter().all(|r| r.id != first)
    });
    assert_eq!(
        pool.abandon(first, "x"),
        Err(task_io::AbandonError::NotRunning)
    );
    gate.send(true).unwrap();
    assert_eq!(pool.dlq().len(), 0);
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn running_lists_each_busy_workers_job_with_its_lane_attempt_and_deadline() {
    let pool = Pool::builder()
        .workers(2..=2)
        .lane("bulk", 1)
        .retries(fast_retries(3))
        .build()
        .unwrap();
    let (tx, started) = std::sync::mpsc::channel();
    let (gate, gate_rx) = std::sync::mpsc::channel::<()>();
    let (tx, gate_rx) = (Mutex::new(tx), Mutex::new(gate_rx));
    pool.register("h", move |job: &Job| {
        let _ = tx.lock().unwrap().send((job.id(), job.attempt()));
        let _ = gate_rx.lock().unwrap().recv();
        if job.attempt() == 1 && job.lane() == "bulk" {
            return Err(Fail::retry("again"));
        }
        Ok(())
    })
    .unwrap();
    assert!(pool.running().is_empty());
    let a = pool
        .job("h", b"")
        .lane("bulk")
        .deadline(Duration::from_secs(60))
        .submit()
        .unwrap();
    let b = pool.submit("h", b"").unwrap();
    let mut ids = vec![started.recv().unwrap().0, started.recv().unwrap().0];
    ids.sort();
    let mut running = pool.running();
    running.sort_by_key(|r| r.id);
    assert_eq!(running.iter().map(|r| r.id).collect::<Vec<_>>(), ids);
    let ra = running.iter().find(|r| r.id == a).unwrap();
    let rb = running.iter().find(|r| r.id == b).unwrap();
    assert_eq!(
        (ra.handler.as_str(), ra.lane.as_str(), ra.attempt),
        ("h", "bulk", 1)
    );
    assert!(ra.deadline.is_some_and(|d| d > Instant::now()));
    assert_eq!(
        (rb.lane.as_str(), rb.attempt, rb.deadline),
        ("default", 1, None)
    );
    // "a" fails once; its retry shows attempt 2.
    gate.send(()).unwrap();
    gate.send(()).unwrap();
    let (id, attempt) = started.recv().unwrap();
    assert_eq!((id, attempt), (a, 2));
    eventually("the retry shows as running", || {
        pool.running().iter().any(|r| r.id == a && r.attempt == 2)
    });
    gate.send(()).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_job_abandoned_and_still_running_at_shutdown_is_reported_not_dead_lettered() {
    let (pool, started, gate, _) = gated(1);
    let id = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), id);
    pool.abandon(id, "stuck").unwrap();
    let report = pool.shutdown(Duration::from_millis(50)).unwrap();
    assert_eq!(report.abandoned, vec![id]);
    // Let the handler return now; its job was already reported.
    gate.send(true).unwrap();
}

#[test]
fn every_job_is_applied_or_dead_lettered_exactly_once_while_others_are_abandoned() {
    // Workers run short jobs while another thread keeps reading `running`
    // and abandoning what it sees: no job may be lost, applied twice, or
    // both applied and dead-lettered.
    let jobs: u64 = if cfg!(miri) { 30 } else { 5_000 };
    let pool = Arc::new(
        Pool::builder()
            .workers(4..=4)
            .lane_capacity(256)
            .retries(fast_retries(1))
            .build()
            .unwrap(),
    );
    let applied: Arc<Mutex<HashMap<JobId, u32>>> = Arc::default();
    {
        let applied = applied.clone();
        pool.register("short", move |job: &Job| {
            std::thread::yield_now();
            *applied.lock().unwrap().entry(job.id()).or_default() += 1;
            Ok(())
        })
        .unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    let tried = Arc::new(AtomicUsize::new(0));
    let watcher = {
        let (pool, stop, tried) = (pool.clone(), stop.clone(), tried.clone());
        std::thread::spawn(move || {
            // `abandon` is `Ok` again for a job already abandoned, so a set.
            let mut abandoned = std::collections::HashSet::new();
            while !stop.load(Ordering::Relaxed) {
                for r in pool.running() {
                    tried.fetch_add(1, Ordering::Relaxed);
                    if pool.abandon(r.id, "watchdog").is_ok() {
                        abandoned.insert(r.id);
                    }
                }
                std::thread::yield_now();
            }
            abandoned
        })
    };
    let mut ids = Vec::new();
    for _ in 0..jobs {
        ids.push(pool.submit("short", b"").unwrap());
    }
    // Every handler has run (an abandoned one too: it is not interrupted).
    eventually("every handler runs", || {
        applied.lock().unwrap().len() == jobs as usize
    });
    stop.store(true, Ordering::Relaxed);
    let abandoned = watcher.join().unwrap();
    // A worker files its abandoned job just after the handler returns.
    eventually("every abandoned job is dead-lettered", || {
        pool.dlq().len() >= abandoned.len()
    });
    std::thread::sleep(Duration::from_millis(20));
    let dead: std::collections::HashSet<JobId> = pool
        .dlq()
        .list(None, usize::MAX)
        .into_iter()
        .map(|d| d.id)
        .collect();
    let applied = applied.lock().unwrap();
    // A handler runs once per job; an abandoned one still ran, but its
    // result was dropped and it went to the DLQ instead.
    for id in &ids {
        assert_eq!(
            applied.get(id).copied().unwrap_or(0),
            1,
            "job {id} ran {:?} times",
            applied.get(id)
        );
    }
    assert_eq!(
        dead.len(),
        abandoned.len(),
        "abandoned jobs and DLQ entries differ"
    );
    for id in &abandoned {
        assert!(dead.contains(id), "abandoned job {id} is not in the DLQ");
    }
    assert!(tried.load(Ordering::Relaxed) > 0 || cfg!(miri));
    drop(applied);
    if let Ok(pool) = Arc::try_unwrap(pool) {
        pool.shutdown(Duration::from_secs(5)).unwrap();
    }
}

#[test]
fn a_dropped_abandoned_job_leaves_no_dead_letter_and_is_never_retried() {
    let (pool, started, gate, applied) = gated(1);
    let id = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), id);
    pool.abandon_with(id, "lease lapsed", task_io::Disposition::Drop)
        .unwrap();
    // The first disposition stands.
    pool.abandon(id, "again").unwrap();
    gate.send(false).unwrap();
    eventually("the handler returns", || {
        applied.load(Ordering::Relaxed) == 1 && pool.running_job(id).is_none()
    });
    let next = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), next, "the dropped job was retried");
    assert_eq!(pool.dlq().len(), 0, "a dropped job was dead-lettered");
    gate.send(true).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn running_job_finds_one_job_and_names_its_worker() {
    let (pool, started, gate, _) = gated(2);
    let a = pool.submit("gate", b"").unwrap();
    let b = pool.submit("gate", b"").unwrap();
    let mut first = [started.recv().unwrap(), started.recv().unwrap()];
    first.sort();
    let mut ids = [a, b];
    ids.sort();
    assert_eq!(first, ids);
    let ra = pool.running_job(a).unwrap();
    let rb = pool.running_job(b).unwrap();
    assert_eq!((ra.id, rb.id), (a, b));
    assert_ne!(ra.worker, rb.worker);
    let unknown: JobId = "0123456789abcdef0123456789abcdef".parse().unwrap();
    assert!(pool.running_job(unknown).is_none());
    gate.send(true).unwrap();
    gate.send(true).unwrap();
    eventually("both finish", || {
        pool.running_job(a).is_none() && pool.running_job(b).is_none()
    });
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_handler_sees_it_was_abandoned_and_can_stop_early() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    let (tx, started) = std::sync::mpsc::channel();
    let tx = Mutex::new(tx);
    let saw = Arc::new(AtomicBool::new(false));
    let s = saw.clone();
    pool.register("long", move |job: &Job| {
        assert!(!job.is_abandoned());
        let _ = tx.lock().unwrap().send(job.id());
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            if job.is_abandoned() {
                s.store(true, Ordering::SeqCst);
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    })
    .unwrap();
    let id = pool.submit("long", b"").unwrap();
    assert_eq!(started.recv().unwrap(), id);
    pool.abandon(id, "stop").unwrap();
    eventually("the handler stops early", || saw.load(Ordering::SeqCst));
    eventually("the job is dead-lettered", || pool.dlq().len() == 1);
    // The worker's next job starts with a clean slate.
    let next = pool.submit("long", b"").unwrap();
    assert_eq!(started.recv().unwrap(), next);
    saw.store(false, Ordering::SeqCst);
    // At shutdown's deadline the handler sees it too.
    let report = pool.shutdown(Duration::from_millis(30)).unwrap();
    assert_eq!(report.abandoned, vec![next]);
    eventually("the fenced handler stops early", || {
        saw.load(Ordering::SeqCst)
    });
}

#[test]
fn a_key_refuses_its_duplicate_while_in_flight_and_within_the_window_after() {
    // Long enough for the checks inside it to finish first, under Miri too.
    let window = Duration::from_millis(if cfg!(miri) { 30_000 } else { 300 });
    let (pool, started, gate, _) = gated_with(1, Pool::builder().dedupe_window(window));
    let first = pool.job("gate", b"a").key("order-1").submit().unwrap();
    // Queued, then running: refused both times, naming the first job.
    let dup = || pool.job("gate", b"b").key("order-1").submit();
    assert!(matches!(dup(), Err(SubmitError::Duplicate { existing }) if existing == first));
    assert_eq!(started.recv().unwrap(), first);
    assert!(matches!(dup(), Err(SubmitError::Duplicate { existing }) if existing == first));
    gate.send(true).unwrap();
    // Another key is unaffected. With one worker, the next job starts only
    // after the first one's completion is recorded.
    let other = pool.job("gate", b"c").key("order-2").submit().unwrap();
    assert_eq!(started.recv().unwrap(), other);
    let done_at = Instant::now();
    // Completed: still refused until the window has passed.
    assert!(matches!(dup(), Err(SubmitError::Duplicate { existing }) if existing == first));
    gate.send(true).unwrap();
    while done_at.elapsed() < window + Duration::from_millis(50) {
        std::thread::sleep(Duration::from_millis(10));
    }
    let again = pool.job("gate", b"d").key("order-1").submit().unwrap();
    assert_ne!(again, first);
    assert_eq!(started.recv().unwrap(), again);
    gate.send(true).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_key_rides_through_retries_and_a_dead_letter_frees_it_for_a_new_submit() {
    let (pool, started, gate, _) = gated(1);
    let id = pool.job("gate", b"x").key("k-retry").submit().unwrap();
    assert_eq!(started.recv().unwrap(), id);
    gate.send(false).unwrap(); // attempt 1 fails: a retry follows
    assert_eq!(started.recv().unwrap(), id);
    // While the retry runs, the key is still held.
    assert!(matches!(
        pool.job("gate", b"x").key("k-retry").try_submit(),
        Err(SubmitError::Duplicate { .. })
    ));
    // Fail every remaining attempt (5 in all): the job is dead-lettered.
    gate.send(false).unwrap();
    for _ in 0..3 {
        assert_eq!(started.recv().unwrap(), id);
        gate.send(false).unwrap();
    }
    eventually("the job is dead-lettered", || pool.dlq().len() == 1);
    // It never completed, so its key is free: a new submit is accepted,
    // and then a replay of the dead job finds the key taken.
    let fresh = pool.job("gate", b"x").key("k-retry").submit().unwrap();
    assert!(matches!(
        pool.dlq().replay(id),
        Err(task_io::ReplayError::Submit(SubmitError::Duplicate { existing })) if existing == fresh
    ));
    assert_eq!(pool.dlq().len(), 1, "a refused replay keeps the dead job");
    assert_eq!(started.recv().unwrap(), fresh);
    gate.send(true).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_job_sees_its_key_on_every_attempt() {
    let pool = Pool::builder()
        .workers(1..=1)
        .retries(fast_retries(3))
        .build()
        .unwrap();
    type Seen = Vec<(u32, Option<Vec<u8>>)>;
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let s = seen.clone();
    pool.register("k", move |job: &Job| {
        s.lock()
            .unwrap()
            .push((job.attempt(), job.key().map(<[u8]>::to_vec)));
        if job.attempt() < 2 {
            Err(Fail::retry("once more"))
        } else {
            Ok(())
        }
    })
    .unwrap();
    pool.register("plain", |job: &Job| {
        assert!(job.key().is_none());
        Ok(())
    })
    .unwrap();
    pool.submit("plain", b"").unwrap();
    // A payload over the inline size and one under it.
    pool.job("k", &[7u8; 200])
        .key([0u8, 255, 1])
        .submit()
        .unwrap();
    eventually("both attempts ran", || seen.lock().unwrap().len() == 2);
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![(1, Some(vec![0, 255, 1])), (2, Some(vec![0, 255, 1]))]
    );
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_refused_or_dropped_job_frees_its_key() {
    let (pool, started, gate, _) = gated_with(1, Pool::builder().lane_capacity(1));
    let running = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), running);
    // Fill the lane (its ring may round its capacity up).
    let mut queued = 0;
    while pool.try_submit("gate", b"").is_ok() {
        queued += 1;
    }
    assert!(matches!(
        pool.job("gate", b"").key("k-full").try_submit(),
        Err(SubmitError::Full { .. })
    ));
    gate.send(true).unwrap();
    for _ in 0..queued {
        let _ = started.recv().unwrap();
        gate.send(true).unwrap();
    }
    // The refused submit left the key free.
    let keyed = pool.job("gate", b"").key("k-full").submit().unwrap();
    assert_eq!(started.recv().unwrap(), keyed);
    pool.abandon_with(keyed, "redispatch", task_io::Disposition::Drop)
        .unwrap();
    gate.send(true).unwrap();
    // One worker: once the next job starts, the dropped one is settled.
    let next = pool.submit("gate", b"").unwrap();
    assert_eq!(started.recv().unwrap(), next);
    gate.send(true).unwrap();
    let again = pool.job("gate", b"").key("k-full").submit().unwrap();
    assert_eq!(started.recv().unwrap(), again);
    gate.send(true).unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn a_delayed_job_holds_its_key_until_it_runs() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    pool.register("h", |_: &Job| Ok(())).unwrap();
    let id = pool
        .job("h", b"")
        .key("k-later")
        .after(Duration::from_secs(60))
        .submit()
        .unwrap();
    assert!(matches!(
        pool.job("h", b"").key("k-later").submit(),
        Err(SubmitError::Duplicate { existing }) if existing == id
    ));
    let report = pool.shutdown(Duration::from_millis(50)).unwrap();
    assert_eq!(report.returned, vec![id]);
}

#[test]
fn a_key_is_one_to_128_bytes() {
    let pool = Pool::builder().workers(1..=1).build().unwrap();
    pool.register("h", |_: &Job| Ok(())).unwrap();
    assert!(matches!(
        pool.job("h", b"").key("").submit(),
        Err(SubmitError::BadKey { len: 0, limit: 128 })
    ));
    assert!(matches!(
        pool.job("h", b"").key([1u8; 129]).submit(),
        Err(SubmitError::BadKey {
            len: 129,
            limit: 128
        })
    ));
    pool.job("h", b"").key([1u8; 128]).submit().unwrap();
    // The last call wins.
    pool.job("h", b"")
        .key([2u8; 129])
        .key("fine")
        .submit()
        .unwrap();
    pool.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn many_threads_racing_one_key_get_exactly_one_job_accepted_and_run() {
    let keys: usize = if cfg!(miri) { 3 } else { 200 };
    let threads = 4;
    let pool = Arc::new(
        Pool::builder()
            .workers(2..=2)
            .lane_capacity(4_096)
            .build()
            .unwrap(),
    );
    let runs: Arc<Mutex<HashMap<Vec<u8>, u32>>> = Arc::default();
    {
        let runs = runs.clone();
        pool.register("once", move |job: &Job| {
            *runs
                .lock()
                .unwrap()
                .entry(job.key().unwrap_or_default().to_vec())
                .or_default() += 1;
            Ok(())
        })
        .unwrap();
    }
    let accepted: Vec<Vec<(usize, JobId)>> = (0..threads)
        .map(|_| {
            let pool = pool.clone();
            std::thread::spawn(move || {
                let mut mine = Vec::new();
                for k in 0..keys {
                    let key = format!("key-{k}");
                    if let Ok(id) = pool.job("once", b"").key(&key).submit() {
                        mine.push((k, id));
                    }
                }
                mine
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect();
    let mut per_key = vec![0; keys];
    for (k, _) in accepted.iter().flatten() {
        per_key[*k] += 1;
    }
    // A key may be accepted again only after its first job completed and
    // the window passed; with the default 24 h window, once.
    assert!(per_key.iter().all(|&n| n == 1), "{per_key:?}");
    eventually("every accepted job runs", || {
        runs.lock().unwrap().len() == keys
    });
    assert!(runs.lock().unwrap().values().all(|&n| n == 1));
    if let Ok(pool) = Arc::try_unwrap(pool) {
        pool.shutdown(Duration::from_secs(5)).unwrap();
    }
}

#[test]
fn past_its_capacity_the_pool_forgets_the_oldest_completed_keys() {
    let pool = Pool::builder()
        .workers(1..=1)
        .dedupe_capacity(16)
        .build()
        .unwrap();
    let done = Arc::new(AtomicUsize::new(0));
    let d = done.clone();
    pool.register("h", move |_: &Job| {
        d.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })
    .unwrap();
    let (blocked, hold) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(true)),
    );
    {
        let (b, h) = (blocked.clone(), hold.clone());
        pool.register("hold", move |_: &Job| {
            b.store(true, Ordering::SeqCst);
            while h.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
        .unwrap();
    }
    let n = if cfg!(miri) { 64 } else { 400 };
    for i in 0..n {
        pool.job("h", b"").key(format!("k{i}")).submit().unwrap();
    }
    // One worker: once the job after them runs, every completion is
    // recorded; it then holds the worker, so the jobs the checks below
    // submit stay queued and complete nothing that would push keys out.
    pool.submit("hold", b"").unwrap();
    eventually("all ran", || blocked.load(Ordering::SeqCst));
    assert_eq!(done.load(Ordering::SeqCst), n);
    // 16 shards of 1: each remembers at most its newest completed key, so
    // of all n keys at most 16 are refused, the newest of all among them,
    // and the rest were forgotten and are accepted again.
    let refused: Vec<usize> = (0..n)
        .filter(|i| pool.job("h", b"").key(format!("k{i}")).submit().is_err())
        .collect();
    assert!((1..=16).contains(&refused.len()), "{refused:?} refused");
    assert!(refused.contains(&(n - 1)), "{refused:?} refused");
    hold.store(false, Ordering::SeqCst);
    pool.shutdown(Duration::from_secs(5)).unwrap();
}
