//! The pool's job, worker, failure, and shutdown invariants (DIRECTIVES
//! section 4), each in a test named after it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use task_io::{Fail, Job, JobId, Pool, RetryPolicy, ShutdownError, SubmitError};

/// Waits until `f` holds, for at most 10 s.
fn eventually(what: &str, f: impl Fn() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out: {what}"
        );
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
