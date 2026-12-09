//! Pool tests that look inside: what sits in which lane while the timer
//! holds a job back.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::{Job, Pool};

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

/// A one-worker pool whose worker is held in a job until the returned flag
/// is set; "h" counts its runs.
fn held_pool(lanes: &[(&str, u32)]) -> (Pool, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let mut b = Pool::builder().workers(1..=1).lane_capacity(4);
    for &(name, weight) in lanes {
        b = b.lane(name, weight);
    }
    let pool = b.build().unwrap();
    let gate = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    let runs = Arc::new(AtomicUsize::new(0));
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
    {
        let runs = runs.clone();
        pool.register("h", move |_: &Job| {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    }
    pool.submit("held", b"").unwrap();
    eventually("the worker is held", || started.load(Ordering::SeqCst));
    (pool, gate, runs)
}

#[test]
fn a_full_lane_never_holds_back_another_lanes_due_jobs() {
    let (pool, gate, runs) = held_pool(&[("bulk", 1), ("critical", 1)]);
    for _ in 0..4 {
        pool.job("h", b"").lane("bulk").try_submit().unwrap();
    }
    assert!(pool.job("h", b"").lane("bulk").try_submit().is_err());
    // Due first, into the full lane: the timer keeps it.
    pool.job("h", b"")
        .lane("bulk")
        .after(Duration::from_millis(1))
        .submit()
        .unwrap();
    pool.job("h", b"")
        .lane("critical")
        .after(Duration::from_millis(5))
        .submit()
        .unwrap();
    let s = &pool.shared;
    let (bulk, critical) = (&s.lanes.all()[1].ring, &s.lanes.all()[2].ring);
    eventually(
        "the critical job reaches its lane past the full one",
        || !critical.is_empty(),
    );
    assert_eq!(bulk.capacity(), 4);
    gate.store(true, Ordering::SeqCst);
    // The kept bulk job goes in once there is room, and runs.
    eventually("every job runs", || runs.load(Ordering::SeqCst) == 6);
    let report = pool.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.returned.is_empty(), "{report:?}");
}

#[test]
fn shutdown_returns_a_due_job_still_waiting_for_its_lane() {
    let (pool, gate, runs) = held_pool(&[]);
    let mut queued = Vec::new();
    for _ in 0..4 {
        queued.push(pool.try_submit("h", b"").unwrap());
    }
    let late = pool
        .submit_after("h", Duration::from_millis(1), b"")
        .unwrap();
    // Long enough for the timer to find the lane full.
    std::thread::sleep(Duration::from_millis(50));
    let report = pool.shutdown(Duration::from_millis(100)).unwrap();
    gate.store(true, Ordering::SeqCst);
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    assert_eq!(report.abandoned.len(), 1);
    let mut want = queued;
    want.push(late);
    want.sort();
    let mut got = report.returned;
    got.sort();
    assert_eq!(got, want);
}
