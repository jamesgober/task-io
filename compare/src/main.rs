//! task-io competitor harness. See `compare/README.md` and dev/BENCHMARKS.md.
//!
//! ```text
//! cargo run --release -- <suite|all> [--quick] [--host R1] [--only a,b] [--workers 1,4,16,32]
//! ```

mod alloc;
mod contenders;
mod crash;
mod cronjobs;
mod delayed;
mod durable;
mod jobs;
mod proto;
// Experiment I-17; used by its tests and the I-17 timing run.
mod proto_cron;
// Experiment I-44: the cancel handle of the `proto-wheel-handle` D-01 contender.
mod proto_cancel;
// Experiment I-28: CRC-32C for durable records.
mod proto_crc;
// Experiment I-48: a job ring with no unsafe.
mod proto_safe_ring;
// Experiment I-43: the `proto-wheel-intake` D-01 contender.
mod proto_intake;
// Experiments I-11, I-18 (and I-28's P-01 test): the `proto-log` P-01 contender.
mod proto_log;
// Experiment I-07: the `proto-wheel` D-01 contender.
mod proto_wheel;
mod report;
mod retries;
// Experiment I-21: the controller's control law, in simulation.
mod sim_controller;
// Experiment I-24: slow and stuck worker repair, in simulation.
mod sim_repair;
// Experiment I-33: sleep lateness by primitive.
mod sleep_probe;
// Experiment I-34: wake latency by primitive.
mod stats;
mod stress;
mod survey;
mod sys;
mod wake_probe;
mod workers;

use std::time::Duration;

use contenders::Contender;
use report::{Report, Row};

#[global_allocator]
static GLOBAL: alloc::Counting = alloc::Counting;

pub struct Opts {
    pub quick: bool,
    pub host: String,
    pub only: Option<Vec<String>>,
    pub workers: Vec<usize>,
}

impl Opts {
    fn wants(&self, name: &str) -> bool {
        self.only
            .as_ref()
            .is_none_or(|o| o.iter().any(|x| x == name))
    }
}

fn parse() -> (Vec<String>, Opts) {
    let mut suites = Vec::new();
    let mut o = Opts {
        quick: false,
        host: "local".into(),
        only: None,
        workers: vec![1, 4, 16, 32],
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--quick" => o.quick = true,
            "--host" => o.host = args.next().unwrap_or_default(),
            "--only" => {
                o.only = args
                    .next()
                    .map(|s| s.split(',').map(str::to_string).collect());
            }
            "--workers" => {
                o.workers = args
                    .next()
                    .unwrap_or_default()
                    .split(',')
                    .filter_map(|s| s.parse().ok())
                    .collect();
            }
            s => suites.push(s.to_string()),
        }
    }
    if suites.is_empty() || suites.iter().any(|s| s == "all") {
        suites = [
            "W-01", "W-02", "W-03", "W-04", "W-05", "W-06", "W-08", "W-09", "W-10", "W-11", "W-12",
            "W-13", "D-01", "D-02", "P-01", "P-02", "R-01", "R-02", "K-01",
        ]
        .map(String::from)
        .to_vec();
    }
    (suites, o)
}

fn main() {
    // Child processes for the crash suite (P-02).
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--child") {
        crash::child(&args[1..]);
        return;
    }
    let (suites, o) = parse();
    let mut report = Report::new(&o.host, o.quick);
    for s in &suites {
        eprintln!("== {s}");
        match s.as_str() {
            "W-01" => w01(&o, &mut report),
            "W-02" => w02(&o, &mut report),
            "W-03" => w03(&o, &mut report),
            "W-04" => w04(&o, &mut report),
            "W-05" => w05(&o, &mut report),
            "W-06" => w06(&o, &mut report),
            "W-08" => w08(&o, &mut report),
            "W-09" => w09(&o, &mut report),
            "W-10" => w10(&o, &mut report),
            "W-11" => w11(&o, &mut report),
            "W-12" => w12(&o, &mut report),
            "W-13" => w13(&o, &mut report),
            "D-01" => d01(&o, &mut report),
            "I-07" => i07(&o, &mut report),
            "I-05" => i05(&o, &mut report),
            "I-21" => i21(&o, &mut report),
            "I-24" => i24(&o, &mut report),
            "I-28" => i28(&o, &mut report),
            "I-48" => i48(&o, &mut report),
            "I-33" => i33(&o, &mut report),
            "I-34" => i34(&o, &mut report),
            "I-43" => i43(&o, &mut report),
            "D-02" => d02(&o, &mut report),
            "I-17" => i17(&o, &mut report),
            "P-01" => p01(&o, &mut report),
            "P-02" => p02(&o, &mut report),
            "R-01" => r01(&o, &mut report),
            "R-02" => r02(&o, &mut report),
            "K-01" => k01(&o, &mut report),
            other => eprintln!("unknown suite {other}"),
        }
    }
    report.finish();
}

/// apalis-core 1.0.0's in-memory backend panics when a push races the
/// worker's `poll_ready` (memory.rs:246, `try_lock().unwrap()` on the sink
/// both sides lock), so it cannot run the suites. This smoke check records the
/// failure on every run, and notices if a later apalis release fixes it.
fn apalis_smoke(o: &Opts, r: &mut Report) {
    if !o.wants("apalis") {
        return;
    }
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let res = std::panic::catch_unwind(|| workers::w01::<jobs::ApalisMemory>(4, 1, 200_000));
    std::panic::set_hook(hook);
    let v = "200000 empty jobs, 1 submitter (smoke check)".to_string();
    match res {
        Ok(secs) => r.push(Row::single("W-01", v, "apalis", 4, "wall time (in-memory backend ran; add it to the suites)", "ms", secs * 1000.0).info()),
        Err(_) => r.push(Row::missing("W-01", v, "apalis", 4, "panicked in apalis-core 1.0.0 memory.rs:246 (push races the worker's poll_ready); cannot be measured").info()),
    }
}

fn w01(o: &Opts, r: &mut Report) {
    apalis_smoke(o, r);
    let (jobs, runs) = if o.quick {
        (1_000_000, 3)
    } else {
        (10_000_000, 10)
    };
    for &w in &o.workers {
        for subs in [1usize, 32] {
            for_each_contender!(|n| o.wants(n), |C| {
                let samples: Vec<f64> = (0..runs)
                    .map(|_| workers::w01::<C>(w, subs, jobs))
                    .collect();
                r.push(Row::summary(
                    "W-01",
                    format!("{jobs} empty jobs, {subs} submitter(s)"),
                    C::NAME,
                    w,
                    "wall time",
                    "ms",
                    false,
                    &samples.iter().map(|s| s * 1000.0).collect::<Vec<_>>(),
                ));
            });
        }
    }
}

fn w02(o: &Opts, r: &mut Report) {
    let (idle_samples, busy_samples, runs) = if o.quick {
        (20_000, 200_000, 1)
    } else {
        (1_000_000, 1_000_000, 3)
    };
    let ws: Vec<usize> = o
        .workers
        .iter()
        .copied()
        .filter(|w| *w == 4 || *w == 32)
        .collect();
    let ws = if ws.is_empty() { o.workers.clone() } else { ws };
    for &w in &ws {
        for_each_contender!(|n| o.wants(n), |C| {
            let hs: Vec<_> = (0..runs)
                .map(|_| workers::w02_idle::<C>(w, idle_samples, Duration::from_micros(100)))
                .collect();
            r.push(Row::latency(
                "W-02",
                format!("idle pool, {idle_samples} samples"),
                C::NAME,
                w,
                &hs,
            ));
            let hs: Vec<_> = (0..runs)
                .map(|_| workers::w02_busy::<C>(w, busy_samples))
                .collect();
            r.push(Row::latency(
                "W-02",
                format!("80% busy, 10 us jobs, {busy_samples} samples"),
                C::NAME,
                w,
                &hs,
            ));
        });
    }
}

fn w03(o: &Opts, r: &mut Report) {
    let runs = if o.quick { 2 } else { 5 };
    for &w in &o.workers {
        for work_us in [10u64, 100, 1000] {
            for_each_contender!(|n| o.wants(n), |C| {
                let samples: Vec<f64> = (0..runs)
                    .map(|_| 100.0 * workers::w03::<C>(w, Duration::from_micros(work_us)))
                    .collect();
                r.push(Row::summary(
                    "W-03",
                    format!("{work_us} us busy jobs"),
                    C::NAME,
                    w,
                    "share of ideal throughput",
                    "%",
                    true,
                    &samples,
                ));
            });
        }
    }
}

fn w04(o: &Opts, r: &mut Report) {
    let jobs = if o.quick { 200_000 } else { 1_000_000 };
    let ws: Vec<usize> = o.workers.iter().copied().filter(|w| *w == 4).collect();
    let ws = if ws.is_empty() {
        vec![o.workers[0]]
    } else {
        ws
    };
    for &w in &ws {
        for_each_contender!(|n| o.wants(n), |C| {
            let m = workers::w04::<C>(w, jobs);
            r.push(Row::single(
                "W-04",
                format!("{jobs} queued jobs, 64-byte payload"),
                C::NAME,
                w,
                "effective bytes per queued job (growth + start reservation / queued)",
                "B",
                m.effective_bytes_per_job,
            ));
            r.push(
                Row::single(
                    "W-04",
                    format!("{jobs} queued jobs, 64-byte payload"),
                    C::NAME,
                    w,
                    "heap reserved at start",
                    "B",
                    m.reserved_at_start,
                )
                .info(),
            );
            r.push(
                Row::single(
                    "W-04",
                    format!("{jobs} queued jobs, 64-byte payload"),
                    C::NAME,
                    w,
                    "heap growth per queued job",
                    "B",
                    m.heap_bytes_per_job,
                )
                .info(),
            );
            r.push(Row::single(
                "W-04",
                format!("{jobs} queued jobs, 64-byte payload"),
                C::NAME,
                w,
                "allocations per submit",
                "",
                m.allocs_per_submit,
            ));
            if let Some(b) = C::reserved_bytes_per_slot() {
                r.push(
                    Row::single(
                        "W-04",
                        format!("{jobs} queued jobs, 64-byte payload"),
                        C::NAME,
                        w,
                        "preallocated bytes per queue slot (count with heap bytes)",
                        "B",
                        b as f64,
                    )
                    .info(),
                );
            }
            if m.queued < jobs {
                r.push(
                    Row::single(
                        "W-04",
                        format!("{jobs} queued jobs, 64-byte payload"),
                        C::NAME,
                        w,
                        "jobs it accepted (bounded queue)",
                        "",
                        m.queued as f64,
                    )
                    .info(),
                );
            }
            if let Some(rss) = m.rss_bytes_per_job {
                r.push(
                    Row::single(
                        "W-04",
                        format!("{jobs} queued jobs, 64-byte payload"),
                        C::NAME,
                        w,
                        "RSS bytes per queued job",
                        "B",
                        rss,
                    )
                    .info(),
                );
            }
        });
    }
}

fn w05(o: &Opts, r: &mut Report) {
    let idle = if o.quick {
        Duration::from_secs(5)
    } else {
        Duration::from_secs(60)
    };
    let ws: Vec<usize> = o.workers.iter().copied().filter(|w| *w == 32).collect();
    let ws = if ws.is_empty() {
        vec![*o.workers.last().unwrap_or(&4)]
    } else {
        ws
    };
    for &w in &ws {
        for_each_contender!(|n| o.wants(n), |C| {
            let m = workers::w05::<C>(w, idle);
            let v = format!("idle for {} s", idle.as_secs());
            match m.cpu_ms_per_s {
                Some(x) => r.push(Row::single(
                    "W-05",
                    v.clone(),
                    C::NAME,
                    w,
                    "CPU time per second",
                    "ms",
                    x,
                )),
                None => r.push(Row::missing(
                    "W-05",
                    v.clone(),
                    C::NAME,
                    w,
                    "CPU time per second",
                )),
            }
            match m.wakeups_per_s {
                Some(x) => r.push(Row::single(
                    "W-05",
                    v,
                    C::NAME,
                    w,
                    "context switches per second",
                    "",
                    x,
                )),
                None => r.push(
                    Row::missing(
                        "W-05",
                        v,
                        C::NAME,
                        w,
                        "context switches per second (not exposed on this OS)",
                    )
                    .info(),
                ),
            }
        });
    }
}

/// Worker counts for the stress suites: 4 and 32 when asked for, else the
/// first and last requested.
fn stress_workers(o: &Opts) -> Vec<usize> {
    let ws: Vec<usize> = o
        .workers
        .iter()
        .copied()
        .filter(|w| *w == 4 || *w == 32)
        .collect();
    if ws.is_empty() {
        let mut v = vec![o.workers[0]];
        if let Some(l) = o.workers.last().filter(|l| **l != o.workers[0]) {
            v.push(*l);
        }
        v
    } else {
        ws
    }
}

fn w06(o: &Opts, r: &mut Report) {
    let (dur, runs) = if o.quick {
        (Duration::from_secs(3), 1)
    } else {
        (Duration::from_secs(30), 3)
    };
    for &w in &stress_workers(o) {
        let res: Vec<_> = (0..runs).map(|_| stress::w06(w, dur)).collect();
        let v = format!("3 lanes, weights 4:2:1, saturated {} s", dur.as_secs());
        let errs: Vec<f64> = res.iter().map(|x| x.max_share_error_pct).collect();
        r.push(Row::summary(
            "W-06",
            v.clone(),
            "weighted-crossbeam",
            w,
            "max share error",
            "pp",
            false,
            &errs,
        ));
        let sh = res[0].shares_pct;
        let metric = format!(
            "top-lane share, run 1 (want 57.1; others {:.1} / {:.1}, want 28.6 / 14.3)",
            sh[1], sh[2]
        );
        r.push(Row::single(
            "W-06",
            v.clone(),
            "weighted-crossbeam",
            w,
            &metric,
            "%",
            sh[0],
        ));
        let hs: Vec<_> = res.into_iter().map(|x| x.top_lane).collect();
        r.push(Row::latency(
            "W-06",
            format!("{v}, top lane"),
            "weighted-crossbeam",
            w,
            &hs,
        ));
    }
}

fn w08(o: &Opts, r: &mut Report) {
    let (dur, runs) = if o.quick {
        (Duration::from_secs(3), 1)
    } else {
        (Duration::from_secs(60), 3)
    };
    for &w in &stress_workers(o) {
        for_each_contender!(|n| o.wants(n), |C| {
            let refs: Vec<_> = (0..runs)
                .map(|_| stress::w08::<C>(w, Duration::from_secs(5).min(dur), 0.5))
                .map(|x| x.admitted)
                .collect();
            r.push(Row::latency(
                "W-08",
                "50% load reference, 100 us jobs".into(),
                C::NAME,
                w,
                &refs,
            ));
            let res: Vec<_> = (0..runs).map(|_| stress::w08::<C>(w, dur, 2.0)).collect();
            let v = format!("2x capacity for {} s, 100 us jobs", dur.as_secs());
            let rss: Vec<f64> = res.iter().map(|x| x.peak_rss as f64 / 1e6).collect();
            r.push(Row::summary(
                "W-08",
                v.clone(),
                C::NAME,
                w,
                "peak RSS",
                "MB",
                false,
                &rss,
            ));
            let refused: Vec<f64> = res.iter().map(|x| x.refused_pct).collect();
            r.push(
                Row::summary(
                    "W-08",
                    v.clone(),
                    C::NAME,
                    w,
                    "refused",
                    "%",
                    false,
                    &refused,
                )
                .info(),
            );
            let hs: Vec<_> = res.into_iter().map(|x| x.admitted).collect();
            r.push(Row::latency("W-08", v, C::NAME, w, &hs));
        });
    }
}

fn w09(o: &Opts, r: &mut Report) {
    let (jobs, runs) = if o.quick {
        (200_000, 2)
    } else {
        (1_000_000, 5)
    };
    // Panic messages would dominate the run; silence them for every contender.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    for &w in &stress_workers(o) {
        for_each_contender!(|n| o.wants(n), |C| {
            let res: Vec<_> = (0..runs).map(|_| stress::w09::<C>(w, jobs)).collect();
            let v = format!("{jobs} jobs, 10% panic");
            let rate: Vec<f64> = res.iter().map(|x| x.jobs_per_s).collect();
            r.push(Row::summary(
                "W-09",
                v.clone(),
                C::NAME,
                w,
                "completed jobs per second",
                "/s",
                true,
                &rate,
            ));
            let lost = res.iter().map(|x| x.workers_lost).max().unwrap_or(0) as f64;
            r.push(Row::single("W-09", v, C::NAME, w, "workers lost (worst run)", "", lost).info());
        });
    }
    std::panic::set_hook(hook);
}

fn w10(o: &Opts, r: &mut Report) {
    let (dur, runs) = if o.quick {
        (Duration::from_secs(4), 1)
    } else {
        (Duration::from_secs(30), 3)
    };
    for &w in &stress_workers(o) {
        for_each_contender!(|n| o.wants(n), |C| {
            let hs: Vec<_> = (0..runs).map(|_| stress::w10::<C>(w, dur)).collect();
            let v = format!(
                "500 ms stuck job every second, 85% load, {} s",
                dur.as_secs()
            );
            r.push(Row::latency("W-10", v, C::NAME, w, &hs));
        });
    }
}

fn w11(o: &Opts, r: &mut Report) {
    let (queued, runs) = if o.quick {
        (200_000, 2)
    } else {
        (1_000_000, 5)
    };
    for &w in &stress_workers(o) {
        for_each_contender!(|n| o.wants(n), |C| {
            let res: Vec<_> = (0..runs).map(|_| stress::w11::<C>(w, queued)).collect();
            let v = format!("shutdown with {queued} queued jobs");
            let stop: Vec<f64> = res.iter().map(|x| x.stop_ms).collect();
            // Only a contender that ran every accepted job before stop returned
            // can set the bar; one that drops work is listed apart.
            // Comparable only if it held the whole queue and ran all of it.
            let kept_all = res
                .iter()
                .all(|x| x.queued == queued as u64 && x.completed == x.queued);
            let metric = if kept_all {
                "time to stop, every accepted job run"
            } else {
                "time to stop, not eligible (dropped jobs or could not hold the queue)"
            };
            r.push(Row::summary(
                "W-11",
                v.clone(),
                C::NAME,
                w,
                metric,
                "ms",
                false,
                &stop,
            ));
            let ran = res.iter().map(|x| x.completed).min().unwrap_or(0) as f64;
            let q = res.iter().map(|x| x.queued).min().unwrap_or(0) as f64;
            r.push(
                Row::single(
                    "W-11",
                    v.clone(),
                    C::NAME,
                    w,
                    "jobs it accepted into the queue",
                    "",
                    q,
                )
                .info(),
            );
            r.push(
                Row::single(
                    "W-11",
                    v.clone(),
                    C::NAME,
                    w,
                    "jobs run before stop returned (worst run)",
                    "",
                    ran,
                )
                .info(),
            );
            match res.iter().filter_map(|x| x.threads_left).max() {
                Some(t) => r.push(
                    Row::single(
                        "W-11",
                        v,
                        C::NAME,
                        w,
                        "threads left 200 ms after stop (worst run)",
                        "",
                        t as f64,
                    )
                    .info(),
                ),
                None => r.push(Row::missing("W-11", v, C::NAME, w, "threads left").info()),
            }
        });
    }
}

fn w12_rows(r: &mut Report, v: &str, name: &'static str, res: &[stress::StepResult]) {
    let p99: Vec<f64> = res.iter().map(|x| x.step_p99_ns as f64 / 1e6).collect();
    r.push(Row::summary(
        "W-12",
        v.to_string(),
        name,
        0,
        "p99 latency during the step",
        "ms",
        false,
        &p99,
    ));
    let settle: Vec<f64> = res.iter().map(|x| x.settle_s).collect();
    r.push(Row::summary(
        "W-12",
        v.to_string(),
        name,
        0,
        "time to settle",
        "s",
        false,
        &settle,
    ));
    let retire: Vec<f64> = res.iter().filter_map(|x| x.retire_s).collect();
    if retire.is_empty() {
        r.push(
            Row::missing(
                "W-12",
                v.to_string(),
                name,
                0,
                "time to retire extra threads",
            )
            .info(),
        );
    } else {
        r.push(
            Row::summary(
                "W-12",
                v.to_string(),
                name,
                0,
                "time to retire extra threads",
                "s",
                false,
                &retire,
            )
            .info(),
        );
    }
    if let Some(rev) = res.iter().filter_map(|x| x.reversals).max() {
        r.push(
            Row::single(
                "W-12",
                v.to_string(),
                name,
                0,
                "thread-count reversals (worst run)",
                "",
                rev as f64,
            )
            .info(),
        );
    }
    if let Some(p) = res.iter().filter_map(|x| x.peak_threads).max() {
        r.push(
            Row::single(
                "W-12",
                v.to_string(),
                name,
                0,
                "peak threads (worst run)",
                "",
                p as f64,
            )
            .info(),
        );
    }
}

fn w12(o: &Opts, r: &mut Report) {
    let ph = if o.quick {
        stress::StepPhases {
            base: Duration::from_secs(2),
            step: Duration::from_secs(6),
            after: Duration::from_secs(4),
        }
    } else {
        stress::StepPhases {
            base: Duration::from_secs(10),
            step: Duration::from_secs(60),
            after: Duration::from_secs(30),
        }
    };
    let runs = if o.quick { 1 } else { 3 };
    for h in [stress::Handler::Blocking, stress::Handler::Cpu] {
        let v = format!("load step 10x, {}", h.label());
        if o.wants("tokio-blocking-elastic") {
            let res: Vec<_> = (0..runs)
                .map(|_| stress::w12::<contenders::TokioBlockingElastic>(0, h, &ph))
                .collect();
            w12_rows(r, &v, "tokio-blocking-elastic", &res);
        }
        if o.wants("rusty-pool-elastic") {
            let res: Vec<_> = (0..runs)
                .map(|_| stress::w12::<survey::RustyPoolElastic>(0, h, &ph))
                .collect();
            w12_rows(r, &v, "rusty-pool-elastic", &res);
        }
        if o.wants("best-fixed") {
            let (size, first) = stress::w12_best_fixed(h, &ph);
            eprintln!("  best fixed size for {}: {size}", h.label());
            let mut res = vec![first];
            for _ in 1..runs {
                res.push(stress::w12::<contenders::CrossbeamPool>(size, h, &ph));
            }
            w12_rows(r, &v, "best-fixed (crossbeam-pool)", &res);
            r.push(
                Row::single(
                    "W-12",
                    v.clone(),
                    "best-fixed (crossbeam-pool)",
                    0,
                    "best fixed size found",
                    "workers",
                    size as f64,
                )
                .info(),
            );
        }
    }
}

fn w13(o: &Opts, r: &mut Report) {
    let runs = if o.quick { 1 } else { 3 };
    let w = 4usize;
    let v = "one handler hangs for 15 s; 85% load of 1 ms jobs; next 10 s".to_string();
    let rows = |r: &mut Report, name: &'static str, res: &[stress::FaultResult]| {
        let p99: Vec<f64> = res.iter().map(|x| x.p99_ns as f64 / 1e6).collect();
        r.push(Row::summary(
            "W-13",
            v.clone(),
            name,
            w,
            "p99 latency of other jobs",
            "ms",
            false,
            &p99,
        ));
        let late: Vec<f64> = res.iter().map(|x| x.late_jobs as f64).collect();
        r.push(Row::summary(
            "W-13",
            v.clone(),
            name,
            w,
            "jobs later than 100 ms",
            "",
            false,
            &late,
        ));
    };
    for_each_contender!(|n| o.wants(n), |C| {
        let res: Vec<_> = (0..runs).map(|_| stress::w13_hang::<C>(w)).collect();
        rows(r, C::NAME, &res);
    });
    if o.wants("tokio-blocking-elastic") {
        let res: Vec<_> = (0..runs)
            .map(|_| stress::w13_hang::<contenders::TokioBlockingElastic>(w))
            .collect();
        rows(r, "tokio-blocking-elastic", &res);
    }
    if o.wants("rusty-pool-elastic") {
        let res: Vec<_> = (0..runs)
            .map(|_| stress::w13_hang::<survey::RustyPoolElastic>(w))
            .collect();
        rows(r, "rusty-pool-elastic", &res);
    }
}

/// Experiment I-07 (dev/RESEARCH.md): the timing wheel and a binary heap
/// alone, single-threaded, on D-01's shape (1 µs ticks, deadlines over the
/// window, half cancelled, time advanced in 1 ms steps). Not a gated suite;
/// it shows where D-01's cost goes.
fn i07(o: &Opts, r: &mut Report) {
    let (n, runs) = if o.quick {
        (100_000, 3)
    } else {
        (1_000_000, 10)
    };
    let window = 10_000_000; // 10 s in µs
    let step = 1_000;
    let v = format!("{n} timers over 10 s, 50% cancelled, 1 ms steps");
    let rows = |r: &mut Report, name: &'static str, res: Vec<proto_wheel::Micro>| {
        for (metric, f) in [
            (
                "time per insert",
                (|m: &proto_wheel::Micro| m.insert) as fn(&_) -> f64,
            ),
            ("time per cancel", |m| m.cancel),
            ("drain time per fired timer", |m| m.drain),
        ] {
            let xs: Vec<f64> = res.iter().map(f).collect();
            r.push(Row::summary("I-07", v.clone(), name, 1, metric, "ns", false, &xs).info());
        }
    };
    let res = (0..runs)
        .map(|_| proto_wheel::micro_wheel(n, window, step))
        .collect();
    rows(r, "proto-wheel", res);
    let res = (0..runs)
        .map(|_| proto_wheel::micro_heap(n, window, step))
        .collect();
    rows(r, "binary-heap", res);
}

/// Experiment I-05 (dev/RESEARCH.md): what the adaptive spin costs in CPU.
/// W-02's idle loop (one job, then a gap, 4 workers) with the process's CPU
/// time per second of wall time, at a gap under `SPIN_CAP` and one over it.
/// The submitter busy-waits through each gap, so every row includes about
/// one core of harness CPU; the difference between rows is the pool's.
fn i05(o: &Opts, r: &mut Report) {
    let samples = if o.quick { 20_000 } else { 100_000 };
    for gap_us in [100u64, 1_000] {
        let v = format!("W-02 idle loop, {samples} samples, {gap_us} us gaps, 4 workers");
        for_each_contender!(
            |n: &str| [
                "crossbeam-bounded",
                "tokio-blocking",
                "proto-ring",
                "proto-ring-spin",
                "proto-ring-spin-free"
            ]
            .contains(&n)
                && o.wants(n),
            |C| {
                let c0 = sys::process_cpu_time();
                let t0 = std::time::Instant::now();
                let h = workers::w02_idle::<C>(4, samples, Duration::from_micros(gap_us));
                let wall = t0.elapsed().as_secs_f64();
                let c1 = sys::process_cpu_time();
                if let (Some(a), Some(b)) = (c0, c1) {
                    let ms = (b - a).as_secs_f64() * 1000.0 / wall;
                    r.push(
                        Row::single(
                            "I-05",
                            v.clone(),
                            C::NAME,
                            4,
                            "CPU per second of run",
                            "ms",
                            ms,
                        )
                        .info(),
                    );
                }
                let mut row = Row::latency("I-05", v.clone(), C::NAME, 4, &[h]).info();
                row.metric = "submit-to-start latency".into();
                r.push(row);
            }
        );
    }
}

/// Experiment I-21 (dev/RESEARCH.md): control laws for the controller on
/// W-12's load step, in a deterministic simulation (no host noise). Not a
/// gated suite: it chooses which laws go on to R1 and R2.
fn i21(o: &Opts, r: &mut Report) {
    use sim_controller::{Actuator, Kind, Law, Scenario};
    let seeds: u64 = if o.quick { 3 } else { 10 };
    for kind in [Kind::Blocking, Kind::Cpu] {
        for poisson in [false, true] {
            let v = format!(
                "simulated W-12, {}, {} arrivals",
                match kind {
                    Kind::Blocking => "1 ms blocking handlers",
                    Kind::Cpu => "100 us CPU handlers",
                },
                if poisson { "Poisson" } else { "paced" }
            );
            let runs = if poisson { seeds } else { 1 };
            // Each periodic law at two sampling intervals; the fixed and
            // elastic references have no interval.
            let mut cases: Vec<(Law, Option<u64>)> = Vec::new();
            for law in sim_controller::laws(kind) {
                if matches!(law, Law::Elastic { .. }) {
                    cases.push((law, None));
                } else {
                    for ms in [5u64, 50] {
                        cases.push((law, Some(ms)));
                    }
                }
            }
            cases.extend(
                sim_controller::fixed_grid(kind)
                    .iter()
                    .map(|&n| (Law::Fixed(n), None)),
            );
            for (law, interval_ms) in cases {
                let name = match interval_ms {
                    Some(ms) => format!("{} @{ms}ms", law.name()),
                    None => law.name(),
                };
                if !o.wants(&name) {
                    continue;
                }
                let mut act = Actuator::default_for(kind);
                if let Some(ms) = interval_ms {
                    act.interval_ns = ms * 1_000_000;
                }
                let res: Vec<_> = (1..=runs)
                    .map(|seed| {
                        let sc = Scenario::w12(kind, o.quick, poisson, seed);
                        sim_controller::run(&sc, law, act)
                    })
                    .collect();
                let label: &'static str = Box::leak(format!("sim {name}").into_boxed_str());
                let metrics: [(&str, &str, Vec<f64>); 6] = [
                    (
                        "jobs simulated",
                        "",
                        res.iter().map(|x| x.jobs as f64).collect(),
                    ),
                    (
                        "p99 latency during the step",
                        "ms",
                        res.iter().map(|x| x.step_p99_ns as f64 / 1e6).collect(),
                    ),
                    (
                        "time to settle",
                        "s",
                        res.iter().map(|x| x.settle_s).collect(),
                    ),
                    (
                        "time to retire extra threads",
                        "s",
                        res.iter().filter_map(|x| x.retire_s).collect(),
                    ),
                    (
                        "worker-count reversals",
                        "",
                        res.iter().map(|x| x.reversals as f64).collect(),
                    ),
                    (
                        "peak workers (CPU jobs at once)",
                        "",
                        res.iter()
                            .map(|x| match kind {
                                Kind::Blocking => x.peak_workers as f64,
                                Kind::Cpu => x.peak_cpu_jobs as f64,
                            })
                            .collect(),
                    ),
                ];
                for (metric, unit, xs) in metrics {
                    if xs.is_empty() {
                        r.push(Row::missing("I-21", v.clone(), label, 0, metric).info());
                    } else {
                        r.push(
                            Row::summary("I-21", v.clone(), label, 0, metric, unit, false, &xs)
                                .info(),
                        );
                    }
                }
            }
        }
    }
}

/// Experiment I-24 (dev/RESEARCH.md): slow and stuck worker detection and
/// replacement on W-13's setting, in a deterministic simulation, and the
/// false-alarm count over a long fault-free run. Not a gated suite.
fn i24(o: &Opts, r: &mut Report) {
    use sim_repair::{Detector, Fault, Method, Policy, Scenario};
    let cusum = Detector {
        method: Method::Cusum {
            delta: 1.5f64.ln(),
            h: 20.0,
        },
        min_samples: 5,
        ..Detector::default()
    };
    let seeds: u64 = if o.quick { 3 } else { 10 };
    let at = 2_000_000_000u64;
    let policies = [
        ("repair (MAD)", Policy::Repair(Detector::default())),
        ("repair (CUSUM)", Policy::Repair(cusum)),
        ("no repair (fixed)", Policy::None),
        ("elastic (tokio-like)", Policy::Elastic),
    ];
    let mut cases: Vec<(String, Fault, f64, bool)> = vec![(
        "one job hangs for 15 s, 1 ms jobs".into(),
        Fault::Hang {
            at_ns: at,
            for_ns: 15_000_000_000,
        },
        0.0,
        true,
    )];
    for factor in [1.5f64, 2.0, 3.0] {
        for sigma in [0.0f64, 0.25, 0.5] {
            cases.push((
                format!("one worker {factor}x slower, job-time spread {sigma}"),
                Fault::Slow { at_ns: at, factor },
                sigma,
                true,
            ));
        }
    }
    // W-13's own arrivals are paced, not Poisson.
    cases.push((
        "one job hangs for 15 s, 1 ms jobs".into(),
        Fault::Hang {
            at_ns: at,
            for_ns: 15_000_000_000,
        },
        0.0,
        false,
    ));
    cases.push((
        "one worker 2x slower, job-time spread 0".into(),
        Fault::Slow {
            at_ns: at,
            factor: 2.0,
        },
        0.0,
        false,
    ));
    for (what, fault, sigma, poisson) in cases {
        let v = format!(
            "simulated W-13, 4 workers at 85%, {}: {what}",
            if poisson { "Poisson" } else { "paced" }
        );
        for (name, policy) in policies {
            if !o.wants(name) {
                continue;
            }
            let res: Vec<_> = (1..=seeds)
                .map(|seed| sim_repair::run(&Scenario::w13(fault, sigma, poisson, seed), policy))
                .collect();
            let label: &'static str = Box::leak(format!("sim {name}").into_boxed_str());
            let detect: Vec<f64> = res
                .iter()
                .filter_map(|x| x.detect_ns)
                .map(|n| n as f64 / 1e6)
                .collect();
            let replaced: Vec<f64> = res
                .iter()
                .filter_map(|x| x.replaced_ns)
                .map(|n| n as f64 / 1e6)
                .collect();
            let p99: Vec<f64> = res.iter().map(|x| x.p99_ns as f64 / 1e6).collect();
            let fa: Vec<f64> = res.iter().map(|x| x.false_alarms as f64).collect();
            for (metric, unit, xs) in [
                ("time to detect", "ms", detect),
                ("time until a replacement runs jobs", "ms", replaced),
                ("p99 latency over the 10 s after the fault", "ms", p99),
                ("false alarms", "", fa),
            ] {
                if xs.is_empty() {
                    r.push(Row::missing("I-24", v.clone(), label, 4, metric).info());
                } else {
                    r.push(
                        Row::summary("I-24", v.clone(), label, 4, metric, unit, false, &xs).info(),
                    );
                }
            }
        }
    }
    // False alarms with no fault at all, over a long run.
    let hours: u64 = if o.quick { 1 } else { 24 };
    for (sigma, heavy) in [(0.25f64, 0.0f64), (0.5, 0.0), (1.0, 0.0), (0.5, 0.05)] {
        let tail = if heavy > 0.0 {
            format!(", {}% of jobs 10x longer", heavy * 100.0)
        } else {
            String::new()
        };
        let v = format!(
            "simulated, no fault, {hours} h, 4 workers at 85%, Poisson, job-time spread {sigma}{tail}"
        );
        for (name, d) in [
            ("sim repair (MAD)", Detector::default()),
            ("sim repair (CUSUM)", cusum),
        ] {
            if !o.wants(&name[4..]) {
                continue;
            }
            let mut sc = Scenario::w13(Fault::None, sigma, true, 1);
            sc.heavy = heavy;
            sc.run_ns = hours * 3_600_000_000_000;
            let res = sim_repair::run(&sc, Policy::Repair(d));
            r.push(
                Row::single(
                    "I-24",
                    v.clone(),
                    name,
                    4,
                    "false alarms (slow rule)",
                    "",
                    res.false_alarms as f64,
                )
                .info(),
            );
            r.push(
                Row::single(
                    "I-24",
                    v.clone(),
                    name,
                    4,
                    "long jobs taken for stuck",
                    "",
                    res.false_stuck as f64,
                )
                .info(),
            );
        }
    }
}

/// Experiment I-48 (dev/RESEARCH.md): the same Vyukov ring moving 88-byte
/// jobs, with atomic-word cells (no `unsafe`) and with `UnsafeCell` cells.
/// Not a gated suite.
fn i48(o: &Opts, r: &mut Report) {
    use proto_safe_ring::{RawRing, SafeRing, time};
    let (n, runs) = if o.quick {
        (1_000_000, 3)
    } else {
        (5_000_000, 7)
    };
    for (p, c) in [(1usize, 0usize), (1, 1), (4, 4), (16, 16)] {
        let v = if c == 0 {
            format!("{n} jobs of 88 bytes, push then pop on one thread")
        } else {
            format!("{n} jobs of 88 bytes, {p} producers, {c} consumers, 65,536 cells")
        };
        for name in ["atomic-word cells (safe)", "UnsafeCell cells"] {
            if !o.wants(name) {
                continue;
            }
            let xs: Vec<f64> = (0..runs)
                .map(|_| {
                    if name.starts_with("atomic") {
                        time(&SafeRing::new(65_536), p, c, n)
                    } else {
                        time(&RawRing::new(65_536), p, c, n)
                    }
                })
                .collect();
            r.push(
                Row::summary("I-48", v.clone(), name, p, "time per job", "ns", false, &xs).info(),
            );
        }
    }
}

/// Experiment I-28 (dev/RESEARCH.md): CRC-32C per record size, the
/// prototype's versions against the crc32c and crc-fast crates, in cache.
/// Not a gated suite; the gate is P-01 with and without checksums.
fn i28(o: &Opts, r: &mut Report) {
    let (total, runs) = if o.quick {
        (16 << 20, 3)
    } else {
        (256 << 20, 10)
    };
    for size in [16usize, 64, 256, 1024, 4096, 65_536] {
        let v = format!("CRC-32C of {size} bytes, in cache");
        let res: Vec<Vec<(&'static str, f64)>> =
            (0..runs).map(|_| proto_crc::micro(size, total)).collect();
        for (k, (name, _)) in res[0].iter().enumerate() {
            if !o.wants(name) {
                continue;
            }
            let xs: Vec<f64> = res.iter().map(|run| run[k].1).collect();
            r.push(
                Row::summary(
                    "I-28",
                    v.clone(),
                    name,
                    1,
                    "time per checksum",
                    "ns",
                    false,
                    &xs,
                )
                .info(),
            );
        }
    }
}

/// Experiment I-33 (dev/RESEARCH.md): how late a timed sleep wakes, by
/// primitive, with nothing else running in the harness. Not a gated suite.
fn i33(o: &Opts, r: &mut Report) {
    let n = if o.quick { 500 } else { 5_000 };
    let (min, max) = (Duration::from_micros(50), Duration::from_millis(5));
    let v = format!("{n} sleeps of 50 us to 5 ms");
    for (m, name) in sleep_probe::Method::all() {
        let h = sleep_probe::lateness(m, n, min, max);
        let mut row = Row::latency("I-33", v.clone(), name, 1, &[h]).info();
        row.metric = "wake lateness".into();
        r.push(row);
    }
}

/// Experiment I-34 (dev/RESEARCH.md): how long a parked thread takes to run
/// after a wake, by primitive, and what the wake call costs the waker. Not a
/// gated suite.
fn i34(o: &Opts, r: &mut Report) {
    let n = if o.quick { 2_000 } else { 20_000 };
    for (m, name) in wake_probe::Method::all() {
        if !o.wants(name) {
            continue;
        }
        let v = match m {
            wake_probe::Method::SpinThenPark => format!("{n} wakes after 0 to 100 us"),
            _ => format!("{n} wakes after 100 to 500 us"),
        };
        let (lat, call) = wake_probe::probe(m, n);
        let mut row = Row::latency("I-34", v.clone(), name, 1, &[lat]).info();
        row.metric = "wake to running".into();
        r.push(row);
        let mut row = Row::latency("I-34", v, name, 1, &[call]).info();
        row.metric = "waker's call".into();
        r.push(row);
    }
}

/// Experiment I-43 (dev/RESEARCH.md), many submitters: delayed submits to
/// heap-scheduler's locked heap and to the intake, nothing firing. Not a
/// gated suite.
fn i43(o: &Opts, r: &mut Report) {
    let (n, runs) = if o.quick {
        (200_000, 1)
    } else {
        (1_000_000, 3)
    };
    if o.wants("proto-wheel-intake") {
        let v = format!("{n} delayed submits, 1 thread, no timer thread");
        let res: Vec<(f64, f64)> = (0..runs.max(5))
            .map(|_| delayed::submit_fence_cost(n))
            .collect();
        for (metric, xs) in [
            (
                "time per submit, with the fence",
                res.iter().map(|r| r.0).collect::<Vec<_>>(),
            ),
            (
                "time per submit, without the fence (unsound)",
                res.iter().map(|r| r.1).collect(),
            ),
        ] {
            r.push(
                Row::summary(
                    "I-43",
                    v.clone(),
                    "proto-wheel-intake",
                    1,
                    metric,
                    "ns",
                    false,
                    &xs,
                )
                .info(),
            );
        }
    }
    for subs in [1usize, 4, 16, 32] {
        let v = format!("{n} delayed submits from {subs} submitters, none due");
        for (name, intake) in [
            ("heap-scheduler", None),
            ("proto-wheel-intake", Some(4096)),
            // Room for the whole batch: no backpressure, so the timer
            // thread's drain rate is out of the measurement.
            ("proto-wheel-intake-64k", Some(65_536)),
        ] {
            if !o.wants(name) {
                continue;
            }
            let xs: Vec<f64> = (0..runs)
                .map(|_| delayed::submit_scaling(intake, subs, n))
                .collect();
            r.push(
                Row::summary(
                    "I-43",
                    v.clone(),
                    name,
                    subs,
                    "time per submit",
                    "ns",
                    false,
                    &xs,
                )
                .info(),
            );
        }
    }
}

fn d01(o: &Opts, r: &mut Report) {
    let (n, window, runs) = if o.quick {
        (100_000, Duration::from_secs(2), 1)
    } else {
        (1_000_000, Duration::from_secs(10), 3)
    };
    let w = 4usize;
    let v = format!(
        "{n} jobs delayed over {} s, 50% cancelled",
        window.as_secs()
    );
    let rows = |r: &mut Report, name: &'static str, res: Vec<delayed::DelayResult>| {
        let sub: Vec<f64> = res.iter().map(|x| x.ns_per_submit).collect();
        r.push(Row::summary(
            "D-01",
            v.clone(),
            name,
            w,
            "time per delayed submit",
            "ns",
            false,
            &sub,
        ));
        let can: Vec<f64> = res.iter().map(|x| x.ns_per_cancel).collect();
        r.push(Row::summary(
            "D-01",
            v.clone(),
            name,
            w,
            "time per cancel",
            "ns",
            false,
            &can,
        ));
        let early = res.iter().map(|x| x.early).max().unwrap_or(0) as f64;
        r.push(
            Row::single(
                "D-01",
                v.clone(),
                name,
                w,
                "jobs that ran early (worst run)",
                "",
                early,
            )
            .info(),
        );
        let late_cancel = res.iter().map(|x| x.fired_cancelled).max().unwrap_or(0) as f64;
        r.push(
            Row::single(
                "D-01",
                v.clone(),
                name,
                w,
                "jobs that ran after their cancel (worst run)",
                "",
                late_cancel,
            )
            .info(),
        );
        let drops: Vec<f64> = res.iter().filter_map(|x| x.ns_per_drop).collect();
        if !drops.is_empty() {
            r.push(
                Row::summary(
                    "D-01",
                    v.clone(),
                    name,
                    w,
                    "time per handle drop",
                    "ns",
                    false,
                    &drops,
                )
                .info(),
            );
        }
        let hs: Vec<_> = res.into_iter().map(|x| x.lateness).collect();
        let mut row = Row::latency("D-01", v.clone(), name, w, &hs);
        row.metric = "firing lateness".into();
        r.push(row);
    };
    if o.wants("heap-scheduler") {
        let res: Vec<_> = (0..runs).map(|_| delayed::d01_heap(w, n, window)).collect();
        rows(r, "heap-scheduler", res);
    }
    if o.wants("tokio-timer") {
        let res: Vec<_> = (0..runs)
            .map(|_| delayed::d01_tokio(w, n, window))
            .collect();
        rows(r, "tokio-timer", res);
    }
    if o.wants("proto-wheel") {
        let res: Vec<_> = (0..runs)
            .map(|_| delayed::d01_wheel(w, n, window))
            .collect();
        rows(r, "proto-wheel", res);
    }
    if o.wants("proto-wheel-intake") {
        let res: Vec<_> = (0..runs)
            .map(|_| delayed::d01_wheel_intake(w, n, window, false))
            .collect();
        rows(r, "proto-wheel-intake", res);
    }
    if cfg!(windows) && o.wants("proto-wheel-intake-hrt") {
        let res: Vec<_> = (0..runs)
            .map(|_| delayed::d01_wheel_intake(w, n, window, true))
            .collect();
        rows(r, "proto-wheel-intake-hrt", res);
    }
    if o.wants("proto-wheel-handle") {
        let res: Vec<_> = (0..runs)
            .map(|_| delayed::d01_wheel_handle(w, n, window))
            .collect();
        rows(r, "proto-wheel-handle", res);
    }
}

fn p01(o: &Opts, r: &mut Report) {
    let (target, time_box, runs) = if o.quick {
        (5_000u64, Duration::from_secs(10), 1)
    } else {
        (1_000_000u64, Duration::from_secs(120), 3)
    };
    let dir = std::env::temp_dir().join("task-io-compare-p01");
    let _ = std::fs::create_dir_all(&dir);
    for subs in [1usize, 32] {
        for (opts, name) in [
            (
                proto_log::Options {
                    prealloc: None,
                    checksum: true,
                    write_through: false,
                    auto: false,
                },
                "proto-log",
            ),
            (
                proto_log::Options {
                    prealloc: Some(0),
                    checksum: true,
                    write_through: false,
                    auto: false,
                },
                "proto-log-prealloc",
            ),
            (
                proto_log::Options {
                    prealloc: Some(0),
                    checksum: true,
                    write_through: true,
                    auto: false,
                },
                "proto-log-write-through",
            ),
            (
                proto_log::Options {
                    prealloc: Some(0),
                    checksum: true,
                    write_through: false,
                    auto: true,
                },
                "proto-log-auto",
            ),
            (
                proto_log::Options {
                    prealloc: Some(0),
                    checksum: false,
                    write_through: false,
                    auto: false,
                },
                "proto-log-prealloc-nocrc",
            ),
        ] {
            if !o.wants(name) {
                continue;
            }
            let res: Vec<_> = (0..runs)
                .map(|_| proto_log::p01(&dir, opts, subs, target, time_box).expect("proto-log"))
                .collect();
            let n = res.iter().map(|x| x.submits).min().unwrap_or(0);
            let v = format!(
                "durable submits, 64-byte payload, {subs} submitter(s), up to {target} or {} s (measured {n})",
                time_box.as_secs()
            );
            let rate: Vec<f64> = res.iter().map(|x| x.per_second).collect();
            r.push(Row::summary(
                "P-01",
                v.clone(),
                name,
                subs,
                "submits per second",
                "/s",
                true,
                &rate,
            ));
            let per: Vec<f64> = res
                .iter()
                .map(|x| x.submits as f64 / x.flushes.max(1) as f64)
                .collect();
            r.push(
                Row::summary(
                    "P-01",
                    v.clone(),
                    name,
                    subs,
                    "records per flush",
                    "",
                    true,
                    &per,
                )
                .info(),
            );
            if opts.auto {
                let wt: Vec<f64> = res
                    .iter()
                    .map(|x| f64::from(u8::from(x.write_through)))
                    .collect();
                r.push(
                    Row::summary(
                        "P-01",
                        v.clone(),
                        name,
                        subs,
                        "write-through chosen (share of runs)",
                        "",
                        true,
                        &wt,
                    )
                    .info(),
                );
                let ms: Vec<f64> = res
                    .iter()
                    .filter_map(|x| x.probe)
                    .map(|p| p.took.as_secs_f64() * 1000.0)
                    .collect();
                r.push(
                    Row::summary(
                        "P-01",
                        v.clone(),
                        name,
                        subs,
                        "flush probe time at open",
                        "ms",
                        false,
                        &ms,
                    )
                    .info(),
                );
                for (metric, f) in [
                    (
                        "probe: one block by sync_data",
                        (|p: &proto_log::Probe| Some(p.sync_ns))
                            as fn(&proto_log::Probe) -> Option<u64>,
                    ),
                    ("probe: one block write-through", |p| p.write_through_ns),
                ] {
                    let us: Vec<f64> = res
                        .iter()
                        .filter_map(|x| x.probe.as_ref().and_then(f))
                        .map(|ns| ns as f64 / 1000.0)
                        .collect();
                    if !us.is_empty() {
                        r.push(
                            Row::summary("P-01", v.clone(), name, subs, metric, "us", false, &us)
                                .info(),
                        );
                    }
                }
            }
            let hs: Vec<_> = res.into_iter().map(|x| x.latency).collect();
            let mut row = Row::latency("P-01", v, name, subs, &hs);
            row.metric = "submit-to-durable latency".into();
            r.push(row);
        }
        if !o.wants("apalis-sqlite") {
            continue;
        }
        for (sync, name) in [
            (durable::Sync::Full, "apalis-sqlite"),
            (
                durable::Sync::ApalisDefault,
                "apalis-sqlite (default, synchronous=OFF: not power-safe)",
            ),
        ] {
            let res: Vec<_> = (0..runs)
                .map(|_| durable::p01_apalis(&dir, sync, subs, target, time_box))
                .collect();
            let n = res.iter().map(|x| x.submits).min().unwrap_or(0);
            let v = format!(
                "durable submits, 64-byte payload, {subs} submitter(s), up to {target} or {} s (measured {n})",
                time_box.as_secs()
            );
            let rate: Vec<f64> = res.iter().map(|x| x.per_second).collect();
            r.push(Row::summary(
                "P-01",
                v.clone(),
                name,
                subs,
                "submits per second",
                "/s",
                true,
                &rate,
            ));
            let hs: Vec<_> = res.into_iter().map(|x| x.latency).collect();
            let mut row = Row::latency("P-01", v, name, subs, &hs);
            row.metric = "submit-to-durable latency".into();
            r.push(row);
        }
    }
}

/// Experiment I-17 (dev/RESEARCH.md): the cost of computing a cron
/// schedule's next fire time. Not a gated suite; rows are information.
fn i17(o: &Opts, r: &mut Report) {
    use std::hint::black_box;
    use std::str::FromStr;
    use std::time::Instant;

    let (n, runs) = if o.quick { (20_000, 1) } else { (200_000, 3) };
    let starts = proto_cron::start_times(n, 17);
    for e in proto_cron::TIMED {
        let ours = proto_cron::Cron::parse(e).expect("timed expression");
        // The cron crate's grammar has a seconds field first.
        let theirs = cron::Schedule::from_str(&format!("0 {e}")).expect("cron crate expression");
        let mut a = Vec::new();
        let mut b = Vec::new();
        let mut c = Vec::new();
        let scan_n = n / 100;
        for _ in 0..runs {
            let t = Instant::now();
            for &s in &starts {
                black_box(ours.next_after(black_box(s)));
            }
            a.push(t.elapsed().as_nanos() as f64 / n as f64);
            let t = Instant::now();
            for &s in &starts {
                let dt = chrono::DateTime::from_timestamp(s, 0).expect("time");
                black_box(theirs.after(&dt).next());
            }
            b.push(t.elapsed().as_nanos() as f64 / n as f64);
            let t = Instant::now();
            for &s in &starts[..scan_n] {
                black_box(proto_cron::scan_after(&ours, black_box(s), 9 * 366 * 1440));
            }
            c.push(t.elapsed().as_nanos() as f64 / scan_n as f64);
        }
        // Same answers, or the timing means nothing. The cron crate stops
        // at the end of 2099 (it returned nothing for `0 0 29 2 *` after
        // January 2099, whose next fire is 2104-02-29), so past that only
        // ours must still answer.
        let end_2099 = 4_102_444_800;
        for &s in starts.iter().take(1_000) {
            let dt = chrono::DateTime::from_timestamp(s, 0).expect("time");
            match theirs.after(&dt).next().map(|d| d.timestamp()) {
                Some(want) => assert_eq!(ours.next_after(s), Some(want), "{e} after {s}"),
                None => assert!(
                    ours.next_after(s).is_some_and(|t| t >= end_2099),
                    "{e} after {s}"
                ),
            }
        }
        let v = format!("next fire time of `{e}`, {n} random start times");
        for (name, xs) in [
            ("proto-cron", &a),
            ("cron-crate", &b),
            ("proto-cron-scan", &c),
        ] {
            r.push(
                Row::summary(
                    "I-17",
                    v.clone(),
                    name,
                    1,
                    "time per next fire",
                    "ns",
                    false,
                    xs,
                )
                .info(),
            );
        }
    }
}

fn d02(o: &Opts, r: &mut Report) {
    // Full protocol: 10,000 schedules firing every minute for 10 minutes.
    // Quick: 1,000 every second for 10 seconds.
    let (n, period, run_for, label) = if o.quick {
        (
            1_000,
            cronjobs::Period::Second,
            Duration::from_secs(10),
            "every second for 10 s",
        )
    } else {
        (
            10_000,
            cronjobs::Period::Minute,
            Duration::from_secs(600),
            "every minute for 10 min",
        )
    };
    let v = format!("{n} cron schedules, {label}");
    let rows = |r: &mut Report, name: &'static str, res: cronjobs::CronResult| {
        r.push(
            Row::single(
                "D-02",
                v.clone(),
                name,
                0,
                &format!("ticks fired (expected {})", res.expected),
                "",
                res.fired as f64,
            )
            .info(),
        );
        match res.cpu_ms {
            Some(c) => r.push(Row::single(
                "D-02",
                v.clone(),
                name,
                0,
                "CPU time over the run",
                "ms",
                c,
            )),
            None => r.push(Row::missing(
                "D-02",
                v.clone(),
                name,
                0,
                "CPU time over the run",
            )),
        }
        if let Some(e) = res.early {
            r.push(
                Row::single(
                    "D-02",
                    v.clone(),
                    name,
                    0,
                    "ticks run before their wall-clock time",
                    "",
                    e as f64,
                )
                .info(),
            );
        }
        if let Some(w) = res.wakeups {
            r.push(Row::single("D-02", v.clone(), name, 0, "timer wakeups", "", w as f64).info());
        }
        let mut row = Row::latency("D-02", v.clone(), name, 0, &[res.lateness]);
        row.metric = "firing lateness".into();
        r.push(row);
    };
    if o.wants("tokio-cron") {
        rows(r, "tokio-cron", cronjobs::d02_tokio(n, period, run_for));
    }
    if o.wants("apalis-cron") {
        rows(r, "apalis-cron", cronjobs::d02_apalis(n, period, run_for));
    }
    if o.wants("proto-cron") {
        if o.quick {
            eprintln!(
                "  proto-cron: five-field cron has no seconds; it runs in the full protocol only"
            );
        } else {
            rows(r, "proto-cron", cronjobs::d02_proto(n, run_for));
        }
    }
}

fn rk_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join("task-io-compare-rk");
    let _ = std::fs::create_dir_all(&d);
    d
}

fn r01(o: &Opts, r: &mut Report) {
    if !o.wants("apalis-sqlite") {
        return;
    }
    let (n, time_box, runs) = if o.quick {
        (2_000u64, Duration::from_secs(20), 1)
    } else {
        (100_000u64, Duration::from_secs(120), 3)
    };
    let res: Vec<_> = (0..runs)
        .map(|_| retries::r01_apalis(&rk_dir(), n, time_box))
        .collect();
    let jobs = res.iter().map(|x| x.jobs).min().unwrap_or(0);
    let v = format!("10% fail once, backoff 10 ms to 1 s, {jobs} jobs (time-boxed submit)");
    if res.iter().all(|x| x.finished) {
        let rate: Vec<f64> = res.iter().map(|x| x.jobs_per_s).collect();
        r.push(Row::summary(
            "R-01",
            v,
            "apalis-sqlite",
            32,
            "completed jobs per second",
            "/s",
            true,
            &rate,
        ));
    } else {
        r.push(
            Row::missing(
                "R-01",
                v,
                "apalis-sqlite",
                32,
                "did not finish within 10 minutes",
            )
            .info(),
        );
    }
}

fn r02(o: &Opts, r: &mut Report) {
    if !o.wants("apalis-sqlite") {
        return;
    }
    let (n, outage, time_box, runs) = if o.quick {
        (1_000u64, Duration::from_secs(3), Duration::from_secs(20), 1)
    } else {
        (
            20_000u64,
            Duration::from_secs(10),
            Duration::from_secs(120),
            3,
        )
    };
    let res: Vec<_> = (0..runs)
        .map(|_| retries::r02_apalis(&rk_dir(), n, outage, time_box))
        .collect();
    let jobs = res.iter().map(|x| x.jobs).min().unwrap_or(0);
    let v = format!(
        "downstream down {} s, {jobs} jobs, 10 attempts, backoff 100 ms to 2 s",
        outage.as_secs()
    );
    let waste: Vec<f64> = res
        .iter()
        .map(|x| x.attempts_during_outage as f64)
        .collect();
    r.push(Row::summary(
        "R-02",
        v.clone(),
        "apalis-sqlite",
        32,
        "attempts made during the outage",
        "",
        false,
        &waste,
    ));
    let drains: Vec<f64> = res.iter().filter_map(|x| x.drain_s).collect();
    if drains.len() == res.len() {
        r.push(Row::summary(
            "R-02",
            v.clone(),
            "apalis-sqlite",
            32,
            "time to drain after recovery",
            "s",
            false,
            &drains,
        ));
    } else {
        r.push(
            Row::missing(
                "R-02",
                v.clone(),
                "apalis-sqlite",
                32,
                "did not drain within 10 minutes",
            )
            .info(),
        );
    }
    let unaccounted = res
        .iter()
        .map(|x| x.jobs.saturating_sub(x.completed + x.dead))
        .max()
        .unwrap_or(0) as f64;
    r.push(
        Row::single(
            "R-02",
            v,
            "apalis-sqlite",
            32,
            "jobs neither completed nor recorded as failed (worst run)",
            "",
            unaccounted,
        )
        .info(),
    );
}

fn k01(o: &Opts, r: &mut Report) {
    if !o.wants("apalis-sqlite") {
        return;
    }
    let (n, time_box, runs) = if o.quick {
        (2_000u64, Duration::from_secs(20), 1)
    } else {
        (10_000_000u64, Duration::from_secs(120), 3)
    };
    let res: Vec<_> = (0..runs)
        .map(|_| retries::k01_apalis(&rk_dir(), 32, n, time_box))
        .collect();
    let subs = res.iter().map(|x| x.submits).min().unwrap_or(0);
    let v = format!("32 submitters, half the keys repeated, {subs} submits (time-boxed)");
    let keyed: Vec<f64> = res.iter().map(|x| x.ns_per_submit_keyed).collect();
    r.push(Row::summary(
        "K-01",
        v.clone(),
        "apalis-sqlite",
        32,
        "time per keyed submit",
        "ns",
        false,
        &keyed,
    ));
    let plain: Vec<f64> = res.iter().map(|x| x.ns_per_submit_plain).collect();
    r.push(
        Row::summary(
            "K-01",
            v.clone(),
            "apalis-sqlite",
            32,
            "time per plain submit (1 submitter, reference)",
            "ns",
            false,
            &plain,
        )
        .info(),
    );
    let dups = res.iter().map(|x| x.duplicate_runs).max().unwrap_or(0) as f64;
    r.push(
        Row::single(
            "K-01",
            v,
            "apalis-sqlite",
            32,
            "duplicate runs (worst run)",
            "",
            dups,
        )
        .info(),
    );
}

fn p02(o: &Opts, r: &mut Report) {
    if !o.wants("apalis-sqlite") {
        return;
    }
    // BENCHMARKS asks for 1,000,000 pending jobs; apalis on SQLite runs a few
    // hundred durable jobs a second, so its runs use fewer (the time-box rule)
    // and the row says how many.
    let (n, limit, runs) = if o.quick {
        (2_000u64, Duration::from_secs(120), 1)
    } else {
        (50_000u64, Duration::from_secs(900), 3)
    };
    let dir = std::env::temp_dir().join("task-io-compare-p02");
    let res: Vec<_> = (0..runs)
        .map(|_| crash::p02_apalis(&dir, n, limit))
        .collect();
    let v = format!("kill -9 at half way, restart, {n} pending jobs");
    let resumes: Vec<f64> = res.iter().filter_map(|x| x.resume_s).collect();
    if resumes.len() == res.len() {
        r.push(Row::summary(
            "P-02",
            v.clone(),
            "apalis-sqlite",
            32,
            "time to resume after restart",
            "s",
            false,
            &resumes,
        ));
    } else {
        r.push(
            Row::missing(
                "P-02",
                v.clone(),
                "apalis-sqlite",
                32,
                "did not resume within the limit",
            )
            .info(),
        );
    }
    let lost = res.iter().map(|x| x.lost).max().unwrap_or(0) as f64;
    r.push(
        Row::single(
            "P-02",
            v.clone(),
            "apalis-sqlite",
            32,
            "lost jobs (worst run)",
            "",
            lost,
        )
        .info(),
    );
    let dups = res.iter().map(|x| x.duplicates).max().unwrap_or(0) as f64;
    r.push(
        Row::single(
            "P-02",
            v.clone(),
            "apalis-sqlite",
            32,
            "duplicate effects (worst run)",
            "",
            dups,
        )
        .info(),
    );
    if !res.iter().all(|x| x.finished) {
        r.push(
            Row::missing(
                "P-02",
                v,
                "apalis-sqlite",
                32,
                "not every job completed within the limit",
            )
            .info(),
        );
    }
}
