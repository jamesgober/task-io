//! Experiment I-24 (dev/RESEARCH.md), with the stuck-worker rule of
//! ARCHITECTURE 5.2: detecting a slow or stuck worker and replacing it, in a
//! deterministic simulation of W-13's setting (dev/BENCHMARKS.md 4.1: 85%
//! load of 1 ms jobs on 4 workers, one fault at a time).
//!
//! A worker writes only its own health record; the controller reads every
//! record once per interval. Two rules:
//! - **Stuck:** a job running longer than `stuck_factor` times the p99.9 of
//!   recent job times (at least `stuck_min_ns`). The thread cannot be killed,
//!   so it takes no new job, a replacement starts at once, and the stuck
//!   thread leaves when its job ends (it counts against the zombie cap).
//! - **Slow** (I-24): each interval, every worker with at least `min_samples`
//!   finished jobs in the window gets its median job time; with M the median
//!   of those medians and MAD their median absolute deviation, a worker whose
//!   median is above `M + max(k * MAD, floor * M)` is an outlier. An outlier
//!   for `windows` intervals in a row is retired after its job and replaced.
//!   The relative floor matters with few workers: four medians that agree
//!   closely have a tiny MAD, and noise alone would cross `k * MAD`.
//!
//! Job times are lognormal with mean 1 ms and shape `sigma` (0 gives W-13's
//! fixed 1 ms sleep; real handlers vary, which is what makes false alarms).
//! References: `None` (a fixed pool that repairs nothing) and `Elastic`
//! (tokio's blocking pool: a thread for any job that finds none idle).
//!
//! Model assumptions, not measured: 50 us to start a worker, 20 us to wake
//! one, a slowed worker's jobs take `factor` times as long, and a hang makes
//! one job take 15 s.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    None,
    /// Worker 0's next job after `at_ns` runs for `for_ns`.
    Hang {
        at_ns: u64,
        for_ns: u64,
    },
    /// Worker 0's jobs take `factor` times as long from `at_ns` on.
    Slow {
        at_ns: u64,
        factor: f64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Scenario {
    pub workers: usize,
    pub load: f64,
    pub job_ns: f64,
    pub sigma: f64,
    /// A share of jobs that take 10 times as long (a heavier tail than the
    /// lognormal: retries, cache misses, large inputs).
    pub heavy: f64,
    pub poisson: bool,
    pub run_ns: u64,
    pub fault: Fault,
    pub seed: u64,
    pub spawn_ns: u64,
    pub wake_ns: u64,
}

impl Scenario {
    pub fn w13(fault: Fault, sigma: f64, poisson: bool, seed: u64) -> Self {
        Self {
            workers: 4,
            load: 0.85,
            job_ns: 1e6,
            sigma,
            heavy: 0.0,
            poisson,
            // The fault at 2 s, then W-13's 10 s window.
            run_ns: 12_000_000_000,
            fault,
            seed,
            spawn_ns: 50_000,
            wake_ns: 20_000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Method {
    /// A window's median against `M + max(k * MAD, floor * M)` of the
    /// workers' medians, `windows` times in a row.
    Mad,
    /// Page's CUSUM on log job time: each window adds the log-likelihood
    /// ratio for "this worker's jobs take `exp(delta)` times its peers'"
    /// (normal log times, spread estimated from the window's median absolute deviation); an
    /// alarm when the sum passes `h`. Evidence grows with the number of
    /// samples and shrinks with their spread, so a large slowdown is caught
    /// in one window and a small one in a noisy handler takes several,
    /// with a false-alarm rate set by `h` instead of by luck.
    Cusum { delta: f64, h: f64 },
}

#[derive(Clone, Copy, Debug)]
pub struct Detector {
    pub method: Method,
    pub interval_ns: u64,
    pub stuck_factor: f64,
    pub stuck_min_ns: u64,
    pub k: f64,
    pub floor: f64,
    pub windows: u32,
    pub min_samples: usize,
}

impl Default for Detector {
    fn default() -> Self {
        Self {
            method: Method::Mad,
            interval_ns: 50_000_000,
            stuck_factor: 10.0,
            stuck_min_ns: 10_000_000,
            k: 3.0,
            floor: 0.25,
            windows: 3,
            min_samples: 10,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Policy {
    /// A fixed pool: repairs nothing.
    None,
    /// tokio-like: spawn for a job that finds no idle thread; nothing exits
    /// within the run.
    Elastic,
    Repair(Detector),
}

#[derive(Debug, Clone, Default)]
pub struct Outcome {
    /// Fault onset to the controller flagging the worker.
    pub detect_ns: Option<u64>,
    /// Fault onset to the replacement's first job.
    pub replaced_ns: Option<u64>,
    /// p99 submit-to-start over the 10 s after the fault (or the whole run
    /// without one).
    pub p99_ns: u64,
    /// Workers flagged that were not faulty, by the slow rule.
    pub false_alarms: u64,
    /// Long jobs on healthy workers taken for stuck ones (the job runs on;
    /// the cost is a replacement thread, not a wrong result).
    pub false_stuck: u64,
    pub jobs: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Starting,
    Idle,
    Busy,
    Gone,
}

#[derive(Clone, Debug)]
struct Worker {
    state: State,
    /// Takes no new job (stuck, slow, or retired); leaves after its job.
    leaving: bool,
    faulty: bool,
    job_start: u64,
    /// Job times finished in the current interval (the health record's
    /// window, reset by the controller as it reads it).
    window: Vec<u64>,
    outlier_runs: u32,
    cusum: f64,
}

struct Rng(u64);
impl Rng {
    fn f64(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }
    /// Standard normal (Box-Muller).
    fn normal(&mut self) -> f64 {
        let (u, v) = (self.f64(), self.f64());
        (-2.0 * u.ln()).sqrt() * (2.0 * std::f64::consts::PI * v).cos()
    }
}

fn median(v: &mut [u64]) -> u64 {
    v.sort_unstable();
    v[v.len() / 2]
}

struct Sim<'a> {
    sc: &'a Scenario,
    policy: Policy,
    now: u64,
    rng: Rng,
    queue: VecDeque<u64>,
    workers: Vec<Worker>,
    idle: Vec<usize>,
    starting: BinaryHeap<Reverse<(u64, usize)>>,
    running: BinaryHeap<Reverse<(u64, usize)>>,
    /// Recent job times for the stuck threshold (a ring of the last 65,536).
    recent: VecDeque<u64>,
    /// The stuck threshold's p99.9, refreshed once a second.
    p99: (u64, u64),
    hung_once: bool,
    out: Outcome,
    replacement: Option<usize>,
    /// Latencies of jobs submitted in the scored window only (a 24-hour
    /// run would otherwise keep hundreds of millions).
    window: (u64, u64),
    lat: Vec<u64>,
    jobs: u64,
}

impl<'a> Sim<'a> {
    fn fault_at(&self) -> Option<u64> {
        match self.sc.fault {
            Fault::None => None,
            Fault::Hang { at_ns, .. } | Fault::Slow { at_ns, .. } => Some(at_ns),
        }
    }

    fn spawn(&mut self) -> usize {
        let id = self.workers.len();
        self.workers.push(Worker {
            state: State::Starting,
            leaving: false,
            faulty: false,
            job_start: 0,
            window: Vec::new(),
            outlier_runs: 0,
            cusum: 0.0,
        });
        self.starting
            .push(Reverse((self.now + self.sc.spawn_ns, id)));
        id
    }

    fn job_time(&mut self, w: usize) -> u64 {
        let s = self.sc.sigma;
        let mut t = if s > 0.0 {
            self.sc.job_ns * (s * self.rng.normal() - s * s / 2.0).exp()
        } else {
            self.sc.job_ns
        };
        if self.sc.heavy > 0.0 && self.rng.f64() < self.sc.heavy {
            t *= 10.0;
        }
        match self.sc.fault {
            Fault::Hang { at_ns, for_ns } if w == 0 && !self.hung_once && self.now >= at_ns => {
                self.hung_once = true;
                self.workers[0].faulty = true;
                t = for_ns as f64;
            }
            Fault::Slow { at_ns, factor } if w == 0 && self.now >= at_ns => {
                self.workers[0].faulty = true;
                t *= factor;
            }
            _ => {}
        }
        t.max(1.0) as u64
    }

    fn start(&mut self, w: usize, arrived: u64, woke: bool) {
        let delay = if woke { self.sc.wake_ns } else { 0 };
        self.jobs += 1;
        if arrived >= self.window.0 && arrived < self.window.1 {
            self.lat.push((self.now + delay - arrived).max(1));
        }
        if Some(w) == self.replacement && self.out.replaced_ns.is_none() {
            let at = self.fault_at().unwrap_or(0);
            self.out.replaced_ns = Some(self.now.saturating_sub(at));
        }
        let t = self.job_time(w);
        let wk = &mut self.workers[w];
        wk.state = State::Busy;
        wk.job_start = self.now + delay;
        self.running.push(Reverse((self.now + delay + t, w)));
    }

    fn take_next(&mut self, w: usize) {
        if self.workers[w].leaving {
            self.workers[w].state = State::Gone;
        } else if let Some(a) = self.queue.pop_front() {
            self.start(w, a, false);
        } else {
            self.workers[w].state = State::Idle;
            self.idle.push(w);
        }
    }

    fn finish(&mut self, w: usize) {
        let took = self.now - self.workers[w].job_start;
        self.workers[w].window.push(took);
        self.recent.push_back(took);
        if self.recent.len() > 65_536 {
            self.recent.pop_front();
        }
        self.take_next(w);
    }

    fn arrive(&mut self) {
        let now = self.now;
        while let Some(w) = self.idle.pop() {
            if self.workers[w].state != State::Idle || self.workers[w].leaving {
                continue;
            }
            self.start(w, now, true);
            return;
        }
        self.queue.push_back(now);
        if matches!(self.policy, Policy::Elastic) && self.starting.len() < self.queue.len() {
            self.spawn();
        }
    }

    fn flag(&mut self, w: usize, stuck: bool) {
        self.workers[w].leaving = true;
        if self.workers[w].faulty {
            if self.out.detect_ns.is_none() {
                let at = self.fault_at().unwrap_or(0);
                self.out.detect_ns = Some(self.now.saturating_sub(at));
            }
        } else if stuck {
            self.out.false_stuck += 1;
        } else {
            self.out.false_alarms += 1;
        }
        let id = self.spawn();
        if self.workers[w].faulty && self.replacement.is_none() {
            self.replacement = Some(id);
        }
        if self.workers[w].state == State::Idle {
            self.workers[w].state = State::Gone;
        }
    }

    fn tick(&mut self, d: Detector) {
        // Stuck: a job far past the recent p99.9.
        if self.recent.len() >= 100 && self.now >= self.p99.1 {
            let mut v: Vec<u64> = self.recent.iter().copied().collect();
            let at = v.len() * 999 / 1000;
            self.p99 = (*v.select_nth_unstable(at).1, self.now + 1_000_000_000);
        }
        let p99 = self.p99.0;
        let limit = ((p99 as f64 * d.stuck_factor) as u64).max(d.stuck_min_ns);
        let now = self.now;
        let stuck: Vec<usize> = (0..self.workers.len())
            .filter(|&i| {
                let w = &self.workers[i];
                w.state == State::Busy && !w.leaving && now.saturating_sub(w.job_start) > limit
            })
            .collect();
        for w in stuck {
            self.flag(w, true);
        }
        match d.method {
            Method::Mad => self.slow_by_mad(d),
            Method::Cusum { delta, h } => self.slow_by_cusum(d, delta, h),
        }
    }

    fn slow_by_mad(&mut self, d: Detector) {
        let mut meds: Vec<(usize, u64)> = Vec::new();
        for i in 0..self.workers.len() {
            let w = &mut self.workers[i];
            if w.state == State::Gone || w.leaving {
                w.window.clear();
                continue;
            }
            if w.window.len() >= d.min_samples {
                meds.push((i, median(&mut w.window)));
            }
            w.window.clear();
        }
        if meds.len() >= 3 {
            let mut m: Vec<u64> = meds.iter().map(|x| x.1).collect();
            let mid = median(&mut m) as f64;
            let mut dev: Vec<u64> = meds
                .iter()
                .map(|x| (x.1 as f64 - mid).abs() as u64)
                .collect();
            let mad = median(&mut dev) as f64;
            let bar = mid + (d.k * mad).max(d.floor * mid);
            let mut flagged = Vec::new();
            for &(i, med) in &meds {
                let w = &mut self.workers[i];
                if med as f64 > bar {
                    w.outlier_runs += 1;
                    if w.outlier_runs >= d.windows {
                        flagged.push(i);
                    }
                } else {
                    w.outlier_runs = 0;
                }
            }
            for i in flagged {
                self.flag(i, false);
            }
        }
    }

    fn slow_by_cusum(&mut self, d: Detector, delta: f64, h: f64) {
        // Log job times per eligible worker, then each worker against the
        // mean of its peers.
        let mut logs: Vec<(usize, Vec<f64>)> = Vec::new();
        for i in 0..self.workers.len() {
            let w = &mut self.workers[i];
            if w.state != State::Gone && !w.leaving && w.window.len() >= d.min_samples {
                logs.push((
                    i,
                    w.window.iter().map(|&t| (t.max(1) as f64).ln()).collect(),
                ));
            }
            w.window.clear();
        }
        if logs.len() < 3 {
            return;
        }
        // Spread of all log times from their MAD: 1.4826 * MAD.
        let mut all: Vec<f64> = logs.iter().flat_map(|x| x.1.iter().copied()).collect();
        all.sort_unstable_by(f64::total_cmp);
        let med = all[all.len() / 2];
        let mut dev: Vec<f64> = all.iter().map(|x| (x - med).abs()).collect();
        dev.sort_unstable_by(f64::total_cmp);
        let mad_spread = (1.4826 * dev[dev.len() / 2]).max(0.02);
        // Clip each log time to the median +/- 3 MAD-based spreads, so a few
        // very long jobs bound their evidence, then take the spread of the
        // clipped values, so the tail that is left is counted, not hidden.
        // Never clip tighter than the shift being looked for: with no
        // spread at all, a slow worker's whole difference would be clipped
        // away.
        let clip = 3.0 * mad_spread.max(delta);
        let (lo, hi) = (med - clip, med + clip);
        for x in &mut logs {
            for v in &mut x.1 {
                *v = v.clamp(lo, hi);
            }
        }
        let n_all = all.len() as f64;
        let mean_all = logs.iter().flat_map(|x| x.1.iter()).sum::<f64>() / n_all;
        let var = logs
            .iter()
            .flat_map(|x| x.1.iter())
            .map(|v| (v - mean_all) * (v - mean_all))
            .sum::<f64>()
            / (n_all - 1.0).max(1.0);
        let s = var.sqrt().max(0.02);
        let sums: Vec<(f64, usize)> = logs
            .iter()
            .map(|x| (x.1.iter().sum::<f64>(), x.1.len()))
            .collect();
        let total: f64 = sums.iter().map(|x| x.0).sum();
        let count: usize = sums.iter().map(|x| x.1).sum();
        let mut flagged = Vec::new();
        for (k, (i, _)) in logs.iter().enumerate() {
            let (sum_i, n_i) = sums[k];
            let peers = (total - sum_i) / (count - n_i) as f64;
            let mean_i = sum_i / n_i as f64;
            let llr = n_i as f64 * delta * (mean_i - peers - delta / 2.0) / (s * s);
            let w = &mut self.workers[*i];
            w.cusum = (w.cusum + llr).max(0.0);
            if w.cusum > h {
                flagged.push(*i);
            }
        }
        for i in flagged {
            self.flag(i, false);
        }
    }
}

pub fn run(sc: &Scenario, policy: Policy) -> Outcome {
    let mut sim = Sim {
        sc,
        policy,
        now: 0,
        rng: Rng(sc.seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
        queue: VecDeque::new(),
        workers: Vec::new(),
        idle: Vec::new(),
        starting: BinaryHeap::new(),
        running: BinaryHeap::new(),
        recent: VecDeque::new(),
        p99: (u64::MAX / 4, 0),
        hung_once: false,
        out: Outcome::default(),
        replacement: None,
        window: (0, 0),
        lat: Vec::new(),
        jobs: 0,
    };
    let from = sim.fault_at().unwrap_or(0);
    sim.window = (from, from + 10_000_000_000);
    for _ in 0..sc.workers {
        sim.spawn();
    }
    let rate = sc.load * sc.workers as f64 / sc.job_ns; // per ns
    let mut arrival_rng = Rng(sc.seed | 1);
    let mut next_arrival = 0u64;
    let interval = match policy {
        Policy::Repair(d) => d.interval_ns,
        _ => u64::MAX,
    };
    let mut next_tick = interval;
    let end = sc.run_ns;
    loop {
        let t_run = sim.running.peek().map_or(u64::MAX, |r| r.0.0);
        let t_ready = sim.starting.peek().map_or(u64::MAX, |r| r.0.0);
        let t_arr = if next_arrival < end {
            next_arrival
        } else {
            u64::MAX
        };
        let t_tick = if next_tick < end { next_tick } else { u64::MAX };
        let t = t_run.min(t_ready).min(t_arr).min(t_tick);
        if t == u64::MAX || t > end + 30_000_000_000 {
            break;
        }
        // After the run, only drain what is queued; a hung job may run on.
        if t >= end && sim.queue.is_empty() && t_ready == u64::MAX {
            break;
        }
        sim.now = t;
        if t == t_ready {
            let Reverse((_, w)) = sim.starting.pop().expect("peeked");
            sim.take_next(w);
        } else if t == t_run {
            let Reverse((_, w)) = sim.running.pop().expect("peeked");
            sim.finish(w);
        } else if t == t_arr {
            sim.arrive();
            let gap = if sc.poisson {
                -arrival_rng.f64().ln() / rate
            } else {
                1.0 / rate
            };
            next_arrival = t + gap.max(1.0) as u64;
        } else {
            if let Policy::Repair(d) = policy {
                sim.tick(d);
            }
            next_tick += interval;
        }
    }
    let mut v = std::mem::take(&mut sim.lat);
    v.sort_unstable();
    sim.out.p99_ns = if v.is_empty() {
        0
    } else {
        v[((v.len() as f64 * 0.99).ceil() as usize).clamp(1, v.len()) - 1]
    };
    sim.out.jobs = sim.jobs;
    sim.out
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT: u64 = 2_000_000_000;

    #[test]
    fn hang_is_replaced_and_fixed_pool_is_not() {
        let sc = Scenario::w13(
            Fault::Hang {
                at_ns: AT,
                for_ns: 15_000_000_000,
            },
            0.0,
            false,
            1,
        );
        let fixed = run(&sc, Policy::None);
        let repair = run(&sc, Policy::Repair(Detector::default()));
        assert!(fixed.detect_ns.is_none());
        let d = repair.detect_ns.expect("detected");
        // Past the 10 ms floor, within the next interval.
        assert!((10_000_000..=70_000_000).contains(&d), "{d}");
        assert!(repair.replaced_ns.is_some());
        // Three workers cannot carry 85% of four: the fixed pool queues for
        // the whole window, the repaired one only until the replacement.
        assert!(
            fixed.p99_ns > 100 * repair.p99_ns,
            "{} {}",
            fixed.p99_ns,
            repair.p99_ns
        );
        assert_eq!(repair.false_alarms, 0);
    }

    #[test]
    fn slow_worker_is_detected_within_three_windows() {
        let sc = Scenario::w13(
            Fault::Slow {
                at_ns: AT,
                factor: 3.0,
            },
            0.25,
            true,
            2,
        );
        let d = Detector::default();
        let o = run(&sc, Policy::Repair(d));
        let det = o.detect_ns.expect("detected");
        assert!(det <= 4 * d.interval_ns, "{det}");
        assert_eq!(o.false_alarms, 0);
    }

    #[test]
    fn no_fault_no_alarm() {
        for seed in 1..=5 {
            let sc = Scenario::w13(Fault::None, 0.5, true, seed);
            let o = run(&sc, Policy::Repair(Detector::default()));
            assert_eq!(o.false_alarms, 0, "seed {seed}");
            assert!(o.detect_ns.is_none());
        }
    }

    #[test]
    fn every_job_runs() {
        let sc = Scenario::w13(Fault::None, 0.0, false, 1);
        let o = run(&sc, Policy::None);
        let want = (0.85 * 4.0 / 1e6 * sc.run_ns as f64) as u64;
        assert!(o.jobs.abs_diff(want) <= 2, "{} {want}", o.jobs);
    }
}
