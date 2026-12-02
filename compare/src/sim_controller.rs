//! Experiment I-21 (dev/RESEARCH.md), with I-23's CPU-time signal: the
//! controller's control law, compared in a deterministic simulation before
//! anything runs on R1 or R2 (RESEARCH I-21: "in simulation first").
//!
//! A discrete-event model of one lane and a pool of workers under W-12's load
//! step (dev/BENCHMARKS.md 4.1): arrivals at a base rate, ten times that for
//! the step, then the base rate again. Latency is submit-to-start, as in the
//! harness, and the step is scored the same way: p99 during the step, time to
//! settle, time to retire the extra workers, and reversals of the worker
//! count sampled every 100 ms.
//!
//! The controller sees only what ARCHITECTURE 5.1 gives it, read once per
//! interval: lane counters (arrivals, completions, depth, oldest ready age)
//! and per-worker health records (busy time, CPU time). Nothing is added to
//! the job path. Laws:
//! - `Model`: Little's law and M/M/c (Erlang C) sizing for a p99 wait target,
//!   plus enough workers to drain the backlog within one interval; capped at
//!   the logical CPU count when the workers are CPU-bound (CPU time close to
//!   busy time, I-23).
//! - `Aimd`: add a quarter of the pool while the oldest job waits past the
//!   target; shrink by a quarter after a run of intervals under half busy.
//! - `Pid`: a velocity-form PI controller on the oldest ready age.
//!
//! All three go through the same actuator (ARCHITECTURE 5.3): floor and cap,
//! a rate cap per interval, hysteresis, a cooldown before a reversal, and
//! retirement one worker at a time as it finishes its job. References:
//! `Fixed(n)` and `Elastic`, which models tokio's blocking pool (a thread is
//! spawned for a job that finds none idle; a thread idle for 10 s exits).
//!
//! Model assumptions (stated, not measured): a CPU job's 100 us is shared
//! fairly among the busy CPU jobs (processor sharing); 16 cores with 32
//! hardware threads, a second thread on a core adding 30% (`smt_gain`); a
//! worker takes `spawn_ns` to start and a parked worker `wake_ns` to wake.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

/// Time constant of the smoothed arrival rate.
const LAMBDA_TAU_NS: f64 = 0.5e9;
/// The window of the fast-up arrival rate.
const UP_WINDOW_NS: f64 = 50e6;
const MAX_HOLD_NS: u64 = 30_000_000_000;
const CALM_NS: u64 = 10_000_000_000;
/// A grow this soon after a shrink counts as a flap.
const FLAP_NS: u64 = 5_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// 1 ms blocking (IO-like): holds a worker, uses no CPU.
    Blocking,
    /// 100 us of CPU work.
    Cpu,
}

#[derive(Clone, Copy, Debug)]
pub struct Host {
    pub cores: u32,
    pub threads: u32,
    pub smt_gain: f64,
}

impl Host {
    /// R1: 16 cores, 32 hardware threads.
    pub const R1: Host = Host {
        cores: 16,
        threads: 32,
        smt_gain: 0.3,
    };

    /// Core-equivalents of throughput when `k` CPU jobs run at once.
    fn capacity(&self, k: usize) -> f64 {
        let k = k as f64;
        let c = self.cores as f64;
        let t = self.threads as f64;
        if k <= c {
            k
        } else {
            c + self.smt_gain * (k.min(t) - c)
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Scenario {
    pub kind: Kind,
    pub host: Host,
    /// Arrivals per second outside the step.
    pub base_rate: f64,
    pub step_factor: f64,
    pub base_ns: u64,
    pub step_ns: u64,
    pub after_ns: u64,
    /// Exponential gaps instead of W-12's even pacing.
    pub poisson: bool,
    pub seed: u64,
    pub spawn_ns: u64,
    pub wake_ns: u64,
}

impl Scenario {
    pub fn w12(kind: Kind, quick: bool, poisson: bool, seed: u64) -> Self {
        let (b, s, a) = if quick { (2, 6, 4) } else { (10, 60, 30) };
        Self {
            kind,
            host: Host::R1,
            // stress::Handler::base_rate: 10% of 16 workers.
            base_rate: match kind {
                Kind::Blocking => 1_600.0,
                Kind::Cpu => 16_000.0,
            },
            step_factor: 10.0,
            base_ns: b * 1_000_000_000,
            step_ns: s * 1_000_000_000,
            after_ns: a * 1_000_000_000,
            poisson,
            seed,
            spawn_ns: 50_000,
            wake_ns: 20_000,
        }
    }

    fn job_ns(&self) -> u64 {
        match self.kind {
            Kind::Blocking => 1_000_000,
            Kind::Cpu => 100_000,
        }
    }

    fn rate_at(&self, t: u64) -> f64 {
        if t >= self.base_ns && t < self.base_ns + self.step_ns {
            self.base_rate * self.step_factor
        } else {
            self.base_rate
        }
    }

    fn end_ns(&self) -> u64 {
        self.base_ns + self.step_ns + self.after_ns
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Actuator {
    pub interval_ns: u64,
    pub floor: usize,
    pub cap: usize,
    /// No reversal of direction within this long of the last change.
    pub cooldown_ns: u64,
    /// Shrink only when the target is below `live * (1 - hysteresis)`.
    pub hysteresis: f64,
    /// At most this many workers retired per interval.
    pub max_retire: usize,
    /// At most this many workers added per interval.
    pub max_add: usize,
}

impl Actuator {
    pub fn default_for(kind: Kind) -> Self {
        Self {
            interval_ns: 50_000_000,
            floor: 4,
            cap: match kind {
                Kind::Blocking => 512,
                Kind::Cpu => 512,
            },
            cooldown_ns: 1_000_000_000,
            hysteresis: 0.2,
            max_retire: 2,
            max_add: 64,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Law {
    Fixed(usize),
    /// tokio's blocking pool: spawn when no worker is idle, exit after
    /// `keep_alive_ns` idle, up to `cap`.
    Elastic {
        keep_alive_ns: u64,
        cap: usize,
    },
    Model {
        p99_wait_ns: u64,
        cpu_aware: bool,
    },
    Aimd {
        wait_ns: u64,
    },
    Pid {
        wait_ns: u64,
        kp: f64,
        ki: f64,
    },
}

impl Law {
    pub fn name(&self) -> String {
        match self {
            Law::Fixed(n) => format!("fixed-{n}"),
            Law::Elastic { .. } => "elastic (tokio-like)".into(),
            Law::Model {
                cpu_aware,
                p99_wait_ns,
            } => format!(
                "model{} wait {} us",
                if *cpu_aware {
                    ""
                } else {
                    " without CPU signal"
                },
                p99_wait_ns / 1000
            ),
            Law::Aimd { .. } => "aimd".into(),
            Law::Pid { .. } => "pid".into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Outcome {
    pub step_p99_ns: u64,
    pub settle_s: f64,
    pub retire_s: Option<f64>,
    pub reversals: usize,
    pub peak_workers: usize,
    /// Most CPU jobs running at once (above the hardware threads means the
    /// pool oversubscribed the CPU).
    pub peak_cpu_jobs: usize,
    pub jobs: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Starting,
    Idle { since: u64 },
    Busy,
    Gone,
}

#[derive(Clone, Copy, Debug)]
struct Worker {
    state: State,
    retire: bool,
    /// Busy time of finished jobs, ns.
    busy_done: u64,
    /// CPU time of finished jobs, ns.
    cpu_done: f64,
    /// The running job: wall start, and the processor-sharing clock at start.
    job_start: u64,
    v_start: f64,
}

struct Rng(u64);
impl Rng {
    fn next_f64(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Erlang C: the probability that an arrival waits, for `c` servers at
/// offered load `a = lambda * S` (a < c).
fn erlang_c(c: usize, a: f64) -> f64 {
    // Erlang B by recursion, then C from B.
    let mut b = 1.0;
    for k in 1..=c {
        b = a * b / (k as f64 + a * b);
    }
    let rho = a / c as f64;
    b / (1.0 - rho + rho * b)
}

/// Smallest `c` whose M/M/c p99 wait is at most `target_ns`.
fn mmc_size(lambda_per_ns: f64, s_ns: f64, target_ns: f64, max: usize) -> usize {
    let a = lambda_per_ns * s_ns;
    let mut c = (a.floor() as usize + 1).max(1);
    while c < max {
        let pw = erlang_c(c, a);
        let ok = if pw <= 0.01 {
            true
        } else {
            // P(W > t) = pw * exp(-(c/S - lambda) t)
            let decay = c as f64 / s_ns - lambda_per_ns;
            (pw / 0.01).ln() / decay <= target_ns
        };
        if ok {
            return c;
        }
        c += 1;
    }
    max
}

struct Sim<'a> {
    sc: &'a Scenario,
    act: Actuator,
    law: Law,
    now: u64,
    queue: VecDeque<u64>,
    workers: Vec<Worker>,
    idle: Vec<usize>,
    /// (ready time, worker)
    starting: BinaryHeap<Reverse<(u64, usize)>>,
    /// Blocking: (end time, worker). CPU: (finish on the sharing clock as
    /// f64 bits, worker).
    running: BinaryHeap<Reverse<(u64, usize)>>,
    /// Processor-sharing clock: CPU work each running job has received.
    v: f64,
    cpu_busy: usize,
    // Lane counters.
    arrivals: u64,
    completions: u64,
    // Controller memory.
    target: usize,
    last_change: u64,
    last_dir: i32,
    prev: (u64, u64, u64, f64),
    s_est: f64,
    calm: u32,
    pid_prev_err: f64,
    pid_u: f64,
    /// Smoothed arrival rate, per ns (time constant `LAMBDA_TAU_NS`).
    lambda_avg: f64,
    /// Since when the target has stayed below the pool by the margin.
    low_since: Option<u64>,
    /// Arrivals per tick over the last `UP_WINDOW_NS` (for the fast-up
    /// rate: one short interval of Poisson arrivals is mostly noise).
    recent: VecDeque<f64>,
    /// How long the target must stay low before a shrink. Doubles each
    /// time the pool grows soon after shrinking (a flap), up to
    /// `MAX_HOLD_NS`; halves after `CALM_NS` without one.
    hold_ns: u64,
    last_shrink: Option<u64>,
    last_flap: u64,
    // Scoring.
    lat: Vec<(u64, u64)>,
    samples: Vec<(u64, usize)>,
    peak_cpu: usize,
}

impl<'a> Sim<'a> {
    fn live(&self) -> usize {
        self.workers
            .iter()
            .filter(|w| w.state != State::Gone && !w.retire)
            .count()
    }

    fn threads(&self) -> usize {
        self.workers
            .iter()
            .filter(|w| w.state != State::Gone)
            .count()
    }

    fn spawn(&mut self) {
        let id = self.workers.len();
        self.workers.push(Worker {
            state: State::Starting,
            retire: false,
            busy_done: 0,
            cpu_done: 0.0,
            job_start: 0,
            v_start: 0.0,
        });
        self.starting
            .push(Reverse((self.now + self.sc.spawn_ns, id)));
    }

    /// Advances the sharing clock to `t`.
    fn advance(&mut self, t: u64) {
        if self.cpu_busy > 0 {
            let rate = self.sc.host.capacity(self.cpu_busy) / self.cpu_busy as f64;
            self.v += (t - self.now) as f64 * rate;
        }
        self.now = t;
    }

    fn start_job(&mut self, w: usize, arrived: u64, woke: bool) {
        let delay = if woke { self.sc.wake_ns } else { 0 };
        self.lat.push((arrived, self.now + delay - arrived));
        let job = self.sc.job_ns();
        let wk = &mut self.workers[w];
        wk.state = State::Busy;
        wk.job_start = self.now;
        match self.sc.kind {
            Kind::Blocking => {
                self.running.push(Reverse((self.now + delay + job, w)));
            }
            Kind::Cpu => {
                wk.v_start = self.v;
                self.cpu_busy += 1;
                self.peak_cpu = self.peak_cpu.max(self.cpu_busy);
                let finish = self.v + job as f64 + delay as f64;
                self.running.push(Reverse((finish.to_bits(), w)));
            }
        }
    }

    fn next_run_time(&self) -> Option<u64> {
        let Reverse((k, _)) = *self.running.peek()?;
        Some(match self.sc.kind {
            Kind::Blocking => k,
            Kind::Cpu => {
                let rate = self.sc.host.capacity(self.cpu_busy) / self.cpu_busy as f64;
                let left = (f64::from_bits(k) - self.v).max(0.0);
                self.now + (left / rate).ceil() as u64
            }
        })
    }

    fn finish(&mut self, w: usize) {
        self.completions += 1;
        let job = self.sc.job_ns() as f64;
        let now = self.now;
        let wk = &mut self.workers[w];
        wk.busy_done += now - wk.job_start;
        if self.sc.kind == Kind::Cpu {
            wk.cpu_done += job;
            self.cpu_busy -= 1;
        }
        if wk.retire {
            wk.state = State::Gone;
            return;
        }
        if let Some(a) = self.queue.pop_front() {
            self.start_job(w, a, false);
        } else {
            self.workers[w].state = State::Idle { since: now };
            self.idle.push(w);
        }
    }

    fn ready(&mut self, w: usize) {
        if self.workers[w].retire {
            self.workers[w].state = State::Gone;
            return;
        }
        if let Some(a) = self.queue.pop_front() {
            self.start_job(w, a, false);
        } else {
            self.workers[w].state = State::Idle { since: self.now };
            self.idle.push(w);
        }
    }

    fn arrive(&mut self) {
        self.arrivals += 1;
        let now = self.now;
        while let Some(w) = self.idle.pop() {
            if self.workers[w].state == State::Gone {
                continue;
            }
            self.start_job(w, now, true);
            return;
        }
        self.queue.push_back(now);
        if let Law::Elastic { cap, .. } = self.law {
            let starting = self.starting.len();
            if self.threads() < cap && starting < self.queue.len() {
                self.spawn();
            }
        }
    }

    /// Totals of busy and CPU time across every worker so far.
    fn health(&self) -> (u64, f64) {
        let mut busy = 0u64;
        let mut cpu = 0f64;
        for w in &self.workers {
            busy += w.busy_done;
            cpu += w.cpu_done;
            if w.state == State::Busy {
                busy += self.now - w.job_start;
                if self.sc.kind == Kind::Cpu {
                    cpu += (self.v - w.v_start).max(0.0);
                }
            }
        }
        (busy, cpu)
    }

    fn tick(&mut self) {
        let live = self.live();
        let target = match self.law {
            Law::Fixed(_) => return,
            Law::Elastic { keep_alive_ns, .. } => {
                let now = self.now;
                for w in &mut self.workers {
                    if let State::Idle { since } = w.state
                        && now - since >= keep_alive_ns
                    {
                        w.state = State::Gone;
                    }
                }
                return;
            }
            _ => self.target_of(live),
        };
        // Jobs are waiting longer than the law tolerates: grow on any
        // shortfall, not only past the dead band.
        let oldest = self.queue.front().map_or(0, |a| self.now - a);
        let pressing = match self.law {
            Law::Model { p99_wait_ns, .. } => oldest > p99_wait_ns / 2,
            Law::Aimd { wait_ns } | Law::Pid { wait_ns, .. } => oldest > wait_ns / 2,
            Law::Fixed(_) | Law::Elastic { .. } => false,
        };
        self.apply(target.clamp(self.act.floor, self.act.cap), live, pressing);
    }

    fn target_of(&mut self, live: usize) -> usize {
        let dt = self.act.interval_ns as f64;
        let (busy, cpu) = self.health();
        let (pa, pc, pb, pcpu) = self.prev;
        let arr = (self.arrivals - pa) as f64;
        let done = (self.completions - pc) as f64;
        let dbusy = (busy - pb) as f64;
        let dcpu = cpu - pcpu;
        self.prev = (self.arrivals, self.completions, busy, cpu);
        if done > 0.0 {
            self.s_est = dbusy / done;
        }
        let depth = self.queue.len();
        let oldest = self.queue.front().map_or(0, |a| self.now - a) as f64;
        match self.law {
            Law::Model {
                p99_wait_ns,
                cpu_aware,
            } => {
                let s = if self.s_est > 0.0 {
                    self.s_est
                } else {
                    self.sc.job_ns() as f64
                };
                // Fast up, slow down: size for the larger of this
                // interval's rate and a smoothed rate, so a step is met at
                // once and a lull is not mistaken for the end of the load.
                let keep = (UP_WINDOW_NS / dt).ceil().max(1.0) as usize;
                self.recent.push_back(arr);
                while self.recent.len() > keep {
                    self.recent.pop_front();
                }
                let inst = self.recent.iter().sum::<f64>() / (self.recent.len() as f64 * dt);
                let alpha = dt / (dt + LAMBDA_TAU_NS);
                self.lambda_avg = alpha * inst + (1.0 - alpha) * self.lambda_avg;
                let lambda = inst.max(self.lambda_avg);
                let mut c = mmc_size(lambda, s, p99_wait_ns as f64, self.act.cap);
                // Drain the backlog within one interval: add workers only
                // for backlog the pool cannot clear in that time (rounding
                // up would add one for any queued job, which at a 5 ms
                // interval makes the pool chase every burst).
                c += (depth as f64 * s / dt).floor() as usize;
                // CPU-bound: each busy worker mostly runs (CPU time close
                // to busy time), or the pool as a whole already uses close
                // to every core. The second test matters: when workers
                // outnumber the hardware threads, each gets a smaller share,
                // so CPU time over busy time falls exactly when adding more
                // would hurt.
                let cores = self.sc.host.cores as f64;
                let cpu_bound = dbusy > 0.0 && (dcpu / dbusy > 0.8 || dcpu / dt >= 0.9 * cores);
                if cpu_aware && cpu_bound {
                    c = c.min(self.sc.host.threads as usize);
                }
                c
            }
            Law::Aimd { wait_ns } => {
                let util = if live > 0 {
                    dbusy / (live as f64 * dt)
                } else {
                    1.0
                };
                if oldest > wait_ns as f64 || depth > live {
                    self.calm = 0;
                    live + (live / 4).max(1)
                } else if util < 0.5 {
                    self.calm += 1;
                    if self.calm >= 4 {
                        self.calm = 0;
                        live - live / 4
                    } else {
                        live
                    }
                } else {
                    self.calm = 0;
                    live
                }
            }
            Law::Pid { wait_ns, kp, ki } => {
                // Error in units of the wait target; positive means too slow.
                let err = (oldest - wait_ns as f64) / wait_ns as f64;
                let err = err.clamp(-1.0, 20.0);
                let du = kp * (err - self.pid_prev_err) + ki * err;
                self.pid_prev_err = err;
                self.pid_u = (self.pid_u + du).clamp(self.act.floor as f64, self.act.cap as f64);
                self.pid_u.round() as usize
            }
            Law::Fixed(_) | Law::Elastic { .. } => live,
        }
    }

    fn apply(&mut self, target: usize, live: usize, pressing: bool) {
        let since = self.now - self.last_change;
        // Dead band: a prediction a worker or two above the pool, with no
        // job waiting long, is the estimate's noise; growing on it and
        // shrinking a second later is a reversal for nothing.
        let up_margin = ((live as f64 * 0.1).ceil() as usize).max(2);
        if self.now - self.last_flap >= CALM_NS && self.hold_ns > self.act.cooldown_ns {
            self.hold_ns = (self.hold_ns / 2).max(self.act.cooldown_ns);
            self.last_flap = self.now;
        }
        if target >= live + up_margin || (target > live && pressing) {
            self.low_since = None;
            if self.last_shrink.is_some_and(|t| self.now - t < FLAP_NS) {
                self.hold_ns = (self.hold_ns * 2).min(MAX_HOLD_NS);
                self.last_flap = self.now;
                self.last_shrink = None;
            }
            if self.last_dir < 0 && since < self.act.cooldown_ns {
                return;
            }
            let add = (target - live).min(self.act.max_add);
            for _ in 0..add {
                self.spawn();
            }
            self.target = live + add;
            self.last_dir = 1;
            self.last_change = self.now;
        } else if live > self.act.floor
            && live - target.min(live)
                >= ((live as f64 * self.act.hysteresis).ceil() as usize).max(2 * up_margin)
        {
            // Shrink only after the target has stayed low for a cooldown,
            // and never within a cooldown of growing.
            let low = *self.low_since.get_or_insert(self.now);
            if self.now - low < self.hold_ns || (self.last_dir > 0 && since < self.act.cooldown_ns)
            {
                return;
            }
            // Retire down to the top of the dead band, not to the target
            // itself, so the next small rise in the estimate does not make
            // the pool grow straight back.
            let keep = (target + up_margin).max(self.act.floor);
            if keep >= live {
                return;
            }
            let n = (live - keep).min(self.act.max_retire);
            let mut left = n;
            // Idle workers leave at once; busy ones after their job.
            while left > 0 {
                if let Some(w) = self.idle.pop() {
                    if self.workers[w].state == State::Gone {
                        continue;
                    }
                    self.workers[w].state = State::Gone;
                    left -= 1;
                } else {
                    break;
                }
            }
            for w in self.workers.iter_mut().rev() {
                if left == 0 {
                    break;
                }
                if matches!(w.state, State::Busy | State::Starting) && !w.retire {
                    w.retire = true;
                    left -= 1;
                }
            }
            self.target = live - n;
            self.last_shrink = Some(self.now);
            self.last_dir = -1;
            self.last_change = self.now;
        } else {
            self.low_since = None;
            self.target = live;
        }
    }
}

pub fn run(sc: &Scenario, law: Law, act: Actuator) -> Outcome {
    let mut sim = Sim {
        sc,
        act,
        law,
        now: 0,
        queue: VecDeque::new(),
        workers: Vec::new(),
        idle: Vec::new(),
        starting: BinaryHeap::new(),
        running: BinaryHeap::new(),
        v: 0.0,
        cpu_busy: 0,
        arrivals: 0,
        completions: 0,
        target: 0,
        last_change: 0,
        last_dir: 0,
        prev: (0, 0, 0, 0.0),
        s_est: 0.0,
        calm: 0,
        pid_prev_err: 0.0,
        pid_u: act.floor as f64,
        lambda_avg: 0.0,
        low_since: None,
        recent: VecDeque::new(),
        hold_ns: act.cooldown_ns,
        last_shrink: None,
        last_flap: 0,
        lat: Vec::new(),
        samples: Vec::new(),
        peak_cpu: 0,
    };
    let initial = match law {
        Law::Fixed(n) => n,
        Law::Elastic { .. } => 0,
        _ => act.floor,
    };
    for _ in 0..initial {
        sim.spawn();
    }
    sim.target = initial;
    let mut rng = Rng(sc.seed | 1);
    let end = sc.end_ns();
    let mut next_arrival = 0u64;
    let mut next_tick = act.interval_ns;
    let mut next_sample = 0u64;
    // Elastic retires on its own clock; give it a 100 ms housekeeping tick.
    if matches!(law, Law::Elastic { .. }) {
        next_tick = 100_000_000;
    }
    loop {
        let t_run = sim.next_run_time().unwrap_or(u64::MAX);
        let t_ready = sim.starting.peek().map_or(u64::MAX, |r| r.0.0);
        let t_arr = if next_arrival < end {
            next_arrival
        } else {
            u64::MAX
        };
        let t = t_run
            .min(t_ready)
            .min(t_arr)
            .min(next_tick)
            .min(next_sample);
        if t >= end && t_run == u64::MAX && t_ready == u64::MAX {
            break;
        }
        if t > end + 60_000_000_000 {
            break;
        }
        sim.advance(t.max(sim.now));
        if t == next_sample {
            sim.samples.push((t, sim.threads()));
            next_sample += 100_000_000;
            if t >= end {
                next_sample = u64::MAX;
            }
        } else if t == t_ready {
            let Reverse((_, w)) = sim.starting.pop().expect("peeked");
            sim.ready(w);
        } else if t == t_run {
            let Reverse((_, w)) = sim.running.pop().expect("peeked");
            sim.finish(w);
        } else if t == t_arr {
            sim.arrive();
            let rate = sc.rate_at(sim.now);
            let gap = if sc.poisson {
                -(1.0 - rng.next_f64()).ln() / rate
            } else {
                1.0 / rate
            };
            next_arrival = sim.now + (gap * 1e9).max(1.0) as u64;
        } else {
            sim.tick();
            next_tick += if matches!(law, Law::Elastic { .. }) {
                100_000_000
            } else {
                act.interval_ns
            };
            if t >= end {
                next_tick = u64::MAX;
            }
        }
    }
    score(sc, &sim)
}

fn score(sc: &Scenario, sim: &Sim) -> Outcome {
    let (b, s) = (sc.base_ns, sc.step_ns);
    let windows = s.div_ceil(1_000_000_000) as usize;
    let mut per: Vec<Vec<u64>> = vec![Vec::new(); windows];
    let mut step: Vec<u64> = Vec::new();
    for &(at, lat) in &sim.lat {
        if at >= b && at < b + s {
            let lat = lat.max(1);
            step.push(lat);
            per[(((at - b) / 1_000_000_000) as usize).min(windows - 1)].push(lat);
        }
    }
    fn p99(v: &mut [u64]) -> u64 {
        if v.is_empty() {
            return 0;
        }
        v.sort_unstable();
        v[((v.len() as f64 * 0.99).ceil() as usize).clamp(1, v.len()) - 1]
    }
    let step_p99 = p99(&mut step);
    let tail_from = windows * 2 / 3;
    let mut tail: Vec<u64> = per[tail_from..].iter().flatten().copied().collect();
    let tail_p99 = p99(&mut tail);
    let target = ((tail_p99 as f64 * 1.2) as u64).max(tail_p99 + 1_000_000);
    let mut settle = windows;
    for w in (0..windows).rev() {
        let mut v = per[w].clone();
        if !v.is_empty() && p99(&mut v) > target {
            break;
        }
        settle = w;
    }
    let baseline = sim
        .samples
        .iter()
        .filter(|(t, _)| *t < b)
        .map(|x| x.1)
        .max()
        .unwrap_or(0);
    let peak = sim.samples.iter().map(|x| x.1).max().unwrap_or(0);
    let retire = sim
        .samples
        .iter()
        .filter(|(t, _)| *t >= b + s)
        .find(|(_, n)| *n <= baseline + 2)
        .map(|(t, _)| (t - (b + s)) as f64 / 1e9);
    let mut rev = 0;
    let mut dir = 0i32;
    for pair in sim.samples.windows(2) {
        let d = (pair[1].1 as i64 - pair[0].1 as i64).signum() as i32;
        if d != 0 {
            if dir != 0 && d != dir {
                rev += 1;
            }
            dir = d;
        }
    }
    Outcome {
        step_p99_ns: step_p99,
        settle_s: settle as f64,
        retire_s: retire,
        reversals: rev,
        peak_workers: peak,
        peak_cpu_jobs: sim.peak_cpu,
        jobs: sim.lat.len() as u64,
    }
}

/// The laws compared by the I-21 suite, with their first-guess parameters.
pub fn laws(kind: Kind) -> Vec<Law> {
    let wait = match kind {
        Kind::Blocking => 1_000_000,
        Kind::Cpu => 200_000,
    };
    vec![
        Law::Model {
            p99_wait_ns: wait,
            cpu_aware: true,
        },
        // A tight target: headroom bought with idle workers instead of a
        // reaction on the submit path.
        Law::Model {
            p99_wait_ns: 50_000,
            cpu_aware: true,
        },
        Law::Model {
            p99_wait_ns: wait,
            cpu_aware: false,
        },
        Law::Aimd { wait_ns: wait },
        Law::Pid {
            wait_ns: wait,
            kp: 2.0,
            ki: 1.0,
        },
        Law::Elastic {
            keep_alive_ns: 10_000_000_000,
            cap: 512,
        },
    ]
}

/// The fixed sizes W-12's best-fixed grid tries (stress::w12_best_fixed).
pub fn fixed_grid(kind: Kind) -> &'static [usize] {
    match kind {
        Kind::Blocking => &[16, 24, 32, 48, 64, 96, 128],
        Kind::Cpu => &[8, 12, 16, 24, 32],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quick(kind: Kind) -> Scenario {
        Scenario::w12(kind, true, false, 1)
    }

    #[test]
    fn every_job_runs_once() {
        for kind in [Kind::Blocking, Kind::Cpu] {
            let sc = quick(kind);
            let want = (sc.base_rate * 2.0 + sc.base_rate * 10.0 * 6.0 + sc.base_rate * 4.0) as u64;
            for law in laws(kind).into_iter().chain([Law::Fixed(16)]) {
                let o = run(&sc, law, Actuator::default_for(kind));
                // Paced arrivals: the count matches the rate schedule to
                // within the rounding of the gaps.
                let diff = o.jobs.abs_diff(want);
                assert!(
                    diff * 1000 < want,
                    "{} ran {} of {want}",
                    law.name(),
                    o.jobs
                );
            }
        }
    }

    /// A fixed pool far larger than the load never queues: p99 is the wake
    /// time alone.
    #[test]
    fn oversized_pool_only_waits_for_the_wake() {
        let sc = quick(Kind::Blocking);
        let o = run(&sc, Law::Fixed(128), Actuator::default_for(Kind::Blocking));
        assert_eq!(o.step_p99_ns, sc.wake_ns);
    }

    /// Too few blocking workers for the step: the queue grows without bound
    /// and p99 is far past the job time.
    #[test]
    fn undersized_pool_queues() {
        let sc = quick(Kind::Blocking);
        let o = run(&sc, Law::Fixed(8), Actuator::default_for(Kind::Blocking));
        assert!(o.step_p99_ns > 100_000_000, "{}", o.step_p99_ns);
    }

    #[test]
    fn erlang_c_matches_known_values() {
        // M/M/1: P(wait) = rho.
        assert!((erlang_c(1, 0.5) - 0.5).abs() < 1e-12);
        // c = 2, a = 1: P(wait) = 1/3.
        assert!((erlang_c(2, 1.0) - 1.0 / 3.0).abs() < 1e-12);
    }

    #[test]
    fn deterministic() {
        let sc = Scenario::w12(Kind::Cpu, true, true, 7);
        let a = run(&sc, laws(Kind::Cpu)[0], Actuator::default_for(Kind::Cpu));
        let b = run(&sc, laws(Kind::Cpu)[0], Actuator::default_for(Kind::Cpu));
        assert_eq!(a.step_p99_ns, b.step_p99_ns);
        assert_eq!(a.reversals, b.reversals);
    }
}
