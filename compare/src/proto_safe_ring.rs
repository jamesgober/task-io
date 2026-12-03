//! Experiment I-48 (dev/RESEARCH.md): a job ring with no `unsafe`. task-io's
//! jobs are plain data (an id, a handler index, an attempt count, a lane,
//! payload bytes), so a ring cell can hold them as `AtomicU64` words written
//! with relaxed stores and published by the cell's sequence number (release
//! and acquire), instead of an `UnsafeCell` written through a raw pointer.
//! On x86-64 and AArch64 a relaxed atomic store or load of a word is a plain
//! move, so the hypothesis is that it costs nothing measurable, and the hot
//! path then needs no `unsafe` at all.
//!
//! Both rings below are Vyukov's bounded MPMC protocol, line for line the
//! same, moving 88-byte jobs (11 words); they differ only in the cell.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

pub const WORDS: usize = 11;
pub type Job = [u64; WORDS];

#[repr(align(64))]
struct Padded<T>(T);

struct SafeCell {
    seq: AtomicUsize,
    words: [AtomicU64; WORDS],
}

/// The ring with atomic-word cells: no `unsafe`.
pub struct SafeRing {
    cells: Box<[SafeCell]>,
    mask: usize,
    head: Padded<AtomicUsize>,
    tail: Padded<AtomicUsize>,
}

impl SafeRing {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(2).next_power_of_two();
        Self {
            cells: (0..cap)
                .map(|i| SafeCell {
                    seq: AtomicUsize::new(i),
                    words: std::array::from_fn(|_| AtomicU64::new(0)),
                })
                .collect(),
            mask: cap - 1,
            head: Padded(AtomicUsize::new(0)),
            tail: Padded(AtomicUsize::new(0)),
        }
    }

    pub fn push(&self, job: &Job) -> bool {
        let mut pos = self.tail.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            let diff = seq as isize - pos as isize;
            if diff == 0 {
                match self.tail.0.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        for (w, v) in cell.words.iter().zip(job) {
                            w.store(*v, Ordering::Relaxed);
                        }
                        cell.seq.store(pos + 1, Ordering::Release);
                        return true;
                    }
                    Err(p) => pos = p,
                }
            } else if diff < 0 {
                return false;
            } else {
                pos = self.tail.0.load(Ordering::Relaxed);
            }
        }
    }

    pub fn pop(&self) -> Option<Job> {
        let mut pos = self.head.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            let diff = seq as isize - (pos + 1) as isize;
            if diff == 0 {
                match self.head.0.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let job: Job =
                            std::array::from_fn(|i| cell.words[i].load(Ordering::Relaxed));
                        cell.seq.store(pos + self.mask + 1, Ordering::Release);
                        return Some(job);
                    }
                    Err(p) => pos = p,
                }
            } else if diff < 0 {
                return None;
            } else {
                pos = self.head.0.load(Ordering::Relaxed);
            }
        }
    }
}

struct RawCell {
    seq: AtomicUsize,
    job: UnsafeCell<MaybeUninit<Job>>,
}

/// The same ring with `UnsafeCell` cells, as `proto-ring` has.
pub struct RawRing {
    cells: Box<[RawCell]>,
    mask: usize,
    head: Padded<AtomicUsize>,
    tail: Padded<AtomicUsize>,
}

// SAFETY: a cell's `job` is touched only by the thread that won the CAS on
// its position, and `seq` orders the handoff (Vyukov's protocol).
unsafe impl Sync for RawRing {}

impl RawRing {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(2).next_power_of_two();
        Self {
            cells: (0..cap)
                .map(|i| RawCell {
                    seq: AtomicUsize::new(i),
                    job: UnsafeCell::new(MaybeUninit::uninit()),
                })
                .collect(),
            mask: cap - 1,
            head: Padded(AtomicUsize::new(0)),
            tail: Padded(AtomicUsize::new(0)),
        }
    }

    pub fn push(&self, job: &Job) -> bool {
        let mut pos = self.tail.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            let diff = seq as isize - pos as isize;
            if diff == 0 {
                match self.tail.0.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: winning the CAS gives this thread the cell
                        // until `seq` is published below.
                        unsafe { (*cell.job.get()).write(*job) };
                        cell.seq.store(pos + 1, Ordering::Release);
                        return true;
                    }
                    Err(p) => pos = p,
                }
            } else if diff < 0 {
                return false;
            } else {
                pos = self.tail.0.load(Ordering::Relaxed);
            }
        }
    }

    pub fn pop(&self) -> Option<Job> {
        let mut pos = self.head.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            let diff = seq as isize - (pos + 1) as isize;
            if diff == 0 {
                match self.head.0.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: winning the CAS gives this thread the cell,
                        // which the push published before its `seq` store.
                        let job = unsafe { (*cell.job.get()).assume_init_read() };
                        cell.seq.store(pos + self.mask + 1, Ordering::Release);
                        return Some(job);
                    }
                    Err(p) => pos = p,
                }
            } else if diff < 0 {
                return None;
            } else {
                pos = self.head.0.load(Ordering::Relaxed);
            }
        }
    }
}

pub trait JobRing: Sync {
    fn push(&self, job: &Job) -> bool;
    fn pop(&self) -> Option<Job>;
}
impl JobRing for SafeRing {
    fn push(&self, job: &Job) -> bool {
        SafeRing::push(self, job)
    }
    fn pop(&self) -> Option<Job> {
        SafeRing::pop(self)
    }
}
impl JobRing for RawRing {
    fn push(&self, job: &Job) -> bool {
        RawRing::push(self, job)
    }
    fn pop(&self) -> Option<Job> {
        RawRing::pop(self)
    }
}

/// ns per job: `producers` threads push `n` jobs in all, `consumers` pop
/// them, through a ring of `capacity`. With 0 consumers it is push then pop
/// on one thread.
pub fn time<R: JobRing>(ring: &R, producers: usize, consumers: usize, n: usize) -> f64 {
    let job: Job = std::array::from_fn(|i| i as u64 * 0x9e37_79b9);
    if consumers == 0 {
        let t = Instant::now();
        let mut sum = 0u64;
        for i in 0..n {
            let mut j = job;
            j[0] = i as u64;
            while !ring.push(std::hint::black_box(&j)) {}
            if let Some(x) = ring.pop() {
                sum = sum.wrapping_add(x[0] ^ x[10]);
            }
        }
        std::hint::black_box(sum);
        return t.elapsed().as_nanos() as f64 / n as f64;
    }
    let each = n / producers;
    let total = each * producers;
    let taken = AtomicUsize::new(0);
    let t = Instant::now();
    std::thread::scope(|s| {
        for p in 0..producers {
            s.spawn(move || {
                for i in 0..each {
                    let mut j = job;
                    j[0] = (p * each + i) as u64;
                    while !ring.push(&j) {
                        std::hint::spin_loop();
                    }
                }
            });
        }
        for _ in 0..consumers {
            let taken = &taken;
            s.spawn(move || {
                let mut sum = 0u64;
                while taken.load(Ordering::Relaxed) < total {
                    if let Some(x) = ring.pop() {
                        sum = sum.wrapping_add(x[0] ^ x[10]);
                        taken.fetch_add(1, Ordering::Relaxed);
                    } else {
                        std::hint::spin_loop();
                    }
                }
                std::hint::black_box(sum);
            });
        }
    });
    t.elapsed().as_nanos() as f64 / total as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_job_arrives_once<R: JobRing>(ring: &R) {
        let n = 200_000usize;
        let seen: Vec<AtomicU64> = (0..n).map(|_| AtomicU64::new(0)).collect();
        let taken = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for p in 0..4 {
                s.spawn(move || {
                    for i in (p..n).step_by(4) {
                        let mut j = [0u64; WORDS];
                        j[0] = i as u64;
                        j[10] = !(i as u64);
                        while !ring.push(&j) {
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            for _ in 0..4 {
                let (seen, taken) = (&seen, &taken);
                s.spawn(move || {
                    while taken.load(Ordering::Relaxed) < n {
                        if let Some(j) = ring.pop() {
                            assert_eq!(j[10], !j[0], "a job's words were torn");
                            assert_eq!(
                                seen[j[0] as usize].fetch_add(1, Ordering::Relaxed),
                                0,
                                "job {} twice",
                                j[0]
                            );
                            taken.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert!(seen.iter().all(|c| c.load(Ordering::Relaxed) == 1));
    }

    #[test]
    fn safe_ring_delivers_every_job_whole_and_once() {
        every_job_arrives_once(&SafeRing::new(1024));
    }

    #[test]
    fn raw_ring_delivers_every_job_whole_and_once() {
        every_job_arrives_once(&RawRing::new(1024));
    }

    #[test]
    fn full_and_empty() {
        let r = SafeRing::new(2);
        assert!(r.pop().is_none());
        assert!(r.push(&[1; WORDS]) && r.push(&[2; WORDS]));
        assert!(!r.push(&[3; WORDS]), "pushed past capacity");
        assert_eq!(r.pop(), Some([1; WORDS]));
        assert_eq!(r.pop(), Some([2; WORDS]));
        assert!(r.pop().is_none());
    }
}
