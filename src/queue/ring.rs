//! A bounded multi-producer, multi-consumer ring of jobs (Dmitry Vyukov's
//! bounded MPMC queue). Each cell holds its job as `W` atomic words, written
//! with relaxed stores and published by the cell's sequence number with a
//! release store that the reader's acquire load pairs with (PLAN D-037,
//! RESEARCH I-48): no `unsafe`, no lock, no allocation after construction.
//!
//! A cell's sequence number says whose turn it is. For position `pos`:
//! `seq == pos` means the cell is free for the producer that claims `pos`;
//! `seq == pos + 1` means it holds a job for the consumer that claims `pos`;
//! after that consumer reads it, `seq == pos + capacity`, free for the
//! producer one lap later. A producer or consumer claims a position with a
//! compare-and-swap on the tail or head, so each cell has one owner at a
//! time, and the owner's word stores happen before its release of `seq`,
//! which happens before the next owner's acquire load of it.

use crate::queue::sync::{AtomicU64, AtomicUsize, Ordering};

/// Keeps the head and tail on separate cache lines.
#[repr(align(128))]
struct Padded<T>(T);

struct Cell<const W: usize> {
    seq: AtomicUsize,
    words: [AtomicU64; W],
}

/// A bounded ring of `W`-word jobs.
pub(crate) struct Ring<const W: usize> {
    cells: Box<[Cell<W>]>,
    mask: usize,
    head: Padded<AtomicUsize>,
    tail: Padded<AtomicUsize>,
}

impl<const W: usize> Ring<W> {
    /// A ring with room for at least `capacity` jobs (rounded up to a power
    /// of two, and never below 2: with one cell, a freed cell's sequence
    /// would equal a published one's, and a push could overwrite an unread
    /// job).
    pub(crate) fn new(capacity: usize) -> Self {
        let cap = capacity.max(2).next_power_of_two();
        Ring {
            cells: (0..cap)
                .map(|i| Cell {
                    seq: AtomicUsize::new(i),
                    words: std::array::from_fn(|_| AtomicU64::new(0)),
                })
                .collect(),
            mask: cap - 1,
            head: Padded(AtomicUsize::new(0)),
            tail: Padded(AtomicUsize::new(0)),
        }
    }

    /// The number of jobs it holds when full.
    pub(crate) fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Adds a job, or returns `false` if the ring is full.
    pub(crate) fn push(&self, job: &[u64; W]) -> bool {
        self.push_at(job).is_some()
    }

    /// As [`push`](Self::push), returning the position the job took (it
    /// counts every push since the ring was made, wrapping).
    pub(crate) fn push_at(&self, job: &[u64; W]) -> Option<usize> {
        let mut pos = self.tail.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            match seq.wrapping_sub(pos) as isize {
                0 => match self.tail.0.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        for (w, v) in cell.words.iter().zip(job) {
                            w.store(*v, Ordering::Relaxed);
                        }
                        cell.seq.store(pos.wrapping_add(1), Ordering::Release);
                        return Some(pos);
                    }
                    Err(p) => pos = p,
                },
                // The cell still holds the job from one lap ago: full.
                d if d < 0 => return None,
                // Another producer took `pos`; catch up.
                _ => pos = self.tail.0.load(Ordering::Relaxed),
            }
        }
    }

    /// Takes the oldest job, or `None` if the ring is empty.
    pub(crate) fn pop(&self) -> Option<[u64; W]> {
        let mut pos = self.head.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[pos & self.mask];
            let seq = cell.seq.load(Ordering::Acquire);
            match seq.wrapping_sub(pos.wrapping_add(1)) as isize {
                0 => match self.head.0.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let job = std::array::from_fn(|i| cell.words[i].load(Ordering::Relaxed));
                        cell.seq
                            .store(pos.wrapping_add(self.mask + 1), Ordering::Release);
                        return Some(job);
                    }
                    Err(p) => pos = p,
                },
                // No job published at `pos` yet: empty.
                d if d < 0 => return None,
                // Another consumer took `pos`; catch up.
                _ => pos = self.head.0.load(Ordering::Relaxed),
            }
        }
    }

    /// True when the oldest job is published, so a pop would take it. For a
    /// ring with one consumer, called by that consumer: unlike
    /// [`is_empty`](Self::is_empty), a push that has claimed its cell but
    /// not yet published the job does not count, so the consumer never
    /// waits on it here; that producer checks for a sleeping consumer after
    /// it publishes (the intake's wake protocol).
    pub(crate) fn next_is_ready(&self) -> bool {
        let pos = self.head.0.load(Ordering::Relaxed);
        self.cells[pos & self.mask].seq.load(Ordering::SeqCst) == pos.wrapping_add(1)
    }

    /// True when no job is waiting. A hint: it can change at once.
    pub(crate) fn is_empty(&self) -> bool {
        let head = self.head.0.load(Ordering::SeqCst);
        let tail = self.tail.0.load(Ordering::SeqCst);
        tail.wrapping_sub(head) as isize <= 0
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64 as StdU64;

    #[test]
    fn jobs_come_out_in_order_and_the_ring_refuses_when_full() {
        let r: Ring<3> = Ring::new(3);
        assert_eq!(r.capacity(), 4);
        assert!(r.is_empty());
        assert_eq!(r.pop(), None);
        for i in 0..4u64 {
            assert!(r.push(&[i, i + 1, i + 2]));
        }
        assert!(!r.push(&[9; 3]), "pushed past capacity");
        assert!(!r.is_empty());
        for i in 0..4u64 {
            assert_eq!(r.pop(), Some([i, i + 1, i + 2]));
        }
        assert_eq!(r.pop(), None);
        // Positions wrap over many laps.
        for lap in 0..1_000u64 {
            assert!(r.push(&[lap, 0, !lap]));
            assert_eq!(r.pop(), Some([lap, 0, !lap]));
        }
    }

    #[test]
    fn a_capacity_of_one_still_gets_two_cells() {
        let r: Ring<1> = Ring::new(1);
        assert_eq!(r.capacity(), 2);
        assert!(r.push(&[1]) && r.push(&[2]) && !r.push(&[3]));
    }

    #[test]
    fn every_job_arrives_once_and_whole_under_contention() {
        // Miri runs every thread on one interpreted core; a smaller count
        // still crosses the 64-cell ring many times.
        let n = if cfg!(miri) { 2_000 } else { 100_000 };
        let r: Ring<4> = Ring::new(64);
        let seen: Vec<StdU64> = (0..n).map(|_| StdU64::new(0)).collect();
        let taken = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|s| {
            for p in 0..4 {
                let r = &r;
                s.spawn(move || {
                    for i in (p..n).step_by(4) {
                        let i = i as u64;
                        while !r.push(&[i, !i, i ^ 0x5555, i]) {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            for _ in 0..4 {
                let (r, seen, taken) = (&r, &seen, &taken);
                s.spawn(move || {
                    while taken.load(std::sync::atomic::Ordering::Relaxed) < n {
                        match r.pop() {
                            Some([a, b, c, d]) => {
                                assert!(b == !a && c == a ^ 0x5555 && d == a, "torn job");
                                let prev = seen[a as usize]
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                assert_eq!(prev, 0, "job {a} twice");
                                taken.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                            None => std::thread::yield_now(),
                        }
                    }
                });
            }
        });
        assert!(
            seen.iter()
                .all(|c| c.load(std::sync::atomic::Ordering::Relaxed) == 1)
        );
    }
}

#[cfg(all(test, not(loom)))]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::collections::VecDeque;

    fn config() -> ProptestConfig {
        ProptestConfig {
            // Miri interprets every step; fewer cases still cover laps.
            cases: if cfg!(miri) { 16 } else { 1_024 },
            failure_persistence: if cfg!(miri) {
                None
            } else {
                ProptestConfig::default().failure_persistence
            },
            ..ProptestConfig::default()
        }
    }

    proptest! {
        #![proptest_config(config())]

        /// Any sequence of pushes and pops on one thread matches a bounded
        /// FIFO model: same refusals, same jobs in the same order, same
        /// emptiness, over many laps of the cells.
        #[test]
        fn matches_a_bounded_fifo(
            want in 1usize..=9,
            ops in proptest::collection::vec(proptest::option::of(any::<u64>()), 0..400),
        ) {
            let r: Ring<2> = Ring::new(want);
            let cap = r.capacity();
            prop_assert!(cap >= want.max(2) && cap.is_power_of_two());
            let mut model: VecDeque<u64> = VecDeque::with_capacity(cap);
            for op in ops {
                match op {
                    Some(v) => {
                        let fits = model.len() < cap;
                        prop_assert_eq!(r.push(&[v, !v]), fits);
                        if fits {
                            model.push_back(v);
                        }
                    }
                    None => {
                        let got = r.pop().map(|[a, b]| {
                            assert_eq!(b, !a, "torn job");
                            a
                        });
                        prop_assert_eq!(got, model.pop_front());
                    }
                }
                prop_assert_eq!(r.is_empty(), model.is_empty());
            }
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    //! Every interleaving of push and pop within loom's preemption bound:
    //! every job a push accepted comes out exactly once and whole.
    //!
    //! Each thread does a fixed number of operations and never waits for
    //! another (a refused push is recorded; an empty pop moves on), because
    //! loom cannot bound a thread that spins until another makes progress.
    //! After the threads join, the main thread drains what is left.
    //!
    //! The models catch a weak publish: with the producer's release store of
    //! `seq` made relaxed, the three multi-thread exchanges fail on a torn job.

    use super::*;
    use loom::sync::Arc;
    use loom::thread;

    fn model(bound: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        if b.preemption_bound.is_none() {
            b.preemption_bound = Some(bound);
        }
        b.check(f);
    }

    /// Takes a job apart, checking its two words belong together.
    fn whole(job: [u64; 2]) -> u64 {
        assert_eq!(job[1], !job[0], "torn job");
        job[0]
    }

    /// `producers` threads offer `per` distinct jobs each (once each), and
    /// `consumers` threads pop `pops` times each, all at once.
    fn exchange(ring: Ring<2>, producers: u64, per: u64, consumers: usize, pops: usize) {
        assert_eq!(ring.capacity(), 2);
        let ring = Arc::new(ring);
        let pushers: Vec<_> = (0..producers)
            .map(|p| {
                let ring = ring.clone();
                thread::spawn(move || {
                    (0..per)
                        .map(|k| p * per + k + 1)
                        .filter(|&v| ring.push(&[v, !v]))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let poppers: Vec<_> = (0..consumers)
            .map(|_| {
                let ring = ring.clone();
                thread::spawn(move || {
                    (0..pops)
                        .filter_map(|_| ring.pop().map(whole))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut accepted: Vec<u64> = pushers
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        let mut out: Vec<u64> = poppers
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        while let Some(job) = ring.pop() {
            out.push(whole(job));
        }
        assert!(ring.is_empty(), "drained but not empty");
        accepted.sort_unstable();
        out.sort_unstable();
        assert_eq!(out, accepted, "lost or duplicated");
    }

    #[test]
    fn two_producers_two_consumers() {
        model(3, || exchange(Ring::new(2), 2, 1, 2, 1));
    }

    #[test]
    fn wraps_around_and_refuses_when_full() {
        // Three jobs offered to two cells while a consumer pops: cells are
        // reused, and a push may be refused.
        model(3, || exchange(Ring::new(2), 1, 3, 1, 2));
    }

    #[test]
    fn two_producers_one_consumer_full_ring() {
        model(2, || exchange(Ring::new(2), 2, 2, 1, 2));
    }

    /// One producer and one consumer, unbounded: three jobs through two
    /// cells come out in order.
    #[test]
    fn one_producer_keeps_its_order_across_a_lap() {
        loom::model(|| {
            let r = Arc::new(Ring::<1>::new(2));
            let p = {
                let r = r.clone();
                thread::spawn(move || (1..=3u64).filter(|&i| r.push(&[i])).collect::<Vec<_>>())
            };
            let mut got: Vec<u64> = (0..3).filter_map(|_| r.pop().map(|[v]| v)).collect();
            let accepted = p.join().unwrap();
            while let Some([v]) = r.pop() {
                got.push(v);
            }
            assert_eq!(got, accepted, "lost, duplicated, or out of order");
        });
    }
}
