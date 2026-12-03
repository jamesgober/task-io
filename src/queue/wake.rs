//! Waking idle workers: no job is left waiting while every worker sleeps, and
//! a submit wakes at most one worker (ARCHITECTURE 4).
//!
//! A worker with nothing to do sets its bit in the idle mask, fences, checks
//! the queue once more, and parks. A submitter publishes its job, fences, and
//! if any worker is idle and none is already searching, takes the searching
//! count and wakes one. Both sides use sequentially consistent fences, so
//! either the worker's re-check sees the job or the submitter sees the
//! worker's bit (the store-buffer pattern). A woken worker holds the
//! searching count until it finds a job, then hands the search on (so a
//! second job wakes a second worker); if it finds none it gives the count
//! back, fences, and checks again.
//!
//! The adaptive spin of D-030 is the same state: a worker about to go idle
//! may take the searching count from 0 and poll the queue for a while before
//! announcing itself, so submits skip their wake while it spins. Finding a
//! job hands the search on; giving up gives it back and re-checks, exactly
//! as a woken worker does.
//!
//! This is the protocol `compare/models` checks with loom (the lost wakeup
//! found on 2026-10-19 is fixed here as there); the models below run this
//! code itself.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "used by the pool's workers, which land in a later change"
    )
)]

use crate::queue::sync::{
    AtomicU64, AtomicUsize, Mutex, MutexGuard, Ordering, Thread, current, fence, park,
};

/// The idle mask, the searching count, and the parked threads of one pool.
pub(crate) struct Wake {
    /// One bit per worker slot: set while the worker is idle or parked.
    idle: Box<[AtomicU64]>,
    /// At least the number of bits set (raised before a bit is set, lowered
    /// after it is cleared), so a submit reads one word, whatever the number
    /// of slots.
    idle_n: AtomicUsize,
    /// Workers searching for work: woken and not yet holding a job, or
    /// spinning. A submit wakes no one while this is not 0.
    searching: AtomicUsize,
    /// The thread in each slot, for `unpark`.
    threads: Box<[Mutex<Option<Thread>>]>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while this lock is held, so it is never poisoned; if it
    // were, the value inside is still a valid `Option<Thread>`.
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

impl Wake {
    /// Room for `slots` workers (at least 1).
    pub(crate) fn new(slots: usize) -> Self {
        let slots = slots.max(1);
        Wake {
            idle: (0..slots.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            idle_n: AtomicUsize::new(0),
            searching: AtomicUsize::new(0),
            threads: (0..slots).map(|_| Mutex::new(None)).collect(),
        }
    }

    /// Call after publishing a job: wakes one idle worker unless one is
    /// already searching. With no worker idle it costs a fence and a load.
    pub(crate) fn notify(&self) {
        fence(Ordering::SeqCst);
        if self.idle_n.load(Ordering::Relaxed) == 0 {
            return;
        }
        if self
            .searching
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
            && !self.wake_one()
        {
            self.searching.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Unparks every worker (for shutdown): each re-checks its stop flag.
    pub(crate) fn unpark_all(&self) {
        for t in self.threads.iter() {
            if let Some(t) = lock(t).as_ref() {
                t.unpark();
            }
        }
    }

    /// Clears one idle bit and unparks its worker, which then holds the
    /// searching count. False if no worker is idle.
    fn wake_one(&self) -> bool {
        for (w, word) in self.idle.iter().enumerate() {
            let mut bits = word.load(Ordering::SeqCst);
            while bits != 0 {
                let bit = bits.trailing_zeros();
                match word.compare_exchange(
                    bits,
                    bits & !(1u64 << bit),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        self.idle_n.fetch_sub(1, Ordering::SeqCst);
                        if let Some(t) = self.threads.get(w * 64 + bit as usize) {
                            if let Some(t) = lock(t).as_ref() {
                                t.unpark();
                            }
                        }
                        return true;
                    }
                    Err(v) => bits = v,
                }
            }
        }
        false
    }

    /// Gives back a searching count, then wakes another worker if work is
    /// waiting (`has_work` is read after the fence).
    fn stop_searching(&self, has_work: impl FnOnce() -> bool) {
        self.searching.fetch_sub(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if has_work() {
            self.notify();
        }
    }
}

/// One worker's side of the protocol. Created on the worker's own thread;
/// dropping it (when the worker leaves, or unwinds) clears its bit and gives
/// back any searching count it holds, so a worker that leaves never takes
/// the pool's wakeups with it.
pub(crate) struct Waiter<'w> {
    wake: &'w Wake,
    slot: usize,
    /// Our bit was set by us and not yet cleared by us.
    announced: bool,
    /// We hold one searching count.
    searching: bool,
}

impl<'w> Waiter<'w> {
    /// Takes `slot` for the calling thread, or `None` if the slot is out of
    /// range or already taken.
    pub(crate) fn new(wake: &'w Wake, slot: usize) -> Option<Self> {
        let mut t = lock(wake.threads.get(slot)?);
        if t.is_some() {
            return None;
        }
        *t = Some(current());
        drop(t);
        Some(Waiter {
            wake,
            slot,
            announced: false,
            searching: false,
        })
    }

    /// Call after taking a job: a searching worker hands the search on, so
    /// the next job can wake another worker.
    pub(crate) fn took(&mut self, has_work: impl FnOnce() -> bool) {
        if self.searching {
            self.searching = false;
            self.wake.stop_searching(has_work);
        }
    }

    /// Before going idle: takes the searching count if no one holds it, so
    /// the caller may poll the queue for a while (D-030) without submits
    /// waking anyone. True if the caller may spin. After spinning, call
    /// [`took`](Self::took) on a job or [`idle`](Self::idle) on none.
    pub(crate) fn try_spin(&mut self) -> bool {
        if !self.searching
            && self
                .wake
                .searching
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
        {
            self.searching = true;
        }
        self.searching
    }

    /// Nothing to do: gives back any search, announces itself idle,
    /// re-checks, and parks. Returns a job found on a re-check (the search,
    /// if any, already handed on), or `None` after waking (or at once if
    /// `stopping`), when the caller checks its stop flag and polls again.
    pub(crate) fn idle<T>(
        &mut self,
        mut pop: impl FnMut() -> Option<T>,
        has_work: impl Fn() -> bool,
        stopping: impl Fn() -> bool,
    ) -> Option<T> {
        if self.searching {
            self.searching = false;
            self.wake.searching.fetch_sub(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            if let Some(job) = pop() {
                return Some(job);
            }
        }
        if stopping() {
            return None;
        }
        self.announce();
        fence(Ordering::SeqCst);
        if let Some(job) = pop() {
            self.settle();
            self.took(has_work);
            return Some(job);
        }
        if stopping() {
            self.settle();
            self.took(|| true);
            return None;
        }
        park();
        self.settle();
        None
    }

    fn bit(&self) -> (usize, u64) {
        (self.slot / 64, 1u64 << (self.slot % 64))
    }

    fn announce(&mut self) {
        let (w, bit) = self.bit();
        if let Some(word) = self.wake.idle.get(w) {
            self.wake.idle_n.fetch_add(1, Ordering::SeqCst);
            word.fetch_or(bit, Ordering::SeqCst);
            self.announced = true;
        }
    }

    /// Clears our bit if it is still set. If a submitter cleared it, that
    /// submitter gave us its searching count.
    fn settle(&mut self) {
        if !self.announced {
            return;
        }
        self.announced = false;
        let (w, bit) = self.bit();
        if let Some(word) = self.wake.idle.get(w) {
            if word.fetch_and(!bit, Ordering::SeqCst) & bit != 0 {
                self.wake.idle_n.fetch_sub(1, Ordering::SeqCst);
            } else {
                self.searching = true;
            }
        }
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.settle();
        // We cannot see the queue here; waking a worker for nothing costs
        // one wake, losing one could leave a job waiting.
        self.took(|| true);
        if let Some(t) = self.wake.threads.get(self.slot) {
            *lock(t) = None;
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::queue::ring::Ring;
    use std::sync::atomic::{AtomicBool, AtomicUsize as StdUsize, Ordering as O};

    #[test]
    fn a_slot_is_taken_once_and_out_of_range_slots_are_refused() {
        let w = Wake::new(2);
        let a = Waiter::new(&w, 0);
        assert!(a.is_some());
        assert!(Waiter::new(&w, 0).is_none(), "slot 0 taken twice");
        assert!(Waiter::new(&w, 2).is_none(), "slot past the end");
        drop(a);
        assert!(Waiter::new(&w, 0).is_some(), "slot 0 not freed on drop");
    }

    /// 130 slots span three words of the idle mask; 100 workers run 20,000
    /// jobs pushed by 4 submitters (half of the workers spin before going
    /// idle), and every job runs once and no count leaks.
    #[test]
    fn every_job_runs_with_many_workers_across_mask_words() {
        let jobs = if cfg!(miri) { 300 } else { 20_000 };
        let wake = Wake::new(130);
        let ring: Ring<1> = Ring::new(256);
        let ran = StdUsize::new(0);
        let stop = AtomicBool::new(false);
        let workers = if cfg!(miri) { 8 } else { 100 };
        std::thread::scope(|s| {
            for slot in 0..workers {
                let (wake, ring, ran, stop) = (&wake, &ring, &ran, &stop);
                // Spread the workers over all three words.
                let spins = slot % 2 == 0;
                let slot = slot * 130 / workers;
                s.spawn(move || {
                    let Some(mut me) = Waiter::new(wake, slot) else {
                        return;
                    };
                    let has_work = || !ring.is_empty();
                    loop {
                        while let Some([_]) = ring.pop() {
                            me.took(has_work);
                            ran.fetch_add(1, O::Relaxed);
                        }
                        // Half the workers spin a while before going idle.
                        if spins && me.try_spin() {
                            if let Some(job) = (0..64).find_map(|_| {
                                std::hint::spin_loop();
                                ring.pop()
                            }) {
                                let [_] = job;
                                me.took(has_work);
                                ran.fetch_add(1, O::Relaxed);
                                continue;
                            }
                        }
                        if me
                            .idle(|| ring.pop(), has_work, || stop.load(O::Acquire))
                            .is_some()
                        {
                            ran.fetch_add(1, O::Relaxed);
                        } else if stop.load(O::Acquire) {
                            return;
                        }
                    }
                });
            }
            let submitters: Vec<_> = (0..4)
                .map(|p| {
                    let (wake, ring) = (&wake, &ring);
                    s.spawn(move || {
                        for i in (p..jobs).step_by(4) {
                            while !ring.push(&[i as u64]) {
                                std::thread::yield_now();
                            }
                            wake.notify();
                        }
                    })
                })
                .collect();
            for h in submitters {
                let _ = h.join();
            }
            while ran.load(O::Relaxed) < jobs {
                std::thread::yield_now();
            }
            stop.store(true, O::Release);
            wake.unpark_all();
        });
        assert_eq!(ran.load(O::Relaxed), jobs);
        assert_eq!(wake.searching.load(O::Relaxed), 0, "searching count leaked");
        assert_eq!(wake.idle_n.load(O::Relaxed), 0, "idle count leaked");
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    //! Liveness of the protocol, on this code: every published job runs, so
    //! no interleaving ends with a job waiting and every thread parked (loom
    //! reports that as a deadlock). A job counter stands in for the queue.
    //!
    //! The models catch the lost wakeup of 2026-10-19: with a worker whose
    //! re-check finds a job dropping its searching count instead of handing
    //! it on, `two_workers_three_jobs` reports a deadlock.

    use super::*;
    use loom::sync::Arc;
    use loom::sync::atomic::AtomicBool;
    use loom::thread;

    fn model(bound: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        if b.preemption_bound.is_none() {
            b.preemption_bound = Some(bound);
        }
        b.check(f);
    }

    struct Pool {
        wake: Wake,
        jobs: AtomicUsize,
        done: AtomicUsize,
        stop: AtomicBool,
        target: usize,
        main: Thread,
        spin: bool,
    }

    impl Pool {
        fn pop(&self) -> Option<()> {
            let mut n = self.jobs.load(Ordering::Acquire);
            while n > 0 {
                match self
                    .jobs
                    .compare_exchange(n, n - 1, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => return Some(()),
                    Err(v) => n = v,
                }
            }
            None
        }

        fn has_work(&self) -> bool {
            self.jobs.load(Ordering::SeqCst) != 0
        }

        fn run(&self) {
            if self.done.fetch_add(1, Ordering::SeqCst) + 1 == self.target {
                self.main.unpark();
            }
        }

        fn worker(&self, slot: usize) {
            let Some(mut me) = Waiter::new(&self.wake, slot) else {
                return;
            };
            loop {
                while self.pop().is_some() {
                    me.took(|| self.has_work());
                    self.run();
                }
                if self.spin && me.try_spin() {
                    // A bounded spin (loom needs a finite loop; each yield is
                    // a point where others run).
                    let mut got = false;
                    for _ in 0..2 {
                        if self.pop().is_some() {
                            got = true;
                            break;
                        }
                        thread::yield_now();
                    }
                    if got {
                        me.took(|| self.has_work());
                        self.run();
                        continue;
                    }
                }
                let stop = || self.stop.load(Ordering::Acquire);
                if me.idle(|| self.pop(), || self.has_work(), stop).is_some() {
                    self.run();
                } else if stop() {
                    return;
                }
            }
        }
    }

    /// `workers` workers; the calling thread publishes `jobs` jobs, waits
    /// (parked) until all have run, then stops the pool.
    fn run_model(spin: bool, workers: usize, jobs: usize) {
        let pool = Arc::new(Pool {
            wake: Wake::new(workers),
            jobs: AtomicUsize::new(0),
            done: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
            target: jobs,
            main: thread::current(),
            spin,
        });
        let handles: Vec<_> = (0..workers)
            .map(|slot| {
                let p = pool.clone();
                thread::spawn(move || p.worker(slot))
            })
            .collect();
        for _ in 0..jobs {
            pool.jobs.fetch_add(1, Ordering::SeqCst);
            pool.wake.notify();
        }
        while pool.done.load(Ordering::SeqCst) < jobs {
            thread::park();
        }
        pool.stop.store(true, Ordering::Release);
        pool.wake.unpark_all();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn two_workers_two_jobs() {
        model(3, || run_model(false, 2, 2));
    }

    #[test]
    fn two_workers_three_jobs() {
        model(3, || run_model(false, 2, 3));
    }

    #[test]
    fn three_workers_two_jobs() {
        model(2, || run_model(false, 3, 2));
    }

    #[test]
    fn spinning_two_workers_two_jobs() {
        model(3, || run_model(true, 2, 2));
    }

    #[test]
    fn spinning_two_workers_three_jobs() {
        model(3, || run_model(true, 2, 3));
    }

    #[test]
    fn spinning_three_workers_two_jobs() {
        model(2, || run_model(true, 3, 2));
    }
}
