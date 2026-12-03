//! Intakes: how delayed jobs reach the timer without a lock (RESEARCH
//! I-43, PLAN D-040).
//!
//! The timer thread owns the timer wheel outright. A submitter pushes its
//! entry into one of several bounded [`Ring`]s, its home ring (chosen once
//! per thread, round robin), or the next one with room; the timer moves the
//! entries into the wheel when it wakes. Word 0 of an entry is its due tick.
//!
//! Wake protocol (the timer sleeps toward `target`, a tick; `u64::MAX` when
//! it sleeps with no deadline):
//! - timer: drain, fire what is due, then [`sleep_toward`](Intake::sleep_toward)
//!   its next deadline: store it (SeqCst), fence, and check the rings again;
//!   it sleeps only if they are empty.
//! - submit: push, fence (SeqCst), load the target; if the entry is due
//!   earlier, lower the target with a compare-and-swap and wake the timer
//!   when that wins.
//!
//! Either the timer's re-check sees the push or the submit sees the target
//! the timer is about to sleep toward (the store-load pattern of the worker
//! wake protocol). Without the re-check, a submit that reads a target an
//! earlier submit lowered skips its wake, and the timer, having drained the
//! earlier one, sleeps with no deadline while the later one waits in a ring;
//! the loom models below find that. Every half ring of pushes also wakes the
//! timer, so a burst of later deadlines is drained before the rings fill.

use std::sync::OnceLock;

use crate::queue::Ring;
use crate::queue::sync::{AtomicU64, AtomicUsize, Ordering, fence};

/// Keeps the target on its own cache line: submits read it, the timer
/// writes it.
#[repr(align(128))]
struct Padded<T>(T);

/// Tells intakes apart in the per-thread home cache.
static NEXT_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

#[cfg(not(loom))]
std::thread_local! {
    /// (intake id, home ring) of the intake this thread last submitted to.
    static HOME: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Bounded rings of `W`-word entries, drained by one timer thread.
pub(crate) struct Intake<const W: usize> {
    rings: Box<[Ring<W>]>,
    id: usize,
    next_home: AtomicUsize,
    target: Padded<AtomicU64>,
    /// Wakes the timer thread; set once, before any submit.
    waker: OnceLock<Box<dyn Fn() + Send + Sync>>,
}

impl<const W: usize> Intake<W> {
    /// `rings` rings of at least `per_ring` entries each (see
    /// [`Ring::new`]).
    pub(crate) fn new(rings: usize, per_ring: usize) -> Self {
        Intake {
            rings: (0..rings.max(1)).map(|_| Ring::new(per_ring)).collect(),
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            next_home: AtomicUsize::new(0),
            target: Padded(AtomicU64::new(u64::MAX)),
            waker: OnceLock::new(),
        }
    }

    /// The entries it holds when every ring is full.
    pub(crate) fn capacity(&self) -> usize {
        self.rings.iter().map(Ring::capacity).sum()
    }

    /// Sets how to wake the timer thread. It must be set before the first
    /// submit, by whoever starts the timer: a wake sent before it would be
    /// lost, and the loom models find a submit then left waiting while the
    /// timer sleeps (PLAN D-040). Later calls are ignored.
    pub(crate) fn set_waker(&self, wake: Box<dyn Fn() + Send + Sync>) {
        let _ = self.waker.set(wake);
    }

    /// Wakes the timer thread.
    pub(crate) fn wake(&self) {
        if let Some(w) = self.waker.get() {
            w();
        }
    }

    #[cfg(not(loom))]
    fn home(&self) -> usize {
        HOME.with(|c| {
            let (id, ring) = c.get();
            if id == self.id {
                ring
            } else {
                let ring = self.next_home.fetch_add(1, Ordering::Relaxed) % self.rings.len();
                c.set((self.id, ring));
                ring
            }
        })
    }

    /// loom runs its threads on one OS thread, so a thread-local would be
    /// shared by all of them; the models start at the first ring.
    #[cfg(loom)]
    fn home(&self) -> usize {
        let _ = (&self.next_home, self.id);
        0
    }

    /// Hands `entry` (due at tick `entry[0]`) to the timer. Never takes a
    /// lock or waits: `false` if every ring is full, after waking the timer
    /// so it drains them.
    pub(crate) fn submit(&self, entry: &[u64; W]) -> bool {
        let home = self.home();
        let n = self.rings.len();
        let mut at = None;
        for k in 0..n {
            if let Some(pos) = self.rings[(home + k) % n].push_at(entry) {
                at = Some(((home + k) % n, pos));
                break;
            }
        }
        let Some((ring, pos)) = at else {
            self.wake();
            return false;
        };
        // Every half ring of pushes (by position, so no read of the
        // timer's side).
        let half = (self.rings[ring].capacity() / 2).max(1);
        if pos % half == half - 1 {
            self.wake();
        }
        fence(Ordering::SeqCst);
        let due = entry[0];
        let mut t = self.target.0.load(Ordering::Relaxed);
        while due < t {
            match self
                .target
                .0
                .compare_exchange_weak(t, due, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => {
                    self.wake();
                    break;
                }
                Err(v) => t = v,
            }
        }
        true
    }

    /// Timer side: takes the next waiting entry, ring by ring.
    pub(crate) fn pop(&self) -> Option<[u64; W]> {
        self.rings.iter().find_map(Ring::pop)
    }

    /// Timer side, before it sleeps: publishes the deadline it will sleep
    /// toward, then reports whether no ring has an entry ready. If one has,
    /// a submit slipped in: drain again instead of sleeping. A push still in
    /// flight (its cell claimed, its entry not yet published) does not
    /// count: its submitter reads the target after publishing and wakes the
    /// timer, so the timer sleeps rather than spin on it.
    pub(crate) fn sleep_toward(&self, deadline: Option<u64>) -> bool {
        self.target
            .0
            .store(deadline.unwrap_or(u64::MAX), Ordering::SeqCst);
        fence(Ordering::SeqCst);
        !self.rings.iter().any(Ring::next_is_ready)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn entries_come_out_once_and_the_intake_is_bounded() {
        let intake: Intake<2> = Intake::new(2, 4);
        assert_eq!(intake.capacity(), 8);
        for k in 0..8u64 {
            assert!(intake.submit(&[k, !k]), "refused {k} with room");
        }
        assert!(!intake.submit(&[9, !9]), "accepted past capacity");
        let mut seen: Vec<u64> = std::iter::from_fn(|| intake.pop())
            .map(|e| {
                assert_eq!(e[1], !e[0], "torn entry");
                e[0]
            })
            .collect();
        seen.sort_unstable();
        assert_eq!(seen, (0..8).collect::<Vec<_>>());
        assert!(intake.sleep_toward(None));
        assert!(intake.submit(&[3, !3]), "room after draining");
    }

    #[test]
    fn an_earlier_entry_lowers_the_target_and_a_later_one_does_not() {
        let intake: Intake<1> = Intake::new(1, 8);
        assert!(intake.sleep_toward(Some(100)));
        assert!(intake.submit(&[150]));
        assert_eq!(intake.target.0.load(Ordering::SeqCst), 100);
        assert!(intake.submit(&[40]));
        assert_eq!(intake.target.0.load(Ordering::SeqCst), 40);
        assert!(!intake.sleep_toward(Some(100)), "entries still waiting");
    }

    /// Several submitters and the timer at once, with small rings so
    /// submits meet a full intake: every entry arrives exactly once, whole.
    #[test]
    fn every_submit_arrives_once() {
        const SUBMITTERS: u64 = 4;
        let per: u64 = if cfg!(miri) { 200 } else { 50_000 };
        let intake: Arc<Intake<2>> = Arc::new(Intake::new(2, 16));
        let timer = {
            let intake = intake.clone();
            std::thread::spawn(move || {
                let mut seen = vec![false; (SUBMITTERS * per) as usize];
                let mut got = 0u64;
                while got < SUBMITTERS * per {
                    while let Some(e) = intake.pop() {
                        let p = e[1];
                        assert_eq!(e[0], p ^ 0xabcd, "torn entry");
                        assert!(!std::mem::replace(&mut seen[p as usize], true), "twice");
                        got += 1;
                    }
                    if got < SUBMITTERS * per && intake.sleep_toward(None) {
                        std::thread::park_timeout(std::time::Duration::from_millis(1));
                    }
                }
                got
            })
        };
        let t = timer.thread().clone();
        intake.set_waker(Box::new(move || t.unpark()));
        let subs: Vec<_> = (0..SUBMITTERS)
            .map(|s| {
                let intake = intake.clone();
                std::thread::spawn(move || {
                    for k in 0..per {
                        let p = s * per + k;
                        while !intake.submit(&[p ^ 0xabcd, p]) {
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        for s in subs {
            assert!(s.join().is_ok());
        }
        assert_eq!(timer.join().ok(), Some(SUBMITTERS * per));
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    //! The wake protocol on this code. The timer takes every drained entry
    //! as fired, so it then sleeps with no deadline and only a submit can
    //! wake it: no interleaving within the bound may end with an entry in a
    //! ring and the timer parked (loom reports that as a deadlock).
    //!
    //! Each submitter submits once and never waits (the rings have room),
    //! because loom cannot bound a thread that spins until another makes
    //! progress. The timer is a spawned thread: with the model's main
    //! thread as the timer, loom 0.7.2 fails an internal assertion in
    //! `park` (RESEARCH I-43).
    //!
    //! The models catch a missing re-check: with `sleep_toward` reporting
    //! empty rings without looking, the first model deadlocks. It also
    //! deadlocks when the timer sets its own waker as it starts, so that a
    //! wake sent before then is lost; the waker is therefore set before any
    //! submit.

    use super::*;
    use crate::queue::sync::park;
    use loom::sync::Arc;
    use loom::thread;

    fn model(bound: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        if b.preemption_bound.is_none() {
            b.preemption_bound = Some(bound);
        }
        b.check(f);
    }

    /// One submitter per deadline, each submitting once, and the timer.
    fn run(rings: usize, deadlines: &'static [u64]) {
        // Rings of 8: two pushes stay below the half-ring wake, which would
        // otherwise wake the timer on every push and hide a lost wakeup.
        let intake: Arc<Intake<1>> = Arc::new(Intake::new(rings, 8));
        let total = deadlines.len();
        let timer = {
            let intake = intake.clone();
            thread::spawn(move || {
                let mut drained = 0;
                loop {
                    while intake.pop().is_some() {
                        drained += 1;
                    }
                    if drained == total {
                        return;
                    }
                    if intake.sleep_toward(None) {
                        park();
                    }
                }
            })
        };
        // Before any submit, as the pool does.
        let t = timer.thread().clone();
        intake.set_waker(Box::new(move || t.unpark()));
        let subs: Vec<_> = deadlines
            .iter()
            .map(|&d| {
                let intake = intake.clone();
                thread::spawn(move || assert!(intake.submit(&[d])))
            })
            .collect();
        for s in subs {
            s.join().unwrap();
        }
        timer.join().unwrap();
    }

    /// The case the re-check is for: the second submit's deadline is not
    /// earlier than the target the first one lowered.
    #[test]
    fn a_later_submit_is_never_left_waiting() {
        model(3, || run(1, &[5, 9]));
    }

    #[test]
    fn equal_deadlines_are_never_left_waiting() {
        model(3, || run(1, &[7, 7]));
    }

    /// Two rings: a submit lands in whichever has room.
    #[test]
    fn two_rings_are_both_drained() {
        model(2, || run(2, &[9, 5]));
    }
}
