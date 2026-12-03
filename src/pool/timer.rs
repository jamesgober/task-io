//! The timer: retries wait in the wheel until they are due, then go to the
//! ring. One thread owns the moving; schedulers take a short lock to file a
//! job (submits into per-submitter intakes, which keep the lock off the
//! submit path, are RESEARCH I-43, pending).
//!
//! The thread sleeps until the earliest deadline exactly (the wheel reports
//! it), or with no timeout when nothing waits, so an idle pool's timer never
//! wakes (W-05). A schedule that is earlier than the deadline it sleeps
//! toward unparks it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::thread::Thread;

use crate::pool::cell::Words;
use crate::time::{Wheel, WheelError};

struct Inner {
    wheel: Wheel,
    /// The jobs the wheel's entries stand for, by the index each entry
    /// carries.
    held: Vec<Option<Words>>,
    free: Vec<u32>,
}

pub(crate) struct Timer {
    inner: Mutex<Inner>,
    thread: Mutex<Option<Thread>>,
    /// The tick the thread sleeps toward; `u64::MAX` when it sleeps with no
    /// deadline. Written under `inner`'s lock.
    target: AtomicU64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Each change under these locks is made in one step after its checks,
    // so a poisoned lock (only an allocation failure could poison it, and
    // that aborts) still holds consistent state.
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

impl Timer {
    /// Room for `capacity` waiting jobs.
    pub(crate) fn new(capacity: usize) -> Self {
        Timer {
            inner: Mutex::new(Inner {
                wheel: Wheel::new(capacity),
                held: Vec::new(),
                free: Vec::new(),
            }),
            thread: Mutex::new(None),
            target: AtomicU64::new(u64::MAX),
        }
    }

    /// Called once by the timer thread, before it first sleeps.
    pub(crate) fn attach(&self, t: Thread) {
        *lock(&self.thread) = Some(t);
    }

    pub(crate) fn unpark(&self) {
        if let Some(t) = lock(&self.thread).as_ref() {
            t.unpark();
        }
    }

    /// Files `words` to go to the ring at tick `due`. Hands the job back if
    /// the timer is full.
    pub(crate) fn schedule(&self, due: u64, words: Words) -> Result<(), Words> {
        {
            let mut t = lock(&self.inner);
            let index = match t.free.pop() {
                Some(i) => i,
                None => {
                    t.held.push(None);
                    // The wheel's capacity bounds the slots in use, far
                    // below 2^32.
                    (t.held.len() - 1) as u32
                }
            };
            match t.wheel.insert(due, u64::from(index)) {
                Ok(_) => t.held[index as usize] = Some(words),
                Err(WheelError::Full) => {
                    t.free.push(index);
                    return Err(words);
                }
            }
        }
        // `target` is written under the lock taken above, so this load sees
        // the deadline the thread chose after this job was filed, or one it
        // chose before; in both cases an earlier `due` wakes it.
        if due < self.target.load(Ordering::SeqCst) {
            self.unpark();
        }
        Ok(())
    }

    /// Moves the jobs due by `now` into `out`, and returns the next deadline
    /// (also stored as the target the thread will sleep toward).
    pub(crate) fn take_due(&self, now: u64, out: &mut Vec<Words>) -> Option<u64> {
        let mut t = lock(&self.inner);
        let Inner { wheel, held, free } = &mut *t;
        wheel.advance(now, |_, _, index| {
            if let Some(w) = held.get_mut(index as usize).and_then(Option::take) {
                out.push(w);
            }
            // The index came from this timer, so it fits a u32.
            free.push(index as u32);
        });
        let next = wheel.next_deadline();
        self.target
            .store(next.unwrap_or(u64::MAX), Ordering::SeqCst);
        next
    }

    /// Every job still waiting, for shutdown's report.
    pub(crate) fn drain(&self) -> Vec<Words> {
        let mut t = lock(&self.inner);
        let mut out = Vec::new();
        let Inner { wheel, held, free } = &mut *t;
        wheel.advance(u64::MAX, |_, _, index| {
            if let Some(w) = held.get_mut(index as usize).and_then(Option::take) {
                out.push(w);
            }
            free.push(index as u32);
        });
        out
    }
}
