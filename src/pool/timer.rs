//! The timer: delayed jobs and retries wait in the timer wheel until they
//! are due, then go to the ring (PLAN D-040).
//!
//! Submits never take a lock: they hand an entry to the [`Intake`], and the
//! timer thread, which owns the wheel and the jobs it holds ([`Held`])
//! outright, moves entries in when it wakes (RESEARCH I-43). It sleeps until
//! the earliest deadline exactly (the wheel reports it), or with no timeout
//! when nothing waits, so an idle pool's timer never wakes (W-05).
//!
//! The limit is exact: the intake holds up to half of it (16 rings of at
//! most 1,024 entries) and the wheel the rest. When the wheel is full the
//! timer leaves entries in the intake, so once that fills too, submits wait
//! and then fail; nothing is dropped and memory stays bounded.

use std::time::SystemTime;

use crate::pool::cell::{WORDS, Words};
use crate::queue::Intake;
use crate::time::Wheel;

/// Words in an intake entry: the due tick, the wall-clock time it must not
/// run before (microseconds since the Unix epoch; 0 for none), then the job.
pub(crate) const ENTRY: usize = 2 + WORDS;
/// An intake entry.
pub(crate) type Entry = [u64; ENTRY];

/// Intake rings: as in the I-43 runs.
const RINGS: usize = 16;
/// The largest ring.
const MAX_PER_RING: usize = 1024;

/// An entry for `job`, due at tick `due`, not to run before wall-clock
/// microsecond `not_before` (0: no wall-clock bound).
pub(crate) fn entry(due: u64, not_before: u64, job: &Words) -> Entry {
    let mut e = [0u64; ENTRY];
    e[0] = due;
    e[1] = not_before;
    e[2..].copy_from_slice(job);
    e
}

fn job_of(e: &Entry) -> Words {
    let mut w = [0u64; WORDS];
    w.copy_from_slice(&e[2..]);
    w
}

/// Microseconds since the Unix epoch by the wall clock (0 before it).
pub(crate) fn wall_us() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

/// The submit side, shared by every thread.
pub(crate) struct Timer {
    intake: Intake<ENTRY>,
    limit: usize,
}

impl Timer {
    /// Room for `limit` waiting jobs in all (at least 1,024, which `Builder`
    /// checks).
    pub(crate) fn new(limit: usize) -> Self {
        // A power of two, so the ring does not round it up past the share.
        let share = (limit / 2 / RINGS).clamp(2, MAX_PER_RING);
        let per_ring = 1usize << (usize::BITS - 1 - share.leading_zeros());
        Timer {
            intake: Intake::new(RINGS, per_ring),
            limit,
        }
    }

    /// The most delayed jobs and retries it holds.
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// How many the wheel holds; the intake holds the rest.
    pub(crate) fn wheel_capacity(&self) -> usize {
        self.limit.saturating_sub(self.intake.capacity())
    }

    /// Hands `e` to the timer thread; `false` if the intake is full.
    pub(crate) fn submit(&self, e: &Entry) -> bool {
        self.intake.submit(e)
    }

    /// Sets how to wake the timer thread; called once, before any submit.
    pub(crate) fn set_waker(&self, t: std::thread::Thread) {
        self.intake.set_waker(Box::new(move || t.unpark()));
    }

    pub(crate) fn wake(&self) {
        self.intake.wake();
    }

    /// See [`Intake::sleep_toward`].
    pub(crate) fn sleep_toward(&self, deadline: Option<u64>) -> bool {
        self.intake.sleep_toward(deadline)
    }

    /// Every job still in the intake, for shutdown's report (after the
    /// timer thread has stopped).
    pub(crate) fn drain(&self) -> Vec<Words> {
        std::iter::from_fn(|| self.intake.pop())
            .map(|e| job_of(&e))
            .collect()
    }
}

/// The timer thread's own state: the wheel and the jobs its entries stand
/// for. No lock: only that thread touches it.
pub(crate) struct Held {
    wheel: Wheel,
    /// The job and its wall-clock bound, by the index each wheel entry
    /// carries.
    jobs: Vec<Option<(Words, u64)>>,
    free: Vec<u32>,
    /// Entries the wheel refused, filed first next time. It stays empty:
    /// `fill` checks for room first, and a re-filed job takes the entry it
    /// just freed; it is here so a broken assumption delays a job instead
    /// of losing it.
    spill: Vec<Entry>,
    /// Jobs due by the monotonic clock with a wall-clock bound to check.
    walled: Vec<(Words, u64)>,
    /// Due jobs taken out of the wheel that wait outside it for room in
    /// their lane: they keep their room, so the limit stays exact.
    reserved: usize,
}

impl Held {
    pub(crate) fn new(capacity: usize) -> Self {
        Held {
            wheel: Wheel::new(capacity),
            jobs: Vec::new(),
            free: Vec::new(),
            spill: Vec::new(),
            walled: Vec::new(),
            reserved: 0,
        }
    }

    /// A due job left the wheel but waits for its lane: it keeps its room.
    pub(crate) fn hold(&mut self) {
        self.reserved += 1;
    }

    /// A held job went into its lane (or back to shutdown): its room is
    /// free.
    pub(crate) fn release(&mut self) {
        self.reserved = self.reserved.saturating_sub(1);
    }

    fn file(&mut self, e: Entry) -> Result<(), Entry> {
        let index = match self.free.pop() {
            Some(i) => i,
            None => {
                self.jobs.push(None);
                // The wheel's capacity (at most 2^24) bounds the slots in
                // use, far below 2^32.
                (self.jobs.len() - 1) as u32
            }
        };
        match self.wheel.insert(e[0], u64::from(index)) {
            Ok(_) => {
                self.jobs[index as usize] = Some((job_of(&e), e[1]));
                Ok(())
            }
            Err(_) => {
                self.free.push(index);
                Err(e)
            }
        }
    }

    /// Moves entries from the intake into the wheel while it has room, so
    /// an entry leaves the intake only into the wheel and the limit stays
    /// exact. Returns `false` if the wheel is full.
    pub(crate) fn fill(&mut self, timer: &Timer) -> bool {
        while let Some(e) = self.spill.pop() {
            if let Err(e) = self.file(e) {
                self.spill.push(e);
                return false;
            }
        }
        while self.wheel.has_room(self.reserved) {
            let Some(e) = timer.intake.pop() else {
                return true;
            };
            if let Err(e) = self.file(e) {
                // Not reached: the wheel had room.
                self.spill.push(e);
                return false;
            }
        }
        false
    }

    /// Moves the jobs due by tick `now` into `out`, and returns the next
    /// deadline. A job with a wall-clock bound the wall clock has not
    /// reached is filed again for the time left, so a clock set back never
    /// runs it early.
    pub(crate) fn take_due(&mut self, now: u64, out: &mut Vec<Words>) -> Option<u64> {
        let Held {
            wheel,
            jobs,
            free,
            walled,
            ..
        } = self;
        wheel.advance(now, |_, _, index| {
            if let Some((w, not_before)) = jobs.get_mut(index as usize).and_then(Option::take) {
                if not_before == 0 {
                    out.push(w);
                } else {
                    walled.push((w, not_before));
                }
            }
            // The index came from `file`, so it fits a u32.
            free.push(index as u32);
        });
        if !self.walled.is_empty() {
            let wall = wall_us();
            let mut walled = std::mem::take(&mut self.walled);
            for (w, not_before) in walled.drain(..) {
                if wall >= not_before {
                    out.push(w);
                } else {
                    let due = now.saturating_add(not_before - wall).saturating_add(1);
                    // Fits: `advance` just freed this job's own entry.
                    if let Err(e) = self.file(entry(due, not_before, &w)) {
                        self.spill.push(e);
                    }
                }
            }
            self.walled = walled;
        }
        self.wheel.next_deadline()
    }

    /// Every job still held, for shutdown's report.
    pub(crate) fn into_jobs(mut self) -> Vec<Words> {
        let mut out: Vec<Words> = self.spill.iter().map(job_of).collect();
        let Held { wheel, jobs, .. } = &mut self;
        wheel.advance(u64::MAX, |_, _, index| {
            if let Some((w, _)) = jobs.get_mut(index as usize).and_then(Option::take) {
                out.push(w);
            }
        });
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(n: u64) -> Words {
        let mut w = [0u64; WORDS];
        w[0] = n;
        w
    }

    #[test]
    fn the_limit_is_split_exactly_between_intake_and_wheel() {
        for limit in [1024, 1500, 65_536, 1 << 20, 1 << 24] {
            let t = Timer::new(limit);
            let intake = t.intake.capacity();
            assert!(intake <= limit / 2, "{limit}: intake {intake}");
            assert_eq!(intake + t.wheel_capacity(), limit);
        }
    }

    #[test]
    fn jobs_fire_at_their_tick_never_before() {
        let t = Timer::new(1024);
        let mut h = Held::new(t.wheel_capacity());
        for (n, due) in [(1, 50), (2, 10), (3, 30)] {
            assert!(t.submit(&entry(due, 0, &job(n))));
        }
        assert!(h.fill(&t));
        let mut out = Vec::new();
        assert_eq!(h.take_due(9, &mut out), Some(10));
        assert!(out.is_empty());
        assert_eq!(h.take_due(30, &mut out), Some(50));
        assert_eq!(out.iter().map(|w| w[0]).collect::<Vec<_>>(), [2, 3]);
        out.clear();
        assert_eq!(h.take_due(50, &mut out), None);
        assert_eq!(out.iter().map(|w| w[0]).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn a_wall_clock_bound_in_the_future_is_filed_again() {
        let t = Timer::new(1024);
        let mut h = Held::new(t.wheel_capacity());
        // Due by the monotonic clock, but an hour ahead by the wall clock
        // (as if the clock had been set back).
        let hour = 3_600_000_000;
        assert!(t.submit(&entry(5, wall_us() + hour, &job(7))));
        assert!(t.submit(&entry(5, 1, &job(8))));
        assert!(h.fill(&t));
        let mut out = Vec::new();
        let next = h.take_due(5, &mut out);
        assert_eq!(out.iter().map(|w| w[0]).collect::<Vec<_>>(), [8]);
        assert!(next.is_some_and(|d| d > 5 + hour - 60_000_000), "{next:?}");
        let left = h.into_jobs();
        assert_eq!(left.iter().map(|w| w[0]).collect::<Vec<_>>(), [7]);
    }

    #[test]
    fn a_full_wheel_leaves_entries_in_the_intake_and_loses_none() {
        let t = Timer::new(1024);
        let cap = t.wheel_capacity();
        let total = cap + t.intake.capacity();
        let mut h = Held::new(cap);
        let mut accepted = 0u64;
        let mut refused = Vec::new();
        for n in 0..total as u64 + 10 {
            let e = entry(1_000 + n, 0, &job(n));
            if t.submit(&e) {
                accepted += 1;
                continue;
            }
            // The timer drains the intake into the wheel while it has room,
            // then the submit tries again.
            h.fill(&t);
            if t.submit(&e) {
                accepted += 1;
            } else {
                refused.push(n);
            }
        }
        assert_eq!(accepted, total as u64, "the limit is exact");
        assert_eq!(
            refused,
            (total as u64..total as u64 + 10).collect::<Vec<_>>()
        );
        assert!(!h.fill(&t));
        let mut seen: Vec<u64> = h.into_jobs().iter().map(|w| w[0]).collect();
        seen.extend(t.drain().iter().map(|w| w[0]));
        seen.sort_unstable();
        assert_eq!(seen, (0..total as u64).collect::<Vec<_>>());
    }

    #[test]
    fn a_held_job_keeps_its_room_until_it_is_released() {
        let t = Timer::new(1024);
        let cap = t.wheel_capacity();
        let mut h = Held::new(cap);
        // Fill the wheel, then take every job out as due and hold two of
        // them, as the pool does when their lane is full.
        for n in 0..cap as u64 {
            assert!(t.submit(&entry(1, 0, &job(n))));
        }
        assert!(!h.fill(&t), "the wheel is full");
        let mut out = Vec::new();
        h.take_due(1, &mut out);
        assert_eq!(out.len(), cap);
        h.hold();
        h.hold();
        for n in 0..cap as u64 {
            assert!(t.submit(&entry(5, 0, &job(n))));
        }
        // Two places stay taken: the last two entries wait in the intake.
        assert!(!h.fill(&t));
        assert_eq!(t.drain().len(), 2);
        // Each release frees one place, and no more.
        for n in 0..2 {
            h.release();
            assert!(t.submit(&entry(5, 0, &job(n))));
            h.fill(&t);
            assert!(t.drain().is_empty(), "a released place is taken");
        }
        assert!(t.submit(&entry(5, 0, &job(9))));
        assert!(!h.fill(&t));
        assert_eq!(t.drain().len(), 1, "the wheel is full again");
    }
}
