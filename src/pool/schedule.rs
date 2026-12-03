//! Cron schedules: the timer thread submits each schedule's job when the
//! wall clock reaches its next tick (PLAN D-043).
//!
//! The table sits behind one lock that only `Pool::cron`,
//! `Pool::unschedule`, and the timer thread take; submit, dispatch, and
//! complete never touch it. The next tick of every schedule is kept in
//! order, so the timer finds the earliest one without a scan (I-17).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use crate::error::CronError;
use crate::time::Cron;

/// The most schedules one pool holds (`docs/API.md`, Defaults).
pub(crate) const LIMIT: usize = 65_536;

/// The longest the timer sleeps toward a tick before it reads the wall
/// clock again, in microseconds. The timer's sleep runs on the monotonic
/// clock; this bounds how late a tick runs when the wall clock is stepped
/// forward, or drifts from the monotonic one, while the timer sleeps.
pub(crate) const RECHECK_US: u64 = 1_000_000;

/// A cron schedule's id, from [`Pool::cron`](crate::Pool::cron), for
/// [`Pool::unschedule`](crate::Pool::unschedule). Ids are local to the
/// pool that made them and never reused by it.
///
/// ```
/// # use std::time::Duration;
/// use task_io::{Job, Pool};
/// let pool = Pool::builder().workers(1..=1).build()?;
/// pool.register("sweep", |_: &Job| Ok(()))?;
/// let a = pool.cron("0 3 * * *", "sweep", b"")?;
/// let b = pool.cron("0 4 * * *", "sweep", b"")?;
/// assert_ne!(a, b);
/// println!("schedule {a}");
/// # pool.shutdown(Duration::from_secs(5))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ScheduleId(u64);

impl fmt::Display for ScheduleId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One schedule's job, due now: what the timer submits.
pub(crate) struct Tick {
    pub(crate) handler: u32,
    pub(crate) payload: Arc<[u8]>,
}

struct Schedule {
    cron: Cron,
    handler: u32,
    /// Shared with each tick in flight, so firing copies no payload under
    /// the lock.
    payload: Arc<[u8]>,
    /// Unix seconds of the next tick: its key in `order`.
    next: i64,
}

/// Every schedule of one pool.
pub(crate) struct Schedules {
    by_id: HashMap<u64, Schedule>,
    /// Next tick, then id: the earliest first.
    order: BTreeSet<(i64, u64)>,
    last_id: u64,
    limit: usize,
}

/// Whole Unix seconds of a wall-clock microsecond (0 before 1970, as
/// `wall_us` reads it).
fn secs(us: u64) -> i64 {
    // At most u64::MAX / 10^6, which fits an i64.
    (us / 1_000_000) as i64
}

impl Schedules {
    pub(crate) fn new(limit: usize) -> Self {
        Schedules {
            by_id: HashMap::new(),
            order: BTreeSet::new(),
            last_id: 0,
            limit,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Adds a schedule whose first tick is the first matching second after
    /// wall-clock microsecond `now_us`.
    ///
    /// # Errors
    ///
    /// [`CronError::TooMany`] at the limit; [`CronError::NeverFires`] if no
    /// tick is left before the end of the range `Cron::next_after` covers.
    pub(crate) fn add(
        &mut self,
        cron: Cron,
        handler: u32,
        payload: Arc<[u8]>,
        now_us: u64,
    ) -> Result<ScheduleId, CronError> {
        if self.by_id.len() >= self.limit {
            return Err(CronError::TooMany { limit: self.limit });
        }
        let Some(next) = cron.next_after(secs(now_us)) else {
            return Err(CronError::NeverFires);
        };
        self.last_id += 1;
        let id = self.last_id;
        self.order.insert((next, id));
        self.by_id.insert(
            id,
            Schedule {
                cron,
                handler,
                payload,
                next,
            },
        );
        Ok(ScheduleId(id))
    }

    /// Removes a schedule; `false` if it is not here.
    pub(crate) fn remove(&mut self, id: ScheduleId) -> bool {
        match self.by_id.remove(&id.0) {
            Some(s) => {
                self.order.remove(&(s.next, id.0));
                true
            }
            None => false,
        }
    }

    /// Moves the tick of every schedule due by wall-clock microsecond
    /// `now_us` into `out`, and returns the wall-clock microsecond of the
    /// next tick. A schedule whose ticks the clock passed several of (the
    /// clock was stepped forward, or the timer was held up) fires once, and
    /// its next tick is the first after `now_us`, so a late timer never
    /// sends a burst. A tick never fires before its second has begun.
    pub(crate) fn take_due(&mut self, now_us: u64, out: &mut Vec<Tick>) -> Option<u64> {
        let now = secs(now_us);
        while let Some(&(t, id)) = self.order.first() {
            if t > now {
                break;
            }
            self.order.pop_first();
            let Some(s) = self.by_id.get_mut(&id) else {
                continue;
            };
            out.push(Tick {
                handler: s.handler,
                payload: s.payload.clone(),
            });
            // `t <= now`, so this is strictly after both the tick that just
            // fired and the present second.
            match s.cron.next_after(now) {
                Some(n) => {
                    s.next = n;
                    self.order.insert((n, id));
                }
                // 2^60 seconds after 1970: nothing is left to fire.
                None => {
                    self.by_id.remove(&id);
                }
            }
        }
        self.order
            .first()
            .map(|&(t, _)| u64::try_from(t).map_or(0, |t| t.saturating_mul(1_000_000)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000;
    /// 2026-12-03 00:00:00 UTC.
    const DAY: u64 = 1_796_256_000 * S;

    fn cron(expr: &str) -> Cron {
        match Cron::parse(expr) {
            Ok(c) => c,
            Err(e) => panic!("{expr}: {e}"),
        }
    }

    fn handlers(out: &[Tick]) -> Vec<u32> {
        out.iter().map(|t| t.handler).collect()
    }

    #[test]
    fn a_tick_fires_once_its_second_begins_and_never_before() {
        let mut s = Schedules::new(LIMIT);
        let none: Arc<[u8]> = Arc::from(&b""[..]);
        assert!(s.add(cron("* * * * *"), 1, none, DAY + 5 * S).is_ok());
        let mut out = Vec::new();
        // The next minute is 60 s after midnight.
        assert_eq!(
            s.take_due(DAY + 59 * S + 999_999, &mut out),
            Some(DAY + 60 * S)
        );
        assert!(out.is_empty());
        assert_eq!(s.take_due(DAY + 60 * S, &mut out), Some(DAY + 120 * S));
        assert_eq!(handlers(&out), [1]);
        out.clear();
        // The same second again fires nothing.
        assert_eq!(
            s.take_due(DAY + 60 * S + 500_000, &mut out),
            Some(DAY + 120 * S)
        );
        assert!(out.is_empty());
    }

    #[test]
    fn missed_ticks_fire_once_and_the_next_is_after_now() {
        let mut s = Schedules::new(LIMIT);
        let none: Arc<[u8]> = Arc::from(&b""[..]);
        assert!(s.add(cron("* * * * * *"), 7, none, DAY).is_ok());
        let mut out = Vec::new();
        // The clock jumps an hour ahead: one tick, not 3,600.
        let later = DAY + 3_600 * S + 250_000;
        assert_eq!(s.take_due(later, &mut out), Some(DAY + 3_601 * S));
        assert_eq!(handlers(&out), [7]);
    }

    #[test]
    fn a_clock_set_back_fires_nothing_early_and_nothing_twice() {
        let mut s = Schedules::new(LIMIT);
        let none: Arc<[u8]> = Arc::from(&b""[..]);
        assert!(s.add(cron("30 * * * *"), 3, none, DAY).is_ok());
        let mut out = Vec::new();
        assert_eq!(s.take_due(DAY + 1_800 * S, &mut out), Some(DAY + 5_400 * S));
        assert_eq!(out.len(), 1);
        out.clear();
        // Set back ten minutes: the 00:30 tick already ran, so nothing runs
        // until 01:30.
        assert_eq!(s.take_due(DAY + 1_200 * S, &mut out), Some(DAY + 5_400 * S));
        assert_eq!(s.take_due(DAY + 1_800 * S, &mut out), Some(DAY + 5_400 * S));
        assert!(out.is_empty());
    }

    #[test]
    fn ticks_come_out_in_time_order_and_removed_schedules_never_fire() {
        let mut s = Schedules::new(LIMIT);
        let p: Arc<[u8]> = Arc::from(&b"payload"[..]);
        let mut ids = Vec::new();
        for (h, expr) in [(1, "5 0 * * *"), (2, "1 0 * * *"), (3, "3 0 * * *")] {
            match s.add(cron(expr), h, p.clone(), DAY) {
                Ok(id) => ids.push(id),
                Err(e) => panic!("{e}"),
            }
        }
        assert_ne!(ids[0], ids[1]);
        assert!(s.remove(ids[2]));
        assert!(!s.remove(ids[2]), "removed twice");
        let mut out = Vec::new();
        assert_eq!(
            s.take_due(DAY + 3_600 * S, &mut out),
            Some(DAY + 86_460 * S)
        );
        assert_eq!(handlers(&out), [2, 1]);
        assert!(out.iter().all(|t| &*t.payload == b"payload"));
        assert!(s.remove(ids[0]) && s.remove(ids[1]));
        assert_eq!(s.take_due(DAY + 90_000 * S, &mut out), None);
        assert!(s.is_empty());
    }

    #[test]
    fn the_limit_is_exact_and_frees_with_remove() {
        let mut s = Schedules::new(3);
        let none: Arc<[u8]> = Arc::from(&b""[..]);
        let mut ids = Vec::new();
        for _ in 0..3 {
            match s.add(cron("@daily"), 0, none.clone(), DAY) {
                Ok(id) => ids.push(id),
                Err(e) => panic!("{e}"),
            }
        }
        assert!(matches!(
            s.add(cron("@daily"), 0, none.clone(), DAY),
            Err(CronError::TooMany { limit: 3 })
        ));
        assert!(s.remove(ids[1]));
        assert!(s.add(cron("@daily"), 0, none, DAY).is_ok());
        assert_eq!(s.len(), 3);
    }

    #[test]
    fn a_clock_before_1970_or_at_the_end_of_its_range_is_safe() {
        let mut s = Schedules::new(LIMIT);
        let none: Arc<[u8]> = Arc::from(&b""[..]);
        // `wall_us` reads 0 before 1970.
        assert!(s.add(cron("@hourly"), 0, none.clone(), 0).is_ok());
        let mut out = Vec::new();
        assert_eq!(s.take_due(0, &mut out), Some(3_600 * S));
        // The largest wall clock `wall_us` can read: the next tick's
        // microsecond saturates instead of overflowing.
        assert!(s.add(cron("@hourly"), 1, none, u64::MAX).is_ok());
        assert_eq!(s.take_due(u64::MAX, &mut out), Some(u64::MAX));
        assert_eq!(handlers(&out), [0]);
    }
}
