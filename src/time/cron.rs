//! Cron expressions: parsed once, and the next fire time computed field by
//! field, never by scanning second by second (RESEARCH I-17, PLAN D-042).
//!
//! Grammar: Vixie cron's five fields (minute, hour, day of month, month,
//! day of week), or six with seconds first. Lists (`1,5`), ranges (`1-5`),
//! steps (`*/15`, `1-30/5`, and `5/20`, which runs from 5 to the top of the
//! field as cronie reads it), month and day names (`jan`, `mon`, any case),
//! 0 or 7 for Sunday, and the aliases `@yearly`, `@annually`, `@monthly`,
//! `@weekly`, `@daily`, `@midnight`, `@hourly`. Vixie's day rule: when both
//! day fields are restricted, a day matches if either matches; a field
//! counts as unrestricted when it starts with `*` (so `*/2` does too, as in
//! Vixie). Times are Unix seconds in UTC.
//!
//! The input is untrusted (DIRECTIVES section 2): more than 256 bytes or
//! anything but ASCII is refused before any work, no number has more than
//! two digits, every loop is bounded, and no input panics. An expression
//! that can never fire (`0 0 31 2 *`) is refused when it is parsed.

use crate::error::CronError;

/// Longest expression accepted, in bytes.
pub(crate) const MAX_LEN: usize = 256;

/// Times further than this from 1970, in seconds (about 36 billion years),
/// have no next fire time; it keeps every step of the search free of
/// overflow.
const MAX_ABS_TIME: i64 = 1 << 60;

/// One Gregorian cycle, 400 years, in seconds (an upper bound): every
/// expression that parses fires within it.
const CYCLE: i64 = 400 * 366 * 86_400;

/// A parsed cron expression, for computing fire times outside a pool.
///
/// [`Pool::cron`](crate::Pool::cron) parses its expression the same way;
/// `Cron` gives the parser and the next-fire search to callers that keep
/// their own schedules (a store that plans ticks, a UI that shows the next
/// run). The grammar is the one [`Pool::cron`](crate::Pool::cron)
/// documents: five fields, or six with seconds first, at most 256 bytes of
/// ASCII, evaluated in UTC.
///
/// The input is treated as untrusted: anything over 256 bytes or not ASCII
/// is refused before any work, every loop is bounded, and no input panics.
/// An expression that can never fire (the 30th of February) is refused by
/// [`parse`](Cron::parse), so a `Cron` always has a next fire time inside
/// the range [`next_after`](Cron::next_after) covers.
///
/// ```
/// use task_io::Cron;
///
/// // Every 15 minutes during the 09:00 hour, Monday to Friday.
/// let cron = Cron::parse("*/15 9 * * mon-fri")?;
/// // 2026-12-07 (a Monday) 09:05:00 UTC.
/// let after = 1_796_634_300;
/// assert_eq!(cron.next_after(after), Some(after + 600)); // 09:15:00
///
/// let same: Cron = "*/15 9 * * MON-FRI".parse()?;
/// assert_eq!(same, cron);
/// # Ok::<(), task_io::CronError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cron {
    seconds: u64, // bits 0..=59
    minutes: u64, // bits 0..=59
    hours: u32,   // bits 0..=23
    dom: u32,     // bits 1..=31
    months: u16,  // bits 1..=12
    dow: u8,      // bits 0..=6, Sunday = 0
    dom_star: bool,
    dow_star: bool,
}

impl std::str::FromStr for Cron {
    type Err = CronError;

    /// Same as [`Cron::parse`].
    fn from_str(expr: &str) -> Result<Cron, CronError> {
        Cron::parse(expr)
    }
}

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

fn bad(at: usize, reason: &'static str) -> CronError {
    CronError::Parse { at, reason }
}

/// One field's bounds and names.
struct Spec {
    lo: u32,
    hi: u32,
    names: &'static [&'static str],
    /// The value of the first name.
    name_base: u32,
}

const SECOND: Spec = Spec {
    lo: 0,
    hi: 59,
    names: &[],
    name_base: 0,
};
const MINUTE: Spec = SECOND;
const HOUR: Spec = Spec {
    lo: 0,
    hi: 23,
    names: &[],
    name_base: 0,
};
const DAY_OF_MONTH: Spec = Spec {
    lo: 1,
    hi: 31,
    names: &[],
    name_base: 0,
};
const MONTH: Spec = Spec {
    lo: 1,
    hi: 12,
    names: &MONTHS,
    name_base: 1,
};
/// 0 to 7: 7 is Sunday too.
const DAY_OF_WEEK: Spec = Spec {
    lo: 0,
    hi: 7,
    names: &DAYS,
    name_base: 0,
};

/// A number or a name at byte `at`.
fn number(s: &str, at: usize, spec: &Spec) -> Result<u32, CronError> {
    if s.is_empty() {
        return Err(bad(at, "expected a number"));
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        // No field needs more than two digits; refusing longer numbers
        // also rules out overflow.
        if s.len() > 2 {
            return Err(bad(at, "number out of range"));
        }
        return s.parse().map_err(|_| bad(at, "expected a number"));
    }
    if spec.names.is_empty() || s.len() != 3 {
        return Err(bad(at, "expected a number"));
    }
    let lower = s.to_ascii_lowercase();
    spec.names
        .iter()
        .position(|n| *n == lower)
        .map(|i| i as u32 + spec.name_base)
        .ok_or_else(|| bad(at, "unknown month or day name"))
}

/// Parses the field `s`, which starts at byte `at`, into a bit set over
/// `spec.lo..=spec.hi`.
fn field(s: &str, at: usize, spec: &Spec) -> Result<u64, CronError> {
    let mut bits = 0u64;
    let mut start = at;
    for item in s.split(',') {
        if item.is_empty() {
            return Err(bad(start, "empty list item"));
        }
        let (range, step) = match item.split_once('/') {
            Some((r, st)) => {
                let st_at = start + r.len() + 1;
                let st = number(st, st_at, &SECOND)?;
                if st == 0 || st > spec.hi - spec.lo + 1 {
                    return Err(bad(st_at, "step is 0 or larger than the field"));
                }
                (r, st)
            }
            None => (item, 1),
        };
        let (a, b, b_at) = if range == "*" {
            (spec.lo, spec.hi, start)
        } else if let Some((a, b)) = range.split_once('-') {
            let b_at = start + a.len() + 1;
            (number(a, start, spec)?, number(b, b_at, spec)?, b_at)
        } else {
            let a = number(range, start, spec)?;
            // `a/n` runs from a to the top of the field (cronie's reading).
            (a, if step > 1 { spec.hi } else { a }, start)
        };
        if a < spec.lo || a > spec.hi {
            return Err(bad(start, "number out of range"));
        }
        if b > spec.hi {
            return Err(bad(b_at, "number out of range"));
        }
        if a > b {
            return Err(bad(start, "range runs backward"));
        }
        let mut v = a;
        while v <= b {
            bits |= 1 << v;
            v += step;
        }
        start += item.len() + 1;
    }
    Ok(bits)
}

impl Cron {
    /// Parses `expr`.
    ///
    /// # Errors
    ///
    /// [`CronError::Parse`] with the byte offset of the problem and what
    /// was expected there, or [`CronError::NeverFires`] for an expression
    /// that matches no date.
    ///
    /// ```
    /// use task_io::{Cron, CronError};
    ///
    /// assert!(Cron::parse("@daily").is_ok());
    /// assert!(matches!(Cron::parse("61 * * * *"), Err(CronError::Parse { at: 0, .. })));
    /// assert!(matches!(Cron::parse("0 0 30 2 *"), Err(CronError::NeverFires)));
    /// ```
    pub fn parse(expr: &str) -> Result<Cron, CronError> {
        if expr.len() > MAX_LEN {
            return Err(bad(MAX_LEN, "longer than 256 bytes"));
        }
        if let Some(at) = expr.bytes().position(|b| !b.is_ascii()) {
            return Err(bad(at, "not ASCII"));
        }
        // Fields with their byte offsets; at most 7 are kept, enough to
        // tell a wrong count.
        let mut fields: Vec<(usize, &str)> = Vec::with_capacity(7);
        let mut i = 0;
        let b = expr.as_bytes();
        while i < b.len() && fields.len() < 7 {
            if b[i].is_ascii_whitespace() {
                i += 1;
                continue;
            }
            let start = i;
            while i < b.len() && !b[i].is_ascii_whitespace() {
                i += 1;
            }
            fields.push((start, &expr[start..i]));
        }
        if let [(at, alias)] = fields[..] {
            if let Some(name) = alias.strip_prefix('@') {
                return Cron::parse(match name {
                    "yearly" | "annually" => "0 0 1 1 *",
                    "monthly" => "0 0 1 * *",
                    "weekly" => "0 0 * * 0",
                    "daily" | "midnight" => "0 0 * * *",
                    "hourly" => "0 * * * *",
                    _ => return Err(bad(at, "unknown alias")),
                });
            }
        }
        let (seconds, rest) = match fields.len() {
            5 => (1, &fields[..]),
            6 => (field(fields[0].1, fields[0].0, &SECOND)?, &fields[1..]),
            n => {
                // Past six, the seventh field; short, the end.
                let at = if n > 6 { fields[6].0 } else { expr.len() };
                return Err(bad(at, "expected 5 fields, or 6 with seconds first"));
            }
        };
        let [mi, h, dom, mo, dow] = [rest[0], rest[1], rest[2], rest[3], rest[4]];
        let dow7 = field(dow.1, dow.0, &DAY_OF_WEEK)?;
        let c = Cron {
            seconds,
            minutes: field(mi.1, mi.0, &MINUTE)?,
            hours: field(h.1, h.0, &HOUR)? as u32,
            dom: field(dom.1, dom.0, &DAY_OF_MONTH)? as u32,
            months: field(mo.1, mo.0, &MONTH)? as u16,
            dow: ((dow7 & 0x7f) | ((dow7 >> 7) & 1)) as u8,
            dom_star: dom.1.starts_with('*'),
            dow_star: dow.1.starts_with('*'),
        };
        // With day of week unrestricted, the days are the day-of-month set
        // alone, which can miss every chosen month. In every other case
        // some day matches: a restricted weekday falls on every date of
        // every month within a 400-year cycle, and an unrestricted
        // day-of-month field holds the 1st.
        if c.dow_star && !c.dom_star {
            let first = c.dom.trailing_zeros();
            if !(1..=12u32).any(|m| c.months & (1 << m) != 0 && first <= max_days(m)) {
                return Err(CronError::NeverFires);
            }
        }
        Ok(c)
    }

    /// The days of month `m` of year `y` that match the day rule, as bits
    /// `1..=days_in_month`; `wd1` is the weekday of the 1st.
    fn day_mask(&self, y: i64, m: u32, wd1: u32) -> u32 {
        let dim = days_in_month(y, m);
        let valid = ((1u64 << (dim + 1)) - 2) as u32;
        let mut by_weekday = 0u32;
        for j in 0..7 {
            if self.dow & (1 << ((wd1 + j) % 7)) != 0 {
                let mut k = j + 1;
                while k <= dim {
                    by_weekday |= 1 << k;
                    k += 7;
                }
            }
        }
        let days = if self.dom_star || self.dow_star {
            self.dom & by_weekday
        } else {
            self.dom | by_weekday
        };
        days & valid
    }

    /// Whether second `t` (Unix seconds, UTC) matches. Written from the
    /// rules directly, not from `day_mask`, so the tests and the fuzz
    /// target check `next_after` against an independent reading.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn matches(&self, t: i64) -> bool {
        let days = t.div_euclid(86_400);
        let (_, m, d) = civil_from_days(days);
        let (h, mi, s) = hms(t.rem_euclid(86_400));
        let dom_ok = self.dom & (1 << d) != 0;
        let dow_ok = self.dow & (1 << weekday(days)) != 0;
        let day_ok = if self.dom_star || self.dow_star {
            dom_ok && dow_ok
        } else {
            dom_ok || dow_ok
        };
        self.months & (1 << m) != 0
            && day_ok
            && self.hours & (1 << h) != 0
            && self.minutes & (1 << mi) != 0
            && self.seconds & (1 << s) != 0
    }

    /// The first matching second strictly after `after`, both in Unix
    /// seconds, UTC.
    ///
    /// `None` only when `after` is more than 2^60 seconds (about 36 billion
    /// years) from 1970 either way; otherwise always `Some`, since
    /// [`parse`](Cron::parse) refuses an expression that never fires. The
    /// search jumps field by field, so it takes at most a few hundred steps
    /// even for the rarest expression (a leap day that falls on a given
    /// weekday), and it never allocates.
    ///
    /// ```
    /// use task_io::Cron;
    ///
    /// let new_year = Cron::parse("@yearly")?;
    /// // 2026-12-07 09:05:00 UTC to 2027-01-01 00:00:00 UTC.
    /// assert_eq!(new_year.next_after(1_796_634_300), Some(1_798_761_600));
    /// assert_eq!(new_year.next_after(i64::MAX), None);
    /// # Ok::<(), task_io::CronError>(())
    /// ```
    pub fn next_after(&self, after: i64) -> Option<i64> {
        if !(-MAX_ABS_TIME..=MAX_ABS_TIME).contains(&after) {
            return None;
        }
        let mut t = after + 1;
        let limit = t + CYCLE;
        // Each pass moves `t` forward to the next candidate month, day,
        // hour, minute, or second, so the loop ends within a few hundred
        // passes even for the rarest schedule (a leap day on a weekday).
        while t < limit {
            let days = t.div_euclid(86_400);
            let (y, m, d) = civil_from_days(days);
            if self.months & (1 << m) == 0 {
                let (ny, nm) = next_month(self.months, y, m);
                t = days_from_civil(ny, nm, 1) * 86_400;
                continue;
            }
            // The month's matching days as one mask: a miss jumps straight
            // to the next matching day.
            let mask = self.day_mask(y, m, weekday(days - i64::from(d - 1)));
            if mask & (1 << d) == 0 {
                t = match next_bit(u64::from(mask), d + 1, days_in_month(y, m)) {
                    Some(nd) => (days + i64::from(nd - d)) * 86_400,
                    None => {
                        let (ny, nm) = next_month(self.months, y, m);
                        days_from_civil(ny, nm, 1) * 86_400
                    }
                };
                continue;
            }
            let day = days * 86_400;
            let (h, mi, s) = hms(t.rem_euclid(86_400));
            if self.hours & (1 << h) == 0 {
                t = match next_bit(u64::from(self.hours), h + 1, 23) {
                    Some(nh) => day + i64::from(nh) * 3600,
                    None => day + 86_400,
                };
                continue;
            }
            let hour = day + i64::from(h) * 3600;
            if self.minutes & (1 << mi) == 0 {
                t = match next_bit(self.minutes, mi + 1, 59) {
                    Some(nmi) => hour + i64::from(nmi) * 60,
                    None => hour + 3600,
                };
                continue;
            }
            let minute = hour + i64::from(mi) * 60;
            if self.seconds & (1 << s) == 0 {
                t = match next_bit(self.seconds, s + 1, 59) {
                    Some(ns) => minute + i64::from(ns),
                    None => minute + 60,
                };
                continue;
            }
            return Some(t);
        }
        None
    }
}

/// Hour, minute, and second of a second of the day.
fn hms(secs: i64) -> (u32, u32, u32) {
    let secs = secs as u32;
    (secs / 3600, secs % 3600 / 60, secs % 60)
}

/// The lowest set bit in `from..=hi`.
fn next_bit(bits: u64, from: u32, hi: u32) -> Option<u32> {
    if from > hi {
        return None;
    }
    let b = (bits >> from << from).trailing_zeros();
    (b <= hi).then_some(b)
}

/// The next month in `set` after month `m` of year `y`.
fn next_month(set: u16, y: i64, m: u32) -> (i64, u32) {
    match next_bit(u64::from(set), m + 1, 12) {
        Some(nm) => (y, nm),
        None => (y + 1, u64::from(set).trailing_zeros()),
    }
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: u32) -> u32 {
    if m == 2 && !is_leap(y) {
        28
    } else {
        max_days(m)
    }
}

fn max_days(m: u32) -> u32 {
    match m {
        2 => 29,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// 0 = Sunday. 1970-01-01 was a Thursday.
fn weekday(days: i64) -> u32 {
    (days + 4).rem_euclid(7) as u32
}

/// Howard Hinnant's `days_from_civil`: days since 1970-01-01.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Howard Hinnant's `civil_from_days`.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// What the fuzz target checks for one input, and the tests too: parsing
/// never panics, and a parsed expression's next fire time is after the
/// start, matches, and has a later one.
#[cfg(any(test, fuzzing))]
pub(crate) fn check(expr: &str, after: i64) -> Result<(), String> {
    let Ok(c) = Cron::parse(expr) else {
        return Ok(());
    };
    let after = after.clamp(-MAX_ABS_TIME, MAX_ABS_TIME - CYCLE);
    let Some(t) = c.next_after(after) else {
        return Err(format!("{expr:?}: no fire time after {after}"));
    };
    if t <= after || !c.matches(t) {
        return Err(format!("{expr:?}: {t} after {after} does not match"));
    }
    match c.next_after(t) {
        Some(n) if n > t => Ok(()),
        n => Err(format!("{expr:?}: after {t} came {n:?}")),
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(y: i64, m: u32, d: u32, h: i64, mi: i64, s: i64) -> i64 {
        days_from_civil(y, m, d) * 86_400 + h * 3600 + mi * 60 + s
    }

    /// The oracle: scan forward one step at a time, up to `horizon` steps.
    fn brute(c: &Cron, after: i64, step: i64, horizon: i64) -> Option<i64> {
        let start = (after.div_euclid(step) + 1) * step;
        (0..horizon)
            .map(|k| start + k * step)
            .find(|&t| c.matches(t))
    }

    fn parse_err(e: &str) -> (usize, &'static str) {
        match Cron::parse(e) {
            Err(CronError::Parse { at, reason }) => (at, reason),
            other => panic!("{e:?}: {other:?}"),
        }
    }

    #[test]
    fn a_tick_more_than_an_hour_off_is_found() {
        // Found by the seconds proptest under Miri: 01:00:24 on 1993-10-31,
        // and the next tick is 03:00:00 the same day.
        let c = Cron::parse("* 0-6 21,0,3 * * *").unwrap();
        assert_eq!(c.next_after(752_029_224), Some(752_036_400));
        assert_eq!(brute(&c, 752_029_224, 1, 86_400), Some(752_036_400));
    }

    #[test]
    fn civil_round_trip() {
        for z in [-719_468i64, -1, 0, 1, 11_016, 19_000, 47_482, 2_932_896] {
            let (y, m, d) = civil_from_days(z);
            assert_eq!(days_from_civil(y, m, d), z);
        }
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(weekday(0), 4);
        assert_eq!(civil_from_days(days_from_civil(2000, 2, 29)), (2000, 2, 29));
    }

    #[test]
    fn known_cases() {
        let t0 = at(2026, 1, 1, 0, 0, 0); // a Thursday
        let cases: &[(&str, i64)] = &[
            ("0 3 * * *", at(2026, 1, 1, 3, 0, 0)),
            ("*/15 * * * *", at(2026, 1, 1, 0, 15, 0)),
            ("@hourly", at(2026, 1, 1, 1, 0, 0)),
            ("0 0 31 * *", at(2026, 1, 31, 0, 0, 0)),
            ("0 0 * * mon", at(2026, 1, 5, 0, 0, 0)),
            ("0 0 * * 7", at(2026, 1, 4, 0, 0, 0)),
            // Both day fields restricted: the 15th or a Friday, whichever
            // comes first.
            ("0 0 15 * fri", at(2026, 1, 2, 0, 0, 0)),
            ("30 4 1 jan,jul *", at(2026, 1, 1, 4, 30, 0)),
            ("5/20 * * * *", at(2026, 1, 1, 0, 5, 0)),
            ("  0  3 * * *  ", at(2026, 1, 1, 3, 0, 0)),
            // Six fields: seconds first.
            ("*/10 * * * * *", at(2026, 1, 1, 0, 0, 10)),
            ("30 0 3 * * *", at(2026, 1, 1, 3, 0, 30)),
            ("0 0 0 1 1 *", at(2027, 1, 1, 0, 0, 0)),
            ("@yearly", at(2027, 1, 1, 0, 0, 0)),
        ];
        for (e, want) in cases {
            let c = Cron::parse(e).unwrap();
            assert_eq!(c.next_after(t0), Some(*want), "{e}");
        }
    }

    #[test]
    fn leap_days_are_found_and_never_invented() {
        let c = Cron::parse("0 0 29 2 *").unwrap();
        // 2100 is not a leap year: from 2097 the next 29 February is in
        // 2104. (A common crate gives no answer past 2099.)
        assert_eq!(
            c.next_after(at(2097, 1, 1, 0, 0, 0)),
            Some(at(2104, 2, 29, 0, 0, 0))
        );
        // 2000 is: divisible by 400.
        assert_eq!(
            c.next_after(at(1999, 3, 1, 0, 0, 0)),
            Some(at(2000, 2, 29, 0, 0, 0))
        );
        assert_eq!(
            c.next_after(at(2024, 2, 29, 0, 0, 0)),
            Some(at(2028, 2, 29, 0, 0, 0))
        );
        // A leap day that is also a Sunday (`*/7` is Sunday, and counts as
        // unrestricted, so both day fields must match): the rarest day a
        // schedule can name, and still found, with none skipped.
        let c = Cron::parse("0 0 29 2 */7").unwrap();
        let t = c.next_after(at(2026, 1, 1, 0, 0, 0)).unwrap();
        let first = (2026..2100)
            .filter(|&y| is_leap(y))
            .map(|y| days_from_civil(y, 2, 29))
            .find(|&d| weekday(d) == 0)
            .unwrap();
        assert_eq!(t, first * 86_400);
        assert_eq!(civil_from_days(first).1, 2);
        // The 31st only in months that have one.
        let c = Cron::parse("0 0 31 * *").unwrap();
        assert_eq!(
            c.next_after(at(2026, 3, 31, 0, 0, 0)),
            Some(at(2026, 5, 31, 0, 0, 0))
        );
        // The last second of a leap year, then the first of the next.
        let c = Cron::parse("59 59 23 31 12 *").unwrap();
        assert_eq!(
            c.next_after(at(2024, 1, 1, 0, 0, 0)),
            Some(at(2024, 12, 31, 23, 59, 59))
        );
    }

    #[test]
    fn bad_input_is_refused_with_its_offset() {
        let cases: &[(&str, usize, &str)] = &[
            ("", 0, "expected 5 fields, or 6 with seconds first"),
            ("* * * *", 7, "expected 5 fields, or 6 with seconds first"),
            (
                "* * * * * * *",
                12,
                "expected 5 fields, or 6 with seconds first",
            ),
            ("60 * * * *", 0, "number out of range"),
            ("* 24 * * *", 2, "number out of range"),
            ("* * 0 * *", 4, "number out of range"),
            ("* * * 13 *", 6, "number out of range"),
            ("* * * * 8", 8, "number out of range"),
            ("* * 1-32 * *", 6, "number out of range"),
            ("*/0 * * * *", 2, "step is 0 or larger than the field"),
            ("*/61 * * * *", 2, "step is 0 or larger than the field"),
            ("5-1 * * * *", 0, "range runs backward"),
            ("1- * * * *", 2, "expected a number"),
            ("1,,2 * * * *", 2, "empty list item"),
            ("1, * * * *", 2, "empty list item"),
            ("99999999999999999999 * * * *", 0, "number out of range"),
            ("* * * foo *", 6, "unknown month or day name"),
            ("* * * * x", 8, "expected a number"),
            ("@reboot", 0, "unknown alias"),
            ("  @nope", 2, "unknown alias"),
            ("* * * * \u{e9}", 8, "not ASCII"),
        ];
        for (e, want_at, want) in cases {
            assert_eq!(parse_err(e), (*want_at, *want), "{e:?}");
        }
        assert_eq!(parse_err(&"1 ".repeat(200)), (256, "longer than 256 bytes"));
        for never in ["0 0 31 2 *", "0 0 30,31 2 *", "0 0 0 31 4,6,9,11 *"] {
            assert!(
                matches!(Cron::parse(never), Err(CronError::NeverFires)),
                "{never}"
            );
        }
        // Vixie: with day of week restricted, the 31st of February is
        // reachable through the weekday, so it is not refused.
        assert!(Cron::parse("0 0 31 2 mon").is_ok());
    }

    #[test]
    fn times_far_from_1970_have_no_next_fire_and_never_overflow() {
        let c = Cron::parse("* * * * * *").unwrap();
        assert_eq!(c.next_after(MAX_ABS_TIME + 1), None);
        assert_eq!(c.next_after(i64::MAX), None);
        assert_eq!(c.next_after(i64::MIN), None);
        assert_eq!(c.next_after(-MAX_ABS_TIME), Some(-MAX_ABS_TIME + 1));
        let rare = Cron::parse("0 0 29 2 mon").unwrap();
        assert!(rare.next_after(MAX_ABS_TIME).is_some());
        assert!(rare.next_after(-MAX_ABS_TIME).is_some());
    }

    /// A random field over `lo..=hi`, in every form the grammar has.
    fn field_text(lo: u32, hi: u32) -> impl Strategy<Value = String> {
        let n = lo..=hi;
        let ab = (lo..=hi, lo..=hi).prop_map(|(a, b)| (a.min(b), a.max(b)));
        prop_oneof![
            Just("*".to_string()),
            (1..=hi - lo + 1).prop_map(|s| format!("*/{s}")),
            n.clone().prop_map(|v| v.to_string()),
            ab.clone().prop_map(|(a, b)| format!("{a}-{b}")),
            (ab, 1..=hi - lo + 1).prop_map(|((a, b), s)| format!("{a}-{b}/{s}")),
            prop::collection::vec(n, 1..4)
                .prop_map(|v| { v.iter().map(u32::to_string).collect::<Vec<_>>().join(",") }),
        ]
    }

    fn five_fields() -> impl Strategy<Value = String> {
        (
            field_text(0, 59),
            field_text(0, 23),
            field_text(1, 31),
            field_text(1, 12),
            field_text(0, 7),
        )
            .prop_map(|(a, b, c, d, e)| format!("{a} {b} {c} {d} {e}"))
    }

    fn config() -> ProptestConfig {
        ProptestConfig {
            // Miri interprets every step of the scans; a few cases still
            // reach every branch.
            cases: if cfg!(miri) { 4 } else { 512 },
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

        /// I-17's check: the field-by-field answer equals a minute-by-minute
        /// scan, on random expressions and start times from 1970 to 2099.
        #[test]
        fn next_fire_equals_a_minute_by_minute_scan(
            e in five_fields(),
            after in 0i64..130 * 365 * 86_400,
        ) {
            let Ok(c) = Cron::parse(&e) else { return Ok(()) };
            // Past the longest gap between leap days (8 years), under Miri
            // a much shorter one.
            let horizon = if cfg!(miri) { 3 * 24 * 60 } else { 9 * 366 * 24 * 60 };
            let fast = c.next_after(after);
            match (fast, brute(&c, after, 60, horizon)) {
                (Some(f), Some(s)) => prop_assert_eq!(f, s, "{:?} after {}", e, after),
                (Some(f), None) => prop_assert!(f > after + horizon * 60, "{:?} after {}", e, after),
                (None, s) => prop_assert!(false, "{:?} after {}: none, scan {:?}", e, after, s),
            }
            prop_assert_eq!(check(&e, after), Ok(()));
        }

        /// With seconds: equal to a second-by-second scan over two days
        /// (the seconds, minutes, and hours fields; the day fields are
        /// covered above).
        #[test]
        fn next_fire_with_seconds_equals_a_second_by_second_scan(
            s in field_text(0, 59),
            m in field_text(0, 59),
            h in field_text(0, 23),
            after in 0i64..130 * 365 * 86_400,
        ) {
            let e = format!("{s} {m} {h} * * *");
            let c = Cron::parse(&e).unwrap();
            // Every such expression fires within a day, so the two-day scan
            // always finds the tick. Miri's one-hour scan can miss one that
            // is further off (hours "21,0,3"): then the tick must lie past it.
            let horizon = if cfg!(miri) { 3_600 } else { 2 * 86_400 };
            match (c.next_after(after), brute(&c, after, 1, horizon)) {
                (fast, Some(s)) => prop_assert_eq!(fast, Some(s), "{:?} after {}", e, after),
                (Some(f), None) => prop_assert!(cfg!(miri) && f > after + horizon, "{:?} after {}: {}", e, after, f),
                (None, None) => prop_assert!(false, "{:?} after {}: never fires", e, after),
            }
        }

        /// Hostile input: text from the cron alphabet never panics, and
        /// whatever parses fires.
        #[test]
        fn random_text_never_panics(
            s in "[0-9*/, @a-z\t-]{0,40}",
            after in any::<i64>(),
        ) {
            prop_assert_eq!(check(&s, after), Ok(()));
        }
    }
}
