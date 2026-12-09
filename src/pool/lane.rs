//! Lanes: named, bounded rings with weights, and the deficit round robin
//! each worker uses to pick the next one (PLAN 5.6, D-044, RESEARCH I-08).
//!
//! Lane 0 is `"default"`, where a job goes when it names no lane. Every
//! worker keeps its own deficit state, so picking a lane writes nothing
//! shared: a worker takes up to its lane's weight in jobs from one lane,
//! then moves to the next, and a lane found empty loses its credit. Since
//! every worker serves the lanes in proportion to their weights, the pool
//! does too, and a lane with work is reached at least once per round of at
//! most the sum of the weights in jobs per worker, so no lane starves.
//!
//! With one lane the pick is a single branch before the ring's own pop.

use crate::error::BuildError;
use crate::pool::cell::{WORDS, Words};
use crate::queue::Ring;

/// The lane a job goes to when it names none.
pub(crate) const DEFAULT: &str = "default";
/// The most lanes a pool has, `"default"` included. The lane index rides in
/// 8 bits of a job's header; each lane's ring is allocated at `build`.
pub(crate) const MAX_LANES: usize = 64;
/// The largest weight: at most this many jobs in a row from one lane per
/// worker, which bounds how long the other lanes wait.
pub(crate) const MAX_WEIGHT: u32 = 1_000;
/// The longest lane name, in bytes.
pub(crate) const MAX_NAME: usize = 64;

/// One lane.
pub(crate) struct Lane {
    pub(crate) name: Box<str>,
    pub(crate) weight: u32,
    pub(crate) ring: Ring<WORDS>,
}

/// Every lane of a pool, in index order. Fixed at `build`.
pub(crate) struct Lanes {
    lanes: Box<[Lane]>,
}

/// A lane name is 1 to 64 bytes of ASCII letters, digits, and `-_.:`, so
/// it is safe as a key in any store, a metric label, or a log field.
fn name_ok(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

/// Checks the lanes a builder declared and puts `"default"` first, with
/// weight 1 unless it was declared too.
pub(crate) fn check(declared: &[(String, u32)]) -> Result<Vec<(Box<str>, u32)>, BuildError> {
    let mut out: Vec<(Box<str>, u32)> = vec![(DEFAULT.into(), 1)];
    for (name, weight) in declared {
        if !name_ok(name) {
            return Err(BuildError::LaneName { lane: name.clone() });
        }
        if *weight == 0 || *weight > MAX_WEIGHT {
            return Err(BuildError::LaneWeight { lane: name.clone() });
        }
        if name == DEFAULT {
            if declared.iter().filter(|(n, _)| n == DEFAULT).count() > 1 {
                return Err(BuildError::LaneName { lane: name.clone() });
            }
            out[0].1 = *weight;
            continue;
        }
        if out.iter().any(|(n, _)| **n == **name) {
            return Err(BuildError::LaneName { lane: name.clone() });
        }
        if out.len() == MAX_LANES {
            return Err(BuildError::TooManyLanes { limit: MAX_LANES });
        }
        out.push((name.as_str().into(), *weight));
    }
    Ok(out)
}

impl Lanes {
    /// Lanes from [`check`]'s list, each with a ring of `capacity` jobs.
    pub(crate) fn new(list: Vec<(Box<str>, u32)>, capacity: usize) -> Self {
        Lanes {
            lanes: list
                .into_iter()
                .map(|(name, weight)| Lane {
                    name,
                    weight,
                    ring: Ring::new(capacity),
                })
                .collect(),
        }
    }

    pub(crate) fn all(&self) -> &[Lane] {
        &self.lanes
    }

    pub(crate) fn len(&self) -> usize {
        self.lanes.len()
    }

    /// The index of the lane called `name`. A linear scan: a pool has at
    /// most 64 lanes, and a submit that names none never calls this.
    pub(crate) fn index(&self, name: &str) -> Option<u8> {
        self.lanes
            .iter()
            .position(|l| *l.name == *name)
            .and_then(|i| u8::try_from(i).ok())
    }

    /// The name of lane `i` (`"default"` for an index the pool does not
    /// have, which only forged words could carry).
    pub(crate) fn name(&self, i: u8) -> &str {
        self.lanes.get(usize::from(i)).map_or(DEFAULT, |l| &l.name)
    }

    /// Pushes a job into lane `i`; false if that lane is full. An index the
    /// pool does not have goes to `"default"`.
    #[inline]
    pub(crate) fn push(&self, i: u8, w: &Words) -> bool {
        match self.lanes.get(usize::from(i)) {
            Some(l) => l.ring.push(w),
            None => self.lanes[0].ring.push(w),
        }
    }

    /// True when no lane holds a job. A hint, as `Ring::is_empty` is.
    pub(crate) fn is_empty(&self) -> bool {
        self.lanes.iter().all(|l| l.ring.is_empty())
    }

    /// Takes any job, lane by lane: for shutdown's report.
    pub(crate) fn pop_any(&self) -> Option<Words> {
        self.lanes.iter().find_map(|l| l.ring.pop())
    }
}

/// One worker's place in the deficit round robin.
pub(crate) struct Picker {
    /// The lane being served.
    cur: usize,
    /// Jobs it may still take from that lane this round.
    left: u32,
}

impl Picker {
    /// Workers start on different lanes, so they do not all take from the
    /// same ring at once.
    pub(crate) fn new(slot: usize, lanes: &Lanes) -> Self {
        let cur = slot % lanes.len().max(1);
        Picker {
            cur,
            left: lanes.all().get(cur).map_or(1, |l| l.weight),
        }
    }

    /// The next job by deficit round robin, or `None` when every lane is
    /// empty.
    #[inline]
    pub(crate) fn pick(&mut self, lanes: &Lanes) -> Option<Words> {
        let all = lanes.all();
        if all.len() == 1 {
            return all[0].ring.pop();
        }
        self.pick_among(all)
    }

    #[inline(never)]
    fn pick_among(&mut self, all: &[Lane]) -> Option<Words> {
        // Every lane is visited once, and the current one once more: it may
        // have had no credit left on the first visit.
        for _ in 0..=all.len() {
            let lane = &all[self.cur];
            if self.left > 0 {
                if let Some(w) = lane.ring.pop() {
                    self.left -= 1;
                    return Some(w);
                }
            }
            // Empty, or its credit used: the next lane gets a full round.
            // An empty lane keeps no credit, so it cannot save up a burst.
            self.cur = (self.cur + 1) % all.len();
            self.left = all[self.cur].weight;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn lanes(spec: &[(&str, u32)], capacity: usize) -> Lanes {
        let declared: Vec<(String, u32)> = spec.iter().map(|&(n, w)| (n.into(), w)).collect();
        match check(&declared) {
            Ok(list) => Lanes::new(list, capacity),
            Err(e) => panic!("{e}"),
        }
    }

    fn job(lane: u8, n: u64) -> Words {
        let mut w = [0u64; WORDS];
        w[0] = u64::from(lane);
        w[1] = n;
        w
    }

    #[test]
    fn default_comes_first_and_can_be_weighted() {
        let l = lanes(&[("critical", 8), ("bulk", 1)], 4);
        let names: Vec<&str> = l.all().iter().map(|l| &*l.name).collect();
        assert_eq!(names, ["default", "critical", "bulk"]);
        assert_eq!(l.index("bulk"), Some(2));
        assert_eq!(l.index("nope"), None);
        assert_eq!(l.name(1), "critical");
        assert_eq!(l.name(200), "default");
        let l = lanes(&[("bulk", 1), ("default", 5)], 4);
        assert_eq!(l.all()[0].weight, 5);
        assert_eq!(l.len(), 2);
    }

    #[test]
    fn bad_lanes_are_refused_with_their_name() {
        let refuse = |spec: &[(&str, u32)]| {
            let declared: Vec<(String, u32)> = spec.iter().map(|&(n, w)| (n.into(), w)).collect();
            check(&declared).err()
        };
        for bad in ["", "has space", "tab\t", "é", &"x".repeat(MAX_NAME + 1)] {
            assert!(
                matches!(refuse(&[(bad, 1)]), Some(BuildError::LaneName { ref lane }) if lane == bad),
                "{bad:?}"
            );
        }
        assert!(check(&[("a-b_c.d:9".repeat(8)[..MAX_NAME].into(), 1)]).is_ok());
        assert!(matches!(
            refuse(&[("a", 1), ("a", 2)]),
            Some(BuildError::LaneName { ref lane }) if lane == "a"
        ));
        assert!(matches!(
            refuse(&[("default", 1), ("default", 2)]),
            Some(BuildError::LaneName { .. })
        ));
        for w in [0, MAX_WEIGHT + 1, u32::MAX] {
            assert!(matches!(
                refuse(&[("a", w)]),
                Some(BuildError::LaneWeight { ref lane }) if lane == "a"
            ));
        }
        assert!(check(&[("a".into(), MAX_WEIGHT)]).is_ok());
        let names: Vec<String> = (0..MAX_LANES).map(|i| format!("l{i}")).collect();
        let fit: Vec<(String, u32)> = names[..MAX_LANES - 1]
            .iter()
            .map(|n| (n.clone(), 1))
            .collect();
        assert!(check(&fit).is_ok());
        let over: Vec<(String, u32)> = names.iter().map(|n| (n.clone(), 1)).collect();
        assert!(matches!(
            check(&over),
            Err(BuildError::TooManyLanes { limit: MAX_LANES })
        ));
    }

    #[test]
    fn one_lane_is_its_ring_in_order() {
        let l = lanes(&[], 8);
        let mut p = Picker::new(3, &l);
        for n in 0..5 {
            assert!(l.push(0, &job(0, n)));
        }
        let got: Vec<u64> = std::iter::from_fn(|| p.pick(&l)).map(|w| w[1]).collect();
        assert_eq!(got, [0, 1, 2, 3, 4]);
        assert!(l.is_empty());
    }

    #[test]
    fn full_lanes_are_served_by_weight_and_empty_ones_keep_no_credit() {
        let l = lanes(&[("a", 3), ("b", 2)], 64);
        let mut p = Picker::new(0, &l);
        for n in 0..12 {
            for lane in 0..3 {
                assert!(l.push(lane, &job(lane, n)));
            }
        }
        let order: Vec<u64> = (0..12).filter_map(|_| p.pick(&l)).map(|w| w[0]).collect();
        // default 1, a 3, b 2, then round again.
        assert_eq!(order, [0, 1, 1, 1, 2, 2, 0, 1, 1, 1, 2, 2]);
        // Drain "default" and "a"; "b" alone is served without a gap.
        while l.all()[0].ring.pop().is_some() {}
        while l.all()[1].ring.pop().is_some() {}
        let rest: Vec<u64> = std::iter::from_fn(|| p.pick(&l)).map(|w| w[0]).collect();
        assert_eq!(rest, [2; 8]);
        // "a" was empty: it comes back with one round's credit, no more.
        for n in 0..6 {
            assert!(l.push(1, &job(1, n)));
            assert!(l.push(2, &job(2, n)));
        }
        let next: Vec<u64> = (0..5).filter_map(|_| p.pick(&l)).map(|w| w[0]).collect();
        assert_eq!(next.iter().filter(|&&x| x == 1).count(), 3);
        assert_eq!(next.iter().filter(|&&x| x == 2).count(), 2);
    }

    #[test]
    fn a_push_to_a_full_lane_fails_and_leaves_the_others_open() {
        let l = lanes(&[("small", 1)], 2);
        assert!(l.push(1, &job(1, 0)) && l.push(1, &job(1, 1)));
        assert!(!l.push(1, &job(1, 2)));
        assert!(l.push(0, &job(0, 0)));
        // An index the pool does not have goes to "default".
        assert!(l.push(77, &job(0, 1)));
        assert_eq!(l.all()[0].ring.pop().map(|w| w[1]), Some(0));
        assert_eq!(l.all()[0].ring.pop().map(|w| w[1]), Some(1));
        assert!(l.pop_any().is_some() && l.pop_any().is_some() && l.pop_any().is_none());
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: if cfg!(miri) { 4 } else { 256 },
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        /// I-08's measure: with every lane full, each lane's share of any
        /// whole number of rounds equals its weight over the total, and any
        /// prefix is off by less than one round's credit per lane.
        #[test]
        fn shares_follow_the_weights(
            weights in prop::collection::vec(1u32..=20, 1..6),
            slot in 0usize..8,
            rounds in 1usize..6,
        ) {
            let spec: Vec<(String, u32)> =
                weights.iter().enumerate().map(|(i, &w)| (format!("l{i}"), w)).collect();
            let list = check(&spec).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let all: Vec<u32> = list.iter().map(|(_, w)| *w).collect();
            let round: usize = all.iter().map(|&w| w as usize).sum();
            let total = round * rounds;
            let l = Lanes::new(list, total.next_power_of_two());
            for (i, _) in all.iter().enumerate() {
                for n in 0..total {
                    prop_assert!(l.push(i as u8, &job(i as u8, n as u64)));
                }
            }
            let mut p = Picker::new(slot, &l);
            let mut counts = vec![0usize; all.len()];
            for k in 1..=total {
                let Some(w) = p.pick(&l) else {
                    return Err(TestCaseError::fail("a lane ran dry"));
                };
                counts[w[0] as usize] += 1;
                for (i, &wt) in all.iter().enumerate() {
                    let ideal = k as f64 * f64::from(wt) / round as f64;
                    prop_assert!((counts[i] as f64 - ideal).abs() <= f64::from(wt) + 1.0,
                        "lane {} after {}: {} vs {}", i, k, counts[i], ideal);
                }
            }
            for (i, &wt) in all.iter().enumerate() {
                prop_assert_eq!(counts[i], wt as usize * rounds);
            }
        }
    }
}
