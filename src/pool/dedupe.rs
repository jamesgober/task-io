//! The idempotency index: which keys are in flight, and which completed
//! within the dedupe window (PLAN 5.9, D-048).
//!
//! A key is claimed when its job is accepted, kept while the job waits,
//! runs, and retries, and either marked done when the job completes or
//! released when it does not (dead-lettered, abandoned, refused, or handed
//! back at shutdown), so the same work can be submitted again. A done key
//! refuses duplicates until the window passes or the index holds its limit
//! of done keys, whichever comes first; keys in flight are bounded by the
//! pool's own capacities and never pushed out.
//!
//! Only keyed submits and keyed jobs' ends come here; a job without a key
//! never touches it. Keys are compared whole (never by hash alone), so a
//! submit is refused only by its own key. The maps hash with the standard
//! library's randomly keyed SipHash, so keys chosen by a client cannot
//! steer them into one bucket.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque, hash_map};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::job::JobId;

/// Longest key accepted, in bytes.
pub(crate) const KEY_LIMIT: usize = 128;

const SHARDS: usize = 16;

/// A key's job, and when it completed (pool tick, never 0) or 0 while it is
/// in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    id: JobId,
    done: u64,
}

#[derive(Default)]
struct Shard {
    map: HashMap<Arc<[u8]>, Entry>,
    /// Done keys, oldest first, with the tick each completed at.
    done: VecDeque<(u64, Arc<[u8]>)>,
}

pub(crate) struct Dedupe {
    shards: Box<[Mutex<Shard>]>,
    pick: RandomState,
    /// How long a done key refuses duplicates, in pool ticks (microseconds).
    window: u64,
    /// Done keys kept per shard.
    per_shard: usize,
    /// Done keys dropped before their window passed, to stay in the limit.
    early: AtomicU64,
}

fn lock(m: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    // Every change to a shard is one step that cannot panic halfway.
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Dedupe {
    /// An index whose done keys last `window_us` and number at most about
    /// `capacity` (rounded up to a multiple of the shard count).
    pub(crate) fn new(window_us: u64, capacity: usize) -> Self {
        Dedupe {
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
            pick: RandomState::new(),
            window: window_us,
            per_shard: capacity.div_ceil(SHARDS),
            early: AtomicU64::new(0),
        }
    }

    fn shard(&self, key: &[u8]) -> MutexGuard<'_, Shard> {
        let i = (self.pick.hash_one(key) as usize) % SHARDS;
        lock(&self.shards[i])
    }

    /// Claims `key` for job `id`: `Err` with the job that holds it, if one
    /// is in flight or completed within the window. `now` is read only when
    /// the key is found done, so a new key costs no clock read.
    pub(crate) fn claim(
        &self,
        key: &Arc<[u8]>,
        id: JobId,
        now: impl FnOnce() -> u64,
    ) -> Result<(), JobId> {
        let mut s = self.shard(key);
        // One lookup: the clone is a reference count, dropped on a refusal.
        match s.map.entry(key.clone()) {
            hash_map::Entry::Vacant(v) => {
                v.insert(Entry { id, done: 0 });
                Ok(())
            }
            hash_map::Entry::Occupied(mut e) => {
                let held = *e.get();
                // Done and past its window, not yet swept: free. Its place
                // in the done queue no longer matches and is skipped there.
                if held.done != 0 && now().saturating_sub(held.done) >= self.window {
                    e.insert(Entry { id, done: 0 });
                    Ok(())
                } else {
                    Err(held.id)
                }
            }
        }
    }

    /// Job `id` completed at tick `now`: its key now refuses duplicates for
    /// the window.
    pub(crate) fn complete(&self, key: &Arc<[u8]>, id: JobId, now: u64) {
        let mut s = self.shard(key);
        let done = now.max(1);
        let Some(e) = s.map.get_mut(&key[..]) else {
            return;
        };
        if e.id != id || e.done != 0 {
            return;
        }
        if self.window == 0 || self.per_shard == 0 {
            s.map.remove(&key[..]);
            return;
        }
        e.done = done;
        s.done.push_back((done, key.clone()));
        self.expire(&mut s, now);
    }

    /// Job `id` will not complete (refused, dead-lettered, abandoned, or
    /// handed back): its key is free again.
    pub(crate) fn release(&self, key: &[u8], id: JobId) {
        let mut s = self.shard(key);
        if s.map.get(key).is_some_and(|e| e.id == id && e.done == 0) {
            s.map.remove(key);
        }
    }

    /// Drops done keys older than the window, and the oldest beyond the
    /// limit. Runs as each key completes, so the queue never holds more
    /// than the limit; a claim that finds an expired key before it is
    /// swept treats it as free.
    fn expire(&self, s: &mut Shard, now: u64) {
        while let Some((at, _)) = s.done.front() {
            let old = now.saturating_sub(*at) >= self.window;
            let over = s.done.len() > self.per_shard;
            if !old && !over {
                break;
            }
            let Some((at, key)) = s.done.pop_front() else {
                break;
            };
            if s.map.get(&key[..]).is_some_and(|e| e.done == at) {
                s.map.remove(&key[..]);
                if !old {
                    self.early.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Done keys dropped before their window passed.
    #[cfg(test)]
    pub(crate) fn dropped_early(&self) -> u64 {
        self.early.load(Ordering::Relaxed)
    }

    /// Keys held, in flight and done.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|m| lock(m).map.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn key(s: &str) -> Arc<[u8]> {
        s.as_bytes().into()
    }

    fn id(n: u8) -> JobId {
        JobId::from_bytes([n; 16])
    }

    #[test]
    fn a_key_in_flight_or_done_within_the_window_refuses_its_duplicate() {
        let d = Dedupe::new(1_000, 100);
        let k = key("order-1");
        assert_eq!(d.claim(&k, id(1), || 10), Ok(()));
        assert_eq!(d.claim(&k, id(2), || 11), Err(id(1)), "in flight");
        d.complete(&k, id(1), 20);
        assert_eq!(d.claim(&k, id(3), || 1_019), Err(id(1)), "done, in window");
        assert_eq!(d.claim(&k, id(4), || 1_020), Ok(()), "window passed");
        assert_eq!(d.dropped_early(), 0);
    }

    #[test]
    fn a_released_key_is_free_and_only_its_own_job_releases_or_completes_it() {
        let d = Dedupe::new(1_000, 100);
        let k = key("k");
        assert_eq!(d.claim(&k, id(1), || 0), Ok(()));
        d.release(&k, id(9));
        d.complete(&k, id(9), 5);
        assert_eq!(d.claim(&k, id(2), || 6), Err(id(1)));
        d.release(&k, id(1));
        assert_eq!(d.len(), 0);
        assert_eq!(d.claim(&k, id(2), || 7), Ok(()));
        d.complete(&k, id(2), 8);
        // A done key is not released by a late release.
        d.release(&k, id(2));
        assert_eq!(d.claim(&k, id(3), || 9), Err(id(2)));
    }

    #[test]
    fn done_keys_stay_within_the_limit_oldest_first_and_in_flight_ones_stay() {
        // 16 shards of 1: at most 16 done keys.
        let d = Dedupe::new(u64::MAX, 16);
        let keys: Vec<_> = (0..200).map(|i| key(&format!("key-{i}"))).collect();
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(d.claim(k, id(i as u8), || i as u64), Ok(()));
        }
        for (i, k) in keys.iter().enumerate().take(150) {
            d.complete(k, id(i as u8), 1_000 + i as u64);
        }
        // The 50 in flight all remain; done keys were cut to the limit.
        assert!(d.len() <= 50 + 16, "{} keys held", d.len());
        for (i, k) in keys.iter().enumerate().skip(150) {
            assert_eq!(d.claim(k, id(255), || 5_000), Err(id(i as u8)));
        }
        assert!(d.dropped_early() >= 150 - 16);
    }

    #[test]
    fn a_window_of_zero_keeps_only_keys_in_flight() {
        let d = Dedupe::new(0, 100);
        let k = key("k");
        assert_eq!(d.claim(&k, id(1), || 0), Ok(()));
        assert_eq!(d.claim(&k, id(2), || 0), Err(id(1)));
        d.complete(&k, id(1), 1);
        assert_eq!(d.claim(&k, id(2), || 1), Ok(()));
    }

    #[test]
    fn an_expired_key_not_yet_swept_is_free_and_its_old_place_removes_nothing() {
        let d = Dedupe::new(100, 100);
        let k = key("k");
        assert_eq!(d.claim(&k, id(1), || 0), Ok(()));
        d.complete(&k, id(1), 10);
        // Nothing completed since, so nothing swept it: the claim finds it
        // past its window.
        assert_eq!(d.claim(&k, id(2), || 200), Ok(()));
        // Its old place in the done queue (tick 10) goes when id 2
        // completes, and must not take id 2's entry with it.
        d.complete(&k, id(2), 300);
        assert_eq!(d.claim(&k, id(3), || 350), Err(id(2)));
        assert_eq!(d.len(), 1);
        assert_eq!(d.dropped_early(), 0);
    }

    #[test]
    fn a_claim_reads_the_clock_only_for_a_key_found_done() {
        let d = Dedupe::new(100, 100);
        let k = key("k");
        let never = || -> u64 { unreachable!("a new or in-flight key needs no clock") };
        assert_eq!(d.claim(&k, id(1), never), Ok(()));
        assert_eq!(d.claim(&k, id(2), never), Err(id(1)));
    }

    #[test]
    fn keys_are_compared_whole() {
        let d = Dedupe::new(1_000, 100);
        assert_eq!(d.claim(&key("ab"), id(1), || 0), Ok(()));
        assert_eq!(d.claim(&key("a"), id(2), || 0), Ok(()));
        assert_eq!(d.claim(&key("abc"), id(3), || 0), Ok(()));
        assert_eq!(d.claim(&key("ab"), id(4), || 0), Err(id(1)));
    }

    #[derive(Clone, Debug)]
    enum Op {
        Claim(u8),
        Complete(u8),
        Release(u8),
        Wait(u64),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (0u8..6).prop_map(Op::Claim),
            (0u8..6).prop_map(Op::Complete),
            (0u8..6).prop_map(Op::Release),
            (0u64..60).prop_map(Op::Wait),
        ]
    }

    /// Runs `ops` against the index and a plain model (key to holder and
    /// completion tick), and checks each claim. With `exact`, the index has
    /// room for every key and must agree with the model; otherwise it may
    /// forget done keys early, so it must never refuse what the model
    /// accepts, and must refuse a key in flight, naming its job.
    fn run(window: u64, capacity: usize, exact: bool, ops: &[Op]) -> Result<(), TestCaseError> {
        let d = Dedupe::new(window, capacity);
        let keys: Vec<Arc<[u8]>> = (0..6).map(|i| key(&format!("k{i}"))).collect();
        // key -> (holder, done tick or 0)
        let mut model: HashMap<u8, (JobId, u64)> = HashMap::new();
        let (mut now, mut next) = (1u64, 0u32);
        for op in ops {
            match *op {
                Op::Wait(dt) => now += dt,
                Op::Claim(k) => {
                    next += 1;
                    let mut b = [0u8; 16];
                    b[..4].copy_from_slice(&next.to_le_bytes());
                    let id = JobId::from_bytes(b);
                    let want = match model.get(&k) {
                        Some(&(h, 0)) => Err(h),
                        Some(&(h, done)) if now - done < window => Err(h),
                        _ => Ok(()),
                    };
                    let got = d.claim(&keys[usize::from(k)], id, || now);
                    match (want, got) {
                        (w, g) if exact => prop_assert_eq!(g, w, "claim k{} at {}", k, now),
                        (Ok(()), g) => prop_assert_eq!(g, Ok(()), "refused k{} at {}", k, now),
                        (Err(h), g) if model.get(&k).is_some_and(|e| e.1 == 0) => {
                            prop_assert_eq!(g, Err(h), "in flight k{}", k);
                        }
                        // Done within the window: refused, or forgotten.
                        (Err(h), g) => prop_assert!(g == Err(h) || g == Ok(())),
                    }
                    if got.is_ok() {
                        model.insert(k, (id, 0));
                    }
                }
                Op::Complete(k) => {
                    if let Some(&(h, 0)) = model.get(&k) {
                        d.complete(&keys[usize::from(k)], h, now);
                        if window == 0 {
                            model.remove(&k);
                        } else {
                            model.insert(k, (h, now));
                        }
                    }
                }
                Op::Release(k) => {
                    if let Some(&(h, 0)) = model.get(&k) {
                        d.release(&keys[usize::from(k)], h);
                        model.remove(&k);
                    }
                }
            }
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: if cfg!(miri) { 4 } else { 512 },
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        /// PLAN 5.16: the dedupe window against a model.
        #[test]
        fn the_index_agrees_with_a_model(
            window in prop_oneof![Just(0u64), 1u64..100],
            ops in prop::collection::vec(op(), 0..200),
        ) {
            run(window, 1 << 10, true, &ops)?;
        }

        /// Past its capacity it forgets done keys only: it never refuses
        /// wrongly and never lets a key in flight be claimed twice.
        #[test]
        fn a_small_index_forgets_only_done_keys(
            window in 1u64..1_000,
            capacity in 0usize..20,
            ops in prop::collection::vec(op(), 0..200),
        ) {
            run(window, capacity, false, &ops)?;
        }
    }
}
