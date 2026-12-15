//! What does not ride in a ring cell: payloads over 64 bytes, or over 48
//! bytes for a job submitted with options through
//! [`JobBuilder`](super::JobBuilder), together with those options, and
//! every job with an idempotency key, with its key. Kept in
//! a sharded slab while the job waits, and found again by a 64-bit key the
//! job carries (PLAN D-039, D-041).
//!
//! A large payload already costs an allocation, so a short, mostly
//! uncontended lock per put and take is in proportion; submitters spread
//! over the shards by thread, and memory grows only with the jobs actually
//! in flight that use it. A job whose payload fits its cell never comes
//! here, with or without options.

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) use super::cell::Extra;

const SHARDS: usize = 16;

/// What the slab keeps for one job.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Kept {
    pub(crate) bytes: Box<[u8]>,
    pub(crate) extra: Extra,
    /// Its idempotency key, if it has one.
    pub(crate) key: Option<Arc<[u8]>>,
}

#[derive(Default)]
struct Shard {
    slots: Vec<Option<Kept>>,
    free: Vec<u32>,
}

pub(crate) struct Payloads {
    shards: Box<[Mutex<Shard>]>,
}

/// Hands each thread a shard, round robin, the first time it puts.
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static MY_SHARD: Cell<Option<usize>> = const { Cell::new(None) };
}

fn my_shard() -> usize {
    MY_SHARD.with(|c| match c.get() {
        Some(s) => s,
        None => {
            let s = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
            c.set(Some(s));
            s
        }
    })
}

fn lock(m: &Mutex<Shard>) -> std::sync::MutexGuard<'_, Shard> {
    // Nothing panics while a shard is held, so it is never poisoned; if it
    // were, the slab inside is still consistent (each change is one step).
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

impl Payloads {
    pub(crate) fn new() -> Self {
        Payloads {
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
        }
    }

    /// Keeps a job's payload, options, and key, and returns where.
    pub(crate) fn put(&self, kept: Kept) -> u64 {
        let s = my_shard();
        let mut shard = lock(&self.shards[s]);
        let slot = match shard.free.pop() {
            Some(i) => {
                shard.slots[i as usize] = Some(kept);
                i
            }
            None => {
                shard.slots.push(Some(kept));
                // At most one slot per job in flight, far below 2^32.
                (shard.slots.len() - 1) as u32
            }
        };
        ((s as u64) << 32) | u64::from(slot)
    }

    /// Takes back what is kept under `key`; `None` for a key it never gave
    /// out or already took.
    pub(crate) fn take(&self, key: u64) -> Option<Kept> {
        let shard = self.shards.get((key >> 32) as usize)?;
        let slot = key as u32;
        let mut shard = lock(shard);
        let kept = shard.slots.get_mut(slot as usize)?.take()?;
        shard.free.push(slot);
        Some(kept)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_payload_comes_back_once_and_slots_are_reused() {
        let p = Payloads::new();
        let opts = Extra {
            deadline: 9,
            max_attempts: 2,
        };
        let kept = |bytes: Vec<u8>, extra, key: Option<&str>| Kept {
            bytes: bytes.into(),
            extra,
            key: key.map(|k| k.as_bytes().into()),
        };
        let a = p.put(kept(vec![1u8; 100], Extra::NONE, None));
        let b = p.put(kept(vec![2u8; 200], opts, Some("order-9")));
        assert_ne!(a, b);
        assert_eq!(p.take(a), Some(kept(vec![1u8; 100], Extra::NONE, None)));
        assert_eq!(p.take(a), None, "taken twice");
        let c = p.put(kept(vec![3u8; 1], Extra::NONE, None));
        assert_eq!(c, a, "freed slot not reused");
        assert_eq!(p.take(b), Some(kept(vec![2u8; 200], opts, Some("order-9"))));
        assert_eq!(p.take(u64::MAX), None);
        assert_eq!(p.take(c).map(|k| k.bytes), Some(vec![3u8].into()));
        assert!(Extra::NONE.is_none() && !opts.is_none());
    }
}
