//! The handler registry: names to handlers, read by every submit without a
//! lock (PLAN D-039).
//!
//! Handlers live in a dense array of `OnceLock`s in registration order (a
//! job carries its handler's index). Names map to indexes through an
//! open-addressed table of `AtomicU32`s, twice the size of the array, so it
//! is never more than half full and a probe ends at an empty slot quickly.
//! Registering takes a mutex (it is rare); a lookup is a hash and acquire
//! loads, so submitters on many threads never write a shared cache line.
//! The hash is not keyed: only the application registers names, so a
//! submitter passing an unknown name cannot lengthen a probe.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::error::RegisterError;
use crate::job::Fail;
use crate::pool::Job;

/// The most handlers one pool holds.
pub(crate) const MAX_HANDLERS: usize = 1024;
const TABLE: usize = MAX_HANDLERS * 2;
/// The longest handler name.
pub(crate) const NAME_LIMIT: usize = 64;

/// A registered handler.
pub(crate) type HandlerFn = dyn Fn(&Job) -> Result<(), Fail> + Send + Sync + 'static;

pub(crate) struct Entry {
    pub(crate) name: Box<str>,
    pub(crate) run: Box<HandlerFn>,
}

pub(crate) struct Registry {
    entries: Box<[OnceLock<Entry>]>,
    /// 0 = empty, otherwise the entry's index + 1.
    table: Box<[AtomicU32]>,
    /// Handlers registered so far; held while registering.
    count: Mutex<usize>,
}

/// FNV-1a: names are at most 64 bytes, and only the application chooses
/// them.
fn hash(name: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // Fold the high bits in: the table index uses the low ones.
    (h ^ (h >> 32)) as usize
}

/// Names are 1 to 64 bytes of `[a-zA-Z0-9_.-]`.
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= NAME_LIMIT
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

impl Registry {
    pub(crate) fn new() -> Self {
        Registry {
            entries: (0..MAX_HANDLERS).map(|_| OnceLock::new()).collect(),
            table: (0..TABLE).map(|_| AtomicU32::new(0)).collect(),
            count: Mutex::new(0),
        }
    }

    /// Adds a handler under `name` and returns its index.
    pub(crate) fn register(&self, name: &str, run: Box<HandlerFn>) -> Result<u32, RegisterError> {
        if !valid_name(name) {
            return Err(RegisterError::InvalidName { name: name.into() });
        }
        // A poisoned lock still holds a valid count: nothing panics while it
        // is held except an allocation failure, which aborts.
        let mut count = match self.count.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let mut slot = hash(name) % TABLE;
        loop {
            let v = self.table[slot].load(Ordering::Acquire);
            if v == 0 {
                break;
            }
            if self.name_at(v) == Some(name) {
                return Err(RegisterError::AlreadyRegistered { name: name.into() });
            }
            slot = (slot + 1) % TABLE;
        }
        let index = *count;
        if index >= MAX_HANDLERS {
            return Err(RegisterError::TooMany {
                limit: MAX_HANDLERS,
            });
        }
        let entry = Entry {
            name: name.into(),
            run,
        };
        // Index `count` was never set: indexes are handed out once, under
        // the lock.
        if self.entries[index].set(entry).is_err() {
            return Err(RegisterError::AlreadyRegistered { name: name.into() });
        }
        // `index < MAX_HANDLERS`, so `index + 1` fits a u32.
        self.table[slot].store(index as u32 + 1, Ordering::Release);
        *count = index + 1;
        Ok(index as u32)
    }

    fn name_at(&self, v: u32) -> Option<&str> {
        let i = (v as usize).checked_sub(1)?;
        self.entries.get(i)?.get().map(|e| &*e.name)
    }

    /// The index of the handler registered as `name`.
    pub(crate) fn lookup(&self, name: &str) -> Option<u32> {
        if name.is_empty() || name.len() > NAME_LIMIT {
            return None;
        }
        let mut slot = hash(name) % TABLE;
        // The table is at most half full, so an empty slot ends every probe;
        // the bound only guards the loop.
        for _ in 0..TABLE {
            let v = self.table[slot].load(Ordering::Acquire);
            if v == 0 {
                return None;
            }
            if self.name_at(v) == Some(name) {
                return Some(v - 1);
            }
            slot = (slot + 1) % TABLE;
        }
        None
    }

    /// The handler at `index`.
    pub(crate) fn get(&self, index: u32) -> Option<&Entry> {
        self.entries.get(index as usize)?.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> Box<HandlerFn> {
        Box::new(|_: &Job| Ok(()))
    }

    #[test]
    fn names_are_checked_and_never_replaced() {
        let r = Registry::new();
        assert_eq!(r.register("send_email", ok()).ok(), Some(0));
        assert_eq!(r.register("a.b-c_9", ok()).ok(), Some(1));
        assert!(matches!(
            r.register("send_email", ok()),
            Err(RegisterError::AlreadyRegistered { .. })
        ));
        for bad in ["", "has space", "slash/", "é", &"x".repeat(65)] {
            assert!(
                matches!(
                    r.register(bad, ok()),
                    Err(RegisterError::InvalidName { .. })
                ),
                "{bad:?} accepted"
            );
        }
        assert!(r.register(&"x".repeat(64), ok()).is_ok());
        assert_eq!(r.lookup("send_email"), Some(0));
        assert_eq!(r.lookup("a.b-c_9"), Some(1));
        assert_eq!(r.lookup("nope"), None);
        assert_eq!(r.lookup(""), None);
        assert_eq!(r.get(1).map(|e| &*e.name), Some("a.b-c_9"));
        assert!(r.get(3).is_none());
    }

    #[test]
    fn the_table_fills_to_its_limit_and_every_name_is_found() {
        let r = Registry::new();
        let n = if cfg!(miri) { 64 } else { MAX_HANDLERS };
        for i in 0..n {
            assert_eq!(r.register(&format!("h{i}"), ok()).ok(), Some(i as u32));
        }
        for i in 0..n {
            assert_eq!(r.lookup(&format!("h{i}")), Some(i as u32), "h{i}");
        }
        assert_eq!(r.lookup("h-missing"), None);
        if n == MAX_HANDLERS {
            assert!(matches!(
                r.register("one_more", ok()),
                Err(RegisterError::TooMany {
                    limit: MAX_HANDLERS
                })
            ));
            // A refused name was not half-registered.
            assert_eq!(r.lookup("one_more"), None);
        }
    }

    #[test]
    fn lookups_race_registration_safely() {
        let r = Registry::new();
        std::thread::scope(|s| {
            s.spawn(|| {
                for i in 0..200 {
                    let _ = r.register(&format!("h{i}"), ok());
                }
            });
            for _ in 0..3 {
                s.spawn(|| {
                    for i in (0..200).cycle().take(5_000) {
                        if let Some(idx) = r.lookup(&format!("h{i}")) {
                            assert_eq!(
                                r.get(idx).map(|e| e.name.to_string()),
                                Some(format!("h{i}"))
                            );
                        }
                    }
                });
            }
        });
    }
}
