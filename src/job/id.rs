//! `JobId`: an opaque 16-byte id made without coordination and without a
//! clock read (PLAN D-031).
//!
//! The first 8 bytes come from a process-wide 64-bit space handed out in
//! blocks of `BLOCK` ids: each submitting thread reserves a block with one
//! atomic add on a shared counter, then counts through it on its own, so a
//! submit makes an id with two plain increments and one shared operation
//! per `BLOCK` ids. The space has 2^64 ids, so at ten million ids a second
//! it lasts about 58,000 years: no id is reused within a process. The last 8
//! bytes are a random value chosen when the pool starts, so pools in
//! different processes or on different nodes sharing one store do not
//! collide in practice.

use std::cell::Cell;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

/// Ids per block a thread reserves at once.
#[cfg(not(test))]
const BLOCK: u64 = 1 << 20;
/// Small in tests, so a test crosses block boundaries without millions of
/// ids.
#[cfg(test)]
const BLOCK: u64 = 1 << 10;

/// The next unreserved block start, shared by every thread in the process.
static NEXT_BLOCK: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// This thread's current block: (next id, end of the block).
    static LOCAL: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// The next id from this thread's block, reserving a new block when it is
/// used up.
fn next_local() -> u64 {
    LOCAL.with(|c| {
        let (mut next, mut end) = c.get();
        if next == end {
            next = NEXT_BLOCK.fetch_add(BLOCK, Ordering::Relaxed);
            end = next.wrapping_add(BLOCK);
        }
        c.set((next.wrapping_add(1), end));
        next
    })
}

/// A random 64-bit value from the standard library's hasher keys, which it
/// seeds from the operating system, mixed with the process id and the time.
/// Not cryptographic, and not used for anything that needs to be.
pub(crate) fn random_u64() -> u64 {
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u32(std::process::id());
    // Miri isolates the wall clock; the hasher keys are random there too.
    #[cfg(not(miri))]
    if let Ok(t) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        h.write_u128(t.as_nanos());
    }
    h.finish()
}

/// A job's id: opaque, 16 bytes, unique within a pool and, in practice,
/// across pools sharing a store.
///
/// Compare it, store it, print it, parse it back; it carries no time and no
/// order a caller may rely on.
///
/// ```
/// use task_io::JobId;
///
/// let id = JobId::from_bytes([0xab; 16]);
/// let text = id.to_string();
/// assert_eq!(text.len(), 32);
/// assert_eq!(text.parse::<JobId>().unwrap(), id);
/// assert_eq!(JobId::from_bytes(id.to_bytes()), id);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId([u8; 16]);

impl JobId {
    /// The id as 16 bytes, for a store to keep.
    pub fn to_bytes(self) -> [u8; 16] {
        self.0
    }

    /// An id from the 16 bytes [`to_bytes`](Self::to_bytes) gave.
    pub fn from_bytes(b: [u8; 16]) -> JobId {
        JobId(b)
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JobId({self})")
    }
}

/// The text was not 32 hexadecimal digits.
///
/// ```
/// use task_io::JobId;
///
/// assert!("not an id".parse::<JobId>().is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParseJobIdError;

impl fmt::Display for ParseJobIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a job id is 32 hexadecimal digits")
    }
}

impl std::error::Error for ParseJobIdError {}

impl FromStr for JobId {
    type Err = ParseJobIdError;

    fn from_str(s: &str) -> Result<JobId, ParseJobIdError> {
        let b = s.as_bytes();
        if b.len() != 32 {
            return Err(ParseJobIdError);
        }
        let digit = |c: u8| -> Result<u8, ParseJobIdError> {
            match c {
                b'0'..=b'9' => Ok(c - b'0'),
                b'a'..=b'f' => Ok(c - b'a' + 10),
                b'A'..=b'F' => Ok(c - b'A' + 10),
                _ => Err(ParseJobIdError),
            }
        };
        let mut out = [0u8; 16];
        for (i, o) in out.iter_mut().enumerate() {
            *o = (digit(b[2 * i])? << 4) | digit(b[2 * i + 1])?;
        }
        Ok(JobId(out))
    }
}

/// Makes a pool's ids: the pool's random half, chosen once.
#[derive(Debug)]
pub(crate) struct IdGen {
    instance: u64,
}

impl IdGen {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "used by the pool, which lands in a later change")
    )]
    pub(crate) fn new() -> IdGen {
        IdGen {
            instance: random_u64(),
        }
    }

    /// A fresh id: no clock read, no shared write except once per block.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "used by the pool, which lands in a later change")
    )]
    pub(crate) fn next(&self) -> JobId {
        let hi = next_local();
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&hi.to_be_bytes());
        b[8..].copy_from_slice(&self.instance.to_be_bytes());
        JobId(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn a_job_id_is_never_reused_within_a_pool() {
        let g = IdGen::new();
        let threads = 8;
        let each = 3 * BLOCK as usize / 2;
        let all: Vec<Vec<JobId>> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..threads)
                .map(|_| s.spawn(|| (0..each).map(|_| g.next()).collect::<Vec<_>>()))
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let mut seen = HashSet::with_capacity(threads * each);
        for v in all {
            for id in v {
                assert!(seen.insert(id), "{id} made twice");
            }
        }
    }

    #[test]
    fn pools_get_different_random_halves() {
        let a = IdGen::new().next().to_bytes();
        let b = IdGen::new().next().to_bytes();
        assert_ne!(a[8..], b[8..]);
    }

    #[test]
    fn text_round_trips_and_bad_text_is_refused() {
        let id = IdGen::new().next();
        assert_eq!(id.to_string().parse::<JobId>(), Ok(id));
        assert_eq!(id.to_string().to_uppercase().parse::<JobId>(), Ok(id));
        for bad in [
            "",
            "0",
            &"0".repeat(31),
            &"0".repeat(33),
            &"g".repeat(32),
            "é0000000000000000000000000000000",
        ] {
            assert_eq!(bad.parse::<JobId>(), Err(ParseJobIdError), "{bad:?}");
        }
        assert!(format!("{id:?}").starts_with("JobId("));
        assert!(ParseJobIdError.to_string().contains("32"));
    }
}
