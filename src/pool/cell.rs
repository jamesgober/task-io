//! How a job sits in a ring cell: 11 words, 88 bytes (ARCHITECTURE 3).
//!
//! | word | holds |
//! |---|---|
//! | 0, 1 | the id's 16 bytes |
//! | 2 | handler index (bits 0..16), lane index (16..24), payload length, with bit 7 set when the job carries options, or `OUTLINE` (24..32), attempt (32..64) |
//! | 3..11 | the payload, up to 64 bytes inline; or, for a job with options, up to 48 bytes, then its deadline (word 9) and attempt limit (word 10); or, at word 3, the key of a payload and options kept in [`Payloads`](super::payload::Payloads) |
//!
//! 64 inline bytes is the default the API names (I-16, I-36 pending): a
//! typical payload rides in the cell, with no allocation, and so do the
//! options of a job with a payload of up to 48 bytes (PLAN D-041).

use crate::job::JobId;

/// Words per job.
pub(crate) const WORDS: usize = 11;
/// Payload bytes carried in the cell itself.
pub(crate) const INLINE: usize = 64;
/// Payload bytes carried in the cell next to a job's options.
pub(crate) const INLINE_WITH_OPTIONS: usize = 48;
/// A job as the ring holds it.
pub(crate) type Words = [u64; WORDS];

const OUTLINE: u64 = 0xFF;
/// Set in the length byte when words 9 and 10 hold the job's options.
const OPTIONS: u64 = 0x80;

/// A job's options beyond its handler, payload, and attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Extra {
    /// The pool tick (microseconds since it started) the job should be
    /// done by; 0 for none.
    pub(crate) deadline: u64,
    /// Attempts allowed, the first run included; 0 for the pool's policy.
    pub(crate) max_attempts: u32,
}

impl Extra {
    /// No options.
    pub(crate) const NONE: Extra = Extra {
        deadline: 0,
        max_attempts: 0,
    };

    pub(crate) fn is_none(&self) -> bool {
        *self == Extra::NONE
    }
}

/// Where a job's payload is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Body {
    /// In the cell, this many bytes.
    Inline(usize),
    /// In the payload slab, under this key.
    Outline(u64),
}

/// A job's header, read back from its words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) id: JobId,
    pub(crate) handler: u32,
    /// The lane's index (0 is `"default"`).
    pub(crate) lane: u8,
    pub(crate) attempt: u32,
    pub(crate) body: Body,
    /// Options carried in the cell; for an outlined job they are in the
    /// slab with its payload, and this is `NONE`.
    pub(crate) extra: Extra,
}

/// The job in its cell with its payload and options inline, or `None` when
/// they do not fit (send it with [`outline`]). Kept out of line: the plain
/// submit path calls [`inline`] and stays small.
#[inline(never)]
pub(crate) fn pack(
    id: JobId,
    handler: u32,
    attempt: u32,
    payload: &[u8],
    extra: Extra,
) -> Option<Words> {
    if extra.is_none() {
        return (payload.len() <= INLINE).then(|| inline(id, handler, attempt, payload));
    }
    let len = payload.len();
    if len > INLINE_WITH_OPTIONS {
        return None;
    }
    let mut w = head(id, handler, attempt, len as u64 | OPTIONS);
    put_bytes::<INLINE_WITH_OPTIONS>(&mut w, payload);
    w[9] = extra.deadline;
    w[10] = u64::from(extra.max_attempts);
    Some(w)
}

/// A job with no options whose payload fits inline (`payload.len() <=
/// INLINE`; a longer one is cut, so callers check first).
#[inline]
pub(crate) fn inline(id: JobId, handler: u32, attempt: u32, payload: &[u8]) -> Words {
    let len = payload.len().min(INLINE);
    let mut w = head(id, handler, attempt, len as u64);
    put_bytes::<INLINE>(&mut w, &payload[..len]);
    w
}

/// Copies `payload` (at most `N` bytes) into words 3 onward. `N` is a
/// constant so the copy is a fixed run of word stores.
#[inline]
fn put_bytes<const N: usize>(w: &mut Words, payload: &[u8]) {
    let mut bytes = [0u8; N];
    let len = payload.len().min(N);
    bytes[..len].copy_from_slice(&payload[..len]);
    for (i, chunk) in bytes.chunks_exact(8).enumerate() {
        let mut b = [0u8; 8];
        b.copy_from_slice(chunk);
        w[3 + i] = u64::from_le_bytes(b);
    }
}

/// A job whose payload is in the slab under `key`.
pub(crate) fn outline(id: JobId, handler: u32, attempt: u32, key: u64) -> Words {
    let mut w = head(id, handler, attempt, OUTLINE);
    w[3] = key;
    w
}

fn head(id: JobId, handler: u32, attempt: u32, len: u64) -> Words {
    let b = id.to_bytes();
    let mut hi = [0u8; 8];
    let mut lo = [0u8; 8];
    hi.copy_from_slice(&b[..8]);
    lo.copy_from_slice(&b[8..]);
    let mut w = [0u64; WORDS];
    w[0] = u64::from_be_bytes(hi);
    w[1] = u64::from_be_bytes(lo);
    w[2] = u64::from(handler & 0xFFFF) | (len << 24) | (u64::from(attempt) << 32);
    w
}

/// Sets the job's lane. Every builder above leaves it at 0, `"default"`,
/// so a job for that lane needs no call.
#[inline]
pub(crate) fn set_lane(w: &mut Words, lane: u8) {
    w[2] = (w[2] & !(0xFF << 16)) | (u64::from(lane) << 16);
}

/// The job's lane, read without the rest of the header.
#[inline]
pub(crate) fn lane(w: &Words) -> u8 {
    (w[2] >> 16) as u8
}

/// Handler, lane, and attempt from a job's word 2.
#[inline]
pub(crate) fn word2(w2: u64) -> (u32, u8, u32) {
    ((w2 & 0xFFFF) as u32, (w2 >> 16) as u8, (w2 >> 32) as u32)
}

/// Reads a job's header.
pub(crate) fn read(w: &Words) -> Head {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&w[0].to_be_bytes());
    b[8..].copy_from_slice(&w[1].to_be_bytes());
    let len = (w[2] >> 24) & 0xFF;
    let (body, extra) = if len == OUTLINE {
        (Body::Outline(w[3]), Extra::NONE)
    } else if len & OPTIONS != 0 {
        let extra = Extra {
            deadline: w[9],
            max_attempts: w[10] as u32,
        };
        let len = ((len & !OPTIONS) as usize).min(INLINE_WITH_OPTIONS);
        (Body::Inline(len), extra)
    } else {
        (Body::Inline((len as usize).min(INLINE)), Extra::NONE)
    };
    Head {
        id: JobId::from_bytes(b),
        handler: word2(w[2]).0,
        lane: word2(w[2]).1,
        attempt: word2(w[2]).2,
        body,
        extra,
    }
}

/// Copies an inline payload out of the words into `out`; returns its length.
pub(crate) fn copy_inline(w: &Words, len: usize, out: &mut [u8; INLINE]) -> usize {
    for (i, chunk) in out.chunks_exact_mut(8).enumerate() {
        chunk.copy_from_slice(&w[3 + i].to_le_bytes());
    }
    len.min(INLINE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> JobId {
        JobId::from_bytes(*b"0123456789abcdef")
    }

    #[test]
    fn a_job_round_trips_through_its_words() {
        let opts = Extra {
            deadline: u64::MAX - 1,
            max_attempts: u32::MAX,
        };
        for extra in [Extra::NONE, opts] {
            let room = if extra.is_none() {
                INLINE
            } else {
                INLINE_WITH_OPTIONS
            };
            for len in [0usize, 1, 7, 8, 9, 47, 48, 49, 63, 64, 65] {
                let payload: Vec<u8> = (0..len as u8).map(|b| b.wrapping_mul(37)).collect();
                let Some(mut w) = pack(id(), 1023, 7, &payload, extra) else {
                    assert!(len > room, "{len} bytes fit in {room}");
                    continue;
                };
                assert!(len <= room);
                assert_eq!(read(&w).lane, 0);
                let lane = len as u8 ^ 0xA5;
                set_lane(&mut w, lane);
                let h = read(&w);
                assert_eq!(h.id, id());
                assert_eq!(h.handler, 1023);
                assert_eq!(h.lane, lane);
                assert_eq!(h.attempt, 7);
                assert_eq!(h.body, Body::Inline(len));
                assert_eq!(h.extra, extra);
                let mut out = [0u8; INLINE];
                let n = copy_inline(&w, len, &mut out);
                assert_eq!(&out[..n], &payload[..]);
            }
        }
        let mut w = outline(id(), 3, u32::MAX, u64::MAX - 5);
        set_lane(&mut w, 0xFF);
        set_lane(&mut w, 63);
        let h = read(&w);
        assert_eq!((h.handler, h.lane, h.attempt), (3, 63, u32::MAX));
        assert_eq!(h.body, Body::Outline(u64::MAX - 5));
        assert_eq!(h.extra, Extra::NONE);
    }
}
