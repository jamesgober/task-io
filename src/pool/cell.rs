//! How a job sits in a ring cell: 11 words, 88 bytes (ARCHITECTURE 3).
//!
//! | word | holds |
//! |---|---|
//! | 0, 1 | the id's 16 bytes |
//! | 2 | handler index (bits 0..16), lane (16..24), payload length or `OUTLINE` (24..32), attempt (32..64) |
//! | 3..11 | the payload, up to 64 bytes inline; or, at word 3, the key of a large payload in [`Payloads`](super::payload::Payloads) |
//!
//! 64 inline bytes is the default the API names (I-16, I-36 pending): a
//! typical payload rides in the cell, with no allocation.

use crate::job::JobId;

/// Words per job.
pub(crate) const WORDS: usize = 11;
/// Payload bytes carried in the cell itself.
pub(crate) const INLINE: usize = 64;
/// A job as the ring holds it.
pub(crate) type Words = [u64; WORDS];

const OUTLINE: u64 = 0xFF;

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
    pub(crate) attempt: u32,
    pub(crate) body: Body,
}

/// A job whose payload fits inline (`payload.len() <= INLINE`; a longer one
/// is cut, so callers send it with [`outline`]).
pub(crate) fn inline(id: JobId, handler: u32, attempt: u32, payload: &[u8]) -> Words {
    let len = payload.len().min(INLINE);
    let mut w = head(id, handler, attempt, len as u64);
    let mut bytes = [0u8; INLINE];
    bytes[..len].copy_from_slice(&payload[..len]);
    for (i, chunk) in bytes.chunks_exact(8).enumerate() {
        let mut b = [0u8; 8];
        b.copy_from_slice(chunk);
        w[3 + i] = u64::from_le_bytes(b);
    }
    w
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

/// Reads a job's header.
pub(crate) fn read(w: &Words) -> Head {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&w[0].to_be_bytes());
    b[8..].copy_from_slice(&w[1].to_be_bytes());
    let len = (w[2] >> 24) & 0xFF;
    Head {
        id: JobId::from_bytes(b),
        handler: (w[2] & 0xFFFF) as u32,
        attempt: (w[2] >> 32) as u32,
        body: if len == OUTLINE {
            Body::Outline(w[3])
        } else {
            Body::Inline((len as usize).min(INLINE))
        },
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
        for len in [0usize, 1, 7, 8, 9, 63, 64] {
            let payload: Vec<u8> = (0..len as u8).map(|b| b.wrapping_mul(37)).collect();
            let w = inline(id(), 1023, 7, &payload);
            let h = read(&w);
            assert_eq!(h.id, id());
            assert_eq!(h.handler, 1023);
            assert_eq!(h.attempt, 7);
            assert_eq!(h.body, Body::Inline(len));
            let mut out = [0u8; INLINE];
            let n = copy_inline(&w, len, &mut out);
            assert_eq!(&out[..n], &payload[..]);
        }
        let w = outline(id(), 3, u32::MAX, u64::MAX - 5);
        let h = read(&w);
        assert_eq!((h.handler, h.attempt), (3, u32::MAX));
        assert_eq!(h.body, Body::Outline(u64::MAX - 5));
    }
}
