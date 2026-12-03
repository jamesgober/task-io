//! `Fail`: how a handler says a job failed, and whether to try again.

use std::fmt;
use std::time::Duration;

/// Reasons are kept up to this many bytes; longer ones are cut and marked.
pub(crate) const REASON_LIMIT: usize = 1024;
const CUT: &str = " [cut]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailKind {
    Retry,
    RetryAfter(Duration),
    Permanent,
}

/// A handler's failure: temporary ([`retry`](Fail::retry),
/// [`retry_after`](Fail::retry_after)) or for good
/// ([`permanent`](Fail::permanent)), with a reason that is recorded with the
/// attempt.
///
/// ```
/// use std::time::Duration;
/// use task_io::Fail;
///
/// let f = Fail::retry("smtp: connection refused");
/// assert!(!f.is_permanent());
/// assert_eq!(f.reason(), "smtp: connection refused");
///
/// let f = Fail::retry_after("rate limited", Duration::from_secs(30));
/// assert_eq!(f.delay(), Some(Duration::from_secs(30)));
///
/// let f = Fail::permanent("bad address");
/// assert!(f.is_permanent());
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Fail {
    kind: FailKind,
    reason: String,
}

impl Fail {
    /// A temporary failure: retried with backoff and full jitter, inside the
    /// handler's retry budget.
    pub fn retry(reason: impl fmt::Display) -> Fail {
        Fail::new(FailKind::Retry, reason)
    }

    /// A temporary failure retried after `delay` (capped at the retry
    /// policy's maximum backoff) instead of the policy's backoff.
    pub fn retry_after(reason: impl fmt::Display, delay: Duration) -> Fail {
        Fail::new(FailKind::RetryAfter(delay), reason)
    }

    /// A failure for good: the job goes to the dead-letter queue at once and
    /// is never retried.
    pub fn permanent(reason: impl fmt::Display) -> Fail {
        Fail::new(FailKind::Permanent, reason)
    }

    /// True if the job must not be retried.
    pub fn is_permanent(&self) -> bool {
        self.kind == FailKind::Permanent
    }

    /// The delay asked for by [`retry_after`](Fail::retry_after), if any.
    pub fn delay(&self) -> Option<Duration> {
        match self.kind {
            FailKind::RetryAfter(d) => Some(d),
            _ => None,
        }
    }

    /// The reason, at most 1 KiB; a longer one ends in `" [cut]"`.
    pub fn reason(&self) -> &str {
        &self.reason
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "used by the workers, which land in a later change"
        )
    )]
    pub(crate) fn kind(&self) -> FailKind {
        self.kind
    }

    fn new(kind: FailKind, reason: impl fmt::Display) -> Fail {
        Fail {
            kind,
            reason: bounded_reason(&reason.to_string()),
        }
    }
}

/// `s` if it fits in `REASON_LIMIT` bytes, otherwise its longest prefix that
/// ends on a character boundary and leaves room for the cut mark, then the
/// mark.
pub(crate) fn bounded_reason(s: &str) -> String {
    if s.len() <= REASON_LIMIT {
        return s.to_owned();
    }
    let mut end = REASON_LIMIT - CUT.len();
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + CUT.len());
    out.push_str(&s[..end]);
    out.push_str(CUT);
    out
}

impl fmt::Debug for Fail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fail")
            .field("kind", &self.kind)
            .field("reason", &self.reason)
            .finish()
    }
}

impl fmt::Display for Fail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            FailKind::Retry => write!(f, "temporary failure: {}", self.reason),
            FailKind::RetryAfter(d) => {
                write!(f, "temporary failure, retry after {d:?}: {}", self.reason)
            }
            FailKind::Permanent => write!(f, "permanent failure: {}", self.reason),
        }
    }
}

impl std::error::Error for Fail {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_permanent_failure_says_so_and_a_retry_does_not() {
        assert!(Fail::permanent("x").is_permanent());
        assert!(!Fail::retry("x").is_permanent());
        assert!(!Fail::retry_after("x", Duration::ZERO).is_permanent());
        assert_eq!(Fail::retry("x").delay(), None);
        assert_eq!(Fail::permanent("x").delay(), None);
        assert_eq!(Fail::retry("x").kind(), FailKind::Retry);
    }

    #[test]
    fn long_reasons_are_cut_on_a_character_and_marked() {
        let short = "a".repeat(REASON_LIMIT);
        assert_eq!(Fail::retry(&short).reason(), short);
        let long = "é".repeat(REASON_LIMIT);
        let r = Fail::retry(&long).reason().to_owned();
        assert!(r.len() <= REASON_LIMIT, "{}", r.len());
        assert!(r.ends_with(CUT));
        assert!(r.trim_end_matches(CUT).chars().all(|c| c == 'é'));
    }

    #[test]
    fn display_names_the_kind() {
        assert!(Fail::retry("r").to_string().starts_with("temporary"));
        assert!(
            Fail::retry_after("r", Duration::from_secs(1))
                .to_string()
                .contains("1s")
        );
        assert!(Fail::permanent("r").to_string().starts_with("permanent"));
        assert!(format!("{:?}", Fail::retry("r")).contains("Retry"));
    }
}
