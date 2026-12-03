//! Retries: the policy, its backoff with full jitter, and the checks `build`
//! makes on it.

use std::time::Duration;

use crate::error::BuildError;

/// How a handler's temporary failures are retried.
///
/// The wait before attempt `n + 1` is a uniform random time between 0 and
/// `min(max, base * 2^(n - 1))` (full jitter), so a burst of failures does
/// not come back as a burst. When retries pass `budget`, as a share of the
/// handler's recent attempts, a job waits its full backoff instead.
///
/// ```
/// use std::time::Duration;
/// use task_io::RetryPolicy;
///
/// let p = RetryPolicy::DEFAULT;
/// assert_eq!(p.max_attempts, 10);
/// assert_eq!(p.backoff(1), Duration::from_millis(100));
/// assert_eq!(p.backoff(2), Duration::from_millis(200));
/// assert_eq!(p.backoff(60), Duration::from_secs(3600)); // capped at max
///
/// let once = RetryPolicy::never();
/// assert_eq!(once.max_attempts, 1);
/// ```
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RetryPolicy {
    /// Attempts in all, the first run included; then the dead-letter queue.
    pub max_attempts: u32,
    /// The first backoff.
    pub base: Duration,
    /// The cap on any one backoff, and on a handler's `Fail::retry_after`.
    pub max: Duration,
    /// Retries allowed as a share of the handler's recent attempts (0 to 1).
    pub budget: f64,
}

impl RetryPolicy {
    /// 10 attempts, backoff 100 ms doubling to 1 h, budget 10%: survives an
    /// outage of several hours without a retry storm.
    pub const DEFAULT: RetryPolicy = RetryPolicy {
        max_attempts: 10,
        base: Duration::from_millis(100),
        max: Duration::from_secs(3600),
        budget: 0.1,
    };

    /// One attempt, then the dead-letter queue.
    ///
    /// ```
    /// assert_eq!(task_io::RetryPolicy::never().max_attempts, 1);
    /// ```
    pub fn never() -> RetryPolicy {
        RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::DEFAULT
        }
    }

    /// The upper bound of the wait after failed attempt `attempt` (1 for the
    /// first run), before jitter: `min(max, base * 2^(attempt - 1))`.
    pub fn backoff(&self, attempt: u32) -> Duration {
        let doublings = attempt.saturating_sub(1).min(31);
        self.base.saturating_mul(1u32 << doublings).min(self.max)
    }

    /// The wait after failed attempt `attempt`, with full jitter: `rand`
    /// spread uniformly over 0 to `backoff(attempt)`. A handler's own delay
    /// replaces the backoff, capped at `max`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "used by the workers, which land in a later change"
        )
    )]
    pub(crate) fn delay(&self, attempt: u32, asked: Option<Duration>, rand: u64) -> Duration {
        if let Some(d) = asked {
            return d.min(self.max);
        }
        let bound = self.backoff(attempt).as_nanos();
        // A u64 spread over at most u128 nanoseconds: the bound fits in 64
        // bits for any backoff under 584 years, so the product fits in 128.
        let ns = (u128::from(rand) * bound) >> 64;
        Duration::from_nanos(u64::try_from(ns).unwrap_or(u64::MAX))
    }

    /// The checks `Builder::build` makes.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "used by the builder, which lands in a later change"
        )
    )]
    pub(crate) fn check(&self) -> Result<(), BuildError> {
        if self.max_attempts == 0 {
            return Err(BuildError::Retries {
                reason: "max_attempts must be at least 1 (the first run)",
            });
        }
        if self.base.is_zero() {
            return Err(BuildError::Retries {
                reason: "base backoff must be above zero",
            });
        }
        if self.base > self.max {
            return Err(BuildError::Retries {
                reason: "base backoff must not exceed the maximum",
            });
        }
        if !(0.0..=1.0).contains(&self.budget) {
            return Err(BuildError::Retries {
                reason: "budget must be a share between 0 and 1",
            });
        }
        Ok(())
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_base_and_stops_at_max() {
        let p = RetryPolicy::DEFAULT;
        assert_eq!(p.backoff(0), p.base);
        assert_eq!(p.backoff(1), p.base);
        assert_eq!(p.backoff(5), Duration::from_millis(1600));
        assert_eq!(p.backoff(u32::MAX), p.max);
    }

    #[test]
    fn jitter_stays_within_the_backoff_and_spans_it() {
        let p = RetryPolicy::DEFAULT;
        assert_eq!(p.delay(3, None, 0), Duration::ZERO);
        let top = p.delay(3, None, u64::MAX);
        assert!(
            top <= p.backoff(3) && top > p.backoff(3) * 99 / 100,
            "{top:?}"
        );
        let mid = p.delay(3, None, u64::MAX / 2);
        assert!(
            mid > p.backoff(3) / 3 && mid < p.backoff(3) * 2 / 3,
            "{mid:?}"
        );
    }

    #[test]
    fn a_handlers_own_delay_replaces_the_backoff_within_max() {
        let p = RetryPolicy::DEFAULT;
        assert_eq!(
            p.delay(1, Some(Duration::from_secs(7)), 0),
            Duration::from_secs(7)
        );
        assert_eq!(p.delay(1, Some(Duration::from_secs(1 << 30)), 0), p.max);
    }

    #[test]
    fn build_refuses_a_policy_that_cannot_work() {
        assert!(RetryPolicy::DEFAULT.check().is_ok());
        assert!(RetryPolicy::never().check().is_ok());
        let bad = [
            RetryPolicy {
                max_attempts: 0,
                ..RetryPolicy::DEFAULT
            },
            RetryPolicy {
                base: Duration::ZERO,
                ..RetryPolicy::DEFAULT
            },
            RetryPolicy {
                base: Duration::from_secs(7200),
                ..RetryPolicy::DEFAULT
            },
            RetryPolicy {
                budget: 1.5,
                ..RetryPolicy::DEFAULT
            },
            RetryPolicy {
                budget: f64::NAN,
                ..RetryPolicy::DEFAULT
            },
        ];
        for p in bad {
            assert!(
                matches!(p.check(), Err(BuildError::Retries { .. })),
                "{p:?}"
            );
        }
        assert_eq!(RetryPolicy::default(), RetryPolicy::DEFAULT);
    }
}
