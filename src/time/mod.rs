//! Time: the timer wheel for delayed jobs and retries, and cron
//! expressions with their next fire time.

#[cfg_attr(
    not(any(test, fuzzing)),
    expect(dead_code, reason = "used by `Pool::cron`, in the next change")
)]
mod cron;
mod wheel;

#[cfg(fuzzing)]
pub(crate) use cron::check as cron_check;
pub(crate) use wheel::Wheel;
