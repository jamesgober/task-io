//! Time: the timer wheel for delayed jobs and retries; the cron parser and
//! the timer thread follow with the pool.

mod wheel;

pub(crate) use wheel::{Wheel, WheelError};
