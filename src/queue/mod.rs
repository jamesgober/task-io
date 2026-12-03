//! Lock-free structures on the job path. Safe Rust: jobs are plain data held
//! in atomic words (PLAN D-037), so this module needs no `unsafe`.
//!
//! Under `--cfg loom` the atomics come from loom, so the models in each
//! file's `loom_tests` explore every interleaving within loom's bounds.

mod intake;
mod ring;
mod wake;

pub(crate) use intake::Intake;
pub(crate) use ring::Ring;
pub(crate) use wake::{Waiter, Wake};

/// The atomics, lock, and thread parking the queues use: std's, or loom's
/// under `--cfg loom`.
pub(crate) mod sync {
    #[cfg(loom)]
    pub(crate) use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};
    #[cfg(loom)]
    pub(crate) use loom::sync::{Mutex, MutexGuard};
    #[cfg(loom)]
    pub(crate) use loom::thread::{Thread, current, park};
    #[cfg(not(loom))]
    pub(crate) use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};
    #[cfg(not(loom))]
    pub(crate) use std::sync::{Mutex, MutexGuard};
    #[cfg(not(loom))]
    pub(crate) use std::thread::{Thread, current, park};
}
