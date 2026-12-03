//! Lock-free structures on the job path. Safe Rust: jobs are plain data held
//! in atomic words (PLAN D-037), so this module needs no `unsafe`.
//!
//! Under `--cfg loom` the atomics come from loom, so the models in each
//! file's `loom_tests` explore every interleaving within loom's bounds.

mod ring;

/// The atomics the queues use: std's, or loom's under `--cfg loom`.
pub(crate) mod sync {
    #[cfg(loom)]
    pub(crate) use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    #[cfg(not(loom))]
    pub(crate) use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
}
