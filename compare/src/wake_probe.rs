//! Experiment I-34 (dev/RESEARCH.md): how long a parked worker takes to run
//! after another thread wakes it, by primitive. The I-21 and I-24
//! simulations showed that once the controller keeps jobs from queueing,
//! W-12's and W-13's p99 is this wake time alone (tokio-blocking-elastic
//! measured 14 and 17 us there on R1), so this is what decides those rows.
//!
//! One waiter blocks; a waker sleeps a random 100 to 500 us (spinning on the
//! clock, so timer granularity does not enter), reads the clock, publishes
//! the wake, and calls the primitive's wake. The waiter reads the clock as
//! soon as it runs. Recorded: waiter latency (wake call to waiter running)
//! and the waker's own call time, which a submit would pay.
//!
//! Primitives: `std::thread::park` / `unpark` (what the prototypes use; on
//! Windows std builds it on `WaitOnAddress`, on Linux on a futex); a mutex
//! and condvar; `WaitOnAddress` / `WakeByAddressSingle` called directly on
//! Windows (Microsoft Learn, "WaitOnAddress"); and I-05's short spin before
//! parking, with delays of 0 to 100 us so some wakes land inside the spin.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Park,
    Condvar,
    #[cfg(windows)]
    WaitOnAddress,
    /// Spin up to 50 us checking the word, then park.
    SpinThenPark,
}

impl Method {
    pub fn all() -> Vec<(Method, &'static str)> {
        let mut v = vec![
            (Method::Park, "park / unpark"),
            (Method::Condvar, "mutex + condvar"),
        ];
        #[cfg(windows)]
        v.push((Method::WaitOnAddress, "WaitOnAddress (direct)"));
        v.push((Method::SpinThenPark, "spin 50 us, then park"));
        v
    }
}

struct Shared {
    word: AtomicU32,
    /// The waiter is about to block for this sample.
    ready: AtomicBool,
    /// The waiter has recorded this sample.
    done: AtomicBool,
    t0: AtomicU64,
    lock: Mutex<bool>,
    cv: Condvar,
}

#[cfg(windows)]
fn wait_on_address(word: &AtomicU32) {
    use windows_sys::Win32::System::Threading::{INFINITE, WaitOnAddress};
    let expected: u32 = 0;
    while word.load(Ordering::Acquire) == 0 {
        // SAFETY: `word` and `expected` are live 4-byte values for the call;
        // the size passed matches; INFINITE returns only on a wake or a
        // spurious return, after which the loop re-checks the word.
        unsafe {
            WaitOnAddress(
                (word as *const AtomicU32).cast(),
                (&expected as *const u32).cast(),
                4,
                INFINITE,
            )
        };
    }
}

#[cfg(windows)]
fn wake_by_address(word: &AtomicU32) {
    use windows_sys::Win32::System::Threading::WakeByAddressSingle;
    // SAFETY: `word` is a live address the waiter waits on.
    unsafe { WakeByAddressSingle((word as *const AtomicU32).cast()) };
}

fn spin_until(t: Instant) {
    while Instant::now() < t {
        std::hint::spin_loop();
    }
}

/// `n` wakes by `method`: (waiter latency, waker call time), both in ns.
pub fn probe(
    method: Method,
    n: usize,
) -> (hdrhistogram::Histogram<u64>, hdrhistogram::Histogram<u64>) {
    let base = Instant::now();
    let sh = Arc::new(Shared {
        word: AtomicU32::new(0),
        ready: AtomicBool::new(false),
        done: AtomicBool::new(false),
        t0: AtomicU64::new(0),
        lock: Mutex::new(false),
        cv: Condvar::new(),
    });
    let waiter = {
        let sh = sh.clone();
        std::thread::spawn(move || {
            let mut h = crate::stats::histogram();
            for _ in 0..n {
                sh.ready.store(true, Ordering::Release);
                match method {
                    Method::Park => {
                        while sh.word.load(Ordering::Acquire) == 0 {
                            std::thread::park();
                        }
                    }
                    Method::Condvar => {
                        let mut g = sh.lock.lock().unwrap_or_else(|e| e.into_inner());
                        while !*g {
                            g = sh.cv.wait(g).unwrap_or_else(|e| e.into_inner());
                        }
                        *g = false;
                    }
                    #[cfg(windows)]
                    Method::WaitOnAddress => wait_on_address(&sh.word),
                    Method::SpinThenPark => {
                        let until = Instant::now() + Duration::from_micros(50);
                        while sh.word.load(Ordering::Acquire) == 0 && Instant::now() < until {
                            std::hint::spin_loop();
                        }
                        while sh.word.load(Ordering::Acquire) == 0 {
                            std::thread::park();
                        }
                    }
                }
                let t1 = base.elapsed().as_nanos() as u64;
                let t0 = sh.t0.load(Ordering::Acquire);
                let _ = h.record(t1.saturating_sub(t0).max(1));
                sh.word.store(0, Ordering::Relaxed);
                sh.done.store(true, Ordering::Release);
            }
            h
        })
    };
    let thread = waiter.thread().clone();
    let mut call = crate::stats::histogram();
    let mut x = 0x2545_f491_4f6c_dd1du64;
    for _ in 0..n {
        while !sh.ready.swap(false, Ordering::Acquire) {
            std::hint::spin_loop();
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let delay_us = match method {
            Method::SpinThenPark => x % 100,
            _ => 100 + x % 400,
        };
        spin_until(Instant::now() + Duration::from_micros(delay_us));
        let t0 = base.elapsed().as_nanos() as u64;
        sh.t0.store(t0, Ordering::Release);
        let c = Instant::now();
        match method {
            Method::Park | Method::SpinThenPark => {
                sh.word.store(1, Ordering::Release);
                thread.unpark();
            }
            Method::Condvar => {
                *sh.lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                sh.cv.notify_one();
            }
            #[cfg(windows)]
            Method::WaitOnAddress => {
                sh.word.store(1, Ordering::Release);
                wake_by_address(&sh.word);
            }
        }
        let _ = call.record((c.elapsed().as_nanos() as u64).max(1));
        while !sh.done.swap(false, Ordering::Acquire) {
            std::hint::spin_loop();
        }
    }
    (waiter.join().expect("waiter"), call)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_method_wakes_every_time() {
        for (m, name) in Method::all() {
            let (lat, call) = probe(m, 50);
            assert_eq!(lat.len(), 50, "{name}");
            assert_eq!(call.len(), 50, "{name}");
        }
    }
}
