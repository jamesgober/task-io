//! The store conformance suite (ARCHITECTURE 8.3): every implementation,
//! task-io's own and every adapter's, runs it in its CI.
//!
//! [`run`] builds a fresh store per check with `make` and returns the first
//! failure, naming the check, what went wrong, and the seed that reproduces
//! it. Random cases come from a seeded SplitMix64 generator; the suite uses
//! no dependency and never panics.
//!
//! This change covers the checks every store must pass: C-1 to C-8 (C-8
//! without the allocation count), C-14, C-15, and C-17. The checks for
//! durable stores (C-9 to C-13) and for adapters with I/O (C-16) follow with
//! the stores they apply to.
//!
//! ```
//! use task_io::store::conformance::{run, Size};
//! use task_io::store::{ReferenceStore, StoreLimits};
//!
//! // An adapter passes its own store; the reference store passes by design.
//! let report = run(
//!     Size::QUICK,
//!     1,
//!     &|| ReferenceStore::new(StoreLimits::DEFAULT),
//!     &ReferenceStore::new,
//! )
//! .unwrap();
//! assert!(report.passed.contains(&"C-3"));
//! ```

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Barrier;

use super::ReferenceStore;
use super::{Grant, JobRecord, Leased, Outcome, Owner, Store, StoreLimits, Token, Transition};
use crate::job::JobId;

/// A check that failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Failure {
    /// The check's id, as in ARCHITECTURE 8.3 (for example `"C-3"`).
    pub check: &'static str,
    /// What went wrong.
    pub detail: String,
    /// The seed that reproduces it, for the random checks.
    pub seed: Option<u64>,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} failed: {}", self.check, self.detail)?;
        if let Some(s) = self.seed {
            write!(f, " (seed {s:#x})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Failure {}

/// What passed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Report {
    /// The ids of the checks that ran and passed.
    pub passed: Vec<&'static str>,
}

/// How big the checks are. [`Size::FULL`] is what ARCHITECTURE 8.3 states;
/// [`Size::QUICK`] is for a debug build's unit tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size {
    /// Threads in the concurrent checks.
    pub threads: usize,
    /// Jobs in C-1.
    pub lease_jobs: usize,
    /// Keys in C-2.
    pub keys: usize,
    /// Random transitions in C-4 and C-5.
    pub steps: usize,
    /// Dead jobs in C-15.
    pub dead_jobs: usize,
}

impl Size {
    /// The sizes ARCHITECTURE 8.3 states.
    pub const FULL: Size = Size {
        threads: 32,
        lease_jobs: 100_000,
        keys: 10_000,
        steps: 1_000_000,
        dead_jobs: 10_000,
    };
    /// Small enough for a debug build.
    pub const QUICK: Size = Size {
        threads: 4,
        lease_jobs: 2_000,
        keys: 500,
        steps: 20_000,
        dead_jobs: 300,
    };
}

/// Runs every check against stores built by `make`, a fresh one per check.
///
/// The stores must start empty and use limits at least as large as
/// [`StoreLimits::DEFAULT`]'s job count; C-8 builds its own limits through
/// `make_limited`.
pub fn run<S: Store>(
    size: Size,
    seed: u64,
    make: &dyn Fn() -> S,
    make_limited: &dyn Fn(StoreLimits) -> S,
) -> Result<Report, Failure> {
    let mut r = Report::default();
    c1_one_step_lease(size, make)?;
    r.passed.push("C-1");
    c2_one_step_keyed_put(size, make)?;
    r.passed.push("C-2");
    c3_stale_tokens(make)?;
    r.passed.push("C-3");
    c4_c5_random_against_model(size, seed, make)?;
    r.passed.push("C-4");
    r.passed.push("C-5");
    c6_attempts(make)?;
    r.passed.push("C-6");
    c7_time(make)?;
    r.passed.push("C-7");
    c8_limits(make_limited)?;
    r.passed.push("C-8");
    c14_retry_safety(seed, make)?;
    r.passed.push("C-14");
    c15_dead_listing(size, make)?;
    r.passed.push("C-15");
    c17_lapse_and_owner(make)?;
    r.passed.push("C-17");
    Ok(r)
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }
}

fn fail(check: &'static str, detail: impl Into<String>) -> Failure {
    Failure {
        check,
        detail: detail.into(),
        seed: None,
    }
}

fn id(n: u64) -> JobId {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&n.to_be_bytes());
    b[8..].copy_from_slice(&0x5eed_u64.to_be_bytes());
    JobId::from_bytes(b)
}

fn rec(n: u64) -> JobRecord {
    JobRecord::new(id(n), "conformance", "default", n.to_le_bytes().to_vec())
}

fn put(r: JobRecord) -> Transition {
    Transition::Put {
        record: r,
        lease: None,
    }
}

const NOBODY: Owner = Owner(u64::MAX);
const A: Owner = Owner(1);
const B: Owner = Owner(2);

fn apply<S: Store>(
    s: &S,
    check: &'static str,
    now: u64,
    batch: &[Transition],
) -> Result<Vec<Outcome>, Failure> {
    let mut out = Vec::with_capacity(batch.len());
    s.apply(now, batch, &mut out)
        .map_err(|e| fail(check, format!("apply failed: {e}")))?;
    if out.len() != batch.len() {
        return Err(fail(
            check,
            format!("{} outcomes for {} transitions", out.len(), batch.len()),
        ));
    }
    Ok(out)
}

fn lease<S: Store>(
    s: &S,
    check: &'static str,
    now: u64,
    max: usize,
    owner: Owner,
    until: u64,
) -> Result<Vec<Leased>, Failure> {
    let mut out = Vec::new();
    s.lease("default", now, max, owner, until, &mut out)
        .map_err(|e| fail(check, format!("lease failed: {e}")))?;
    if out.len() > max {
        return Err(fail(
            check,
            format!("lease returned {} for max {max}", out.len()),
        ));
    }
    Ok(out)
}

/// Every live record, read without changing anything: `recover` for an
/// owner that holds no lease.
fn snapshot<S: Store>(s: &S, check: &'static str) -> Result<BTreeMap<JobId, JobRecord>, Failure> {
    let mut m = BTreeMap::new();
    let rep = s
        .recover(NOBODY, &mut |r| {
            m.insert(r.id, r);
        })
        .map_err(|e| fail(check, format!("recover failed: {e}")))?;
    if rep.returned != 0 {
        return Err(fail(
            check,
            "recover for an owner with no leases returned some",
        ));
    }
    Ok(m)
}

fn expect(
    check: &'static str,
    what: &str,
    got: &[Outcome],
    want: &[Outcome],
) -> Result<(), Failure> {
    if got != want {
        return Err(fail(check, format!("{what}: got {got:?}, want {want:?}")));
    }
    Ok(())
}

/// C-1: concurrent leases never return the same job.
fn c1_one_step_lease<S: Store>(size: Size, make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let jobs: Vec<Transition> = (0..size.lease_jobs as u64).map(|n| put(rec(n))).collect();
    for chunk in jobs.chunks(1024) {
        apply(&s, "C-1", 0, chunk)?;
    }
    let start = Barrier::new(size.threads);
    let got: Vec<Result<Vec<JobId>, Failure>> = std::thread::scope(|sc| {
        let hs: Vec<_> = (0..size.threads)
            .map(|t| {
                let (s, start) = (&s, &start);
                sc.spawn(move || {
                    start.wait();
                    let mut mine = Vec::new();
                    loop {
                        let l = lease(s, "C-1", 1, 7, Owner(t as u64 + 10), 1_000_000)?;
                        if l.is_empty() {
                            return Ok(mine);
                        }
                        mine.extend(l.into_iter().map(|x| x.record.id));
                    }
                })
            })
            .collect();
        hs.into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(fail("C-1", "a leasing thread panicked")))
            })
            .collect()
    });
    let mut seen = HashSet::with_capacity(size.lease_jobs);
    for g in got {
        for jid in g? {
            if !seen.insert(jid) {
                return Err(fail("C-1", format!("{jid} leased twice")));
            }
        }
    }
    if seen.len() != size.lease_jobs {
        return Err(fail(
            "C-1",
            format!("{} of {} jobs leased", seen.len(), size.lease_jobs),
        ));
    }
    Ok(())
}

/// C-2: concurrent keyed puts store each key once.
fn c2_one_step_keyed_put<S: Store>(size: Size, make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let start = Barrier::new(size.threads);
    let results: Vec<Result<Vec<(u64, Outcome)>, Failure>> = std::thread::scope(|sc| {
        let hs: Vec<_> = (0..size.threads)
            .map(|t| {
                let (s, start) = (&s, &start);
                sc.spawn(move || {
                    start.wait();
                    let mut out = Vec::with_capacity(size.keys);
                    for k in 0..size.keys as u64 {
                        let mut r = rec(((t as u64) << 32) | k);
                        r.key = Some(k.to_le_bytes().to_vec());
                        let o = apply(s, "C-2", 0, &[put(r)])?;
                        out.push((k, o[0]));
                    }
                    Ok(out)
                })
            })
            .collect();
        hs.into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(fail("C-2", "a putting thread panicked")))
            })
            .collect()
    });
    let mut stored: BTreeMap<u64, JobId> = BTreeMap::new();
    let mut dups: Vec<(u64, JobId)> = Vec::new();
    for r in results {
        for (k, o) in r? {
            match o {
                Outcome::Applied => {
                    if stored.insert(k, JobId::from_bytes([0; 16])).is_some() {
                        return Err(fail("C-2", format!("key {k} stored twice")));
                    }
                }
                Outcome::Duplicate { existing } => dups.push((k, existing)),
                other => return Err(fail("C-2", format!("key {k}: unexpected {other:?}"))),
            }
        }
    }
    if stored.len() != size.keys {
        return Err(fail(
            "C-2",
            format!("{} of {} keys stored", stored.len(), size.keys),
        ));
    }
    // Every duplicate names a job that is really stored, under that key.
    let snap = snapshot(&s, "C-2")?;
    for (k, existing) in dups {
        let ok = snap
            .get(&existing)
            .is_some_and(|r| r.key.as_deref() == Some(&k.to_le_bytes()[..]));
        if !ok {
            return Err(fail(
                "C-2",
                format!("duplicate of key {k} names {existing}, which does not hold it"),
            ));
        }
    }
    Ok(())
}

/// C-3: a moved lease cannot be completed, retried, dead-lettered, or
/// extended, and the record is unchanged.
fn c3_stale_tokens<S: Store>(make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    apply(&s, "C-3", 0, &[put(rec(1))])?;
    let first = lease(&s, "C-3", 0, 1, A, 1_000)?;
    let Some(first) = first.first() else {
        return Err(fail("C-3", "a due job was not leased"));
    };
    let t1 = first.token;
    let o = apply(
        &s,
        "C-3",
        1,
        &[Transition::Expire {
            id: id(1),
            token: t1,
        }],
    )?;
    expect(
        "C-3",
        "expire with the current token",
        &o,
        &[Outcome::Applied],
    )?;
    let second = lease(&s, "C-3", 1, 1, B, 1_000)?;
    let Some(second) = second.first() else {
        return Err(fail("C-3", "an expired job was not leased again"));
    };
    if second.token <= t1 {
        return Err(fail("C-3", "a new token is not greater than the old one"));
    }
    let before = snapshot(&s, "C-3")?;
    for t in [
        Transition::Complete {
            id: id(1),
            token: t1,
        },
        Transition::Retry {
            id: id(1),
            token: t1,
            at_ms: 5,
            reason: "stale".into(),
        },
        Transition::DeadLetter {
            id: id(1),
            token: t1,
            reason: "stale".into(),
        },
        Transition::Extend {
            id: id(1),
            token: t1,
            until_ms: 99,
        },
        Transition::Expire {
            id: id(1),
            token: t1,
        },
    ] {
        let o = apply(&s, "C-3", 2, std::slice::from_ref(&t))?;
        expect(
            "C-3",
            &format!("{t:?} with the old token"),
            &o,
            &[Outcome::Stale],
        )?;
    }
    if snapshot(&s, "C-3")? != before {
        return Err(fail("C-3", "a stale transition changed the record"));
    }
    let o = apply(
        &s,
        "C-3",
        3,
        &[Transition::Complete {
            id: id(1),
            token: second.token,
        }],
    )?;
    expect(
        "C-3",
        "complete with the current token",
        &o,
        &[Outcome::Applied],
    )
}

/// C-4 and C-5: random transitions on random jobs give the same outcomes,
/// and leave every record the same, as the reference model.
fn c4_c5_random_against_model<S: Store>(
    size: Size,
    seed: u64,
    make: &dyn Fn() -> S,
) -> Result<(), Failure> {
    let s = make();
    let m = ReferenceStore::new(StoreLimits::DEFAULT);
    let mut rng = Rng(seed);
    // Each store issues its own tokens: keep the pair for every lease, and
    // send each store its own.
    let mut tokens: Vec<(Token, Token)> = Vec::new();
    let mut now = 0u64;
    let pool = 48u64;
    let with_seed = |mut f: Failure| {
        f.seed = Some(seed);
        f
    };
    for step in 0..size.steps {
        now += rng.below(3);
        let n = rng.below(pool);
        let jid = id(n);
        let (ts, tm) = if tokens.is_empty() || rng.below(5) == 0 {
            // A token neither store has issued.
            let bogus = Token(u64::MAX - rng.below(1 << 20));
            (bogus, bogus)
        } else {
            tokens[rng.below(tokens.len() as u64) as usize]
        };
        let kind = rng.below(11);
        if kind == 10 {
            let max = 1 + rng.below(3) as usize;
            let owner = if rng.below(2) == 0 { A } else { B };
            let until = now + rng.below(20);
            let a = lease(&s, "C-5", now, max, owner, until).map_err(with_seed)?;
            let b = lease(&m, "C-5", now, max, owner, until).map_err(with_seed)?;
            let ka: Vec<_> = a.iter().map(|l| (l.record.id, l.record.attempts)).collect();
            let kb: Vec<_> = b.iter().map(|l| (l.record.id, l.record.attempts)).collect();
            if ka != kb {
                return Err(with_seed(fail(
                    "C-5",
                    format!("step {step}: lease gave {ka:?}, the model {kb:?}"),
                )));
            }
            tokens.extend(a.iter().zip(&b).map(|(x, y)| (x.token, y.token)));
            continue;
        }
        let max_attempts = 1 + rng.below(4) as u32;
        let due = now + rng.below(4);
        let key = (rng.below(3) == 0).then(|| vec![rng.below(8) as u8]);
        let leased = (rng.below(3) == 0).then(|| Grant {
            owner: A,
            until_ms: now + rng.below(20),
        });
        let at = now + rng.below(5);
        let until = now + rng.below(30);
        let new_id = id(pool + rng.below(pool));
        let make_t = |token: Token| match kind {
            0 | 1 => {
                let mut r = rec(n);
                r.max_attempts = max_attempts;
                r.due_ms = due;
                r.key = key.clone();
                Transition::Put {
                    record: r,
                    lease: leased,
                }
            }
            2 => Transition::Complete { id: jid, token },
            3 => Transition::Retry {
                id: jid,
                token,
                at_ms: at,
                reason: format!("r{step}"),
            },
            4 => Transition::DeadLetter {
                id: jid,
                token,
                reason: format!("d{step}"),
            },
            5 => Transition::Expire { id: jid, token },
            6 => Transition::Extend {
                id: jid,
                token,
                until_ms: until,
            },
            7 => Transition::Cancel { id: jid },
            8 => Transition::Replay { id: jid, new_id },
            _ => Transition::Discard { id: jid },
        };
        let t = make_t(ts);
        let oa = apply(&s, "C-5", now, std::slice::from_ref(&t)).map_err(with_seed)?;
        let ob = apply(&m, "C-5", now, &[make_t(tm)]).map_err(with_seed)?;
        let same = match (oa[0], ob[0]) {
            (Outcome::Leased { token: x }, Outcome::Leased { token: y }) => {
                tokens.push((x, y));
                true
            }
            (x, y) => x == y,
        };
        if !same {
            return Err(with_seed(fail(
                "C-5",
                format!("step {step}: {t:?} gave {:?}, the model {:?}", oa[0], ob[0]),
            )));
        }
        if step % 64 == 0 || step + 1 == size.steps {
            let sa = snapshot(&s, "C-4").map_err(with_seed)?;
            let sb = snapshot(&m, "C-4").map_err(with_seed)?;
            if sa != sb {
                return Err(with_seed(fail(
                    "C-4",
                    format!("step {step}: records differ from the model after {t:?}"),
                )));
            }
        }
    }
    Ok(())
}

/// C-6: attempts are counted at lease, so a job leased and expired
/// `max_attempts` times without a result is dead-lettered.
fn c6_attempts<S: Store>(make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let mut r = rec(1);
    r.max_attempts = 3;
    apply(&s, "C-6", 0, &[put(r)])?;
    for round in 1..=3u32 {
        let l = lease(&s, "C-6", u64::from(round), 1, A, 10_000)?;
        let Some(l) = l.first() else {
            return Err(fail("C-6", format!("round {round}: not leased")));
        };
        if l.record.attempts != round {
            return Err(fail(
                "C-6",
                format!("round {round}: attempts {}", l.record.attempts),
            ));
        }
        apply(
            &s,
            "C-6",
            u64::from(round),
            &[Transition::Expire {
                id: id(1),
                token: l.token,
            }],
        )?;
    }
    let mut dead = Vec::new();
    s.dead(None, 10, &mut dead)
        .map_err(|e| fail("C-6", e.to_string()))?;
    match dead.first() {
        Some(d) if d.id == id(1) && d.attempts.len() == 3 => Ok(()),
        other => Err(fail(
            "C-6",
            format!("not dead-lettered with 3 reasons: {other:?}"),
        )),
    }
}

/// C-7: a job is never leased before it is due.
fn c7_time<S: Store>(make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let mut r = rec(1);
    r.due_ms = 1_000;
    apply(&s, "C-7", 0, &[put(r)])?;
    if !lease(&s, "C-7", 999, 1, A, 5_000)?.is_empty() {
        return Err(fail("C-7", "a delayed put leased 1 ms early"));
    }
    let l = lease(&s, "C-7", 1_000, 1, A, 5_000)?;
    let Some(l) = l.first() else {
        return Err(fail("C-7", "a delayed put not leased when due"));
    };
    apply(
        &s,
        "C-7",
        1_000,
        &[Transition::Retry {
            id: id(1),
            token: l.token,
            at_ms: 2_000,
            reason: "later".into(),
        }],
    )?;
    if !lease(&s, "C-7", 1_999, 1, A, 5_000)?.is_empty() {
        return Err(fail("C-7", "a retry leased 1 ms early"));
    }
    if lease(&s, "C-7", 2_000, 1, A, 5_000)?.is_empty() {
        return Err(fail("C-7", "a retry not leased when due"));
    }
    Ok(())
}

/// C-8: bounded, refused before storing (the allocation count is added with
/// the counting allocator).
fn c8_limits<S: Store>(make_limited: &dyn Fn(StoreLimits) -> S) -> Result<(), Failure> {
    let limits = StoreLimits {
        max_jobs: 3,
        max_record_bytes: 64,
        ..StoreLimits::DEFAULT
    };
    let s = make_limited(limits);
    for n in 0..3 {
        let o = apply(&s, "C-8", 0, &[put(rec(n))])?;
        expect("C-8", "a put under the limit", &o, &[Outcome::Applied])?;
    }
    let o = apply(&s, "C-8", 0, &[put(rec(3))])?;
    expect("C-8", "a put past the job limit", &o, &[Outcome::Full])?;
    let s = make_limited(limits);
    let mut big = rec(9);
    big.payload = vec![0; 65];
    let o = apply(&s, "C-8", 0, &[put(big)])?;
    expect(
        "C-8",
        "a record past the size limit",
        &o,
        &[Outcome::Illegal],
    )?;
    if !snapshot(&s, "C-8")?.is_empty() {
        return Err(fail("C-8", "a refused record was stored"));
    }
    Ok(())
}

/// C-14: a batch sent again changes nothing the second time.
fn c14_retry_safety<S: Store>(seed: u64, make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let mut rng = Rng(seed ^ 0x14);
    let puts: Vec<Transition> = (0..64).map(|n| put(rec(n))).collect();
    apply(&s, "C-14", 0, &puts)?;
    let again = apply(&s, "C-14", 0, &puts)?;
    for (n, o) in again.iter().enumerate() {
        if *o
            != (Outcome::Duplicate {
                existing: id(n as u64),
            })
        {
            return Err(fail("C-14", format!("a repeated put gave {o:?}")));
        }
    }
    let leased = lease(&s, "C-14", 0, 64, A, 10_000)?;
    let mut batch = Vec::new();
    for l in &leased {
        batch.push(match rng.below(4) {
            0 => Transition::Complete {
                id: l.record.id,
                token: l.token,
            },
            1 => Transition::Retry {
                id: l.record.id,
                token: l.token,
                at_ms: 5,
                reason: "r".into(),
            },
            2 => Transition::DeadLetter {
                id: l.record.id,
                token: l.token,
                reason: "d".into(),
            },
            _ => Transition::Expire {
                id: l.record.id,
                token: l.token,
            },
        });
    }
    apply(&s, "C-14", 1, &batch)?;
    let after = snapshot(&s, "C-14")?;
    let mut dead_before = Vec::new();
    s.dead(None, 1_000, &mut dead_before)
        .map_err(|e| fail("C-14", e.to_string()))?;
    let second = apply(&s, "C-14", 1, &batch)?;
    for o in &second {
        if !matches!(o, Outcome::Stale | Outcome::NotFound) {
            return Err(fail("C-14", format!("a repeated transition gave {o:?}")));
        }
    }
    let mut dead_after = Vec::new();
    s.dead(None, 1_000, &mut dead_after)
        .map_err(|e| fail("C-14", e.to_string()))?;
    if snapshot(&s, "C-14")? != after || dead_after != dead_before {
        return Err(fail("C-14", "a repeated batch changed the store"));
    }
    Ok(())
}

/// C-15: the DLQ reads in pages, oldest first, and replays and discards.
fn c15_dead_listing<S: Store>(size: Size, make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let n = size.dead_jobs as u64;
    for chunk in (0..n).collect::<Vec<_>>().chunks(512) {
        let puts: Vec<Transition> = chunk
            .iter()
            .map(|&k| {
                let mut r = rec(k);
                r.max_attempts = 1;
                put(r)
            })
            .collect();
        apply(&s, "C-15", 0, &puts)?;
    }
    let mut order = Vec::new();
    loop {
        let l = lease(&s, "C-15", 0, 1, A, 10_000)?;
        let Some(l) = l.first() else { break };
        order.push(l.record.id);
        apply(
            &s,
            "C-15",
            1,
            &[Transition::DeadLetter {
                id: l.record.id,
                token: l.token,
                reason: "bad".into(),
            }],
        )?;
    }
    let mut listed = Vec::new();
    let mut after = None;
    loop {
        let mut page = Vec::new();
        s.dead(after, 7, &mut page)
            .map_err(|e| fail("C-15", e.to_string()))?;
        if page.is_empty() {
            break;
        }
        after = page.last().map(|d| d.id);
        listed.extend(page.into_iter().map(|d| d.id));
    }
    if listed != order {
        return Err(fail(
            "C-15",
            format!(
                "{} listed of {}, or out of order",
                listed.len(),
                order.len()
            ),
        ));
    }
    let (first, second) = match (order.first(), order.get(1)) {
        (Some(a), Some(b)) => (*a, *b),
        _ => return Err(fail("C-15", "needs at least 2 dead jobs")),
    };
    let fresh = id(u64::MAX - 1);
    let o = apply(
        &s,
        "C-15",
        2,
        &[Transition::Replay {
            id: first,
            new_id: fresh,
        }],
    )?;
    expect("C-15", "replay of a dead job", &o, &[Outcome::Applied])?;
    let o = apply(&s, "C-15", 2, &[Transition::Discard { id: second }])?;
    expect("C-15", "discard of a dead job", &o, &[Outcome::Applied])?;
    let o = apply(
        &s,
        "C-15",
        2,
        &[
            Transition::Replay {
                id: first,
                new_id: id(u64::MAX - 2),
            },
            Transition::Discard { id: second },
        ],
    )?;
    expect(
        "C-15",
        "replay and discard of jobs no longer dead",
        &o,
        &[Outcome::NotFound, Outcome::NotFound],
    )?;
    let l = lease(&s, "C-15", 3, 1, A, 10_000)?;
    match l.first() {
        Some(l) if l.record.id == fresh && l.record.attempts == 1 => Ok(()),
        other => Err(fail(
            "C-15",
            format!("the replayed job was not pending afresh: {other:?}"),
        )),
    }
}

/// C-17: leases lapse, and recovery is per owner.
fn c17_lapse_and_owner<S: Store>(make: &dyn Fn() -> S) -> Result<(), Failure> {
    let s = make();
    let grant = |owner, until_ms| Some(Grant { owner, until_ms });
    let o = apply(
        &s,
        "C-17",
        0,
        &[
            Transition::Put {
                record: rec(1),
                lease: grant(A, 100),
            },
            Transition::Put {
                record: rec(2),
                lease: grant(B, 1_000),
            },
        ],
    )?;
    let (ta, _tb) = match (o[0], o[1]) {
        (Outcome::Leased { token: a }, Outcome::Leased { token: b }) => (a, b),
        _ => return Err(fail("C-17", format!("puts with leases gave {o:?}"))),
    };
    if !lease(&s, "C-17", 99, 10, B, 2_000)?.is_empty() {
        return Err(fail("C-17", "a lease was taken before it lapsed"));
    }
    let taken = lease(&s, "C-17", 100, 10, B, 2_000)?;
    if taken.len() != 1 || taken[0].record.id != id(1) {
        return Err(fail(
            "C-17",
            format!(
                "at its lapse time, lease gave {:?}",
                taken.iter().map(|l| l.record.id).collect::<Vec<_>>()
            ),
        ));
    }
    let o = apply(
        &s,
        "C-17",
        101,
        &[Transition::Complete {
            id: id(1),
            token: ta,
        }],
    )?;
    expect("C-17", "the lapsed owner's token", &o, &[Outcome::Stale])?;
    let mut seen = 0;
    let rep = s
        .recover(A, &mut |_| seen += 1)
        .map_err(|e| fail("C-17", e.to_string()))?;
    if rep.returned != 0 {
        return Err(fail(
            "C-17",
            "recovering A returned leases A no longer holds",
        ));
    }
    let rep = s
        .recover(B, &mut |_| ())
        .map_err(|e| fail("C-17", e.to_string()))?;
    if rep.returned != 2 {
        return Err(fail(
            "C-17",
            format!("recovering B returned {} of its 2 leases", rep.returned),
        ));
    }
    if seen != 2 {
        return Err(fail(
            "C-17",
            format!("recover passed {seen} of 2 live jobs"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reference_model_passes_its_own_suite() {
        let size = if cfg!(debug_assertions) {
            Size::QUICK
        } else {
            Size::FULL
        };
        let r = run(
            size,
            0x0c0f_fee5,
            &|| ReferenceStore::new(StoreLimits::DEFAULT),
            &ReferenceStore::new,
        );
        match r {
            Ok(r) => assert_eq!(r.passed.len(), 11),
            Err(f) => panic!("{f}"),
        }
    }

    #[test]
    fn a_failure_names_its_check_and_seed() {
        let f = Failure {
            check: "C-5",
            detail: "x".into(),
            seed: Some(7),
        };
        assert_eq!(f.to_string(), "C-5 failed: x (seed 0x7)");
        assert_eq!(fail("C-1", "y").to_string(), "C-1 failed: y");
    }

    /// A store that forgets to check tokens must fail the suite: the suite
    /// can find what it exists for.
    #[test]
    fn a_store_that_skips_token_checks_fails_c3() {
        struct NoFence(ReferenceStore);
        impl Store for NoFence {
            fn apply(
                &self,
                now: u64,
                batch: &[Transition],
                out: &mut Vec<Outcome>,
            ) -> Result<(), crate::StoreError> {
                // Reports stale tokens as applied: a store with no fencing.
                let r = self.0.apply(now, batch, out);
                for o in out.iter_mut() {
                    if *o == Outcome::Stale {
                        *o = Outcome::Applied;
                    }
                }
                r
            }
            fn lease(
                &self,
                lane: &str,
                now: u64,
                max: usize,
                owner: Owner,
                until: u64,
                out: &mut Vec<Leased>,
            ) -> Result<(), crate::StoreError> {
                self.0.lease(lane, now, max, owner, until, out)
            }
            fn recover(
                &self,
                owner: Owner,
                each: &mut dyn FnMut(JobRecord),
            ) -> Result<super::super::RecoveryReport, crate::StoreError> {
                self.0.recover(owner, each)
            }
            fn dead(
                &self,
                after: Option<JobId>,
                limit: usize,
                out: &mut Vec<super::super::DeadJob>,
            ) -> Result<(), crate::StoreError> {
                self.0.dead(after, limit, out)
            }
            fn limits(&self) -> StoreLimits {
                self.0.limits()
            }
        }
        let r = c3_stale_tokens(&|| NoFence(ReferenceStore::new(StoreLimits::DEFAULT)));
        assert!(matches!(r, Err(Failure { check: "C-3", .. })), "{r:?}");
    }
}
