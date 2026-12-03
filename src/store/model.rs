//! The reference store: the `Store` contract (ARCHITECTURE 8.1) with every
//! rule written as plainly as it can be, behind one lock. It is the oracle
//! the conformance suite compares every store against, not the store the
//! pool uses on its job path (that one takes no lock, D-035).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard};

use super::{
    Attempt, DeadJob, Grant, JobRecord, Leased, Outcome, Owner, RecoveryReport, Store, StoreLimits,
    Token, Transition,
};
use crate::error::StoreError;
use crate::job::JobId;

#[derive(Clone, Debug, PartialEq, Eq)]
enum State {
    Pending,
    Leased {
        owner: Owner,
        until_ms: u64,
        token: Token,
    },
    Dead {
        seq: u64,
    },
}

#[derive(Clone, Debug)]
struct Entry {
    record: JobRecord,
    state: State,
    history: Vec<Attempt>,
    /// Order among pending jobs with the same due time (FIFO).
    seq: u64,
}

#[derive(Debug, Default)]
struct Inner {
    jobs: HashMap<JobId, Entry>,
    /// Pending jobs per lane, ordered by (due, arrival).
    pending: HashMap<String, BTreeSet<(u64, u64, JobId)>>,
    /// Leased jobs per lane, ordered by lapse time.
    leased: HashMap<String, BTreeSet<(u64, JobId)>>,
    /// Dead jobs in the order they died.
    dead: BTreeMap<u64, JobId>,
    /// Idempotency keys: the job holding each, and until when once the job
    /// completed (`None` while it is not terminal).
    keys: HashMap<Vec<u8>, (JobId, Option<u64>)>,
    /// Non-terminal jobs, for the job limit.
    live: usize,
    next_token: u64,
    next_seq: u64,
}

/// The reference store: every rule of the contract spelled out behind one
/// lock. The conformance suite checks other stores against it, and adapter
/// authors can test with it; it is not meant for production (one lock on
/// every call), and the pool does not use it on its job path.
///
/// ```
/// use task_io::store::{ReferenceStore, Store, StoreLimits};
///
/// let s = ReferenceStore::new(StoreLimits::DEFAULT);
/// assert_eq!(s.limits(), StoreLimits::DEFAULT);
/// ```
#[derive(Debug)]
pub struct ReferenceStore {
    inner: Mutex<Inner>,
    limits: StoreLimits,
}

impl ReferenceStore {
    /// An empty store with these limits.
    pub fn new(limits: StoreLimits) -> ReferenceStore {
        ReferenceStore {
            inner: Mutex::new(Inner {
                next_token: 1,
                ..Inner::default()
            }),
            limits,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Inner {
    fn seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn token(&mut self) -> Token {
        let t = Token(self.next_token);
        self.next_token += 1;
        t
    }

    fn unlink(&mut self, id: JobId) {
        let Some(e) = self.jobs.get(&id) else {
            return;
        };
        let lane = e.record.lane.clone();
        match e.state {
            State::Pending => {
                let k = (e.record.due_ms, e.seq, id);
                if let Some(set) = self.pending.get_mut(&lane) {
                    set.remove(&k);
                }
            }
            State::Leased { until_ms, .. } => {
                if let Some(set) = self.leased.get_mut(&lane) {
                    set.remove(&(until_ms, id));
                }
            }
            State::Dead { seq } => {
                self.dead.remove(&seq);
            }
        }
    }

    fn set_pending(&mut self, id: JobId, due_ms: u64) {
        self.unlink(id);
        let seq = self.seq();
        if let Some(e) = self.jobs.get_mut(&id) {
            e.state = State::Pending;
            e.record.due_ms = due_ms;
            e.seq = seq;
            self.pending
                .entry(e.record.lane.clone())
                .or_default()
                .insert((due_ms, seq, id));
        }
    }

    fn set_leased(&mut self, id: JobId, owner: Owner, until_ms: u64) -> Option<Token> {
        self.unlink(id);
        let token = self.token();
        let e = self.jobs.get_mut(&id)?;
        e.record.attempts += 1;
        e.state = State::Leased {
            owner,
            until_ms,
            token,
        };
        self.leased
            .entry(e.record.lane.clone())
            .or_default()
            .insert((until_ms, id));
        Some(token)
    }

    fn set_dead(&mut self, id: JobId, now_ms: u64, reason: String) {
        self.unlink(id);
        let seq = self.seq();
        if let Some(e) = self.jobs.get_mut(&id) {
            e.history.push(Attempt {
                attempt: e.record.attempts,
                at_ms: now_ms,
                reason,
            });
            e.state = State::Dead { seq };
            if let Some(k) = &e.record.key {
                self.keys.remove(k);
            }
            self.live -= 1;
            self.dead.insert(seq, id);
        }
    }

    /// The token check every lease-holding transition starts with.
    fn check(&self, id: JobId, token: Token) -> Result<(), Outcome> {
        match self.jobs.get(&id) {
            None => Err(Outcome::NotFound),
            Some(Entry {
                state: State::Leased { token: t, .. },
                ..
            }) if *t == token => Ok(()),
            Some(Entry {
                state: State::Leased { .. },
                ..
            }) => Err(Outcome::Stale),
            // A job that is pending or dead again was leased before and its
            // lease moved: the caller's token is stale.
            Some(_) => Err(Outcome::Stale),
        }
    }

    fn apply_one(&mut self, now_ms: u64, t: &Transition, limits: &StoreLimits) -> Outcome {
        match t {
            Transition::Put { record, lease } => self.put(now_ms, record, *lease, limits),
            Transition::Complete { id, token } => {
                if let Err(o) = self.check(*id, *token) {
                    return o;
                }
                self.unlink(*id);
                if let Some(e) = self.jobs.remove(id) {
                    if let Some(k) = e.record.key {
                        let window =
                            u64::try_from(limits.dedupe_window.as_millis()).unwrap_or(u64::MAX);
                        let until = now_ms.saturating_add(window);
                        self.keys.insert(k, (*id, Some(until)));
                    }
                    self.live -= 1;
                }
                Outcome::Applied
            }
            Transition::Retry {
                id,
                token,
                at_ms,
                reason,
            } => {
                if let Err(o) = self.check(*id, *token) {
                    return o;
                }
                let Some(e) = self.jobs.get_mut(id) else {
                    return Outcome::NotFound;
                };
                if e.record.attempts >= e.record.max_attempts {
                    // No attempts left: the pool must dead-letter it.
                    return Outcome::Illegal;
                }
                e.history.push(Attempt {
                    attempt: e.record.attempts,
                    at_ms: now_ms,
                    reason: reason.clone(),
                });
                self.set_pending(*id, *at_ms);
                Outcome::Applied
            }
            Transition::DeadLetter { id, token, reason } => {
                if let Err(o) = self.check(*id, *token) {
                    return o;
                }
                self.set_dead(*id, now_ms, reason.clone());
                Outcome::Applied
            }
            Transition::Expire { id, token } => {
                if let Err(o) = self.check(*id, *token) {
                    return o;
                }
                self.expire(*id, now_ms);
                Outcome::Applied
            }
            Transition::Extend {
                id,
                token,
                until_ms,
            } => {
                if let Err(o) = self.check(*id, *token) {
                    return o;
                }
                let Some(e) = self.jobs.get(id) else {
                    return Outcome::NotFound;
                };
                let (owner, lane) = match e.state {
                    State::Leased {
                        owner, until_ms, ..
                    } => {
                        let lane = e.record.lane.clone();
                        if let Some(set) = self.leased.get_mut(&lane) {
                            set.remove(&(until_ms, *id));
                        }
                        (owner, lane)
                    }
                    _ => return Outcome::Illegal,
                };
                if let Some(e) = self.jobs.get_mut(id) {
                    e.state = State::Leased {
                        owner,
                        until_ms: *until_ms,
                        token: *token,
                    };
                }
                self.leased
                    .entry(lane)
                    .or_default()
                    .insert((*until_ms, *id));
                Outcome::Applied
            }
            Transition::Cancel { id } => match self.jobs.get(id).map(|e| e.state.clone()) {
                None => Outcome::NotFound,
                Some(State::Pending) => {
                    self.unlink(*id);
                    if let Some(e) = self.jobs.remove(id) {
                        if let Some(k) = e.record.key {
                            self.keys.remove(&k);
                        }
                        self.live -= 1;
                    }
                    Outcome::Applied
                }
                Some(_) => Outcome::Illegal,
            },
            Transition::Replay { id, new_id } => {
                match self.jobs.get(id).map(|e| e.state.clone()) {
                    None => return Outcome::NotFound,
                    Some(State::Dead { .. }) => {}
                    Some(_) => return Outcome::Illegal,
                }
                if self.jobs.contains_key(new_id) {
                    return Outcome::Duplicate { existing: *new_id };
                }
                if self.live >= limits.max_jobs {
                    return Outcome::Full;
                }
                self.unlink(*id);
                let Some(old) = self.jobs.remove(id) else {
                    return Outcome::NotFound;
                };
                let mut record = old.record;
                record.id = *new_id;
                record.attempts = 0;
                record.due_ms = 0;
                if let Some(k) = &record.key {
                    self.keys.insert(k.clone(), (*new_id, None));
                }
                self.jobs.insert(
                    *new_id,
                    Entry {
                        record,
                        state: State::Pending,
                        history: old.history,
                        seq: 0,
                    },
                );
                self.live += 1;
                self.set_pending_fresh(*new_id, 0);
                Outcome::Applied
            }
            Transition::Discard { id } => match self.jobs.get(id).map(|e| e.state.clone()) {
                None => Outcome::NotFound,
                Some(State::Dead { .. }) => {
                    self.unlink(*id);
                    self.jobs.remove(id);
                    Outcome::Applied
                }
                Some(_) => Outcome::Illegal,
            },
        }
    }

    /// Links a job that is in `jobs` but in no index yet as pending.
    fn set_pending_fresh(&mut self, id: JobId, due_ms: u64) {
        let seq = self.seq();
        if let Some(e) = self.jobs.get_mut(&id) {
            e.state = State::Pending;
            e.record.due_ms = due_ms;
            e.seq = seq;
            self.pending
                .entry(e.record.lane.clone())
                .or_default()
                .insert((due_ms, seq, id));
        }
    }

    fn put(
        &mut self,
        now_ms: u64,
        record: &JobRecord,
        lease: Option<Grant>,
        limits: &StoreLimits,
    ) -> Outcome {
        if self.jobs.contains_key(&record.id) {
            return Outcome::Duplicate {
                existing: record.id,
            };
        }
        if record.size() > limits.max_record_bytes || record.max_attempts == 0 {
            return Outcome::Illegal;
        }
        if let Some(k) = &record.key {
            match self.keys.get(k) {
                Some((existing, None)) => {
                    return Outcome::Duplicate {
                        existing: *existing,
                    };
                }
                Some((existing, Some(until))) if *until > now_ms => {
                    return Outcome::Duplicate {
                        existing: *existing,
                    };
                }
                _ => {}
            }
        }
        if self.live >= limits.max_jobs {
            return Outcome::Full;
        }
        if let Some(k) = &record.key {
            self.keys.insert(k.clone(), (record.id, None));
        }
        self.jobs.insert(
            record.id,
            Entry {
                record: record.clone(),
                state: State::Pending,
                history: Vec::new(),
                seq: 0,
            },
        );
        self.live += 1;
        match lease {
            Some(g) => match self.set_leased_fresh(record.id, g.owner, g.until_ms) {
                Some(token) => Outcome::Leased { token },
                None => Outcome::NotFound,
            },
            None => {
                self.set_pending_fresh(record.id, record.due_ms);
                Outcome::Applied
            }
        }
    }

    /// Leases a job that is in `jobs` but in no index yet.
    fn set_leased_fresh(&mut self, id: JobId, owner: Owner, until_ms: u64) -> Option<Token> {
        let token = self.token();
        let e = self.jobs.get_mut(&id)?;
        e.record.attempts += 1;
        e.state = State::Leased {
            owner,
            until_ms,
            token,
        };
        self.leased
            .entry(e.record.lane.clone())
            .or_default()
            .insert((until_ms, id));
        Some(token)
    }

    /// A lease taken back: pending again, or dead if no attempts are left.
    fn expire(&mut self, id: JobId, now_ms: u64) {
        let Some(e) = self.jobs.get_mut(&id) else {
            return;
        };
        if e.record.attempts >= e.record.max_attempts {
            self.set_dead(id, now_ms, "lease expired with no attempts left".to_owned());
        } else {
            e.history.push(Attempt {
                attempt: e.record.attempts,
                at_ms: now_ms,
                reason: "lease expired".to_owned(),
            });
            self.set_pending(id, now_ms);
        }
    }
}

impl Store for ReferenceStore {
    fn apply(
        &self,
        now_ms: u64,
        batch: &[Transition],
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), StoreError> {
        let mut g = self.lock();
        for t in batch {
            outcomes.push(g.apply_one(now_ms, t, &self.limits));
        }
        Ok(())
    }

    fn lease(
        &self,
        lane: &str,
        now_ms: u64,
        max: usize,
        owner: Owner,
        until_ms: u64,
        out: &mut Vec<Leased>,
    ) -> Result<(), StoreError> {
        let mut g = self.lock();
        let mut taken = 0;
        while taken < max {
            let next = g
                .pending
                .get(lane)
                .and_then(|s| s.iter().next().copied())
                .filter(|(due, _, _)| *due <= now_ms);
            let Some((_, _, id)) = next else { break };
            let Some(token) = g.set_leased(id, owner, until_ms) else {
                break;
            };
            if let Some(e) = g.jobs.get(&id) {
                out.push(Leased {
                    record: e.record.clone(),
                    token,
                });
                taken += 1;
            }
        }
        while taken < max {
            let next = g
                .leased
                .get(lane)
                .and_then(|s| s.iter().next().copied())
                .filter(|(until, _)| *until <= now_ms);
            let Some((_, id)) = next else { break };
            let spent = g
                .jobs
                .get(&id)
                .is_some_and(|e| e.record.attempts >= e.record.max_attempts);
            if spent {
                g.set_dead(id, now_ms, "lease lapsed with no attempts left".to_owned());
                continue;
            }
            let Some(token) = g.set_leased(id, owner, until_ms) else {
                break;
            };
            if let Some(e) = g.jobs.get(&id) {
                out.push(Leased {
                    record: e.record.clone(),
                    token,
                });
                taken += 1;
            }
        }
        Ok(())
    }

    fn recover(
        &self,
        owner: Owner,
        each: &mut dyn FnMut(JobRecord),
    ) -> Result<RecoveryReport, StoreError> {
        let mut g = self.lock();
        let mine: Vec<JobId> = g
            .jobs
            .iter()
            .filter(|(_, e)| matches!(e.state, State::Leased { owner: o, .. } if o == owner))
            .map(|(id, _)| *id)
            .collect();
        let returned = mine.len() as u64;
        for id in mine {
            g.set_pending(id, 0);
        }
        let mut jobs = 0;
        for e in g.jobs.values() {
            if !matches!(e.state, State::Dead { .. }) {
                each(e.record.clone());
                jobs += 1;
            }
        }
        Ok(RecoveryReport { jobs, returned })
    }

    fn dead(
        &self,
        after: Option<JobId>,
        limit: usize,
        out: &mut Vec<DeadJob>,
    ) -> Result<(), StoreError> {
        let g = self.lock();
        let from = match after {
            None => 0,
            Some(id) => match g.jobs.get(&id).map(|e| &e.state) {
                Some(State::Dead { seq }) => seq + 1,
                _ => return Ok(()),
            },
        };
        for (_, id) in g.dead.range(from..).take(limit) {
            if let Some(e) = g.jobs.get(id) {
                out.push(DeadJob {
                    id: *id,
                    name: e.record.handler.clone(),
                    attempts: e.history.clone(),
                    final_reason: e
                        .history
                        .last()
                        .map(|a| a.reason.clone())
                        .unwrap_or_default(),
                });
            }
        }
        Ok(())
    }

    fn limits(&self) -> StoreLimits {
        self.limits
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const A: Owner = Owner(1);
    const B: Owner = Owner(2);

    fn id(n: u8) -> JobId {
        JobId::from_bytes([n; 16])
    }

    fn rec(n: u8) -> JobRecord {
        JobRecord::new(id(n), "h", "default", vec![n])
    }

    fn store() -> ReferenceStore {
        ReferenceStore::new(StoreLimits::DEFAULT)
    }

    fn apply(s: &ReferenceStore, now: u64, batch: &[Transition]) -> Vec<Outcome> {
        let mut out = Vec::new();
        s.apply(now, batch, &mut out).unwrap();
        out
    }

    fn put(r: JobRecord) -> Transition {
        Transition::Put {
            record: r,
            lease: None,
        }
    }

    fn lease(s: &ReferenceStore, now: u64, owner: Owner) -> Vec<Leased> {
        let mut out = Vec::new();
        s.lease("default", now, 100, owner, now + 1_000, &mut out)
            .unwrap();
        out
    }

    #[test]
    fn a_job_is_leased_once_and_completes_once() {
        let s = store();
        assert_eq!(apply(&s, 0, &[put(rec(1))]), [Outcome::Applied]);
        let got = lease(&s, 0, A);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].record.attempts, 1, "attempt counted at lease");
        assert!(lease(&s, 0, B).is_empty(), "leased twice");
        let t = got[0].token;
        assert_eq!(
            apply(
                &s,
                1,
                &[Transition::Complete {
                    id: id(1),
                    token: t
                }]
            ),
            [Outcome::Applied]
        );
        assert_eq!(
            apply(
                &s,
                2,
                &[Transition::Complete {
                    id: id(1),
                    token: t
                }]
            ),
            [Outcome::NotFound]
        );
    }

    #[test]
    fn a_put_with_a_lease_is_leased_at_once() {
        let s = store();
        let g = Grant {
            owner: A,
            until_ms: 500,
        };
        let out = apply(
            &s,
            0,
            &[Transition::Put {
                record: rec(1),
                lease: Some(g),
            }],
        );
        let Outcome::Leased { token } = out[0] else {
            panic!("{out:?}")
        };
        assert!(lease(&s, 0, B).is_empty());
        assert_eq!(
            apply(&s, 1, &[Transition::Complete { id: id(1), token }]),
            [Outcome::Applied]
        );
    }

    #[test]
    fn a_moved_lease_cannot_commit() {
        let s = store();
        apply(&s, 0, &[put(rec(1))]);
        let t1 = lease(&s, 0, A)[0].token;
        assert_eq!(
            apply(
                &s,
                1,
                &[Transition::Expire {
                    id: id(1),
                    token: t1
                }]
            ),
            [Outcome::Applied]
        );
        let t2 = lease(&s, 1, B)[0].token;
        assert!(t2 > t1, "tokens only grow");
        for t in [
            Transition::Complete {
                id: id(1),
                token: t1,
            },
            Transition::Retry {
                id: id(1),
                token: t1,
                at_ms: 5,
                reason: "r".into(),
            },
            Transition::DeadLetter {
                id: id(1),
                token: t1,
                reason: "r".into(),
            },
            Transition::Extend {
                id: id(1),
                token: t1,
                until_ms: 9,
            },
        ] {
            assert_eq!(apply(&s, 2, &[t]), [Outcome::Stale]);
        }
        assert_eq!(
            apply(
                &s,
                3,
                &[Transition::Complete {
                    id: id(1),
                    token: t2
                }]
            ),
            [Outcome::Applied]
        );
    }

    #[test]
    fn a_key_is_taken_while_in_flight_and_for_the_window_after() {
        let limits = StoreLimits {
            dedupe_window: Duration::from_millis(100),
            ..StoreLimits::DEFAULT
        };
        let s = ReferenceStore::new(limits);
        let mut a = rec(1);
        a.key = Some(b"k".to_vec());
        let mut b = rec(2);
        b.key = Some(b"k".to_vec());
        assert_eq!(apply(&s, 0, &[put(a)]), [Outcome::Applied]);
        assert_eq!(
            apply(&s, 0, &[put(b.clone())]),
            [Outcome::Duplicate { existing: id(1) }]
        );
        let t = lease(&s, 0, A)[0].token;
        apply(
            &s,
            10,
            &[Transition::Complete {
                id: id(1),
                token: t,
            }],
        );
        assert_eq!(
            apply(&s, 109, &[put(b.clone())]),
            [Outcome::Duplicate { existing: id(1) }]
        );
        assert_eq!(apply(&s, 110, &[put(b)]), [Outcome::Applied]);
    }

    #[test]
    fn attempts_run_out_into_the_dlq_with_every_reason() {
        let s = store();
        let mut r = rec(1);
        r.max_attempts = 2;
        apply(&s, 0, &[put(r)]);
        let t = lease(&s, 0, A)[0].token;
        apply(
            &s,
            1,
            &[Transition::Retry {
                id: id(1),
                token: t,
                at_ms: 5,
                reason: "first".into(),
            }],
        );
        assert!(lease(&s, 4, A).is_empty(), "leased before it was due");
        let t = lease(&s, 5, A)[0].token;
        assert_eq!(
            apply(
                &s,
                6,
                &[Transition::Retry {
                    id: id(1),
                    token: t,
                    at_ms: 9,
                    reason: "x".into()
                }]
            ),
            [Outcome::Illegal],
            "retried past max_attempts"
        );
        apply(
            &s,
            6,
            &[Transition::Expire {
                id: id(1),
                token: t,
            }],
        );
        let mut dead = Vec::new();
        s.dead(None, 10, &mut dead).unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].attempts.len(), 2);
        assert_eq!(dead[0].attempts[0].reason, "first");
    }

    #[test]
    fn a_lapsed_lease_is_taken_over_and_recovery_is_per_owner() {
        let s = store();
        apply(&s, 0, &[put(rec(1)), put(rec(2))]);
        let mut a = Vec::new();
        s.lease("default", 0, 1, A, 100, &mut a).unwrap();
        let mut b = Vec::new();
        s.lease("default", 0, 1, B, 1_000, &mut b).unwrap();
        assert!(lease(&s, 99, B).is_empty(), "taken before it lapsed");
        let taken = lease(&s, 100, B);
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].record.id, a[0].record.id);
        assert_eq!(
            apply(
                &s,
                101,
                &[Transition::Complete {
                    id: a[0].record.id,
                    token: a[0].token
                }]
            ),
            [Outcome::Stale]
        );
        let mut seen = 0;
        let rep = s.recover(B, &mut |_| seen += 1).unwrap();
        assert_eq!(rep.returned, 2, "B's two leases");
        assert_eq!(seen, 2);
    }

    #[test]
    fn dead_jobs_list_in_pages_replay_and_discard() {
        let s = store();
        for n in 1..=5 {
            let mut r = rec(n);
            r.max_attempts = 1;
            apply(&s, 0, &[put(r)]);
        }
        for l in lease(&s, 0, A) {
            apply(
                &s,
                1,
                &[Transition::DeadLetter {
                    id: l.record.id,
                    token: l.token,
                    reason: "bad".into(),
                }],
            );
        }
        let mut page = Vec::new();
        s.dead(None, 2, &mut page).unwrap();
        s.dead(Some(page[1].id), 10, &mut page).unwrap();
        assert_eq!(page.len(), 5);
        assert_eq!(
            apply(
                &s,
                2,
                &[Transition::Replay {
                    id: id(1),
                    new_id: id(9)
                }]
            ),
            [Outcome::Applied]
        );
        assert_eq!(
            apply(
                &s,
                2,
                &[Transition::Replay {
                    id: id(1),
                    new_id: id(8)
                }]
            ),
            [Outcome::NotFound]
        );
        assert_eq!(
            apply(&s, 2, &[Transition::Discard { id: id(2) }]),
            [Outcome::Applied]
        );
        assert_eq!(
            apply(&s, 2, &[Transition::Discard { id: id(9) }]),
            [Outcome::Illegal]
        );
        let again = lease(&s, 3, A);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].record.id, id(9));
        assert_eq!(again[0].record.attempts, 1);
    }

    #[test]
    fn a_batch_sent_twice_changes_nothing_the_second_time() {
        let s = store();
        let batch = [put(rec(1)), put(rec(2))];
        apply(&s, 0, &batch);
        let t = lease(&s, 0, A);
        let done: Vec<Transition> = t
            .iter()
            .map(|l| Transition::Complete {
                id: l.record.id,
                token: l.token,
            })
            .collect();
        apply(&s, 1, &done);
        assert_eq!(apply(&s, 1, &done), [Outcome::NotFound, Outcome::NotFound]);
        assert_eq!(
            apply(&s, 1, &batch),
            [Outcome::Applied, Outcome::Applied],
            "completed ids are free again (keys are what dedupe)"
        );
    }

    #[test]
    fn limits_are_checked_before_anything_is_stored() {
        let limits = StoreLimits {
            max_jobs: 1,
            max_record_bytes: 16,
            ..StoreLimits::DEFAULT
        };
        let s = ReferenceStore::new(limits);
        let mut big = rec(1);
        big.payload = vec![0; 64];
        assert_eq!(apply(&s, 0, &[put(big)]), [Outcome::Illegal]);
        assert_eq!(apply(&s, 0, &[put(rec(2))]), [Outcome::Applied]);
        assert_eq!(apply(&s, 0, &[put(rec(3))]), [Outcome::Full]);
        let mut zero = rec(4);
        zero.max_attempts = 0;
        assert_eq!(apply(&s, 0, &[put(zero)]), [Outcome::Illegal]);
    }

    #[test]
    fn a_cancelled_job_never_leases_and_a_running_one_is_not_cancelled() {
        let s = store();
        apply(&s, 0, &[put(rec(1)), put(rec(2))]);
        assert_eq!(
            apply(&s, 0, &[Transition::Cancel { id: id(1) }]),
            [Outcome::Applied]
        );
        let got = lease(&s, 0, A);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].record.id, id(2));
        assert_eq!(
            apply(&s, 0, &[Transition::Cancel { id: id(2) }]),
            [Outcome::Illegal]
        );
        assert_eq!(
            apply(&s, 0, &[Transition::Cancel { id: id(7) }]),
            [Outcome::NotFound]
        );
    }
}
