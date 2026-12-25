//! Asset steps in flight on one `barca serve`, shared between its runs (#654).
//!
//! Two runs of a server that need the same asset step (the same node id, partition key
//! included, and the same run hash) compute it once. A run claims an asset step when it leases
//! it to a worker; another run that reaches the same step while the claim is held waits for the
//! claim instead of executing it, and takes the owner's result as a cache hit when the owner
//! finishes it. It reaches the step when the step is at the head of its ready queue
//! ([`SharedSteps::elsewhere`]), not when it has the capacity and a worker to lease it: a
//! wait needs neither, and a run that waited for them first was not among the step's waiters
//! when its owner was cancelled. Tasks, sensors and `parallel()` branches are never shared: each invocation of a
//! task is its own work, and a branch belongs to the step that called `parallel()`.
//!
//! A run that was already going when the owner finished the step, and reaches it afterwards,
//! takes the owner's result too ([`SharedSteps::now`]): it looked for a cached result before
//! there was one, and would otherwise execute the step again. Two ticks that fire in the same
//! second and have a target in common are such runs. A run that starts after the step finished
//! is not given it from here: it finds it cached, or computes it again when it was asked to
//! (`--refresh`). A finished step is kept for this for as long as a run that was going when it
//! finished is still going, and the last [`FINISHED_KEPT`] are kept whatever is going; past
//! [`FINISHED_MOST`] the oldest go first, so a run that outlasts that many finished steps can
//! execute one of them again.
//!
//! A claim ends with a result when the owner's row for the step is in the metadata database.
//! The owner's worker reporting the step ([`SharedSteps::finish`]) only keeps the artifact
//! with the claim: the runs waiting on it are given it when the owner's recorder has written
//! the row ([`SharedSteps::recorded`]) or the owner's run has written its last rows
//! ([`SharedSteps::recorded_all`]). A run is therefore never told `cached` for a step no row
//! records, and a run that starts between the report and the row waits on the claim instead of
//! finding nothing cached and executing the step again.
//!
//! A claim ends without a result when the step stops being leased to one of the owner's
//! workers for any other reason: it failed (a retry claims it again), its worker died, or the
//! owner's run ended before its worker reported the step
//! ([`SharedSteps::release`], [`SharedSteps::leave`]); when the owner's run is over
//! without having recorded a step its worker reported ([`SharedSteps::abandon`]); and, for a
//! reported step another run waits for, when the owner's recorder has failed to write its
//! rows for 5 s ([`SharedSteps::unrecorded`]). A run
//! waiting on a claim that ends without a result claims the step itself and executes it, so a
//! failed owner never fails the runs that waited on it; the work done so far is lost and done
//! again. One waiter claims the step and the others wait on it in turn.
//!
//! A cancelled (or timed-out) owner goes on with the steps another run is waiting for
//! ([`SharedSteps::wanted`], asked by `barca_engine`'s `EngineLoop::run_wanted`) and stops
//! the rest, so cancelling one run does not cancel a computation another run needs. It keeps
//! a step for as long as a run waits for it, and no longer: when the waiting runs stop
//! waiting (cancelled, or ended) the step is stopped too. A cancelled run waits on no other
//! run's claim, so two cancelled runs never keep each other going. The claim on a step it
//! stopped ends once the worker that ran the step is gone ([`SharedSteps::release`]), so
//! another run's attempt never runs beside the cancelled one's and does not wait for the
//! steps it keeps; the claim on a step stopped in `parallel()` ends when the run's pool does.
//!
//! Only steps leased to a worker, and steps reported whose row is not written yet, are held,
//! so the registry is bounded by the work in flight, the rows the owners' recorders have still
//! to write and [`FINISHED_KEPT`], never by the number of partition keys a run plans. There is
//! no deadlock: a leased step only waits for its worker (and its own `parallel()` branches,
//! which are never shared), never for a claim; a step a cancelled run keeps waits for its
//! worker or for its last waiter to leave. A reported step waits for its run's recorder,
//! not for its run's end, which may itself wait for a claim (two runs that each reported a
//! step the other waits for): the recorder writes the row within about half a second, or its
//! writes fail and, 5 s after the first that failed began (`HANDOFF_PATIENCE` in
//! `barca_run::persist`), each further failed write ends the run's reported claims that have
//! a run waiting. A write is tried every half second and every wait under it ends: the 5 s a
//! connection waits on SQLite's locks, and before that up to 60 s on the database's file lock
//! (`DB_FILE_LOCK_WAIT` in `barca_db::db`) when another barca process holds it, which the
//! server's writers wait for in turn. So a reported claim with a waiter ends within about
//! 11 s of the first failed write when no row can be written and the file lock is free, a
//! minute or more per writer ahead of it when it is not (measured with the lock held
//! throughout: 60 s for a first step, 180 s for a second), and a reported claim without a
//! waiter ends with its row or its run.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use tokio::sync::watch;

pub(crate) use crate::run_host::StepKey;

/// How many finished steps are remembered whatever runs are going.
pub(crate) const FINISHED_KEPT: usize = 4096;

/// The most finished steps remembered for runs that are still going (a few hundred bytes
/// each): what bounds the registry when a run overlaps one that executes a whole domain.
pub(crate) const FINISHED_MOST: usize = 262_144;

/// The asset steps the runs of one server are executing now, and the ones they finished last.
#[derive(Debug, Default)]
pub struct SharedSteps {
    inner: Mutex<Inner>,
    executing: Mutex<HashMap<String, HashMap<String, usize>>>,
}

#[derive(Debug, Default)]
struct Inner {
    held: HashMap<StepKey, Held>,
    /// The steps finished last, by key, each with when it finished ([`Inner::clock`]).
    finished: HashMap<StepKey, Finished>,
    /// The keys of `finished`, oldest first. A key finished again is listed again; only its
    /// newest listing removes it.
    order: VecDeque<(StepKey, u64)>,
    /// Counts finished steps.
    clock: u64,
    /// When each run going now started ([`SharedSteps::enter`]), with how many started then.
    going: std::collections::BTreeMap<u64, usize>,
}

impl Inner {
    /// Forget the finished steps no run going now could still be given: those every such
    /// run started after, past the [`FINISHED_KEPT`] newest, and anything past
    /// [`FINISHED_MOST`].
    fn forget(&mut self) {
        // A run started at `since` is given what finished after it (`at > since`).
        let oldest = self.going.keys().next().copied().unwrap_or(u64::MAX);
        while let Some(&(_, at)) = self.order.front() {
            let unwanted = self.order.len() > FINISHED_KEPT && at <= oldest;
            if !(unwanted || self.order.len() > FINISHED_MOST) {
                break;
            }
            let (old, at) = self.order.pop_front().expect("not empty");
            if self.finished.get(&old).is_some_and(|done| done.at == at) {
                self.finished.remove(&old);
            }
        }
    }
}

/// A claim that ended with a result, to tell its waiters once the registry is unlocked.
struct Sent(watch::Sender<Option<serde_json::Value>>, serde_json::Value);

impl Sent {
    fn send(self) {
        self.0.send_replace(Some(self.1));
    }
}

impl Inner {
    /// End the claim on `key`, which holds a reported artifact, with that artifact: it is
    /// among the finished steps from now.
    fn publish(&mut self, key: &StepKey) -> Sent {
        let held = self.held.remove(key).expect("a held claim");
        let artifact = held.reported.expect("a reported step");
        self.clock += 1;
        let at = self.clock;
        self.finished.insert(
            key.clone(),
            Finished {
                owner: held.owner,
                at,
                artifact: artifact.clone(),
            },
        );
        self.order.push_back((key.clone(), at));
        Sent(held.result, artifact)
    }
}

impl Inner {
    /// Another run's claim on `key`, for `run_id` which started at `since`: the claim that
    /// run holds now, or the result it finished the step with after `since`.
    fn of_another(&self, run_id: &str, key: &StepKey, since: u64) -> Option<Claim> {
        match self.held.get(key) {
            Some(held) if held.owner != run_id => {
                return Some(Claim::Theirs {
                    owner: held.owner.clone(),
                    result: held.result.subscribe(),
                });
            }
            Some(_) => return None,
            None => {}
        }
        let done = self.finished.get(key)?;
        (done.owner != run_id && done.at > since).then(|| Claim::Theirs {
            owner: done.owner.clone(),
            result: watch::channel(Some(done.artifact.clone())).1,
        })
    }
}

#[derive(Debug)]
struct Finished {
    owner: String,
    at: u64,
    artifact: serde_json::Value,
}

#[derive(Debug)]
struct Held {
    owner: String,
    /// Sends the owner's artifact when its row is recorded. Dropped without a value when the
    /// claim ends otherwise, which the waiters see as the claim abandoned.
    result: watch::Sender<Option<serde_json::Value>>,
    /// The artifact the owner's worker reported ([`SharedSteps::finish`]), kept until the
    /// owner's row is recorded. `None` while the step is executing.
    reported: Option<serde_json::Value>,
}

/// The outcome of [`SharedSteps::claim`].
#[derive(Debug)]
pub(crate) enum Claim {
    /// The step is this run's to execute.
    Mine,
    /// Another run is executing it: wait with [`settled`].
    Theirs {
        owner: String,
        result: watch::Receiver<Option<serde_json::Value>>,
    },
}

impl SharedSteps {
    pub(crate) fn set_executing(&self, run: &str, nodes: HashMap<String, usize>) {
        self.executing.lock().unwrap().insert(run.into(), nodes);
    }
    pub fn executing(&self, run: &str) -> HashMap<String, usize> {
        self.executing
            .lock()
            .unwrap()
            .get(run)
            .cloned()
            .unwrap_or_default()
    }
    pub fn new() -> Self {
        Self::default()
    }

    /// A point in time for [`Self::claim`]: a run takes it when it starts.
    pub fn now(&self) -> u64 {
        self.inner.lock().unwrap().clock
    }

    /// [`Self::now`] for a run that starts: what finishes from here on is kept for it until
    /// [`Self::exit`].
    pub fn enter(&self) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        let since = inner.clock;
        *inner.going.entry(since).or_default() += 1;
        since
    }

    /// The run that entered at `since` ended.
    pub fn exit(&self, since: u64) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(n) = inner.going.get_mut(&since) {
            *n -= 1;
            if *n == 0 {
                inner.going.remove(&since);
            }
        }
        inner.forget();
    }

    /// Claim `key` for `run_id`, a run that started at `since` ([`Self::now`]). A claim
    /// `run_id` already holds is its own again. A step another run finished after `since` is
    /// that run's, already settled with its result.
    pub(crate) fn claim(&self, run_id: &str, key: &StepKey, since: u64) -> Claim {
        let mut inner = self.inner.lock().unwrap();
        if let Some(theirs) = inner.of_another(run_id, key, since) {
            return theirs;
        }
        if inner.held.contains_key(key) {
            return Claim::Mine;
        }
        inner.held.insert(
            key.clone(),
            Held {
                owner: run_id.to_string(),
                result: watch::channel(None).0,
                reported: None,
            },
        );
        Claim::Mine
    }

    /// What [`Self::claim`] would answer when `key` is another run's (held by it now, or
    /// finished by it after `since`), and `None` when the step would be `run_id`'s own.
    /// Nothing is claimed: for a step `run_id` has ready and cannot lease yet (it waits for
    /// capacity or for a worker), which waits for the other run from here, so that run, if it
    /// is cancelled, keeps the step going for it ([`Self::wanted`]).
    pub(crate) fn elsewhere(&self, run_id: &str, key: &StepKey, since: u64) -> Option<Claim> {
        self.inner.lock().unwrap().of_another(run_id, key, since)
    }

    /// A worker of `run_id` reported `key` finished with `artifact`. The claim stays held, with
    /// the artifact, until the step's row is recorded ([`Self::recorded`]): nothing is given
    /// to another run yet.
    pub fn finish(&self, run_id: &str, key: &StepKey, artifact: serde_json::Value) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(held) = inner.held.get_mut(key)
            && held.owner == run_id
        {
            held.reported = Some(artifact);
        }
    }

    /// The row of `key`, which a worker of `run_id` reported ([`Self::finish`]), is in the
    /// metadata database: the runs waiting on it take its artifact as a cache hit, and so does
    /// a run going now that reaches it later. Nothing happens for a step not reported.
    pub fn recorded(&self, run_id: &str, key: &StepKey) {
        let mut inner = self.inner.lock().unwrap();
        let reported = inner
            .held
            .get(key)
            .is_some_and(|held| held.owner == run_id && held.reported.is_some());
        if !reported {
            return;
        }
        let sent = inner.publish(key);
        inner.forget();
        drop(inner);
        sent.send();
    }

    /// `run_id` wrote its last rows: every step its workers reported is recorded
    /// ([`Self::recorded`] for each).
    pub fn recorded_all(&self, run_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        let keys: Vec<StepKey> = inner
            .held
            .iter()
            .filter(|(_, held)| held.owner == run_id && held.reported.is_some())
            .map(|(key, _)| key.clone())
            .collect();
        let sent: Vec<Sent> = keys.iter().map(|key| inner.publish(key)).collect();
        inner.forget();
        drop(inner);
        for sent in sent {
            sent.send();
        }
    }

    /// The recorder of `run_id` has not been able to write its rows for as long as it waits
    /// (`HANDOFF_PATIENCE` in `barca_run::persist`): end, without a result, its claims on the steps it
    /// reported that another run is waiting for. Each such run claims the step and executes
    /// it. Returns how many claims ended.
    ///
    /// A reported claim nobody waits for stays held: when the row is written after all
    /// ([`Self::recorded`]) it ends with its result, and a run that comes to wait on it in the
    /// meantime is released by the recorder's next failed write, which calls this again. A
    /// claim ended here is gone, so calling this again, or [`Self::recorded`] for a row
    /// written later, does nothing to the step: by then it is the claim of the run that
    /// executes it, which only that run ends.
    pub fn unrecorded(&self, run_id: &str) -> usize {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.held.len();
        inner.held.retain(|_, held| {
            held.owner != run_id || held.reported.is_none() || held.result.receiver_count() == 0
        });
        before - inner.held.len()
    }

    /// `run_id` no longer executes `key` and has no result for it: a run waiting on it claims
    /// it and executes it.
    pub fn release(&self, run_id: &str, key: &StepKey) {
        let mut inner = self.inner.lock().unwrap();
        if inner.held.get(key).is_some_and(|held| held.owner == run_id) {
            inner.held.remove(key);
        }
    }

    /// Whether a run other than `run_id` is waiting now for `key`, which `run_id` claimed and
    /// has not reported: what a cancelled run keeps executing. A run that stops waiting (it
    /// was cancelled, or ended) no longer counts, so the answer can go back to false.
    pub fn wanted(&self, run_id: &str, key: &StepKey) -> bool {
        self.inner
            .lock()
            .unwrap()
            .held
            .get(key)
            .is_some_and(|held| {
                held.owner == run_id && held.reported.is_none() && held.result.receiver_count() > 0
            })
    }

    /// The workers of `run_id` are gone (its steps are over, or it was cancelled): release the
    /// claims on the steps none of them reported. A step one of them reported stays held until
    /// its row is recorded or the run is over ([`Self::abandon`]).
    pub fn leave(&self, run_id: &str) {
        self.executing.lock().unwrap().remove(run_id);
        self.inner
            .lock()
            .unwrap()
            .held
            .retain(|_, held| held.owner != run_id || held.reported.is_some());
    }

    /// `run_id` is over: release every claim it still holds, the steps it reported and did not
    /// record included (a run waiting on one executes it).
    pub fn abandon(&self, run_id: &str) {
        self.executing.lock().unwrap().remove(run_id);
        self.inner
            .lock()
            .unwrap()
            .held
            .retain(|_, held| held.owner != run_id);
    }

    /// How many steps are claimed now.
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().held.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Wait for a claim another run holds to end: its artifact when the owner finished the step,
/// `None` when the claim ended without one (claim the step again then).
pub async fn settled(
    mut result: watch::Receiver<Option<serde_json::Value>>,
) -> Option<serde_json::Value> {
    loop {
        if let Some(artifact) = result.borrow_and_update().clone() {
            return Some(artifact);
        }
        if result.changed().await.is_err() {
            return result.borrow().clone();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(node: &str) -> StepKey {
        (node.to_string(), "h".to_string())
    }

    #[tokio::test]
    async fn a_waiter_gets_the_owners_result() {
        let steps = SharedSteps::new();
        assert!(matches!(steps.claim("a", &key("p.py:x"), 0), Claim::Mine));
        assert!(matches!(steps.claim("a", &key("p.py:x"), 0), Claim::Mine));
        let Claim::Theirs { owner, result } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        assert_eq!(owner, "a");
        steps.finish("a", &key("p.py:x"), serde_json::json!({"path": "x.json"}));
        steps.recorded("a", &key("p.py:x"));
        assert_eq!(
            settled(result).await,
            Some(serde_json::json!({"path": "x.json"}))
        );
        assert!(steps.is_empty());
        // Finished, the step is the claim of a run that starts now (it finds it cached first).
        assert!(matches!(
            steps.claim("c", &key("p.py:x"), steps.now()),
            Claim::Mine
        ));
    }

    #[tokio::test]
    async fn a_run_going_when_the_step_finished_takes_the_result_and_a_later_run_does_not() {
        let steps = SharedSteps::new();
        // `a` and `b` start together; `a` computes the step and ends before `b` reaches it.
        let started = steps.now();
        assert!(matches!(
            steps.claim("a", &key("p.py:x"), started),
            Claim::Mine
        ));
        steps.finish("a", &key("p.py:x"), serde_json::json!({"path": "x.json"}));
        steps.recorded("a", &key("p.py:x"));
        steps.leave("a");
        let Claim::Theirs { owner, result } = steps.claim("b", &key("p.py:x"), started) else {
            panic!("b was going when a finished the step");
        };
        assert_eq!(owner, "a");
        assert_eq!(
            settled(result).await,
            Some(serde_json::json!({"path": "x.json"}))
        );
        assert!(steps.is_empty(), "taking a finished result claims nothing");
        // The owner computes it again when it reaches it again; a run that starts now does too.
        assert!(matches!(
            steps.claim("a", &key("p.py:x"), started),
            Claim::Mine
        ));
        steps.release("a", &key("p.py:x"));
        assert!(matches!(
            steps.claim("c", &key("p.py:x"), steps.now()),
            Claim::Mine
        ));
    }

    #[test]
    fn only_the_last_finished_steps_are_kept() {
        let steps = SharedSteps::new();
        for n in 0..FINISHED_KEPT + 10 {
            let k = key(&format!("p.py:x[k={n}]"));
            steps.claim("a", &k, 0);
            steps.finish("a", &k, serde_json::Value::Null);
            steps.recorded("a", &k);
        }
        // Finished again: its older listing does not remove it.
        let last = key(&format!("p.py:x[k={}]", FINISHED_KEPT + 9));
        steps.claim("a", &last, 0);
        steps.finish("a", &last, serde_json::Value::Null);
        steps.recorded("a", &last);
        let inner = steps.inner.lock().unwrap();
        assert!(inner.finished.len() <= FINISHED_KEPT);
        assert!(!inner.finished.contains_key(&key("p.py:x[k=0]")));
        assert!(inner.finished.contains_key(&last));
    }

    /// #654: a run that was going when a step finished is given it however many steps
    /// finished since; once the run is over they are forgotten down to the last few.
    #[test]
    fn finished_steps_are_kept_while_a_run_that_overlapped_them_is_going() {
        let steps = SharedSteps::new();
        let since = steps.enter();
        let first = key("p.py:x[k=0]");
        for n in 0..FINISHED_KEPT + 100 {
            let k = key(&format!("p.py:x[k={n}]"));
            steps.claim("a", &k, 0);
            steps.finish("a", &k, serde_json::Value::Null);
            steps.recorded("a", &k);
        }
        assert!(
            matches!(steps.claim("b", &first, since), Claim::Theirs { .. }),
            "the run that was going is given the oldest of them"
        );
        // A run that starts now starts after all of them: none is its to take.
        let later = steps.enter();
        assert!(matches!(steps.claim("c", &first, later), Claim::Mine));
        steps.release("c", &first);
        steps.exit(since);
        steps.exit(later);
        let inner = steps.inner.lock().unwrap();
        assert!(inner.finished.len() <= FINISHED_KEPT);
        assert!(!inner.finished.contains_key(&first));
        assert!(inner.going.is_empty());
    }

    #[tokio::test]
    async fn a_released_or_abandoned_claim_settles_without_a_result() {
        let steps = SharedSteps::new();
        steps.claim("a", &key("p.py:x"), 0);
        steps.claim("a", &key("p.py:y"), 0);
        let Claim::Theirs { result: x, .. } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!()
        };
        let Claim::Theirs { result: y, .. } = steps.claim("b", &key("p.py:y"), 0) else {
            panic!()
        };
        steps.release("a", &key("p.py:x"));
        assert_eq!(settled(x).await, None);
        steps.leave("a");
        assert_eq!(settled(y).await, None);
        assert!(steps.is_empty());
    }

    #[test]
    fn only_the_owner_ends_a_claim_and_keys_and_hashes_are_separate() {
        let steps = SharedSteps::new();
        steps.claim("a", &key("p.py:x[k=1]"), 0);
        steps.release("b", &key("p.py:x[k=1]"));
        steps.finish("b", &key("p.py:x[k=1]"), serde_json::Value::Null);
        steps.recorded("b", &key("p.py:x[k=1]"));
        steps.recorded_all("b");
        steps.abandon("b");
        steps.leave("b");
        assert_eq!(steps.len(), 1);
        assert!(matches!(
            steps.claim("b", &key("p.py:x[k=2]"), 0),
            Claim::Mine
        ));
        let other_hash = ("p.py:x[k=1]".to_string(), "h2".to_string());
        assert!(matches!(steps.claim("b", &other_hash, 0), Claim::Mine));
    }

    /// #654, the durable handoff: a reported step is given to nobody until its row is
    /// recorded, and a run that starts in between waits on the claim.
    #[tokio::test]
    async fn a_reported_step_is_given_only_once_its_row_is_recorded() {
        let steps = SharedSteps::new();
        let since = steps.enter();
        steps.claim("a", &key("p.py:x"), since);
        let Claim::Theirs { result, .. } = steps.claim("b", &key("p.py:x"), since) else {
            panic!("b should wait on a");
        };
        steps.finish("a", &key("p.py:x"), serde_json::json!({"path": "x.json"}));
        assert_eq!(*result.borrow(), None, "reported, not recorded: not given");
        // The owner's workers are gone; the reported step is still its claim.
        steps.leave("a");
        assert_eq!(steps.len(), 1);
        // A run that starts now finds no row yet: it waits on the claim, it does not execute.
        let later = steps.enter();
        let Claim::Theirs { result: late, .. } = steps.claim("c", &key("p.py:x"), later) else {
            panic!("c should wait on a's unrecorded step");
        };
        steps.recorded("a", &key("p.py:x"));
        let artifact = Some(serde_json::json!({"path": "x.json"}));
        assert_eq!(settled(result).await, artifact);
        assert_eq!(settled(late).await, artifact);
        assert!(steps.is_empty());
        // Recorded again (the end of the run): nothing more.
        steps.recorded("a", &key("p.py:x"));
        steps.recorded_all("a");
        assert_eq!(steps.inner.lock().unwrap().order.len(), 1);
    }

    /// #654: a run whose rows cannot be written stops holding the reported steps another run
    /// waits for, once each, and a row written afterwards does not end the new owner's claim.
    #[tokio::test]
    async fn an_unrecordable_run_releases_the_reported_steps_other_runs_wait_for() {
        let steps = SharedSteps::new();
        for node in ["p.py:x", "p.py:y", "p.py:z"] {
            steps.claim("a", &key(node), 0);
        }
        let Claim::Theirs { result: x, .. } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        let Claim::Theirs { result: z, .. } = steps.claim("b", &key("p.py:z"), 0) else {
            panic!("b should wait on a");
        };
        steps.finish("a", &key("p.py:x"), serde_json::json!(1));
        steps.finish("a", &key("p.py:y"), serde_json::json!(2));
        // `x` is reported and waited for; `y` is reported, with no waiter; `z` is executing.
        assert_eq!(steps.unrecorded("a"), 1);
        assert_eq!(steps.unrecorded("b"), 0);
        assert_eq!(steps.len(), 2, "y and z are still a's");
        assert_eq!(*z.borrow(), None);
        assert_eq!(settled(x).await, None);
        // The waiter executes `x`; a's row for it, written late, is not handed to anyone and
        // does not end b's claim, and a's next failed write does not either.
        assert!(matches!(steps.claim("b", &key("p.py:x"), 0), Claim::Mine));
        steps.recorded("a", &key("p.py:x"));
        assert_eq!(steps.unrecorded("a"), 0);
        steps.recorded_all("a");
        let Claim::Theirs { owner, result: x } = steps.claim("c", &key("p.py:x"), 0) else {
            panic!("c should wait on b");
        };
        assert_eq!(owner, "b");
        assert_eq!(*x.borrow(), None, "b has not finished it");
        steps.finish("b", &key("p.py:x"), serde_json::json!(3));
        steps.recorded("b", &key("p.py:x"));
        assert_eq!(settled(x).await, Some(serde_json::json!(3)));
        // `y` had no waiter: `recorded_all` above ended it with a's result. A run that comes
        // to wait on a reported step later is released by the next call.
        steps.finish("a", &key("p.py:z"), serde_json::json!(4));
        steps.claim("a", &key("p.py:w"), 0);
        steps.finish("a", &key("p.py:w"), serde_json::json!(5));
        assert_eq!(steps.unrecorded("a"), 1, "z has a waiter, w has none");
        assert_eq!(settled(z).await, None);
        let Claim::Theirs { result: w, .. } = steps.claim("b", &key("p.py:w"), 0) else {
            panic!("b should wait on a's unrecorded step");
        };
        assert_eq!(steps.unrecorded("a"), 1);
        assert_eq!(settled(w).await, None);
        assert!(steps.is_empty());
    }

    /// #654: a step is wanted while a run other than its owner waits for it and it is not
    /// reported; what a cancelled owner keeps executing.
    #[tokio::test]
    async fn a_step_is_wanted_while_another_run_waits_for_it() {
        let steps = SharedSteps::new();
        steps.claim("a", &key("p.py:x"), 0);
        assert!(!steps.wanted("a", &key("p.py:x")), "nobody waits");
        assert!(!steps.wanted("a", &key("p.py:y")), "not claimed");
        let Claim::Theirs { result, .. } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        assert!(steps.wanted("a", &key("p.py:x")));
        assert!(!steps.wanted("b", &key("p.py:x")), "only of its owner");
        let Claim::Theirs { result: other, .. } = steps.claim("c", &key("p.py:x"), 0) else {
            panic!("c should wait on a");
        };
        // A run that stops waiting drops its wait: the last one to go makes it unwanted.
        drop(result);
        assert!(steps.wanted("a", &key("p.py:x")));
        let wait = tokio::spawn(settled(other));
        tokio::task::yield_now().await;
        assert!(steps.wanted("a", &key("p.py:x")), "a wait in a task counts");
        wait.abort();
        let _ = wait.await;
        assert!(!steps.wanted("a", &key("p.py:x")));
        // Reported, it is over: nothing to keep going, whoever waits.
        let Claim::Theirs { result, .. } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        steps.finish("a", &key("p.py:x"), serde_json::json!(1));
        assert!(!steps.wanted("a", &key("p.py:x")));
        steps.recorded("a", &key("p.py:x"));
        assert_eq!(settled(result).await, Some(serde_json::json!(1)));
    }

    /// #654: run `a` executes `x` and `y`, run `b` waits for `x`, and `a` is cancelled: it
    /// keeps `x` and stops `y`. Run `c`, which comes for `y`, waits while `a`'s worker on it
    /// is being stopped, and executes it as soon as `a` releases it (the worker is gone),
    /// with `x` still `a`'s and still wanted: `c` does not wait for the kept step.
    #[tokio::test]
    async fn a_step_a_cancelled_run_stopped_is_another_runs_while_it_keeps_a_wanted_one() {
        let steps = SharedSteps::new();
        steps.claim("a", &key("p.py:x"), 0);
        steps.claim("a", &key("p.py:y"), 0);
        let Claim::Theirs { result: for_b, .. } = steps.claim("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        // What the cancelled run asks: `x` is kept, `y` is stopped.
        assert!(steps.wanted("a", &key("p.py:x")));
        assert!(!steps.wanted("a", &key("p.py:y")));
        // Its worker on `y` is still being stopped: `c` waits, and `a` is not asked to keep
        // `y` for it (it dropped the step from what it holds before `c` came).
        let Claim::Theirs { result: for_c, .. } = steps.claim("c", &key("p.py:y"), 0) else {
            panic!("c should wait while a's worker is being stopped");
        };
        // The worker is gone: `a` releases `y`, and `c` executes it.
        steps.release("a", &key("p.py:y"));
        assert_eq!(settled(for_c).await, None, "released without a result");
        assert!(matches!(steps.claim("c", &key("p.py:y"), 0), Claim::Mine));
        assert!(steps.wanted("a", &key("p.py:x")), "x is still kept for b");
        // Both end: `c`'s on its own, `a`'s kept step for `b`.
        steps.finish("c", &key("p.py:y"), serde_json::json!(2));
        steps.recorded("c", &key("p.py:y"));
        steps.finish("a", &key("p.py:x"), serde_json::json!(1));
        steps.recorded("a", &key("p.py:x"));
        assert_eq!(settled(for_b).await, Some(serde_json::json!(1)));
        steps.leave("a");
        assert!(steps.is_empty());
    }

    #[tokio::test]
    async fn the_end_of_a_run_records_what_it_reported_and_an_unrecorded_step_is_abandoned() {
        let steps = SharedSteps::new();
        for node in ["p.py:x", "p.py:y", "p.py:z"] {
            steps.claim("a", &key(node), 0);
        }
        let wait = |node: &str| match steps.claim("b", &key(node), 0) {
            Claim::Theirs { result, .. } => result,
            Claim::Mine => panic!("b should wait on a"),
        };
        let (x, y, z) = (wait("p.py:x"), wait("p.py:y"), wait("p.py:z"));
        steps.finish("a", &key("p.py:x"), serde_json::json!(1));
        steps.finish("a", &key("p.py:y"), serde_json::json!(2));
        // `z` is still executing when the run's workers stop.
        steps.leave("a");
        assert_eq!(settled(z).await, None);
        steps.recorded_all("a");
        assert_eq!(settled(x).await, Some(serde_json::json!(1)));
        assert_eq!(settled(y).await, Some(serde_json::json!(2)));
        // A run that could not record what it reported: its waiters execute the step.
        steps.claim("a", &key("p.py:w"), 0);
        let w = wait("p.py:w");
        steps.finish("a", &key("p.py:w"), serde_json::json!(3));
        steps.abandon("a");
        assert_eq!(settled(w).await, None);
        assert!(steps.is_empty());
        assert!(matches!(steps.claim("b", &key("p.py:w"), 0), Claim::Mine));
    }

    /// A run that has a step ready and cannot lease it asks without claiming: another run's
    /// claim is waited for, and counts as a wait for the owner; a step nobody holds stays
    /// unclaimed, and a step of its own is not another run's.
    #[tokio::test]
    async fn a_step_is_waited_for_without_being_claimed() {
        let steps = SharedSteps::new();
        assert!(steps.elsewhere("b", &key("p.py:x"), 0).is_none());
        assert!(steps.is_empty(), "asking claims nothing");
        steps.claim("a", &key("p.py:x"), 0);
        assert!(steps.elsewhere("a", &key("p.py:x"), 0).is_none());
        assert!(!steps.wanted("a", &key("p.py:x")));
        let Some(Claim::Theirs { owner, result }) = steps.elsewhere("b", &key("p.py:x"), 0) else {
            panic!("b should wait on a");
        };
        assert_eq!(owner, "a");
        assert!(
            steps.wanted("a", &key("p.py:x")),
            "a cancelled a keeps it for b"
        );
        steps.finish("a", &key("p.py:x"), serde_json::json!(1));
        steps.recorded("a", &key("p.py:x"));
        assert_eq!(settled(result).await, Some(serde_json::json!(1)));
        // Finished since b started: b takes it; a run that started after looks in the cache.
        let since = steps.now();
        assert!(matches!(
            steps.elsewhere("b", &key("p.py:x"), 0),
            Some(Claim::Theirs { .. })
        ));
        assert!(steps.elsewhere("c", &key("p.py:x"), since).is_none());
        assert!(steps.is_empty());
    }
}
