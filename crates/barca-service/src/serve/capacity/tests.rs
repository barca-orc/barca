use super::*;

/// A capacity whose line is first come, first served: what the line itself does, whatever
/// the origin of the runs.
fn first_come(total: usize, source: &'static str) -> SharedCapacity {
    SharedCapacity::with_admission(total, source, Admission::FirstCome)
}

#[test]
fn a_step_that_fits_with_nobody_waiting_is_admitted_at_once() {
    let cap = first_come(4, "[server] capacity");
    assert!(cap.try_acquire("heavy", "rebuild", 3));
    assert!(cap.try_acquire("light", "sync", 1));
    let s = cap.snapshot();
    assert_eq!(s.in_use, 4);
    assert!(s.waiting.is_empty());
}

#[test]
fn a_light_run_proceeds_while_a_heavy_run_holds_the_rest() {
    // Capacity 4: the rebuild's steps weigh 3, the sync's 1. The rebuild's second heavy
    // step does not fit its own run beside the first (its capacity is 4 too), so it never
    // asks; the sync's steps go through one after another beside the heavy one.
    let cap = first_come(4, "[server] capacity");
    assert!(cap.try_acquire("rebuild", "a", 3));
    for _ in 0..10 {
        assert!(cap.try_acquire("sync", "pull", 1));
        cap.release("sync", 1);
    }
    assert_eq!(cap.snapshot().in_use, 3);
}

#[test]
fn a_heavy_step_is_not_overtaken_by_a_stream_of_light_ones() {
    let cap = first_come(4, "[server] capacity");
    // Two light runs fill half the capacity, then a heavy step asks for 3.
    assert!(cap.try_acquire("l1", "x", 1));
    assert!(cap.try_acquire("l2", "y", 1));
    assert!(!cap.try_acquire("heavy", "big", 3));
    // More light work arrives: it fits what is left, and still waits behind the heavy step.
    assert!(!cap.try_acquire("l3", "z", 1));
    assert!(!cap.try_acquire("l1", "x2", 1), "l1 asks again: behind too");
    let waiting: Vec<String> = cap
        .snapshot()
        .waiting
        .into_iter()
        .map(|w| w.run_id)
        .collect();
    assert_eq!(waiting, ["heavy", "l3", "l1"]);
    // One light step ends: 1 in use, the heavy step fits.
    cap.release("l2", 1);
    assert!(!cap.try_acquire("l3", "z", 1), "not first in line");
    assert!(cap.try_acquire("heavy", "big", 3));
    assert_eq!(cap.snapshot().in_use, 4);
    // Then the line goes on in order.
    cap.release("l1", 1);
    assert!(!cap.try_acquire("l1", "x2", 1), "l3 is ahead of it");
    assert!(cap.try_acquire("l3", "z", 1));
    cap.release("heavy", 3);
    assert!(cap.try_acquire("l1", "x2", 1));
    assert!(cap.snapshot().waiting.is_empty());
}

#[test]
fn a_step_heavier_than_the_capacity_runs_alone_and_does_not_deadlock() {
    let cap = first_come(2, "--capacity");
    assert_eq!(cap.weight_of(9), 2);
    assert!(cap.try_acquire("a", "small", 1));
    assert!(!cap.try_acquire("b", "huge", 9));
    cap.release("a", 1);
    assert!(cap.try_acquire("b", "huge", 9));
    assert_eq!(cap.snapshot().in_use, 2);
    assert!(!cap.try_acquire("a", "small", 1));
    cap.release("b", 2);
    assert!(cap.try_acquire("a", "small", 1));
}

#[test]
fn a_run_that_leaves_gives_back_its_weight_and_its_place() {
    let cap = first_come(3, "[server] capacity");
    assert!(cap.try_acquire("a", "x", 2));
    assert!(!cap.try_acquire("b", "y", 2));
    assert!(!cap.try_acquire("c", "z", 1));
    // b is cancelled while it waits: c is first now, and fits.
    cap.leave("b");
    assert!(cap.try_acquire("c", "z", 1));
    cap.leave("a");
    let s = cap.snapshot();
    assert_eq!(s.in_use, 1);
    assert_eq!(
        s.runs,
        [HeldWeight {
            run_id: "c".into(),
            weight: 1,
            memory_bytes: None,
        }]
    );
}

#[test]
fn a_withdrawn_run_lets_the_next_one_in() {
    let cap = first_come(2, "[server] capacity");
    assert!(cap.try_acquire("a", "x", 2));
    assert!(!cap.try_acquire("b", "y", 2));
    assert!(!cap.try_acquire("c", "z", 1));
    cap.withdraw("b");
    cap.release("a", 1);
    assert!(cap.try_acquire("c", "z", 1));
}

#[test]
fn waiting_runs_are_told_when_weight_comes_back() {
    let cap = first_come(1, "[server] capacity");
    let mut rx = cap.subscribe();
    rx.borrow_and_update();
    assert!(cap.try_acquire("a", "x", 1));
    assert!(!cap.try_acquire("b", "y", 1));
    assert!(!rx.has_changed().unwrap());
    cap.release("a", 1);
    assert!(rx.has_changed().unwrap());
}

#[test]
fn force_goes_over_and_release_comes_back_under() {
    let cap = first_come(2, "[server] capacity");
    assert!(cap.try_acquire("a", "x", 2));
    cap.force("b", 2);
    assert_eq!(cap.snapshot().in_use, 4);
    assert!(!cap.try_acquire("c", "y", 1));
    cap.release("b", 2);
    cap.release("a", 2);
    assert!(cap.try_acquire("c", "y", 1));
}

// Requested runs first (#1003).

const AGING: Admission = Admission::RequestedFirst {
    max_wait: Duration::from_secs(120),
};
use Origin::{Requested, Scheduled};

impl SharedCapacity {
    fn acquire_at(
        &self,
        run_id: &str,
        node: &str,
        weight: u32,
        origin: Origin,
        now: Instant,
    ) -> bool {
        self.release_and_try_acquire_at(run_id, 0, node, weight, origin, now)
            .admitted()
    }

    /// The moment a refused ask says to ask again at.
    fn ask_again_at(
        &self,
        run_id: &str,
        node: &str,
        weight: u32,
        origin: Origin,
        now: Instant,
    ) -> Option<Instant> {
        match self.release_and_try_acquire_at(run_id, 0, node, weight, origin, now) {
            Admit::Refused { ask_again } => ask_again,
            Admit::Admitted => panic!("{run_id} was admitted"),
        }
    }
}

fn at(base: Instant, secs: f64) -> Instant {
    base + Duration::from_secs_f64(secs)
}

#[test]
fn fifo_keeps_the_alternation_of_today() {
    // Capacity 1: the scheduled run holds it, the requested run waits; the scheduled run's
    // next step asks after the requested one, so the two take turns.
    let cap = SharedCapacity::with_admission(1, "[server] capacity", Admission::FirstCome);
    assert!(cap.try_acquire_as("sched", "s1", 1, Scheduled));
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    cap.release("sched", 1);
    assert!(
        !cap.try_acquire_as("sched", "s2", 1, Scheduled),
        "behind req"
    );
    assert!(cap.try_acquire_as("req", "r1", 1, Requested));
    cap.release("req", 1);
    assert!(
        !cap.try_acquire_as("req", "r2", 1, Requested),
        "behind sched"
    );
    assert!(cap.try_acquire_as("sched", "s2", 1, Scheduled));
}

#[test]
fn a_requested_step_goes_ahead_of_a_waiting_scheduled_one() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    // The scheduled step running is not preempted: the requested one waits for it.
    assert!(cap.try_acquire_as("sched", "s1", 1, Scheduled));
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    cap.release("sched", 1);
    // The scheduled run asks first (it just released), and still goes behind.
    assert!(!cap.try_acquire_as("sched", "s2", 1, Scheduled));
    assert!(cap.try_acquire_as("req", "r1", 1, Requested));
    // From then on the requested run keeps the capacity, step after step.
    for n in 2..10 {
        cap.release("req", 1);
        assert!(cap.try_acquire_as("req", &format!("r{n}"), 1, Requested));
        assert!(!cap.try_acquire_as("sched", "s2", 1, Scheduled));
    }
    let waiting: Vec<String> = cap
        .snapshot()
        .waiting
        .into_iter()
        .map(|w| w.run_id)
        .collect();
    assert_eq!(waiting, ["sched"]);
    // Done: the scheduled run goes on.
    cap.leave("req");
    assert!(cap.try_acquire_as("sched", "s2", 1, Scheduled));
}

#[test]
fn requested_runs_go_in_the_order_they_first_asked() {
    // The earlier request is finished first, not interleaved with the later one.
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("r1", "a1", 1, Requested));
    assert!(!cap.try_acquire_as("r2", "b1", 1, Requested));
    assert!(!cap.try_acquire_as("sched", "s1", 1, Scheduled));
    for n in 2..5 {
        // r1 asks again as it releases (the engine does both in one go); r2 and the
        // scheduled run, woken by the release, ask after it.
        cap.release("r1", 1);
        assert!(cap.try_acquire_as("r1", &format!("a{n}"), 1, Requested));
        assert!(
            !cap.try_acquire_as("r2", "b1", 1, Requested),
            "r1 first asked first"
        );
        assert!(!cap.try_acquire_as("sched", "s1", 1, Scheduled));
    }
    let waiting: Vec<String> = cap
        .snapshot()
        .waiting
        .into_iter()
        .map(|w| w.run_id)
        .collect();
    assert_eq!(waiting, ["r2", "sched"]);
    cap.leave("r1");
    assert!(!cap.try_acquire_as("sched", "s1", 1, Scheduled));
    assert!(cap.try_acquire_as("r2", "b1", 1, Requested));
}

#[test]
fn a_heavy_requested_step_keeps_the_front_against_light_scheduled_ones() {
    // Capacity 4, 3 in use by a scheduled step: a requested step of 2 waits, and a scheduled
    // step of 1, which would fit, does not go first.
    let cap = SharedCapacity::with_admission(4, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("big", "x", 3, Scheduled));
    assert!(!cap.try_acquire_as("req", "r", 2, Requested));
    assert!(!cap.try_acquire_as("small", "y", 1, Scheduled));
    cap.release("big", 3);
    assert!(!cap.try_acquire_as("small", "y", 1, Scheduled));
    assert!(cap.try_acquire_as("req", "r", 2, Requested));
    // What is left fits the scheduled step now that nothing ranks ahead of it.
    assert!(cap.try_acquire_as("small", "y", 1, Scheduled));
    assert_eq!(cap.snapshot().in_use, 3);
}

#[test]
fn aging_lets_a_scheduled_step_through_once_it_has_waited_max_wait() {
    let base = Instant::now();
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.acquire_at("req", "r0", 1, Requested, at(base, 0.0)));
    assert!(!cap.acquire_at("sched", "s", 1, Scheduled, at(base, 0.5)));
    // A steady stream of requested steps of 10 s each.
    let mut t = 10.0;
    while t < 120.5 {
        cap.release("req", 1);
        assert!(
            cap.acquire_at("req", "r", 1, Requested, at(base, t)),
            "at {t}"
        );
        t += 10.0;
    }
    // At 130 s the scheduled step has waited 129.5 s >= 120 s: it goes first.
    cap.release("req", 1);
    assert!(!cap.acquire_at("req", "r", 1, Requested, at(base, t)));
    assert!(cap.acquire_at("sched", "s", 1, Scheduled, at(base, t)));
}

/// Capacity 1, a requested run and a scheduled run that each always have a next step of
/// `step` seconds, for `total` seconds: how many seconds each held the capacity. The run
/// whose step ended gives its weight back and asks first, as the engine does.
fn contend(cap: &SharedCapacity, step: f64, total: f64) -> [f64; 2] {
    let base = Instant::now();
    let mut held = [0.0, 0.0];
    assert!(cap.acquire_at("req", "r", 1, Requested, at(base, 0.0)));
    assert!(!cap.acquire_at("sched", "s", 1, Scheduled, at(base, 0.0)));
    let (mut holder, mut t) = (("req", Requested), 0.0);
    while t < total {
        t += step;
        held[slot(holder.1)] += step;
        let other = if holder.1 == Requested {
            ("sched", Scheduled)
        } else {
            ("req", Requested)
        };
        let now = at(base, t);
        let again = cap
            .release_and_try_acquire_at(holder.0, 1, "next", 1, holder.1, now)
            .admitted();
        if !again {
            assert!(cap.acquire_at(other.0, "next", 1, other.1, now), "at {t}");
            holder = other;
        }
    }
    held
}

/// #1105: while requested and scheduled work compete, scheduled steps get at least their
/// share of the capacity's time, and requested steps the rest. Without a share a
/// scheduled run advances one step per `max_wait`.
#[test]
fn scheduled_runs_get_their_share_of_the_time_while_requests_compete() {
    let cap =
        SharedCapacity::with_admission(1, "[server] capacity", AGING).with_scheduled_share(250);
    let [requested, scheduled] = contend(&cap, 5.0, 2000.0);
    let share = scheduled / (requested + scheduled);
    assert!((0.24..=0.27).contains(&share), "scheduled share {share}");
    let snapshot = cap.snapshot();
    assert_eq!(snapshot.scheduled_share, Some(0.25));

    // No share: only the wait bound lets a scheduled step through (120 s, steps of 5 s).
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    let [requested, scheduled] = contend(&cap, 5.0, 2000.0);
    let share = scheduled / (requested + scheduled);
    assert!(share < 0.05, "scheduled share {share} with no share set");
    assert_eq!(cap.snapshot().scheduled_share, None);
}

/// The tally is of the time requested and scheduled work compete: it starts again when
/// one kind is gone, so a schedule that ran alone for an hour owes nothing afterwards.
#[test]
fn the_share_counts_only_the_time_both_kinds_compete() {
    let base = Instant::now();
    let cap =
        SharedCapacity::with_admission(1, "[server] capacity", AGING).with_scheduled_share(250);
    // A scheduled run alone for an hour.
    assert!(cap.acquire_at("sched", "s", 1, Scheduled, at(base, 0.0)));
    // A request arrives and waits for the running step; from here they compete.
    assert!(!cap.acquire_at("req", "r", 1, Requested, at(base, 3600.0)));
    assert_eq!(cap.inner.lock().unwrap().used, [0.0, 0.0]);
    // The scheduled step ends 10 s later: scheduled work has had all of those 10 s, so
    // the request goes first.
    let now = at(base, 3610.0);
    assert!(
        !cap.release_and_try_acquire_at("sched", 1, "s2", 1, Scheduled, now)
            .admitted()
    );
    assert!(cap.acquire_at("req", "r", 1, Requested, now));
    // The request ends and nothing of it is left: the tally ends with the competition.
    cap.leave("req");
    assert!(cap.acquire_at("sched", "s2", 1, Scheduled, at(base, 3620.0)));
    assert_eq!(
        cap.inner.lock().unwrap().used_at(at(base, 3700.0)),
        [0.0, 0.0]
    );
}

/// #1152 after #1105: whether scheduled work is behind its share changes with time alone,
/// so a refusal names that moment too.
#[test]
fn a_refusal_names_the_moment_the_share_changes_the_order() {
    let base = Instant::now();
    let cap =
        SharedCapacity::with_admission(2, "[server] capacity", AGING).with_scheduled_share(250);
    // A request holds 1 of 2. A request of weight 2 waits at the front and does not fit.
    assert!(cap.acquire_at("a", "x", 1, Requested, at(base, 0.0)));
    assert!(!cap.acquire_at("r", "y", 2, Requested, at(base, 0.0)));
    // A scheduled step of weight 1 joins. No time has been used yet, so it is not owed
    // and stays behind; a moment later it is, long before its 120 s limit.
    let again = cap
        .ask_again_at("s", "z", 1, Scheduled, at(base, 0.0))
        .expect("the order changes as soon as time is used");
    assert!(again > base && again <= at(base, 0.1), "{:?}", again - base);
    // Asking then, it is ahead of the request and takes the unit that is free.
    assert!(cap.acquire_at("s", "z", 1, Scheduled, again));
}

/// The other way round: scheduled work that holds the capacity stops being owed, and a
/// waiting scheduled ticket gives the front back to a request.
#[test]
fn a_refusal_names_the_moment_scheduled_work_has_had_its_share() {
    let base = Instant::now();
    let cap =
        SharedCapacity::with_admission(3, "[server] capacity", AGING).with_scheduled_share(250);
    // Requested work used 90 weight-seconds and scheduled 10 while they competed. A
    // request and a scheduled step hold 1 each of 3; a scheduled step of weight 2 and a
    // request of weight 1 wait. Scheduled is owed (10 < 25), so the scheduled ticket is
    // in front and does not fit.
    {
        let mut inner = cap.inner.lock().unwrap();
        inner.used = [90.0, 10.0];
        inner.accrued_at = Some(base);
        inner.in_use_by = [1, 1];
        inner.held.insert("a".to_string(), Load::weight(1));
        inner.held.insert("s1".to_string(), Load::weight(1));
        inner.origin.insert("a".to_string(), Requested);
        inner.origin.insert("s1".to_string(), Scheduled);
        inner.in_use = 2;
    }
    assert!(!cap.acquire_at("s2", "big", 2, Scheduled, base));
    let again = cap
        .ask_again_at("r", "small", 1, Requested, base)
        .expect("scheduled work catches up with its share");
    // 0.25 * (100 + 2t) = 10 + t at t = 30.
    let after = (again - base).as_secs_f64();
    assert!((30.0..30.1).contains(&after), "{after}");
    assert!(cap.acquire_at("r", "small", 1, Requested, again));
}

#[test]
fn a_run_that_leaves_forgets_its_order() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("r1", "a", 1, Requested));
    cap.leave("r1");
    assert!(cap.inner.lock().unwrap().order.is_empty());
}

// When a refused run asks again without being told (#1152). How the runs wait is the
// engine's; `serve/wakeup_tests.rs` has the behaviour, through its loop.

#[test]
fn a_refusal_names_the_moment_a_scheduled_step_reaches_its_limit() {
    let base = Instant::now();
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.acquire_at("a", "x", 1, Requested, at(base, 0.0)));
    // Nothing scheduled waits: the order cannot change by time.
    assert_eq!(
        cap.ask_again_at("req", "r", 1, Requested, at(base, 1.0)),
        None
    );
    // A scheduled step in line since 5 s: every run that waits is told 125 s, whoever asks.
    let due = Some(at(base, 125.0));
    assert_eq!(
        cap.ask_again_at("sched", "s", 1, Scheduled, at(base, 5.0)),
        due
    );
    assert_eq!(
        cap.ask_again_at("req", "r", 1, Requested, at(base, 60.0)),
        due
    );
    // A later one does not move it: the nearest limit is the one named.
    assert_eq!(
        cap.ask_again_at("late", "l", 1, Scheduled, at(base, 70.0)),
        due
    );
    // Once the first has reached its limit the next one's is named, then none.
    assert_eq!(
        cap.ask_again_at("req", "r", 1, Requested, at(base, 125.0)),
        Some(at(base, 190.0))
    );
    assert_eq!(
        cap.ask_again_at("req", "r", 1, Requested, at(base, 190.0)),
        None
    );
}

#[test]
fn a_run_that_asks_at_the_moment_named_is_ranked_by_the_new_order() {
    // The boundary: at exactly `since + max_wait` the scheduled step is first.
    let base = Instant::now();
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.acquire_at("a", "x", 1, Requested, at(base, 0.0)));
    assert!(!cap.acquire_at("req", "r", 1, Requested, at(base, 0.0)));
    let due = cap
        .ask_again_at("sched", "s", 1, Scheduled, at(base, 3.0))
        .unwrap();
    assert_eq!(due, at(base, 123.0));
    cap.release("a", 1);
    // A nanosecond short of it the requested run is still first.
    let short = due - Duration::from_nanos(1);
    assert_eq!(
        cap.ask_again_at("sched", "s", 1, Scheduled, short),
        Some(due)
    );
    assert!(cap.acquire_at("sched", "s", 1, Scheduled, due));
}

#[test]
fn first_come_names_no_moment_and_neither_does_a_limit_past_the_clock() {
    let base = Instant::now();
    let cap = first_come(1, "[server] capacity");
    assert!(cap.acquire_at("a", "x", 1, Requested, base));
    assert_eq!(cap.ask_again_at("sched", "s", 1, Scheduled, base), None);

    let never = Admission::RequestedFirst {
        max_wait: Duration::from_secs(u64::MAX),
    };
    let cap = SharedCapacity::with_admission(1, "[server] capacity", never);
    assert!(cap.acquire_at("a", "x", 1, Requested, base));
    assert_eq!(cap.ask_again_at("sched", "s", 1, Scheduled, base), None);
}

// A simulation of runs at one capacity: virtual time, every step known in advance.

#[derive(Clone)]
struct SimRun {
    origin: Origin,
    arrive: f64,
    weight: u32,
    steps: Vec<f64>,
}

#[derive(Clone, Debug, Default)]
struct SimOut {
    finish: f64,
    /// How long each step waited for the capacity.
    waits: Vec<f64>,
}

fn run(origin: Origin, arrive: f64, steps: usize, secs: f64) -> SimRun {
    SimRun {
        origin,
        arrive,
        weight: 1,
        steps: vec![secs; steps],
    }
}

/// How a run whose step ended gives the weight back, and who asks first then.
#[derive(Clone, Copy, PartialEq)]
enum Handoff {
    /// As the engine does: the weight goes back with the run's next ask
    /// ([`SharedCapacity::release_and_try_acquire`]), and that run asks first.
    WithAsk,
    /// The same, but the other runs, woken by something else, ask before it.
    WithAskOthersFirst,
    /// The weight goes back on its own ([`SharedCapacity::release`]) and the other runs ask
    /// before the run whose step ended: the gap the prototype of #1003 had.
    BareOthersFirst,
}
use Handoff::*;

/// Steps end and runs arrive at event times. Runs ask in the order [`Handoff`] says, then
/// arrivals, then every run waiting, until nobody more is admitted.
fn simulate(total: usize, admission: Admission, runs: &[SimRun], handoff: Handoff) -> Vec<SimOut> {
    let cap = SharedCapacity::with_admission(total, "sim", admission);
    let base = Instant::now();
    let n = runs.len();
    let id = |r: usize| format!("run{r}");
    let (mut next, mut busy, mut arrived) = (vec![0; n], vec![false; n], vec![false; n]);
    let mut owed = vec![0u32; n];
    let mut asked: Vec<Option<f64>> = vec![None; n];
    let mut out = vec![SimOut::default(); n];
    let mut running: Vec<(f64, usize)> = Vec::new();
    let mut t = 0.0;
    loop {
        let mut askers = Vec::new();
        let mut released = Vec::new();
        running.retain(|&(end, r)| {
            if end <= t + 1e-9 {
                released.push(r);
                false
            } else {
                true
            }
        });
        for &r in &released {
            busy[r] = false;
            next[r] += 1;
            if next[r] == runs[r].steps.len() {
                out[r].finish = t;
                cap.leave(&id(r));
            } else if handoff == BareOthersFirst {
                cap.release(&id(r), runs[r].weight.min(total as u32));
            } else {
                owed[r] += runs[r].weight.min(total as u32);
            }
        }
        if handoff == WithAsk {
            askers.extend(released.iter().copied());
        }
        for r in 0..n {
            if !arrived[r] && runs[r].arrive <= t + 1e-9 {
                arrived[r] = true;
                askers.push(r);
            }
        }
        let line: Vec<usize> = (0..n).filter(|r| !askers.contains(r)).collect();
        askers.extend(line);
        loop {
            let mut admitted = false;
            for &r in &askers {
                if !arrived[r] || busy[r] || next[r] == runs[r].steps.len() {
                    continue;
                }
                let since = *asked[r].get_or_insert(t);
                let node = format!("{r}:{}", next[r]);
                let now = base + Duration::from_secs_f64(t);
                let give_back = std::mem::take(&mut owed[r]);
                if cap
                    .release_and_try_acquire_at(
                        &id(r),
                        give_back,
                        &node,
                        runs[r].weight,
                        runs[r].origin,
                        now,
                    )
                    .admitted()
                {
                    busy[r] = true;
                    out[r].waits.push(t - since);
                    asked[r] = None;
                    running.push((t + runs[r].steps[next[r]], r));
                    admitted = true;
                }
            }
            if !admitted {
                break;
            }
        }
        let ends = running.iter().map(|&(e, _)| e);
        let arrivals = (0..n).filter(|&r| !arrived[r]).map(|r| runs[r].arrive);
        match ends.chain(arrivals).reduce(f64::min) {
            Some(next_t) => t = next_t,
            None => return out,
        }
    }
}

#[test]
fn a_requested_run_overlapping_a_scheduled_one_is_delayed_by_one_step_at_most() {
    // #951: capacity 1, a scheduled run of 20 steps of 2 s, a request of 10 steps of 1 s
    // 3.5 s in. Alone the request takes 10 s.
    let runs = [run(Scheduled, 0.0, 20, 2.0), run(Requested, 3.5, 10, 1.0)];
    let fifo = simulate(1, Admission::FirstCome, &runs, WithAsk);
    let first = simulate(1, AGING, &runs, WithAsk);
    // Today: one scheduled step between each two requested steps, 9 x 2 s more, plus the
    // 0.5 s left of the scheduled step running when it came.
    assert_eq!(fifo[1].finish - 3.5, 10.0 + 9.0 * 2.0 + 0.5);
    // Requested first: only the step running when it came.
    assert_eq!(first[1].finish - 3.5, 10.0 + 0.5);
    // The scheduled run ends when it would have anyway: the same work, in another order.
    assert_eq!(fifo[0].finish, 50.0);
    assert_eq!(first[0].finish, 50.0);
}

#[test]
fn two_requests_together_finish_one_after_the_other() {
    let runs = [run(Requested, 0.0, 10, 1.0), run(Requested, 2.0, 10, 1.0)];
    let fifo = simulate(1, Admission::FirstCome, &runs, WithAsk);
    let first = simulate(1, AGING, &runs, WithAsk);
    // Today the first runs alone until the second asks (3 steps), then they take turns.
    assert_eq!((fifo[0].finish, fifo[1].finish), (17.0, 20.0));
    assert_eq!((first[0].finish, first[1].finish), (10.0, 20.0));
}

/// A steady stream of requested runs (each 10 steps of 3 s, the next one asking as the last
/// one ends) beside a scheduled run of 20 steps of 1 s from the start.
fn stream() -> Vec<SimRun> {
    let mut runs = vec![run(Scheduled, 0.5, 20, 1.0)];
    for k in 0..60 {
        runs.push(run(Requested, k as f64 * 30.0, 10, 3.0));
    }
    runs
}

#[test]
fn aging_bounds_a_scheduled_steps_wait_under_a_stream_of_requests() {
    let out = simulate(1, AGING, &stream(), WithAsk);
    // Each scheduled step waits at most max_wait plus the requested step running then.
    let worst = out[0].waits.iter().copied().fold(0.0, f64::max);
    assert!(worst <= 120.0 + 3.0, "worst wait {worst}");
    assert!(out[0].finish > 0.0, "the scheduled run finished");
    // Strict priority without aging would never have let it finish while the stream ran.
    let strict = Admission::RequestedFirst {
        max_wait: Duration::from_secs(100_000),
    };
    let out = simulate(1, strict, &stream(), WithAsk);
    assert!(out[0].finish >= 1800.0, "starved until the stream ended");
}

#[test]
fn a_wake_up_cannot_take_the_weight_a_requested_run_gives_back() {
    // The weight of a requested run's step that ended goes back with its next ask, so a
    // scheduled run that asks first finds it still held and waits behind; the requested
    // run keeps its place. With a bare release before the ask (the prototype), the
    // scheduled run got in and the two took turns as under first come, first served.
    let runs = [run(Scheduled, 0.0, 20, 2.0), run(Requested, 3.5, 10, 1.0)];
    let first = simulate(1, AGING, &runs, WithAsk);
    let raced = simulate(1, AGING, &runs, WithAskOthersFirst);
    assert_eq!(raced[1].finish, first[1].finish);
    assert_eq!(raced[1].finish - 3.5, 10.0 + 0.5);
    let bare = simulate(1, AGING, &runs, BareOthersFirst);
    let fifo = simulate(1, Admission::FirstCome, &runs, WithAsk);
    assert_eq!(bare[1].finish, fifo[1].finish);
}

#[test]
fn a_scheduled_run_asking_between_two_requested_steps_waits() {
    // The engine's handoff, step by step: the requested run holds the capacity, the
    // scheduled run asks (woken by anything), then the requested run gives back and asks.
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("sched", "s1", 1, Scheduled));
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    assert!(
        !cap.release_and_try_acquire("sched", Load::weight(1), "s2", Load::weight(1), Scheduled)
            .admitted()
    );
    assert!(cap.try_acquire_as("req", "r1", 1, Requested));
    for n in 2..6 {
        assert!(
            !cap.try_acquire_as("sched", "s2", 1, Scheduled),
            "still held"
        );
        assert!(
            cap.release_and_try_acquire(
                "req",
                Load::weight(1),
                &format!("r{n}"),
                Load::weight(1),
                Requested
            )
            .admitted()
        );
    }
    assert_eq!(cap.snapshot().in_use, 1);
    // The requested run's last step ends with nothing more to ask: the scheduled one goes.
    cap.leave("req");
    assert!(cap.try_acquire_as("sched", "s2", 1, Scheduled));
}

#[test]
fn requested_first_with_weights_and_a_capacity_above_one() {
    // Capacity 4. A scheduled run of weight-2 steps and a requested run of weight-3 steps:
    // the requested steps run one after another; a scheduled step runs beside one only
    // when it fits what is left, never ahead of the requested step that waits.
    let cap = SharedCapacity::with_admission(4, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("sched", "s1", 2, Scheduled));
    assert!(!cap.try_acquire_as("req", "r1", 3, Requested), "2 + 3 > 4");
    // The scheduled step ends; its next asks with the release and goes behind.
    assert!(
        !cap.release_and_try_acquire("sched", Load::weight(2), "s2", Load::weight(2), Scheduled)
            .admitted()
    );
    assert!(cap.try_acquire_as("req", "r1", 3, Requested));
    assert!(
        !cap.try_acquire_as("sched", "s2", 2, Scheduled),
        "3 + 2 > 4"
    );
    for n in 2..5 {
        assert!(
            cap.release_and_try_acquire(
                "req",
                Load::weight(3),
                &format!("r{n}"),
                Load::weight(3),
                Requested
            )
            .admitted()
        );
        assert!(!cap.try_acquire_as("sched", "s2", 2, Scheduled));
    }
    let s = cap.snapshot();
    assert_eq!(s.admission, "requested_first");
    assert_eq!(s.scheduled_max_wait_seconds, Some(120));
    assert_eq!(
        s.waiting
            .iter()
            .map(|w| (w.run_id.as_str(), w.weight, w.origin))
            .collect::<Vec<_>>(),
        [("sched", 2, Scheduled)]
    );
    // A light requested step goes first, and the scheduled step that waits fits beside it.
    assert!(
        cap.release_and_try_acquire("req", Load::weight(3), "r5", Load::weight(1), Requested)
            .admitted()
    );
    assert!(cap.try_acquire_as("sched", "s2", 2, Scheduled));
    assert_eq!(cap.snapshot().in_use, 3);
}

#[test]
fn scheduled_runs_go_in_the_order_they_first_asked() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("s1", "a1", 1, Scheduled));
    assert!(!cap.try_acquire_as("s2", "b1", 1, Scheduled));
    for n in 2..5 {
        assert!(
            cap.release_and_try_acquire(
                "s1",
                Load::weight(1),
                &format!("a{n}"),
                Load::weight(1),
                Scheduled
            )
            .admitted()
        );
        assert!(!cap.try_acquire_as("s2", "b1", 1, Scheduled));
    }
    cap.leave("s1");
    assert!(cap.try_acquire_as("s2", "b1", 1, Scheduled));
}

#[test]
fn first_come_keeps_scheduled_and_requested_alike() {
    let cap = first_come(1, "[server] capacity");
    let s = cap.snapshot();
    assert_eq!(
        (s.admission.as_str(), s.scheduled_max_wait_seconds),
        ("first_come", None)
    );
    assert!(cap.try_acquire_as("s1", "a1", 1, Scheduled));
    assert!(!cap.try_acquire_as("r", "b1", 1, Requested));
    // The scheduled run's next step asks with its release, after the requested one: it
    // waits behind it.
    assert!(
        !cap.release_and_try_acquire("s1", Load::weight(1), "a2", Load::weight(1), Scheduled)
            .admitted()
    );
    assert!(cap.try_acquire_as("r", "b1", 1, Requested));
}

/// The numbers in the #951 report: `cargo test -p barca-service --lib sim_report -- --ignored
/// --nocapture`.
#[test]
#[ignore = "prints a table"]
fn sim_report() {
    let rules: [(&str, Admission); 5] = [
        ("fifo", Admission::FirstCome),
        (
            "aging 60s",
            Admission::RequestedFirst {
                max_wait: Duration::from_secs(60),
            },
        ),
        ("aging 120s", AGING),
        (
            "aging 300s",
            Admission::RequestedFirst {
                max_wait: Duration::from_secs(300),
            },
        ),
        (
            "strict",
            Admission::RequestedFirst {
                max_wait: Duration::from_secs(1_000_000),
            },
        ),
    ];
    // The issue's workload: a request of 85 steps averaging ~1 s (86.5 s of steps), a large
    // scheduled run of 110 steps averaging ~3.6 s (400 s), started 0-300 s before it.
    let issue = |lead: f64| vec![run(Scheduled, 0.0, 110, 3.6), run(Requested, lead, 85, 1.0)];
    println!("issue workload: request 85 x 1 s (86.5 s alone), scheduled 110 x 3.6 s");
    println!(
        "{:<11} {:>5} {:>9} {:>9} {:>11}",
        "rule", "lead", "req wall", "req +", "sched wall"
    );
    for (name, rule) in rules {
        for lead in [10.0, 100.0, 250.0, 330.0] {
            let out = simulate(1, rule, &issue(lead), WithAsk);
            println!(
                "{name:<11} {lead:>5} {:>9.1} {:>9.1} {:>11.1}",
                out[1].finish - lead,
                out[1].finish - lead - 85.0,
                out[0].finish
            );
        }
    }
    println!("\nstream: requests of 10 x 3 s back to back for 30 min, scheduled 20 x 1 s");
    println!(
        "{:<11} {:>10} {:>15} {:>12}",
        "rule", "sched wall", "sched max wait", "req p50 wall"
    );
    for (name, rule) in rules {
        let out = simulate(1, rule, &stream(), WithAsk);
        let worst = out[0].waits.iter().copied().fold(0.0, f64::max);
        let mut walls: Vec<f64> = stream()
            .iter()
            .zip(&out)
            .skip(1)
            .map(|(r, o)| o.finish - r.arrive)
            .collect();
        walls.sort_by(f64::total_cmp);
        println!(
            "{name:<11} {:>10.1} {:>15.1} {:>12.1}",
            out[0].finish,
            worst,
            walls[walls.len() / 2]
        );
    }
}

// A memory budget (#1152).

/// A load of `weight` and `memory` bytes.
fn load(weight: u32, memory: u64) -> Load {
    Load {
        weight,
        memory,
        parked: 0,
    }
}

/// Capacity 4, a memory budget of 10 bytes, first come, first served.
fn with_memory() -> SharedCapacity {
    first_come(4, "[server] capacity").with_memory_budget(10, "[server] memory_budget")
}

impl SharedCapacity {
    fn ask(&self, run_id: &str, node: &str, want: Load) -> bool {
        self.release_and_try_acquire(run_id, Load::default(), node, want, Origin::Requested)
            .admitted()
    }

    fn waits(&self) -> Vec<(String, CapacityWait)> {
        self.snapshot()
            .waiting
            .into_iter()
            .map(|w| (w.run_id, w.waiting_for))
            .collect()
    }
}

#[test]
fn steps_whose_estimates_do_not_fit_together_run_one_after_the_other() {
    let cap = with_memory();
    assert!(cap.ask("a", "big", load(1, 6)));
    // The weight fits (2 of 4), the memory does not (6 + 6 of 10).
    assert!(!cap.ask("b", "big", load(1, 6)));
    assert_eq!(cap.waits(), [("b".to_string(), CapacityWait::Memory)]);
    let s = cap.snapshot();
    assert_eq!(
        (s.in_use, s.memory_in_use, s.memory_budget),
        (1, Some(6), Some(10))
    );
    assert_eq!(s.waiting[0].memory_bytes, Some(6));
    assert_eq!(s.runs[0].memory_bytes, Some(6));
    // a's step ends: b's estimate fits now.
    cap.release_load("a", load(1, 6));
    assert!(cap.ask("b", "big", load(1, 6)));
    assert_eq!(cap.snapshot().memory_in_use, Some(6));
}

#[test]
fn steps_whose_estimates_fit_together_overlap() {
    let cap = with_memory();
    assert!(cap.ask("a", "x", load(1, 4)));
    assert!(cap.ask("b", "y", load(1, 4)));
    assert!(!cap.ask("c", "z", load(1, 4)), "4 + 4 + 4 of 10");
    assert_eq!(cap.snapshot().memory_in_use, Some(8));
}

#[test]
fn a_step_with_no_estimate_is_not_held_back_by_memory() {
    let cap = with_memory();
    assert!(cap.ask("a", "x", load(1, 10)));
    assert!(cap.ask("b", "unmeasured", load(1, 0)));
    // Weight still counts: 2 of 4 in use, and the weight of 3 does not fit.
    assert!(!cap.ask("c", "unmeasured", load(3, 0)));
    assert_eq!(cap.waits(), [("c".to_string(), CapacityWait::Weight)]);
}

#[test]
fn a_step_larger_than_the_budget_runs_alone_rather_than_never() {
    let cap = with_memory();
    assert_eq!(cap.memory_of(25), 10);
    assert!(cap.ask("a", "small", load(1, 2)));
    assert!(!cap.ask("b", "huge", load(1, 25)));
    cap.release_load("a", load(1, 2));
    assert!(cap.ask("b", "huge", load(1, 25)));
    // It counts as the whole budget: a step with an estimate waits for it.
    assert_eq!(cap.snapshot().memory_in_use, Some(10));
    assert!(!cap.ask("a", "small", load(1, 2)));
    cap.release_load("b", load(1, 10));
    assert!(cap.ask("a", "small", load(1, 2)));
}

#[test]
fn a_waiting_run_is_told_when_memory_comes_back() {
    let cap = with_memory();
    let mut rx = cap.subscribe();
    rx.borrow_and_update();
    assert!(cap.ask("a", "x", load(1, 8)));
    assert!(!cap.ask("b", "y", load(1, 8)));
    assert!(!rx.has_changed().unwrap());
    cap.release_load("a", load(0, 8));
    assert!(rx.has_changed().unwrap(), "memory came back");
}

#[test]
fn memory_parked_by_a_step_in_parallel_keeps_counting_but_never_blocks_alone() {
    let cap = with_memory();
    let mut rx = cap.subscribe();
    // A step of run p holds 6 and calls parallel(): its weight goes to its branches, its
    // memory is parked.
    assert!(cap.ask("p", "parent", load(1, 6)));
    cap.release_load("p", load(1, 0));
    rx.borrow_and_update();
    cap.force_load(
        "p",
        Load {
            weight: 0,
            memory: 0,
            parked: 6,
        },
    );
    assert!(rx.has_changed().unwrap(), "parking lets a waiting step in");
    // Another run's step of 3 fits beside the parked 6.
    assert!(cap.ask("o", "other", load(1, 3)));
    // A branch of 4 does not fit beside 6 parked and 3 running: the parked memory counts.
    assert!(!cap.ask("p", "branch", load(1, 4)));
    assert_eq!(cap.waits(), [("p".to_string(), CapacityWait::Memory)]);
    // Once the only memory held is parked, the branch goes in: waiting for the parked
    // memory would wait for ever.
    cap.release_load("o", load(1, 3));
    assert!(cap.ask("p", "branch", load(1, 4)));
    let s = cap.snapshot();
    assert_eq!(s.memory_in_use, Some(10));
    // The branch ends and the parent resumes: its memory is running again.
    cap.release_load(
        "p",
        Load {
            weight: 1,
            memory: 4,
            parked: 6,
        },
    );
    cap.force_load("p", load(1, 0));
    assert_eq!(cap.snapshot().memory_in_use, Some(6));
    assert!(!cap.ask("o", "other", load(1, 6)));
    cap.leave("p");
    let s = cap.snapshot();
    assert_eq!((s.in_use, s.memory_in_use), (0, Some(0)));
    assert!(cap.ask("o", "other", load(1, 6)));
}

#[test]
fn a_step_that_fits_waits_its_turn_behind_one_that_does_not() {
    let cap = with_memory();
    assert!(cap.ask("a", "x", load(1, 6)));
    assert!(!cap.ask("b", "big", load(1, 6)));
    assert!(
        !cap.ask("c", "small", load(1, 2)),
        "behind b, though it fits"
    );
    assert_eq!(
        cap.waits(),
        [
            ("b".to_string(), CapacityWait::Memory),
            ("c".to_string(), CapacityWait::Turn)
        ]
    );
}

#[test]
fn without_a_memory_budget_memory_is_not_counted() {
    let cap = first_come(4, "[server] capacity");
    assert_eq!(cap.memory_of(1 << 40), 0);
    assert!(cap.ask("a", "x", load(1, cap.memory_of(1 << 40))));
    assert!(cap.ask("b", "y", load(1, cap.memory_of(1 << 40))));
    let s = cap.snapshot();
    assert_eq!((s.memory_budget, s.memory_in_use), (None, None));
    // Without a budget the view has no memory field at all: what it was before #1152.
    let json = serde_json::to_value(&s).unwrap();
    assert!(!json.to_string().contains("memory"), "{json}");
}

// #1152 item 1, what was left of it: the moment a refusal names is right for the line as it was
// when the run asked. Something that moves that moment has to tell the runs that wait, or they
// keep the old one.

/// Capacity 10, a quarter for scheduled runs. A request holds 4 and a scheduled run 1; a
/// scheduled step of weight 6 is at the front (schedules are behind their share) and does not
/// fit, and a request of weight 2 that fits waits behind it. At the rate the weights are held,
/// schedules stay behind for good, so the request is told only of the scheduled step's limit.
fn a_request_waiting_behind_an_owed_scheduled_step(base: Instant) -> SharedCapacity {
    let cap =
        SharedCapacity::with_admission(10, "[server] capacity", AGING).with_scheduled_share(250);
    assert!(cap.acquire_at("a", "x", 4, Requested, base));
    assert!(cap.acquire_at("s1", "one", 1, Scheduled, base));
    assert!(!cap.acquire_at("s2", "big", 6, Scheduled, base));
    assert_eq!(
        cap.ask_again_at("r", "small", 2, Requested, at(base, 1.0)),
        Some(at(base, 120.0))
    );
    cap
}

/// The scheduled run that holds 1 starts a second step of weight 3 beside its first. It asked
/// before the waiting scheduled run, so it is at the front, fits and is admitted at its first
/// ask. Schedules now hold half the weight in use and have had their share a quarter of a second
/// later: from then on the request is at the front beside 2 free units. The runs that wait are
/// told, and the request, asking again, is given that moment.
#[test]
fn an_admission_that_moves_the_moment_the_order_changes_tells_the_waiting_runs() {
    let base = Instant::now();
    let cap = a_request_waiting_behind_an_owed_scheduled_step(base);
    let mut told = cap.subscribe();
    told.borrow_and_update();

    assert!(cap.acquire_at("s1", "two", 3, Scheduled, at(base, 2.0)));
    assert!(
        told.has_changed().unwrap(),
        "the order now changes at 2.25 s and nobody waiting was told"
    );
    // 0.25 * (10 + 8t) = 2 + 4t at t = 0.25.
    let again = cap
        .ask_again_at("r", "small", 2, Requested, at(base, 2.0))
        .expect("scheduled work catches up with its share");
    let after = (again - base).as_secs_f64();
    assert!((2.25..2.26).contains(&after), "{after}");
    assert!(cap.acquire_at("r", "small", 2, Requested, again));
}

/// The same when the weight is taken without asking: the scheduled run's step comes back from
/// `parallel()` and takes its weight again (`force`).
#[test]
fn a_forced_take_that_moves_the_moment_the_order_changes_tells_the_waiting_runs() {
    let base = Instant::now();
    let cap = a_request_waiting_behind_an_owed_scheduled_step(base);
    let mut told = cap.subscribe();
    told.borrow_and_update();

    cap.force_load_at("s1", Load::weight(3), at(base, 2.0));
    assert!(
        told.has_changed().unwrap(),
        "the order now changes at 2.25 s and nobody waiting was told"
    );
    let again = cap
        .ask_again_at("r", "small", 2, Requested, at(base, 2.0))
        .expect("scheduled work catches up with its share");
    let after = (again - base).as_secs_f64();
    assert!((2.25..2.26).contains(&after), "{after}");
    assert!(cap.acquire_at("r", "small", 2, Requested, again));
}

/// What changes no such moment tells nobody: a run that joins the line under first come, first
/// served, or a request that joins behind another, wakes no one.
#[test]
fn a_run_that_joins_the_line_without_moving_that_moment_tells_nobody() {
    let base = Instant::now();
    for admission in [Admission::FirstCome, AGING] {
        let cap = SharedCapacity::with_admission(1, "[server] capacity", admission);
        assert!(cap.acquire_at("a", "x", 1, Requested, base));
        assert!(!cap.acquire_at("r1", "y", 1, Requested, base));
        let mut told = cap.subscribe();
        told.borrow_and_update();
        assert!(!cap.acquire_at("r2", "z", 1, Requested, at(base, 1.0)));
        assert!(!cap.acquire_at("r1", "y", 1, Requested, at(base, 2.0)));
        assert!(!told.has_changed().unwrap(), "{admission:?}");
    }
}

/// A run at the front whose head becomes a step that takes nothing (an uncounted sensor back
/// at the head of its queue, #1160) leaves the line with that ask: the run behind it fits what
/// is free and has to be told, since nothing was released and nobody else moved.
#[test]
fn a_run_at_the_front_that_asks_for_a_step_that_takes_nothing_tells_the_run_behind_it() {
    let cap = first_come(2, "[server] capacity");
    assert!(cap.try_acquire("a", "x", 1));
    assert!(!cap.try_acquire("heavy", "big", 2), "1 of 2 is free");
    assert!(
        !cap.try_acquire("light", "y", 1),
        "fits, behind the heavy step"
    );
    let mut told = cap.subscribe();
    told.borrow_and_update();

    assert!(cap.try_acquire("heavy", "sensor", 0));
    assert_eq!(
        cap.snapshot()
            .waiting
            .iter()
            .map(|w| (w.run_id.as_str(), w.waiting_for))
            .collect::<Vec<_>>(),
        [("light", CapacityWait::Turn)],
        "the light step is alone in the line and fits"
    );
    assert!(
        told.has_changed().unwrap(),
        "the heavy run left the line and the run behind it was not told: {:?}",
        cap.snapshot()
    );
    assert!(cap.try_acquire("light", "y", 1));
}

// ─── a run queued first (`queue: "first"`, #1434) ───────────────────────────

fn waiting_ids(cap: &SharedCapacity) -> Vec<String> {
    cap.snapshot()
        .waiting
        .into_iter()
        .map(|w| w.run_id)
        .collect()
}

#[test]
fn a_first_step_goes_ahead_of_every_waiting_step_and_stops_nothing() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("sched", "s1", 1, Scheduled));
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    assert!(!cap.try_acquire_as("tick", "t1", 1, Scheduled));
    // Nothing running is stopped: it waits for the step that holds the capacity.
    assert!(!cap.try_acquire_as("first", "f1", 1, Origin::First));
    assert_eq!(waiting_ids(&cap), ["first", "req", "tick"]);
    assert_eq!(cap.snapshot().waiting[0].origin, Origin::First);
    cap.release("sched", 1);
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    assert!(cap.try_acquire_as("first", "f1", 1, Origin::First));
    // And keeps the capacity from one step to the next: it gives the weight back and asks
    // for its next step in one call, as the engine does.
    assert!(
        cap.release_and_try_acquire(
            "first",
            Load::weight(1),
            "f2",
            Load::weight(1),
            Origin::First
        )
        .admitted()
    );
    assert!(!cap.try_acquire_as("req", "r1", 1, Requested));
    cap.leave("first");
    assert!(cap.try_acquire_as("req", "r1", 1, Requested));
}

#[test]
fn a_first_step_goes_ahead_of_a_scheduled_step_past_its_bound_or_owed_its_share() {
    let base = Instant::now();
    let cap =
        SharedCapacity::with_admission(1, "[server] capacity", AGING).with_scheduled_share(500);
    assert!(cap.acquire_at("req", "r0", 1, Requested, at(base, 0.0)));
    assert!(!cap.acquire_at("sched", "s", 1, Scheduled, at(base, 0.5)));
    // 200 s later the scheduled step is past its bound (120 s) and owed its share, and is
    // ahead of a requested step.
    assert!(!cap.acquire_at("other", "o", 1, Requested, at(base, 200.0)));
    assert_eq!(waiting_ids(&cap), ["sched", "other"]);
    // A first step asked after both is still ahead of it.
    assert!(!cap.acquire_at("first", "f", 1, Origin::First, at(base, 201.0)));
    assert_eq!(waiting_ids(&cap), ["first", "sched", "other"]);
    cap.release("req", 1);
    assert!(!cap.acquire_at("sched", "s", 1, Scheduled, at(base, 202.0)));
    assert!(cap.acquire_at("first", "f", 1, Origin::First, at(base, 202.0)));
}

#[test]
fn first_runs_go_in_the_order_they_first_asked() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING);
    assert!(cap.try_acquire_as("f1", "a1", 1, Origin::First));
    assert!(!cap.try_acquire_as("f2", "b1", 1, Origin::First));
    for n in 2..5 {
        cap.release("f1", 1);
        assert!(cap.try_acquire_as("f1", &format!("a{n}"), 1, Origin::First));
        assert!(!cap.try_acquire_as("f2", "b1", 1, Origin::First));
    }
    cap.leave("f1");
    assert!(cap.try_acquire_as("f2", "b1", 1, Origin::First));
}

#[test]
fn under_first_come_a_first_step_is_still_ahead_of_older_tickets() {
    let cap = first_come(1, "[server] capacity");
    assert!(cap.try_acquire_as("a", "x", 1, Requested));
    assert!(!cap.try_acquire_as("b", "y", 1, Scheduled));
    assert!(!cap.try_acquire_as("c", "z", 1, Requested));
    assert!(!cap.try_acquire_as("first", "f", 1, Origin::First));
    // The others keep their arrival order behind it.
    assert_eq!(waiting_ids(&cap), ["first", "b", "c"]);
    cap.release("a", 1);
    assert!(!cap.try_acquire_as("b", "y", 1, Scheduled));
    assert!(cap.try_acquire_as("first", "f", 1, Origin::First));
}

#[test]
fn headroom_lets_a_first_step_run_beside_a_full_capacity_and_nobody_else() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING).with_first_headroom(1);
    assert_eq!(cap.snapshot().first_headroom, 1);
    assert!(cap.try_acquire_as("long", "big", 1, Requested));
    // A requested step and a scheduled one wait: the headroom is not theirs.
    assert!(!cap.try_acquire_as("req", "r", 1, Requested));
    assert!(!cap.try_acquire_as("sched", "s", 1, Scheduled));
    // A first step is admitted above the capacity, without anything being stopped.
    assert!(cap.try_acquire_as("first", "f1", 1, Origin::First));
    let s = cap.snapshot();
    assert_eq!((s.in_use, s.total), (2, 1));
    assert_eq!(waiting_ids(&cap), ["req", "sched"]);
    assert_eq!(s.waiting[0].waiting_for, CapacityWait::Weight);
    // The headroom is a bound too: a second first run waits for it.
    assert!(!cap.try_acquire_as("first2", "g1", 1, Origin::First));
    assert_eq!(cap.snapshot().waiting[0].waiting_for, CapacityWait::Weight);
    // The long step ends: the weight in use is the capacity again (the first step), so the
    // next first step fits the headroom, and the requested step still waits.
    cap.release("long", 1);
    assert!(!cap.try_acquire_as("req", "r", 1, Requested));
    assert!(cap.try_acquire_as("first2", "g1", 1, Origin::First));
    assert!(!cap.try_acquire_as("req", "r", 1, Requested));
    // While the weight in use is above the capacity nobody else is admitted; once it is
    // back under, the line goes on.
    cap.leave("first");
    assert!(
        !cap.try_acquire_as("req", "r", 1, Requested),
        "1 of 1 in use"
    );
    cap.leave("first2");
    assert!(cap.try_acquire_as("req", "r", 1, Requested));
    assert_eq!(cap.snapshot().in_use, 1);
}

#[test]
fn without_headroom_a_first_step_waits_for_the_capacity() {
    let cap = SharedCapacity::with_admission(2, "[server] capacity", AGING);
    assert_eq!(cap.snapshot().first_headroom, 0);
    assert!(cap.try_acquire_as("long", "big", 2, Requested));
    assert!(!cap.try_acquire_as("first", "f", 1, Origin::First));
    assert_eq!(cap.snapshot().waiting[0].waiting_for, CapacityWait::Weight);
    cap.release("long", 2);
    assert!(cap.try_acquire_as("first", "f", 1, Origin::First));
}

#[test]
fn a_first_step_counts_as_requested_for_the_scheduled_share() {
    // A first run holding the capacity while a scheduled step waits is the competition the
    // share measures: the tally runs, as it does for a requested run.
    let base = Instant::now();
    let cap =
        SharedCapacity::with_admission(1, "[server] capacity", AGING).with_scheduled_share(250);
    assert!(cap.acquire_at("first", "f", 1, Origin::First, at(base, 0.0)));
    assert!(!cap.acquire_at("sched", "s", 1, Scheduled, at(base, 0.0)));
    let inner = cap.inner.lock().unwrap();
    assert!(inner.competing());
    assert_eq!(inner.in_use_by, [1, 0]);
}

#[test]
fn a_waiting_run_is_told_when_a_first_step_gives_its_headroom_back() {
    let cap = SharedCapacity::with_admission(1, "[server] capacity", AGING).with_first_headroom(1);
    assert!(cap.try_acquire_as("first", "f", 1, Origin::First));
    assert!(cap.try_acquire_as("first2", "g", 1, Origin::First));
    assert!(!cap.try_acquire_as("req", "r", 1, Requested));
    let mut told = cap.subscribe();
    told.borrow_and_update();
    cap.release("first", 1);
    assert!(told.has_changed().unwrap());
    assert!(
        !cap.try_acquire_as("req", "r", 1, Requested),
        "1 of 1 in use"
    );
    cap.release("first2", 1);
    assert!(cap.try_acquire_as("req", "r", 1, Requested));
}
