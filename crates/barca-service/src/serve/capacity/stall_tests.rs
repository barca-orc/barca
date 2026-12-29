//! #1152 item 1, for every input to the order of the line at once: runs that follow the
//! engine's rules (ask again when [`SharedCapacity::subscribe`] says something changed, and at
//! the moment the last refusal named, and at no other time) never leave a step at the front of
//! the line that fits what is free.
//!
//! The runs here do at random what a run of `barca serve` does to the capacity: ask for a
//! step, end one (alone, or with the ask for the next), stop one in `parallel()` and resume it,
//! withdraw, leave. Time passes on tokio's paused clock. After each of those, once every run
//! that was told or is due has asked again, the step the snapshot shows first must be waiting
//! for weight or for memory: one that waits for its `turn` has nobody ahead of it.

use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::run_host::{Admit, Load};

const MAX_WAIT: Duration = Duration::from_secs(5);
const MEMORY_BUDGET: u64 = 10;

/// xorshift64*: the same sequence for a seed on every machine.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

struct Waiting {
    want: Load,
    ask_again: Option<Instant>,
}

struct SimRun {
    id: String,
    origin: Origin,
    told: tokio::sync::watch::Receiver<u64>,
    waiting: Option<Waiting>,
    /// The loads of its steps that run, and of those stopped in `parallel()`.
    running: Vec<Load>,
    stopped: Vec<Load>,
}

struct Sim {
    cap: SharedCapacity,
    runs: Vec<SimRun>,
    rng: Rng,
    /// What was done, for the failure message.
    log: Vec<String>,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let total = [1, 2, 4, 10][rng.below(4)];
        let admission = if rng.below(4) == 0 {
            Admission::FirstCome
        } else {
            Admission::RequestedFirst { max_wait: MAX_WAIT }
        };
        let mut cap = SharedCapacity::with_admission(total, "[server] capacity", admission)
            .with_scheduled_share([0, 250, 500][rng.below(3)])
            // Half the time the steps of runs queued first may go above the capacity (#1434).
            .with_first_headroom([0, 0, 1, 3][rng.below(4)]);
        if rng.below(2) == 0 {
            cap = cap.with_memory_budget(MEMORY_BUDGET, "[server] memory_budget");
        }
        let runs = (0..5)
            .map(|n| SimRun {
                id: format!("run{n}"),
                origin: match rng.below(5) {
                    0 | 1 => Origin::Requested,
                    2 | 3 => Origin::Scheduled,
                    _ => Origin::First,
                },
                told: cap.subscribe(),
                waiting: None,
                running: Vec::new(),
                stopped: Vec::new(),
            })
            .collect();
        Sim {
            cap,
            runs,
            rng,
            log: Vec::new(),
        }
    }

    /// A step's load as the capacity counts it: now and then heavier than the whole capacity,
    /// larger than the whole budget, or with no estimate.
    fn some_load(&mut self) -> Load {
        let weight = 1 + self.rng.below(self.cap.total() as usize + 1) as u32;
        let memory = self.rng.below(MEMORY_BUDGET as usize + 3) as u64;
        Load {
            weight: self.cap.weight_of(weight),
            memory: self.cap.memory_of(memory),
            parked: 0,
        }
    }

    /// `run` gives back `release` and asks for `want`, as `EngineLoop::admit_head` does.
    fn ask(&mut self, run: usize, release: Load, want: Load) {
        let r = &mut self.runs[run];
        r.told.borrow_and_update();
        match self
            .cap
            .release_and_try_acquire(&r.id, release, "step", want, r.origin)
        {
            Admit::Admitted => {
                r.waiting = None;
                r.running.push(want);
                // An admission never takes the weight in use above the capacity, or above
                // the capacity and the headroom for a run queued first (#1434). (Only a step
                // resumed after `parallel()` goes over, by force, and then nothing is
                // admitted until the weight is back under.)
                let now = self.cap.snapshot();
                let limit = match r.origin {
                    Origin::First => now.total + now.first_headroom,
                    Origin::Requested | Origin::Scheduled => now.total,
                };
                assert!(
                    now.in_use <= limit || want.weight == 0,
                    "{} ({:?}) was admitted above {limit}: {now:?}\n{}",
                    r.id,
                    r.origin,
                    self.log.join("\n")
                );
            }
            Admit::Refused { ask_again } => r.waiting = Some(Waiting { want, ask_again }),
        }
    }

    /// Every run that waits and was told of a change, or whose moment has come, asks again,
    /// until none is left.
    fn settle(&mut self) {
        for _ in 0..10_000 {
            let now = Instant::now();
            let due: Vec<usize> = (0..self.runs.len())
                .filter(|&n| {
                    let r = &self.runs[n];
                    r.waiting.as_ref().is_some_and(|w| {
                        r.told.has_changed().unwrap() || w.ask_again.is_some_and(|at| at <= now)
                    })
                })
                .collect();
            if due.is_empty() {
                return;
            }
            let run = due[self.rng.below(due.len())];
            let want = self.runs[run].waiting.as_ref().unwrap().want;
            self.ask(run, Load::default(), want);
        }
        panic!(
            "the runs never stop asking: {:?}\n{}",
            self.cap.snapshot(),
            self.log.join("\n")
        );
    }

    /// The step at the front of the line that fits what is free, if there is one.
    fn idle_front(&self) -> Option<WaitingStep> {
        self.cap
            .snapshot()
            .waiting
            .into_iter()
            .next()
            .filter(|w| w.waiting_for == CapacityWait::Turn)
    }

    async fn check(&mut self, seed: u64) {
        self.settle();
        if self.idle_front().is_none() {
            return;
        }
        // A run is told of a change of the share a moment after it (`SHARE_CHANGE_MARGIN`).
        tokio::time::advance(Duration::from_millis(2)).await;
        self.settle();
        if let Some(front) = self.idle_front() {
            panic!(
                "seed {seed}: {} is at the front, fits what is free, and its run does not ask: \
                 {:?}\n{}",
                front.run_id,
                self.cap.snapshot(),
                self.log.join("\n")
            );
        }
    }

    /// Let `by` pass, stopping at each moment a waiting run was told to ask again at.
    async fn pass(&mut self, by: Duration, seed: u64) {
        let until = Instant::now() + by;
        loop {
            let now = Instant::now();
            // The moments the runs were told, and the one the order does change at: a run that
            // was told another is found out there.
            let changes = {
                let inner = self.cap.inner.lock().unwrap();
                self.cap.next_change(&inner, now)
            };
            let next = self
                .runs
                .iter()
                .filter_map(|r| r.waiting.as_ref()?.ask_again)
                .chain(changes)
                .filter(|&at| at > now && at < until)
                .min();
            tokio::time::advance(next.unwrap_or(until) - now).await;
            self.check(seed).await;
            if next.is_none() {
                return;
            }
        }
    }

    async fn step(&mut self, seed: u64) {
        let run = self.rng.below(self.runs.len());
        let id = self.runs[run].id.clone();
        let waiting = self.runs[run].waiting.is_some();
        match self.rng.below(10) {
            // Ask for a step.
            0..=2 if !waiting => {
                let want = self.some_load();
                self.log.push(format!("{id} asks for {want:?}"));
                self.ask(run, Load::default(), want);
            }
            // A step ends: its load goes back with the ask for the next step, or alone.
            3..=4 if !self.runs[run].running.is_empty() => {
                let at = self.rng.below(self.runs[run].running.len());
                let ended = self.runs[run].running.swap_remove(at);
                let next = match &self.runs[run].waiting {
                    Some(w) => Some(w.want),
                    None if self.rng.below(2) == 0 => Some(self.some_load()),
                    None => None,
                };
                self.log
                    .push(format!("{id} ends {ended:?} and asks for {next:?}"));
                match next {
                    Some(want) => self.ask(run, ended, want),
                    None => self.cap.release_load(&id, ended),
                }
            }
            // A step stops in `parallel()`: its weight goes back, its memory is parked.
            5 if !self.runs[run].running.is_empty() => {
                let at = self.rng.below(self.runs[run].running.len());
                let step = self.runs[run].running.swap_remove(at);
                self.log.push(format!("{id} stops {step:?} in parallel()"));
                self.cap.force_load(
                    &id,
                    Load {
                        parked: step.memory,
                        ..Load::default()
                    },
                );
                // The weight goes back later, with the run's next ask or as it leaves the line
                // (`EngineLoop::sync_share_keeping`): the memory parked is news by itself.
                self.check(seed).await;
                self.cap.release_load(&id, Load::weight(step.weight));
                self.runs[run].stopped.push(step);
            }
            // And resumes: it takes its weight whether or not it fits.
            6 if !self.runs[run].stopped.is_empty() => {
                let step = self.runs[run].stopped.pop().unwrap();
                self.log.push(format!("{id} resumes {step:?}"));
                self.cap.force_load(&id, Load::weight(step.weight));
                self.cap.release_load(
                    &id,
                    Load {
                        parked: step.memory,
                        ..Load::default()
                    },
                );
                self.runs[run].running.push(step);
            }
            // Its head step no longer waits for this capacity.
            7 if waiting => {
                self.log.push(format!("{id} withdraws"));
                self.cap.withdraw(&id);
                self.runs[run].waiting = None;
            }
            // The run ends (cancelled, failed or done) with whatever it holds.
            8 if self.rng.below(4) == 0 => {
                self.log.push(format!("{id} leaves"));
                self.cap.leave(&id);
                let r = &mut self.runs[run];
                r.waiting = None;
                r.running.clear();
                r.stopped.clear();
            }
            _ => {
                let by = match self.rng.below(4) {
                    0 => Duration::from_millis(1 + self.rng.below(50) as u64),
                    1 => MAX_WAIT - Duration::from_millis(1),
                    2 => MAX_WAIT + Duration::from_millis(self.rng.below(2000) as u64),
                    _ => Duration::from_millis(self.rng.below(3000) as u64),
                };
                self.log.push(format!("{by:?} pass"));
                self.pass(by, seed).await;
                return;
            }
        }
        self.check(seed).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_step_at_the_front_that_fits_is_never_left_waiting() {
    // 1368 is the first seed that finds the stall #1278 fixed (an admission that tells nobody
    // moves the moment the order changes): 8,000 seeds found no other. The seed is not that
    // fix's guard: a change to what the simulation draws moves it. The guards are
    // `an_admission_that_moves_the_moment_the_order_changes_tells_the_waiting_runs` and
    // `a_request_takes_what_fits_when_an_admission_moves_the_moment_the_order_changes`.
    for seed in (0..400).chain([1368]) {
        let mut sim = Sim::new(seed);
        sim.log.push(format!("{:?}", sim.cap.snapshot()));
        for _ in 0..300 {
            sim.step(seed).await;
        }
    }
}
