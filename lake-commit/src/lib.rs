//! Store one batch exactly once, though writers race and replies get lost.
//!
//! Sans-IO: no network, clock, threads or random source. Do what [`Step`] says, report what
//! happened as [`Event`], repeat until the step is final.
//!
//! What the caller must provide:
//! - A batch has a fixed ID, stored in the same transaction as its rows and never deleted.
//! - Of two overlapping transactions that store batches, at most one commits. `lake-terms` gives
//!   this: every append updates one counter row.
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Wait, then in one new transaction: look for the batch ID. If it is there, report `Found`.
    /// If not, load the input again, append, store the ID and commit.
    Write { wait: Duration },
    /// Wait, then only look for the batch ID, in a new transaction.
    Look { wait: Duration },
    /// Final. In the lake, once.
    Stored,
    /// Final. Not in the lake and will not appear. Safe to try again later.
    NotStored,
    /// Final. Maybe in the lake, or may still appear. Delete nothing. Trying again later with the
    /// same batch ID is safe.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// The commit succeeded.
    Committed,
    /// The batch ID is in the lake.
    Found,
    /// `Look` succeeded and the batch ID is not there.
    Missing,
    /// The commit was refused because another one came first. Not proof that this batch is absent:
    /// a lower layer may have resent our own commit and lost to it.
    Conflict,
    /// Failed before commit was sent, so nothing can have been stored by this attempt.
    NotSent,
    /// Commit was sent, but its result is unknown: timeout, dropped connection, server error.
    Lost,
    /// `Look` failed.
    LookFailed,
}

/// Limits and first wait. Waits double up to `max_wait`, then lose up to half at random.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub writes: u32,
    pub looks: u32,
    pub first_wait: Duration,
    pub max_wait: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            writes: 10,
            looks: 3,
            first_wait: Duration::from_millis(50),
            max_wait: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Commit {
    limits: Limits,
    seed: u64,
    writes: u32,
    looks: u32,
    /// An earlier commit may still arrive.
    in_flight: bool,
    /// Something was sent, so the batch may be there.
    sent: bool,
    step: Step,
}

impl Commit {
    /// `seed` spreads out waits. Give each writer a different one.
    pub fn new(limits: Limits, seed: u64) -> Self {
        let step = if limits.writes == 0 {
            Step::NotStored
        } else {
            Step::Write {
                wait: Duration::ZERO,
            }
        };
        Self {
            limits,
            seed,
            writes: 0,
            looks: 0,
            in_flight: false,
            sent: false,
            step,
        }
    }

    pub fn step(&self) -> Step {
        self.step
    }

    /// Panics if `event` cannot follow the current step: a bug in the caller.
    pub fn handle(&mut self, event: Event) -> Step {
        use Event::*;
        self.step = match (self.step, event) {
            (Step::Write { .. }, Committed | Found) | (Step::Look { .. }, Found) => Step::Stored,
            (Step::Write { .. }, Conflict | NotSent | Lost) => {
                self.writes += 1;
                self.sent |= event != NotSent;
                self.in_flight |= event == Lost;
                if self.writes < self.limits.writes {
                    Step::Write {
                        wait: self.wait(self.writes),
                    }
                } else if self.sent {
                    self.look()
                } else {
                    Step::NotStored
                }
            }
            // Absent now, but a lost commit may still arrive. Give it the remaining looks.
            (Step::Look { .. }, Missing) if !self.in_flight => Step::NotStored,
            (Step::Look { .. }, Missing | LookFailed) => self.look(),
            (step, event) => panic!("{event:?} cannot follow {step:?}"),
        };
        self.step
    }

    fn look(&mut self) -> Step {
        if self.looks == self.limits.looks {
            return Step::Unknown;
        }
        self.looks += 1;
        Step::Look {
            wait: self.wait(self.looks),
        }
    }

    fn wait(&mut self, attempt: u32) -> Duration {
        let full = self
            .limits
            .first_wait
            .saturating_mul(1 << (attempt - 1).min(20))
            .min(self.limits.max_wait);
        // splitmix64
        self.seed = self.seed.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        let part = (z >> 48) as u32; // 0..65536
        full - full / 2 * part / 65536
    }
}
