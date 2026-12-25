//! Runs every order of failures against a small model of a lake, without I/O.
//! Cases follow Lance's commit tests (`AmbiguousCommitHandler`); no Lance code is used.
use lake_commit::{Commit, Event, Limits, Step};
use std::{collections::BTreeSet, time::Duration};

const LIMITS: Limits = Limits {
    writes: 3,
    looks: 2,
    first_wait: Duration::from_millis(50),
    max_wait: Duration::from_millis(150),
};

/// A lake where a commit lands only if nothing else landed since its transaction began.
#[derive(Default)]
struct Lake {
    version: u32,
    copies: u32,
    /// Sent, not yet landed or refused: the version each began at.
    in_flight: Vec<u32>,
}

impl Lake {
    fn land(&mut self, began: u32) -> bool {
        let ok = began == self.version;
        self.copies += ok as u32;
        self.version += ok as u32;
        ok
    }
    fn deliver(&mut self) {
        for began in std::mem::take(&mut self.in_flight) {
            self.land(began);
        }
    }
}

/// Replays a list of choices, then takes the first option. `next_path` moves to the next list.
#[derive(Default)]
struct Choices {
    path: Vec<(usize, usize)>,
    at: usize,
}

impl Choices {
    fn pick(&mut self, options: usize) -> usize {
        if self.at == self.path.len() {
            self.path.push((0, options));
        }
        self.at += 1;
        self.path[self.at - 1].0
    }
    fn next_path(&mut self) -> bool {
        self.at = 0;
        while let Some((choice, options)) = self.path.pop() {
            if choice + 1 < options {
                self.path.push((choice + 1, options));
                return true;
            }
        }
        false
    }
}

/// `look_first` false breaks the caller's side of the contract.
fn run(choices: &mut Choices, look_first: bool) -> (Step, Lake, Vec<Event>) {
    let mut lake = Lake::default();
    let mut commit = Commit::new(LIMITS, 1);
    let mut events = vec![];
    loop {
        // A late commit may arrive between any two steps.
        if !lake.in_flight.is_empty() && choices.pick(2) == 1 {
            lake.deliver();
        }
        let event = match commit.step() {
            Step::Write { .. } if look_first && lake.copies > 0 => Event::Found,
            Step::Write { .. } => {
                let began = lake.version;
                match choices.pick(6) {
                    0 if lake.land(began) => Event::Committed,
                    0 => unreachable!("nothing else landed"),
                    1 => Event::NotSent,
                    // Another writer, or our own late commit, came first.
                    2 => {
                        if lake.in_flight.is_empty() {
                            lake.version += 1;
                        } else {
                            lake.deliver();
                        }
                        if lake.land(began) {
                            Event::Committed
                        } else {
                            Event::Conflict
                        }
                    }
                    // Landed. A lower layer resent it and lost to it.
                    3 => {
                        lake.land(began);
                        Event::Conflict
                    }
                    // Landed, reply lost.
                    4 => {
                        lake.land(began);
                        Event::Lost
                    }
                    // Still on its way.
                    _ => {
                        lake.in_flight.push(began);
                        Event::Lost
                    }
                }
            }
            Step::Look { .. } => match choices.pick(2) {
                0 if lake.copies > 0 => Event::Found,
                0 => Event::Missing,
                _ => Event::LookFailed,
            },
            last => return (last, lake, events),
        };
        events.push(event);
        commit.handle(event);
    }
}

#[test]
fn every_order_of_failures() {
    let mut choices = Choices::default();
    let mut runs = 0;
    let mut ends = BTreeSet::new();
    loop {
        let (end, mut lake, events) = run(&mut choices, true);
        let before = lake.copies;
        lake.deliver();
        assert!(lake.copies <= 1, "stored twice: {events:?}");
        match end {
            Step::Stored => assert_eq!(before, 1, "said stored, is not: {events:?}"),
            Step::NotStored => assert_eq!(lake.copies, 0, "said not stored, is: {events:?}"),
            _ => {}
        }
        ends.insert(format!("{end:?} {}", lake.copies));
        runs += 1;
        if !choices.next_path() {
            break;
        }
    }
    eprintln!("{runs} orders, ends: {ends:?}");
    assert!(runs > 300);
    let all = ["NotStored 0", "Stored 1", "Unknown 0", "Unknown 1"];
    assert_eq!(ends.into_iter().collect::<Vec<_>>(), all);
}

#[test]
fn model_notices_a_caller_that_does_not_look_first() {
    let mut choices = Choices::default();
    while run(&mut choices, false).1.copies < 2 {
        assert!(choices.next_path(), "never stored twice");
    }
}

#[test]
fn waits_grow_within_limits_and_differ_by_seed() {
    let waits = |seed| {
        let limits = Limits {
            writes: 40,
            ..LIMITS
        };
        let mut commit = Commit::new(limits, seed);
        (1..40)
            .map(|_| match commit.handle(Event::Conflict) {
                Step::Write { wait } => wait.as_millis(),
                step => panic!("{step:?}"),
            })
            .collect::<Vec<_>>()
    };
    let (a, b) = (waits(1), waits(2));
    assert_ne!(a, b);
    assert_eq!(a, waits(1));
    for (i, wait) in a.iter().enumerate() {
        let full = [50, 100, 150][i.min(2)];
        assert!((full / 2 - 1..=full).contains(wait), "{i}: {wait}");
    }
}

#[test]
fn zero_writes_store_nothing() {
    let limits = Limits {
        writes: 0,
        ..LIMITS
    };
    assert_eq!(Commit::new(limits, 1).step(), Step::NotStored);
}
