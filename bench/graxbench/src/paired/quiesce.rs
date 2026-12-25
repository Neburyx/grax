//! Whether the engine has finished its background work. No public call waits for that without
//! closing the store, so it is polled.

use std::time::Duration;

use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::record::{Figure, Figures};
use crate::arm;

/// What a verdict's figures are called, on a phase and, for the wait at a run's end, on the record.
pub const FIGURES: [&str; 8] = [
    "quiescence_wait_nanos",
    "quiescence_window_nanos",
    "quiescence_samples",
    "quiescence_running_flushes",
    "quiescence_running_compactions",
    "quiescence_pending_compaction_bytes",
    "quiescence_level0_files",
    "quiescence_keyspace_flushes",
];
pub const NO_BACKGROUND_WORK: &str = "the redb build reports no background work of its engine";

/// One reading of the engine's background work. Its figures are read one after another.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineWork {
    pub running_flushes: u64,
    pub running_compactions: u64,
    pub pending_compaction_bytes: u64,
    /// Flushes since the store was opened, so that one that ran between two readings shows.
    pub keyspace_flushes: u64,
    /// With the files at each level, it shows a compaction that ran between two readings.
    pub live_table_bytes: u64,
    pub level_files: [u64; 7],
}

/// Readings `interval` apart. The engine is quiet once those spanning `window` show no flush or
/// compaction running and are all the same. One such reading proves nothing: queued jobs are not
/// counted. The pending estimate need only be stable, not zero.
#[derive(Clone, Copy, Debug)]
pub struct Rule {
    pub interval: Duration,
    pub window: Duration,
    /// The wait is given up after the readings this long holds.
    pub limit: Duration,
}

impl Rule {
    /// The readings in an accepted window: one at each end of it and one an interval between.
    pub fn samples(&self) -> u64 {
        let intervals = self.intervals(self.window);
        u64::try_from(intervals)
            .unwrap_or(u64::MAX)
            .saturating_add(1)
    }

    fn intervals(&self, span: Duration) -> u128 {
        span.as_nanos().div_ceil(self.interval.as_nanos().max(1))
    }
}

pub const RULE: Rule = Rule {
    interval: Duration::from_secs(1),
    window: Duration::from_secs(10),
    limit: Duration::from_secs(1800),
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Verdict {
    Quiet {
        /// The readings in the accepted window, and the last of them.
        samples: u64,
        last: EngineWork,
        /// From the window's first reading to the verdict. Only this much of the wait is known to
        /// be the rule's own: what came before it may have been the engine's work.
        window: Duration,
    },
    NoBackgroundWork,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quiescence {
    pub verdict: Verdict,
    pub waited: Duration,
}

impl Quiescence {
    pub fn figures(&self) -> Figures {
        let nanos = |span: Duration| {
            Figure::from(
                u64::try_from(span.as_nanos())
                    .map_err(|_| "longer than 64 bits of nanoseconds".to_owned()),
            )
        };
        let readings = match self.verdict {
            Verdict::Quiet {
                samples,
                last,
                window,
            } => {
                let [samples, flushes, compactions, pending, level0, flushed] = [
                    samples,
                    last.running_flushes,
                    last.running_compactions,
                    last.pending_compaction_bytes,
                    last.level_files[0],
                    last.keyspace_flushes,
                ]
                .map(|value| Figure::Measured { value });
                [
                    nanos(window),
                    samples,
                    flushes,
                    compactions,
                    pending,
                    level0,
                    flushed,
                ]
            }
            Verdict::NoBackgroundWork => std::array::from_fn(|_| Figure::Inapplicable {
                reason: NO_BACKGROUND_WORK.into(),
            }),
        };
        FIGURES
            .into_iter()
            .zip(std::iter::once(nanos(self.waited)).chain(readings))
            .map(|(name, figure)| (name.to_owned(), figure))
            .collect()
    }
}

/// Waits until `database` is quiet by `rule`. It takes no handle that outlives the call. It says
/// nothing of jobs the storage layer schedules itself.
pub fn await_quiescence(
    database: &Database,
    rule: &Rule,
    clock: &mut dyn FnMut() -> Duration,
    pause: &mut dyn FnMut(Duration),
) -> Result<Quiescence, String> {
    settle(&mut || arm::engine_work(database), rule, clock, pause)
}

/// The rule, on what `probe` reads: `None` is an engine that reports no background work.
fn settle(
    probe: &mut dyn FnMut() -> Result<Option<EngineWork>, String>,
    rule: &Rule,
    clock: &mut dyn FnMut() -> Duration,
    pause: &mut dyn FnMut(Duration),
) -> Result<Quiescence, String> {
    let needed = rule.samples();
    let readings = rule.intervals(rule.limit) + 1;
    let start = clock();
    let since =
        |from: Duration, to: Duration| to.checked_sub(from).ok_or("the clock went backwards");
    // The window so far: what its readings show, how many, and when it began.
    let mut same: Option<(EngineWork, u64, Duration)> = None;
    for reading in 0..readings {
        let Some(work) = probe()? else {
            let waited = since(start, clock())?;
            let verdict = Verdict::NoBackgroundWork;
            return Ok(Quiescence { verdict, waited });
        };
        let idle = work.running_flushes == 0 && work.running_compactions == 0;
        same = match same {
            Some((held, samples, began)) if held == work => Some((held, samples + 1, began)),
            // A window that the first reading begins began with the wait.
            _ if idle => Some((work, 1, if reading == 0 { start } else { clock() })),
            _ => None,
        };
        if let Some((last, samples, began)) = same.filter(|(_, samples, _)| *samples >= needed) {
            let now = clock();
            let window = since(began, now)?;
            let verdict = Verdict::Quiet {
                samples,
                last,
                window,
            };
            let waited = since(start, now)?;
            return Ok(Quiescence { verdict, waited });
        }
        pause(rule.interval);
    }
    Err(format!(
        "the engine was not quiet after {readings} readings over {} s",
        since(start, clock())?.as_secs()
    ))
}

#[cfg(test)]
thread_local! {
    static STEPS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Notes a step of a run, so that a test can tell their order.
pub fn step(_name: &'static str) {
    #[cfg(test)]
    STEPS.with(|steps| steps.borrow_mut().push(_name));
}

/// The steps this thread noted since it last asked.
#[cfg(test)]
pub fn steps() -> Vec<&'static str> {
    STEPS.with(|steps| steps.take())
}

#[cfg(test)]
mod tests {
    use super::{super::tests::Scratch, *};

    const SHORT: Rule = Rule {
        interval: Duration::from_secs(1),
        window: Duration::from_secs(3),
        limit: Duration::from_secs(8),
    };

    /// The rule on `readings`, then on the last of them for ever, and how many were taken.
    fn on(readings: &[EngineWork]) -> (Result<Quiescence, String>, usize) {
        let (mut taken, mut now) = (0, Duration::ZERO);
        let mut probe = || {
            taken += 1;
            Ok(Some(readings[(taken - 1).min(readings.len() - 1)]))
        };
        let mut clock = || {
            now += Duration::from_millis(5);
            now
        };
        let found = settle(&mut probe, &SHORT, &mut clock, &mut |interval| {
            assert_eq!(interval, SHORT.interval);
        });
        (found, taken)
    }

    #[test]
    fn quiet_takes_the_whole_window_of_the_same_idle_readings() {
        let still = EngineWork {
            pending_compaction_bytes: 9,
            ..EngineWork::default()
        };
        let (found, taken) = on(&[still]);
        // The clock moves 5 ms at each reading of it: the start and the verdict.
        let waited = Duration::from_millis(5);
        let verdict = Verdict::Quiet {
            samples: 4,
            last: still,
            window: waited,
        };
        assert_eq!(found, Ok(Quiescence { verdict, waited }));
        assert_eq!(taken, 4);

        // Each of these, once, starts the window again.
        let changes: [fn(&mut EngineWork); 6] = [
            |work| work.running_flushes = 1,
            |work| work.running_compactions = 1,
            |work| work.pending_compaction_bytes = 8,
            |work| work.keyspace_flushes = 1,
            |work| work.live_table_bytes = 1,
            |work| work.level_files[6] = 1,
        ];
        for change in changes {
            let mut other = still;
            change(&mut other);
            let busy = other.running_flushes + other.running_compactions > 0;
            let (found, taken) = on(&[still, still, still, other, still]);
            assert!(matches!(
                found.unwrap().verdict,
                Verdict::Quiet { samples: 4, .. }
            ));
            assert_eq!(taken, 8, "{other:?}");
            // A running job is never quiet, however long it stays the same.
            let (found, taken) = on(&[other]);
            assert_eq!((found.is_err(), taken), (busy, if busy { 9 } else { 4 }));
        }
    }

    /// A clock that only the pauses move, so that spans are the readings' own.
    fn timed(readings: &[EngineWork]) -> Result<Quiescence, String> {
        let now = std::cell::Cell::new(Duration::ZERO);
        let mut taken = 0;
        let mut probe = || {
            taken += 1;
            Ok(Some(readings[(taken - 1).min(readings.len() - 1)]))
        };
        settle(&mut probe, &SHORT, &mut || now.get(), &mut |interval| {
            now.set(now.get() + interval);
        })
    }

    #[test]
    fn the_window_is_timed_apart_from_the_work_before_it() {
        let busy = EngineWork {
            running_compactions: 1,
            ..EngineWork::default()
        };
        let still = EngineWork::default();
        let found = timed(&[busy, busy, busy, busy, still]).unwrap();
        assert_eq!(found.waited, Duration::from_secs(7));
        let Verdict::Quiet { window, .. } = found.verdict else {
            panic!("{found:?}");
        };
        assert_eq!(window, SHORT.window);
        let figures = found.figures();
        for (name, nanos) in [(FIGURES[0], 7_000_000_000), (FIGURES[1], 3_000_000_000)] {
            assert_eq!(figures[name], Figure::Measured { value: nanos }, "{name}");
        }
        // Nine readings, each an interval after the last.
        let refused = timed(&[busy]).unwrap_err();
        assert!(refused.contains("9 readings over 9 s"), "{refused}");
    }

    #[test]
    fn a_reading_that_fails_ends_the_wait_and_no_background_work_needs_none() {
        let wait = |probe: &mut dyn FnMut() -> Result<Option<EngineWork>, String>| {
            let mut clock = || Duration::ZERO;
            settle(probe, &SHORT, &mut clock, &mut |_| panic!("waited"))
        };
        assert_eq!(wait(&mut || Err("unread".into())), Err("unread".into()));
        let found = wait(&mut || Ok(None)).unwrap();
        assert_eq!(found.verdict, Verdict::NoBackgroundWork);
        let figures = found.figures();
        assert_eq!(figures[FIGURES[0]], Figure::Measured { value: 0 });
        assert!(FIGURES[1..]
            .iter()
            .all(|name| matches!(figures[*name], Figure::Inapplicable { .. })));
    }

    #[test]
    fn a_real_store_is_found_quiet() {
        let scratch = Scratch::new("quiet");
        let requested = super::super::settings::Requested::defaults(32 << 20);
        let database = arm::create(&scratch.0.join("store"), &requested).unwrap();
        let mut now = Duration::ZERO;
        let mut clock = || {
            now += Duration::from_nanos(1);
            now
        };
        let found = await_quiescence(&database, &RULE, &mut clock, &mut |_| {
            std::thread::sleep(Duration::from_millis(1));
        });
        drop(database);
        match found.unwrap().verdict {
            Verdict::Quiet { samples, .. } => {
                assert_eq!((arm::ARM, samples), ("rocksdb", 11));
            }
            Verdict::NoBackgroundWork => assert_eq!(arm::ARM, "redb"),
        }
    }
}
