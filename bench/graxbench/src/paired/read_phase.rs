//! One cell's reads in a run: where in the run they may be made, what they must find, known before
//! the store is read, and reading them with each read timed alone.

use std::time::Duration;

use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    fixture::{Direction, Fixture, Order},
    reads::{self, Answer, Cell, Read, Start},
    record::{self, Figures},
    second::mix::mix,
    Outcome,
};
use crate::arm;

/// A read cell no build expresses, planted so that the form for one is seen: a full scan under a
/// name of its own.
pub const PLANTED: &str = "planted-inexpressible";

/// What a window of timed reads says of its readings of the engine's backlog.
pub const BACKLOG_NOTE: &str =
    "only the RocksDB build's engine gives these readings; redb has none. The timed reads are the \
     same on both builds. A reading lies between timed reads, never inside one; the backlog at a \
     read is that of the last reading at or before its position. Each reading before a timed read \
     is a pause in which the engine may drain";

/// The pauses may be at most one part in this many of the window.
const PAUSE_SHARE: u64 = 100;

/// The reads between two readings of the backlog.
fn step(count: u64) -> u64 {
    (count / 100).max(1)
}

/// The positions the backlog is read at, each the number of timed reads made before it.
fn positions(count: u64) -> impl Iterator<Item = u64> {
    let between = (0..count).step_by(step(count) as usize);
    between.chain([count])
}

/// One reading of the engine's backlog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reading {
    pub after: u64,
    /// What taking it took.
    pub nanos: u64,
    pub figures: Figures,
}

/// The timed reads right after a burst, one by one, and the backlog between them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub note: String,
    /// Of each read of the sample in order: since the last commit's return.
    pub starts_nanos: Vec<u64>,
    pub latencies_nanos: Vec<u64>,
    pub rows: Vec<u64>,
    pub backlog: Vec<Reading>,
    /// What the readings of the earlier cells since the last commit took, all of them: each is
    /// before this cell's reads.
    pub earlier_nanos: u64,
    /// The earlier readings and those made here before a timed read, all together.
    pub pauses_nanos: u64,
    /// From the last commit's return to the last timed read's end.
    pub window_nanos: u64,
    pub pauses_over_share: bool,
}

impl Window {
    /// The pauses, the window and whether the one is too large a share of the other.
    fn shares(&self, count: u64) -> (u64, u64, bool) {
        let before = self.backlog.iter().filter(|reading| reading.after < count);
        let pauses = before.fold(self.earlier_nanos, |sum, reading| {
            sum.saturating_add(reading.nanos)
        });
        let last = self.starts_nanos.last().zip(self.latencies_nanos.last());
        let window = last.map_or(0, |(start, taken)| start.saturating_add(*taken));
        (pauses, window, pauses.saturating_mul(PAUSE_SHARE) > window)
    }

    /// What all of this cell's readings took.
    pub fn reading_nanos(&self) -> u64 {
        let nanos = self.backlog.iter().map(|reading| reading.nanos);
        nanos.fold(0, u64::saturating_add)
    }

    /// Refuses a window that a run of `count` reads, `gap` after its burst and after `earlier`
    /// readings, could not have made. `rows` is what the sample's reads return.
    pub fn check(
        &self,
        count: u64,
        gap: u64,
        p99_nanos: u64,
        rows: u64,
        earlier: u64,
        engine: &str,
    ) -> Result<(), String> {
        if self.note != BACKLOG_NOTE {
            return Err("a window that does not say what was read".into());
        }
        let of = [&self.starts_nanos, &self.latencies_nanos, &self.rows];
        if of.iter().any(|list| list.len() as u64 != count) {
            return Err("not a start, a latency and rows of each read".into());
        }
        if !self.backlog.iter().map(|r| r.after).eq(positions(count)) {
            return Err("the backlog was not read at its positions".into());
        }
        let mut readings = self.backlog.iter().peekable();
        let mut free = gap;
        for (at, (&start, &taken)) in self
            .starts_nanos
            .iter()
            .zip(&self.latencies_nanos)
            .enumerate()
        {
            let pause = readings.next_if(|reading| reading.after == at as u64);
            let earliest = free.saturating_add(pause.map_or(0, |reading| reading.nanos));
            if start < earliest {
                return Err("a read starts before the one before it, or a reading, ended".into());
            }
            free = start.saturating_add(taken);
        }
        for reading in &self.backlog {
            record::require_backlog(&reading.figures, engine)?;
        }
        if self.rows.iter().sum::<u64>() != rows {
            return Err("other rows than the reads found".into());
        }
        if self.earlier_nanos != earlier {
            return Err("not the time of the earlier cells' readings".into());
        }
        let said = (self.pauses_nanos, self.window_nanos, self.pauses_over_share);
        if said != self.shares(count) {
            return Err("not the pauses and the window of these reads".into());
        }
        let latencies = self.latencies_nanos.iter().copied();
        let found = p99(latencies.map(Duration::from_nanos).collect());
        if found != Some(Duration::from_nanos(p99_nanos)) {
            return Err("not the p99 of these reads".into());
        }
        Ok(())
    }
}

/// What a window is made with: when the last commit returned, and how the backlog is read.
pub struct Watch<'a> {
    pub since: Duration,
    /// What the readings of earlier cells since that commit took.
    pub earlier: u64,
    pub backlog: &'a mut dyn FnMut() -> Figures,
}

/// [`run`] with a clock and every read of the sample kept.
pub fn run_window(
    database: &Database,
    read: Read,
    planned: &Planned,
    clock: &mut dyn FnMut() -> Duration,
    since: Duration,
    earlier: u64,
) -> Outcome<(Option<Duration>, Option<Window>)> {
    let mut read = |start| reads::read(database, read, start);
    let mut backlog = || arm::backlog(database);
    let watch = Watch {
        since,
        earlier,
        backlog: &mut backlog,
    };
    timed(planned, &mut read, Some(clock), Some(watch))
}

fn span_nanos(from: Duration, to: Duration) -> Outcome<u64> {
    let span = to.checked_sub(from).ok_or("the clock went backwards")?;
    Ok(u64::try_from(span.as_nanos())?)
}

/// The point of a run a cell is read at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    /// After a burst of writes, with no `maintain` and no wait since.
    PostBurst,
    /// On a copy of a prepared, compacted store, before anything is written to it.
    CompactedBase,
}

/// What a run has done to its store, as far as a read asks. It is told of the phases in order.
#[derive(Clone, Copy, Debug, Default)]
pub struct Done {
    written: bool,
    maintained: bool,
    burst: bool,
    read: bool,
    read_since_burst: bool,
}

impl Done {
    pub fn apply(&mut self, wrote: bool) {
        self.burst = wrote;
        if wrote {
            (self.written, self.read_since_burst) = (true, false);
        }
    }

    pub fn maintain(&mut self) {
        (self.maintained, self.burst) = (true, false);
    }

    pub fn quiesce(&mut self) {
        self.burst = false;
    }

    /// Refuses a cell that may not be read here, and otherwise counts it as read.
    pub fn read(&mut self, read: Read, observation: Observation) -> Result<(), &'static str> {
        let first = matches!(read, Read::First { .. });
        if first && self.read {
            return Err("the first read after an open is not the first of the run");
        }
        match observation {
            Observation::PostBurst => {
                if first {
                    return Err("the first read after an open has no form after a burst");
                }
                if !self.burst {
                    return Err("no burst to read after");
                }
                // The out-adjacency cells, by which the engines are compared: each is the first read after its burst.
                let gated = matches!(
                    read,
                    Read::Adjacency {
                        direction: Direction::Out,
                        ..
                    }
                );
                if gated && self.read_since_burst {
                    return Err("a gated read is not the first after its burst");
                }
            }
            Observation::CompactedBase => {
                if self.written || self.maintained {
                    return Err("a compacted base is read before anything is written to it");
                }
            }
        }
        (self.read, self.read_since_burst) = (true, true);
        Ok(())
    }
}

/// The rows that a sample's reads and then its control reads returned, and a digest of their
/// answers, one after another in that order, each by its rows in whatever order. The rows are not
/// the sample's alone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Found {
    pub rows: u64,
    pub digest: u64,
}

impl Found {
    /// Adds an answer's [`Answer::digest`].
    fn add(&mut self, (rows, sum): (u64, u64)) {
        self.rows += rows;
        self.digest = mix(mix(self.digest ^ rows) ^ sum);
    }
}

/// What is fixed of a cell's reads before the store is opened.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Planned {
    pub cell: String,
    pub starts: Vec<Start>,
    /// Reads after the sample's, outside its times.
    pub controls: Vec<Start>,
    /// The cell's own reads that warm a store up, for a cell that has them.
    pub warm_up: Vec<Start>,
    /// Of the sample's reads and then the controls.
    pub expected: Found,
}

/// Whether a warmed run makes reads of the cell's own too. The gated cells keep the warm-up every
/// run has, and a first read has none.
pub fn warms_itself(read: Read) -> bool {
    !matches!(
        read,
        Read::Adjacency {
            direction: Direction::Out,
            ..
        } | Read::First { .. }
    )
}

/// Plans `cell` on a store that holds the first `held` edges of an order. It opens no store.
pub fn plan(
    fixture: &Fixture,
    order: Order,
    held: u64,
    cell: &Cell,
    seed: u64,
) -> Outcome<Planned> {
    let starts = reads::samples(fixture, cell, seed)?;
    let expected = reads::expected(fixture, order, held, cell, &starts)?;
    let mut found = Found::default();
    for &start in starts.iter().chain(expected.controls()) {
        found.add(
            expected
                .answer(start)
                .ok_or("a start with no answer")?
                .digest(),
        );
    }
    let warm_up = match warms_itself(cell.read) {
        true => reads::warm_up_samples(fixture, cell)?,
        false => Vec::new(),
    };
    Ok(Planned {
        cell: cell.name.clone(),
        starts,
        controls: expected.controls().to_vec(),
        warm_up,
        expected: found,
    })
}

/// Makes the cell's own warm-up reads.
pub fn warm(database: &Database, read: Read, planned: &Planned) -> Outcome<()> {
    for &start in &planned.warm_up {
        reads::read(database, read, start)?;
    }
    Ok(())
}

/// Makes a cell's reads and refuses other answers than the expected. With a clock, each read of the
/// sample is timed on its own and their p99 returned.
pub fn run(
    database: &Database,
    read: Read,
    planned: &Planned,
    clock: Option<&mut dyn FnMut() -> Duration>,
) -> Outcome<Option<Duration>> {
    let mut read = |start| reads::read(database, read, start);
    Ok(timed(planned, &mut read, clock, None)?.0)
}

/// The run on whatever reads: nothing but the read lies between the two readings of the clock. A
/// window is made where there are both a clock and a watch.
fn timed(
    planned: &Planned,
    read: &mut dyn FnMut(Start) -> Outcome<Answer>,
    mut clock: Option<&mut dyn FnMut() -> Duration>,
    mut watch: Option<Watch<'_>>,
) -> Outcome<(Option<Duration>, Option<Window>)> {
    let held = if clock.is_some() {
        planned.starts.len()
    } else {
        0
    };
    let count = planned.starts.len() as u64;
    let mut latencies = Vec::with_capacity(held);
    let mut found = Found::default();
    let mut window = watch.is_some().then(|| Window {
        note: BACKLOG_NOTE.into(),
        starts_nanos: Vec::with_capacity(held),
        latencies_nanos: Vec::new(),
        rows: Vec::with_capacity(held),
        backlog: Vec::new(),
        earlier_nanos: watch.as_ref().map_or(0, |watch| watch.earlier),
        pauses_nanos: 0,
        window_nanos: 0,
        pauses_over_share: false,
    });
    let reading = |after, clock: &mut dyn FnMut() -> Duration, watch: &mut Watch<'_>| {
        let began = clock();
        let figures = (watch.backlog)();
        let nanos = span_nanos(began, clock())?;
        Outcome::Ok(Reading {
            after,
            nanos,
            figures,
        })
    };
    for (at, &start) in (0..).zip(&planned.starts) {
        if let (Some(window), Some(clock), Some(watch)) = (&mut window, &mut clock, &mut watch) {
            if at % step(count) == 0 {
                window.backlog.push(reading(at, &mut **clock, watch)?);
            }
        }
        let began = clock.as_mut().map(|clock| clock());
        let answer = read(start)?;
        let ended = clock.as_mut().map(|clock| clock());
        // Once, outside the read's time.
        let digest = answer.digest();
        if let (Some(ended), Some(began)) = (ended, began) {
            let taken = ended.checked_sub(began);
            latencies.push(taken.ok_or("the clock went backwards")?);
            if let (Some(window), Some(watch)) = (&mut window, &watch) {
                window.starts_nanos.push(span_nanos(watch.since, began)?);
                window.rows.push(digest.0);
            }
        }
        found.add(digest);
    }
    if let (Some(window), Some(clock), Some(watch)) = (&mut window, &mut clock, &mut watch) {
        window.backlog.push(reading(count, &mut **clock, watch)?);
        for taken in &latencies {
            let nanos = u64::try_from(taken.as_nanos())?;
            window.latencies_nanos.push(nanos);
        }
        (
            window.pauses_nanos,
            window.window_nanos,
            window.pauses_over_share,
        ) = window.shares(count);
    }
    for &start in &planned.controls {
        found.add(read(start)?.digest());
    }
    if found != planned.expected {
        return Err(format!("{}: other answers than expected", planned.cell).into());
    }
    Ok((p99(latencies), window))
}

/// The nearest-rank 99th percentile.
fn p99(mut latencies: Vec<Duration>) -> Option<Duration> {
    latencies.sort_unstable();
    let rank = (latencies.len() * 99).div_ceil(100);
    latencies.get(rank.checked_sub(1)?).copied()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use grax_core::EdgeId;

    use super::{
        super::{
            drive::WritePath,
            fixture::{tests::made, Shape},
            fixture_store::{append, load},
            settings::Requested,
            tests::Scratch,
        },
        *,
    };
    use crate::arm;

    /// The tiny table with samples short enough to run.
    fn short_cells(fixture: &Fixture) -> Vec<Cell> {
        let mut cells = reads::cells(fixture);
        for cell in &mut cells {
            cell.count = cell.count.min(12);
        }
        cells
    }

    fn named(cells: &[Cell], name: &str) -> Cell {
        cells.iter().find(|cell| cell.name == name).unwrap().clone()
    }

    #[test]
    fn every_cell_finds_what_was_planned_in_both_orders_and_as_handed_over() {
        let fixture = made(Shape::tiny());
        for (order, name) in [
            (Order::Complete, "phase-complete"),
            (Order::Burst, "phase-burst"),
        ] {
            let scratch = Scratch::new(name);
            let path = scratch.0.join("store");
            let database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
            load(&database, &fixture, order, 16).unwrap();
            if order == Order::Burst {
                let burst = fixture.base_edges(order)..fixture.edges(order);
                append(&database, &fixture, order, burst, 7, WritePath::Ingest).unwrap();
            }
            let held = fixture.edges(order);
            for cell in short_cells(&fixture) {
                let planned = plan(&fixture, order, held, &cell, 7).unwrap();
                // As the process that runs is handed it.
                let text = serde_json::to_string(&planned).unwrap();
                let planned: Planned = serde_json::from_str(&text).unwrap();
                warm(&database, cell.read, &planned).unwrap();
                let p99 = run(&database, cell.read, &planned, None).unwrap();
                assert_eq!(p99, None, "{}", cell.name);
                assert!(planned.expected.rows > 0 || cell.name == "point-miss");
            }
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
        }
    }

    #[test]
    fn an_answer_with_a_row_changed_missing_or_more_has_another_digest() {
        let rows = |rows: &[(u64, u32, u64)]| Answer::Edges(rows.to_vec()).digest();
        let right = rows(&[(1, 2, 3), (4, 5, 6)]);
        assert_eq!(rows(&[(4, 5, 6), (1, 2, 3)]), right);
        for wrong in [
            rows(&[(1, 2, 3)]),
            rows(&[(1, 2, 3), (4, 5, 6), (4, 5, 6)]),
            rows(&[(9, 2, 3), (4, 5, 6)]),
            rows(&[(1, 9, 3), (4, 5, 6)]),
            rows(&[(1, 2, 9), (4, 5, 6)]),
            // Two rows with their words exchanged between them.
            rows(&[(1, 2, 6), (4, 5, 3)]),
        ] {
            assert_ne!(wrong, right);
        }
        // A row twice is not nothing.
        assert_ne!(rows(&[(1, 2, 3), (1, 2, 3)]), rows(&[(4, 5, 6), (4, 5, 6)]));
        // Each store form is the expected form's digest, and the words are in their places.
        let out = Answer::Out(vec![(
            EdgeId(1),
            grax_core::NodeId(3),
            grax_core::RelTypeId(2),
        )]);
        let inward = Answer::In(vec![(1, 3, 2)]);
        assert_eq!(out.digest(), rows(&[(1, 2, 3)]));
        assert_eq!(inward.digest(), rows(&[(1, 2, 3)]));
        assert_ne!(
            Answer::Nodes(vec![1]).digest(),
            Answer::Nodes(vec![2]).digest()
        );
        assert_ne!(Answer::Degree(0).digest(), Answer::Degree(1).digest());
        let paths = |path| Answer::Paths(vec![path]).digest();
        assert_ne!(paths((1, 2, 3)), paths((2, 1, 3)));
        let node = |label| {
            let props = grax_core::PropMap::new();
            Answer::Node(Some((vec![grax_core::LabelId(label)], props))).digest()
        };
        assert_ne!(node(0), node(1));
        assert_ne!(Answer::Node(None).digest(), node(0));
    }

    #[test]
    fn answers_in_another_order_of_reads_have_another_digest() {
        let of = |answers: &[u64]| {
            let mut found = Found::default();
            for &node in answers {
                found.add(Answer::Nodes(vec![node]).digest());
            }
            found
        };
        assert_ne!(of(&[1, 2]), of(&[2, 1]));
        assert_eq!(of(&[1, 2]).rows, 2);
    }

    #[test]
    fn each_read_is_timed_alone_and_the_controls_are_not() {
        let fixture = made(Shape::tiny());
        let mut cell = named(&short_cells(&fixture), "point-miss");
        cell.count = 3;
        let held = fixture.edges(Order::Complete);
        let planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        assert_eq!((planned.starts.len(), planned.controls.len()), (3, 3));

        let answers =
            reads::expected(&fixture, Order::Complete, held, &cell, &planned.starts).unwrap();
        let steps = RefCell::new(Vec::new());
        // Read n takes n milliseconds: the clock is moved by the reads alone.
        let now = RefCell::new(Duration::ZERO);
        let made = RefCell::new(0);
        let mut read = |start| {
            steps.borrow_mut().push("read");
            *made.borrow_mut() += 1;
            *now.borrow_mut() += Duration::from_millis(*made.borrow());
            Ok(answers.answer(start).unwrap().clone())
        };
        let mut clock = || {
            steps.borrow_mut().push("clock");
            *now.borrow()
        };
        let (p99, window) = timed(&planned, &mut read, Some(&mut clock), None).unwrap();
        assert_eq!((p99, window), (Some(Duration::from_millis(3)), None));
        let mut wanted = ["clock", "read", "clock"].repeat(3);
        wanted.extend(["read"; 3]);
        assert_eq!(*steps.borrow(), wanted);
    }

    #[test]
    fn the_backlog_is_read_at_fixed_positions_the_first_and_last_included() {
        let at = |count| positions(count).collect::<Vec<_>>();
        assert_eq!(at(3), [0, 1, 2, 3]);
        assert_eq!(at(199).len(), 200);
        assert_eq!(at(250), (0..=250).step_by(2).collect::<Vec<_>>());
        assert_eq!(at(251).last_chunk(), Some(&[250, 251]));
        assert_eq!(at(10_000).len(), 101);
    }

    /// A reading as this build's engine gives it.
    fn planted_backlog() -> Figures {
        let figure = match arm::ARM {
            "rocksdb" => record::Figure::Measured { value: 0 },
            _ => record::Figure::Inapplicable {
                reason: "no such reading".into(),
            },
        };
        record::BACKLOG_FIGURES
            .map(|name| (name.to_owned(), figure.clone()))
            .into()
    }

    /// A window of `count` misses of a millisecond each, the gap seven, every reading of the
    /// backlog taking `pause`.
    fn window_of(count: u64, pause: Duration, earlier: u64) -> (Window, u64) {
        let fixture = made(Shape::tiny());
        let mut cell = named(&short_cells(&fixture), "point-miss");
        cell.count = count;
        let held = fixture.edges(Order::Complete);
        let planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        let answers =
            reads::expected(&fixture, Order::Complete, held, &cell, &planned.starts).unwrap();
        // The commit returned at 93 ms, and the reads are begun at 100.
        let now = RefCell::new(Duration::from_millis(100));
        let mut read = |start| {
            *now.borrow_mut() += Duration::from_millis(1);
            Ok(answers.answer(start).unwrap().clone())
        };
        let mut clock = || *now.borrow();
        let mut backlog = || {
            *now.borrow_mut() += pause;
            planted_backlog()
        };
        let watch = Watch {
            since: Duration::from_millis(93),
            earlier,
            backlog: &mut backlog,
        };
        let (p99, window) = timed(&planned, &mut read, Some(&mut clock), Some(watch)).unwrap();
        let p99 = u64::try_from(p99.unwrap().as_nanos()).unwrap();
        (window.unwrap(), p99)
    }

    #[test]
    fn a_window_holds_each_read_and_says_when_its_pauses_are_more_than_a_hundredth() {
        const MS: u64 = 1_000_000;
        let (window, p99) = window_of(3, Duration::from_millis(2), 0);
        assert_eq!(window.starts_nanos, [9, 12, 15].map(|at| at * MS));
        assert_eq!(window.latencies_nanos, [MS; 3]);
        assert_eq!(window.rows, [0; 3]);
        let after: Vec<_> = window.backlog.iter().map(|r| (r.after, r.nanos)).collect();
        assert_eq!(after, [0, 1, 2, 3].map(|at| (at, 2 * MS)));
        // The last reading delays no read.
        assert_eq!(
            (window.pauses_nanos, window.window_nanos),
            (6 * MS, 16 * MS)
        );
        assert!(window.pauses_over_share);
        window.check(3, 7 * MS, p99, 0, 0, arm::ARM).unwrap();

        // 200 reads, a reading after every second: a hundred pauses in a window of 200 ms of
        // reads and 7 ms of gap. 20 us each is 2 ms, under a hundredth of 209; 30 us is over.
        let (under, _) = window_of(200, Duration::from_micros(20), 0);
        assert_eq!((under.pauses_nanos, under.window_nanos), (2 * MS, 209 * MS));
        assert!(!under.pauses_over_share);
        assert!(
            window_of(200, Duration::from_micros(30), 0)
                .0
                .pauses_over_share
        );
        // Exactly a hundredth is not more than it.
        let mut at = under.clone();
        at.window_nanos = 100;
        at.starts_nanos[199] = 99;
        at.latencies_nanos[199] = 1;
        at.backlog.iter_mut().for_each(|reading| reading.nanos = 0);
        at.backlog[0].nanos = 1;
        assert_eq!(at.shares(200), (1, 100, false));
        at.backlog[0].nanos = 2;
        assert_eq!(at.shares(200), (2, 100, true));
    }

    #[test]
    fn a_second_cell_s_pauses_hold_every_reading_of_the_first() {
        const MS: u64 = 1_000_000;
        let (first, _) = window_of(3, Duration::from_millis(2), 0);
        // The first cell's four readings, its last among them: each delays the second's reads.
        assert_eq!(first.reading_nanos(), 8 * MS);
        let (second, p99) = window_of(3, Duration::from_millis(2), first.reading_nanos());
        assert_eq!(
            (second.earlier_nanos, second.pauses_nanos),
            (8 * MS, 14 * MS)
        );
        second.check(3, 7 * MS, p99, 0, 8 * MS, arm::ARM).unwrap();
        assert!(second.check(3, 7 * MS, p99, 0, 0, arm::ARM).is_err());
        let mut forgot = second.clone();
        (forgot.earlier_nanos, forgot.pauses_nanos) = (0, 6 * MS);
        assert!(forgot.check(3, 7 * MS, p99, 0, 8 * MS, arm::ARM).is_err());
    }

    #[test]
    fn a_window_no_run_could_have_made_is_refused() {
        let (window, p99) = window_of(3, Duration::from_millis(2), 0);
        let gap = 7_000_000;
        let changed: [fn(&mut Window); 11] = [
            |w| w.note.clear(),
            |w| w.rows.truncate(2),
            |w| w.backlog.truncate(3),
            |w| {
                w.backlog.remove(1);
            },
            |w| w.backlog[1].figures.clear(),
            // After the gap, and inside the first reading.
            |w| w.starts_nanos[0] = 8_000_000,
            // Inside the reading before it.
            |w| w.starts_nanos[1] -= 1,
            |w| w.rows[0] = 1,
            |w| w.pauses_nanos -= 1,
            |w| w.pauses_over_share = false,
            |w| w.latencies_nanos[1] = 2_000_000,
        ];
        for (at, change) in changed.into_iter().enumerate() {
            let mut wrong = window.clone();
            change(&mut wrong);
            assert!(wrong.check(3, gap, p99, 0, 0, arm::ARM).is_err(), "{at}");
        }
        assert!(window.check(3, gap, p99 + 1, 0, 0, arm::ARM).is_err());
    }

    #[test]
    fn another_answer_than_the_planned_is_refused_and_a_control_counts() {
        let fixture = made(Shape::tiny());
        let cells = short_cells(&fixture);
        let held = fixture.edges(Order::Complete);
        let scratch = Scratch::new("phase-refused");
        let path = scratch.0.join("store");
        let database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
        load(&database, &fixture, Order::Complete, 16).unwrap();
        let refused = |cell: &Cell, planned: &Planned| {
            let said = run(&database, cell.read, planned, None).unwrap_err();
            assert_eq!(
                said.to_string(),
                format!("{}: other answers than expected", cell.name)
            );
        };
        let cell = named(&cells, "out-3");
        let mut planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        run(&database, cell.read, &planned, None).unwrap();
        planned.expected.rows += 1;
        refused(&cell, &planned);
        planned.expected.rows -= 1;
        planned.expected.digest ^= 1;
        refused(&cell, &planned);

        let cell = named(&cells, "point-miss");
        let planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        run(&database, cell.read, &planned, None).unwrap();
        // With the control's edge gone, every miss still finds nothing.
        let Start::Present(node, _) = planned.controls[0] else {
            panic!("{:?}", planned.controls);
        };
        let edge = database.out_neighbors(grax_core::NodeId(node)).unwrap()[0].0;
        database.delete_edge(edge).unwrap();
        refused(&cell, &planned);
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_cell_warms_up_with_its_own_reads_unless_it_is_gated_or_first() {
        let fixture = made(Shape::tiny());
        let held = fixture.edges(Order::Complete);
        for cell in short_cells(&fixture) {
            let planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
            let without = cell.name.starts_with("out-") || cell.name == "first-read";
            assert_eq!(planned.warm_up.is_empty(), without, "{}", cell.name);
            if !without {
                assert_eq!(planned.warm_up.len(), planned.starts.len());
                assert_eq!(
                    planned.warm_up,
                    reads::warm_up_samples(&fixture, &cell).unwrap()
                );
            }
        }
        let cell = named(&short_cells(&fixture), "point-hit");
        let planned = plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        assert_ne!(planned.warm_up, planned.starts);
    }

    #[test]
    fn a_cell_is_refused_where_it_may_not_be_read() {
        use Observation::{CompactedBase, PostBurst};
        let out = Read::Adjacency {
            degree: 1,
            direction: Direction::Out,
        };
        let inward = Read::Adjacency {
            degree: 1,
            direction: Direction::In,
        };
        let first = Read::First { degree: 1 };
        let burst = || {
            let mut done = Done::default();
            done.apply(true);
            done
        };

        // The gated read first, then any number of reported ones.
        let mut done = burst();
        done.read(out, PostBurst).unwrap();
        done.read(inward, PostBurst).unwrap();
        done.read(Read::NodeHit, PostBurst).unwrap();
        assert!(done.read(out, PostBurst).is_err());
        // A new burst makes it the first again.
        done.apply(true);
        done.read(out, PostBurst).unwrap();
        let mut done = burst();
        done.read(inward, PostBurst).unwrap();
        assert!(done.read(out, PostBurst).is_err());

        assert!(Done::default().read(out, PostBurst).is_err());
        assert!(burst().read(first, PostBurst).is_err());
        let mut empty = Done::default();
        empty.apply(false);
        assert!(empty.read(out, PostBurst).is_err());
        empty.read(out, CompactedBase).unwrap();
        for end in [Done::maintain, Done::quiesce] {
            let mut done = burst();
            end(&mut done);
            assert!(done.read(out, PostBurst).is_err());
        }

        assert!(burst().read(out, CompactedBase).is_err());
        let mut maintained = Done::default();
        maintained.maintain();
        assert!(maintained.read(out, CompactedBase).is_err());
        let mut waited = Done::default();
        waited.quiesce();
        waited.read(first, CompactedBase).unwrap();
        waited.read(out, CompactedBase).unwrap();
        assert!(waited.read(first, CompactedBase).is_err());
    }
}
