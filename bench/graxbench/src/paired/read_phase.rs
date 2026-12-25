//! One cell's reads in a run: where in the run they may be made, what they must find, known before
//! the store is read, and reading them with each read timed alone.

use std::time::Duration;

use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    fixture::{Direction, Fixture, Order},
    reads::{self, Answer, Cell, Read, Start},
    second::mix::mix,
    Outcome,
};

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
                // The cells that row d is judged by.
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
    fn add(&mut self, answer: &Answer) {
        let (rows, sum) = answer.digest();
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
        found.add(expected.answer(start).ok_or("a start with no answer")?);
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
    timed(planned, &mut read, clock)
}

/// The run on whatever reads: nothing but the read lies between the two readings of the clock.
fn timed(
    planned: &Planned,
    read: &mut dyn FnMut(Start) -> Outcome<Answer>,
    mut clock: Option<&mut dyn FnMut() -> Duration>,
) -> Outcome<Option<Duration>> {
    let held = if clock.is_some() {
        planned.starts.len()
    } else {
        0
    };
    let mut latencies = Vec::with_capacity(held);
    let mut found = Found::default();
    for &start in &planned.starts {
        let began = clock.as_mut().map(|clock| clock());
        let answer = read(start)?;
        if let (Some(clock), Some(began)) = (clock.as_mut(), began) {
            let taken = clock().checked_sub(began);
            latencies.push(taken.ok_or("the clock went backwards")?);
        }
        found.add(&answer);
    }
    for &start in &planned.controls {
        found.add(&read(start)?);
    }
    if found != planned.expected {
        return Err(format!("{}: other answers than expected", planned.cell).into());
    }
    Ok(p99(latencies))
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
                found.add(&Answer::Nodes(vec![node]));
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
        let p99 = timed(&planned, &mut read, Some(&mut clock)).unwrap();
        assert_eq!(p99, Some(Duration::from_millis(3)));
        let mut wanted = ["clock", "read", "clock"].repeat(3);
        wanted.extend(["read"; 3]);
        assert_eq!(*steps.borrow(), wanted);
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
