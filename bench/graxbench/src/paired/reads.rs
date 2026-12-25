//! The read cells: what each one reads, from where, and what it must find. The same source in
//! both builds.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
};

use grax_core::{EdgeId, LabelId, NodeId, PropMap, RelTypeId, Value};
use grax_index::{label_seek, prop_seek, IndexKey, Predicate};
use grax_storage::{Database, TopologyReadProduct, TraversalScanProduct};
use serde::{Deserialize, Serialize};

#[cfg(test)]
use super::fixture_store::same;
use super::{
    fixture::{permute, Direction, Fixture, InSide, Order, Rows},
    fixture_store::{node_row, LABEL, VALUE},
    lookup::check_sample,
    observe::WARM_UP_SEED,
    second::{mix::mix, RELATION_TYPES},
    Outcome,
};

/// How many matches a range asks for.
const RANGE_MATCHES: u64 = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    Adjacency {
        degree: u64,
        direction: Direction,
    },
    /// Out and out again, from the nodes of a degree that point at each other.
    TwoHop {
        degree: u64,
    },
    NodeHit,
    /// The count of a relationship type that a node of this degree has no edge of: a key that is
    /// not there, inside the range of the keys that are.
    AbsentType {
        degree: u64,
    },
    LabelScan,
    IndexEquality,
    /// This many consecutive values.
    IndexRange {
        values: u64,
    },
    FullScan,
    /// One out-adjacency, as the first read after an open.
    First {
        degree: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    pub name: String,
    pub read: Read,
    /// How many reads a sample holds.
    pub count: u64,
}

/// Every cell the fixture has nodes for.
pub fn cells(fixture: &Fixture) -> Vec<Cell> {
    let cell = |name: &str, read, count| Cell {
        name: name.to_owned(),
        read,
        count,
    };
    let mut cells = Vec::new();
    for (way, direction) in [("out", Direction::Out), ("in", Direction::In)] {
        for group in fixture.groups() {
            let degree = group.degree;
            let count = match degree {
                0..=100 => 10_000,
                101..=10_000 => 1_000,
                _ => 100,
            };
            let read = Read::Adjacency { degree, direction };
            cells.push(cell(&format!("{way}-{degree}"), read, count));
        }
    }
    cells.push(cell("point-hit", Read::NodeHit, 10_000));
    if let Some(degree) = fixture.groups().iter().map(|group| group.degree).min() {
        cells.push(cell("point-miss", Read::AbsentType { degree }, 10_000));
    }
    for group in fixture.groups() {
        if matches!(group.in_side, InSide::Among) {
            let degree = group.degree;
            cells.push(cell("two-hop", Read::TwoHop { degree }, 10_000));
        }
    }
    let values = (RANGE_MATCHES / fixture.per_value()).clamp(1, fixture.values());
    cells.push(cell("label-scan", Read::LabelScan, 100));
    cells.push(cell("index-equality", Read::IndexEquality, 1_000));
    cells.push(cell("index-range", Read::IndexRange { values }, 100));
    cells.push(cell("full-scan", Read::FullScan, 3));
    let paired = fixture
        .groups()
        .iter()
        .filter(|group| matches!(group.in_side, InSide::Paired));
    if let Some(degree) = paired.map(|group| group.degree).max() {
        cells.push(cell("first-read", Read::First { degree }, 1));
    }
    cells
}

/// What one read starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Start {
    Node(u64),
    /// A node and a relationship type it has no edge of.
    Absent(u64, u32),
    /// A node and a type it has: the control read of a miss, which no sample holds.
    Present(u64, u32),
    /// The first and the last value asked for.
    Values(i64, i64),
    All,
}

/// `count` of the numbers below `n`: every one once, in a seeded order, before any repeats.
fn draws(seed: u64, n: u64, count: u64) -> impl Iterator<Item = u64> {
    (0..count).map(move |at| permute(mix(seed ^ (at / n)), n, at % n))
}

/// The starts of a cell's reads, in the order they are made.
pub fn samples(fixture: &Fixture, cell: &Cell, seed: u64) -> Outcome<Vec<Start>> {
    check_sample(seed, cell.count)?;
    drawn(fixture, cell, seed)
}

/// The starts of the reads that warm a store up for a cell: as many, drawn with the warm-up's seed,
/// which no measured sample may use.
pub fn warm_up_samples(fixture: &Fixture, cell: &Cell) -> Outcome<Vec<Start>> {
    drawn(fixture, cell, WARM_UP_SEED)
}

fn drawn(fixture: &Fixture, cell: &Cell, seed: u64) -> Outcome<Vec<Start>> {
    let count = cell.count;
    let planted = |degree, direction| -> Outcome<Vec<Start>> {
        let nodes: Vec<u64> = fixture.planted(degree, direction).collect();
        if nodes.is_empty() {
            return Err(format!("no node of degree {degree} is planted").into());
        }
        Ok(draws(seed, nodes.len() as u64, count)
            .map(|at| Start::Node(nodes[at as usize]))
            .collect())
    };
    let nodes = fixture.nodes();
    let values = |width: u64| {
        let starts = fixture.values() - width + 1;
        draws(seed, starts, count)
            .map(|first| Start::Values(first as i64, (first + width - 1) as i64))
            .collect()
    };
    Ok(match cell.read {
        Read::Adjacency { degree, direction } => planted(degree, direction)?,
        Read::TwoHop { degree } | Read::First { degree } => planted(degree, Direction::Out)?,
        Read::NodeHit => draws(seed, nodes, count).map(Start::Node).collect(),
        Read::AbsentType { degree } => without(fixture, seed, degree, count)?,
        Read::IndexEquality => values(1),
        Read::IndexRange { values: width } => {
            if width == 0 || width > fixture.values() {
                return Err("a range of no values, or of more than there are".into());
            }
            values(width)
        }
        Read::LabelScan | Read::FullScan => vec![Start::All; usize::try_from(count)?],
    })
}

/// A key of the degree family, in the order the stores hold them: node, direction, type.
type DegreeKey = (u64, u8, u64);

/// What the degree family of a store holds, as far as a miss needs it.
#[derive(Debug)]
struct Stored {
    types: BTreeSet<u64>,
    first: DegreeKey,
    last: DegreeKey,
}

impl Stored {
    fn new(fixture: &Fixture, order: Order, held: u64) -> Outcome<Self> {
        let mut types = BTreeSet::new();
        let (mut first, mut last) = ((u64::MAX, u8::MAX, u64::MAX), (0, 0, 0));
        for id in 0..held {
            let edge = fixture.edge(order, id).ok_or("an edge past the order")?;
            types.insert(edge.relation);
            for key in [(edge.src, 0, edge.relation), (edge.dst, 1, edge.relation)] {
                first = first.min(key);
                last = last.max(key);
            }
        }
        Ok(Stored { types, first, last })
    }

    /// Refuses a miss that is not one among stored keys: a type no edge has, or an out-count
    /// whose key would lie before the first or past the last.
    fn around(&self, node: u64, relation: u64) -> Outcome<()> {
        if !self.types.contains(&relation) {
            return Err("a miss on a type no edge has".into());
        }
        let key = (node, 0, relation);
        if key <= self.first || key >= self.last {
            return Err("a miss outside the stored keys".into());
        }
        Ok(())
    }
}

/// Starts at nodes of a degree, each with a type that it has an edge of in neither order and that
/// makes a miss in both, so that one sample serves a store of either.
fn without(fixture: &Fixture, seed: u64, degree: u64, count: u64) -> Outcome<Vec<Start>> {
    let nodes: BTreeSet<u64> = fixture.planted(degree, Direction::Out).collect();
    let mut held: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut stored = Vec::new();
    for order in [Order::Complete, Order::Burst] {
        let rows = fixture.adjacency(order, fixture.edges(order), Direction::Out, &nodes)?;
        for (node, rows) in rows {
            held.entry(node)
                .or_default()
                .extend(rows.iter().map(|row| row.1));
        }
        stored.push(Stored::new(fixture, order, fixture.edges(order))?);
    }
    let missing: Vec<(u64, u64)> = nodes
        .iter()
        .filter_map(|&node| {
            let first = mix(seed ^ node);
            let relation = (0..RELATION_TYPES)
                .map(|step| first.wrapping_add(step) % RELATION_TYPES)
                .find(|&relation| {
                    !held.get(&node).is_some_and(|held| held.contains(&relation))
                        && stored.iter().all(|in_| in_.around(node, relation).is_ok())
                })?;
            Some((node, relation))
        })
        .collect();
    if missing.is_empty() {
        return Err("no node has a type to miss".into());
    }
    draws(seed, missing.len() as u64, count)
        .map(|at| {
            let (node, relation) = missing[at as usize];
            Ok(Start::Absent(node, u32::try_from(relation)?))
        })
        .collect()
}

/// What one read returned.
#[derive(Clone, Debug)]
pub enum Answer {
    /// What is expected of one node: `(edge, relationship type, other end)`.
    Edges(Vec<(u64, u32, u64)>),
    /// The rows of an out read and of an in read as the store gave them, so that a timed read
    /// does not hold their conversion.
    Out(Vec<(EdgeId, NodeId, RelTypeId)>),
    In(Vec<(u64, u64, u32)>),
    Degree(u64),
    /// `(first edge, second edge, end node)`.
    Paths(Vec<(u64, u64, u64)>),
    Node(Option<(Vec<LabelId>, PropMap)>),
    Nodes(Vec<u64>),
}

impl Answer {
    fn rows(&self) -> u64 {
        match self {
            Answer::Edges(rows) => rows.len() as u64,
            Answer::Out(rows) => rows.len() as u64,
            Answer::In(rows) => rows.len() as u64,
            Answer::Degree(degree) => *degree,
            Answer::Paths(rows) => rows.len() as u64,
            Answer::Node(node) => u64::from(node.is_some()),
            Answer::Nodes(nodes) => nodes.len() as u64,
        }
    }

    /// The rows, and the sum of each row's mixed words: the same in whatever order the rows come,
    /// and the same for an answer as expected as for the store's own form of it.
    pub fn digest(&self) -> (u64, u64) {
        fn row(words: impl IntoIterator<Item = u64>) -> u64 {
            words.into_iter().fold(0, |held, word| mix(held ^ word))
        }
        fn sum(rows: impl Iterator<Item = u64>) -> u64 {
            rows.fold(0, u64::wrapping_add)
        }
        let sum = match self {
            Answer::Edges(rows) => sum(rows.iter().map(|&(e, ty, to)| row([e, ty.into(), to]))),
            Answer::Out(rows) => sum(rows
                .iter()
                .map(|&(edge, to, ty)| row([edge.0, ty.0.into(), to.0]))),
            Answer::In(rows) => sum(rows
                .iter()
                .map(|&(edge, from, ty)| row([edge, ty.into(), from]))),
            // The degree is the number of rows, and there is nothing else to it.
            Answer::Degree(_) => 0,
            Answer::Paths(rows) => sum(rows.iter().map(|&(a, b, c)| row([a, b, c]))),
            // A property value has no number of its own, so the row is read by its debug form.
            Answer::Node(node) => node.iter().fold(0, |_, (labels, props)| {
                row(format!("{labels:?}{props:?}").bytes().map(u64::from))
            }),
            Answer::Nodes(nodes) => sum(nodes.iter().map(|&node| row([node]))),
        };
        (self.rows(), sum)
    }

    /// Whether `found` holds these rows, in whatever order, each as often.
    #[cfg(test)]
    fn matches(&self, found: Answer) -> bool {
        fn sorted<T: Ord>(mut rows: Vec<T>) -> Vec<T> {
            rows.sort_unstable();
            rows
        }
        match (self, found) {
            (Answer::Edges(expected), Answer::Out(found)) => {
                let found = found.into_iter();
                let found = found.map(|(edge, other, relation)| (edge.0, relation.0, other.0));
                sorted(found.collect()) == *expected
            }
            (Answer::Edges(expected), Answer::In(found)) => {
                let found = found.into_iter();
                let found = found.map(|(edge, other, relation)| (edge, relation, other));
                sorted(found.collect()) == *expected
            }
            (Answer::Degree(expected), Answer::Degree(found)) => found == *expected,
            (Answer::Paths(expected), Answer::Paths(found)) => sorted(found) == *expected,
            (Answer::Nodes(expected), Answer::Nodes(found)) => sorted(found) == *expected,
            (Answer::Node(None), Answer::Node(None)) => true,
            (Answer::Node(Some(expected)), Answer::Node(Some(found))) => {
                found.0 == expected.0 && same(&found.1, &expected.1)
            }
            _ => false,
        }
    }
}

/// One read of a cell. It does no more than read and collect.
pub fn read(database: &Database, read: Read, start: Start) -> Outcome<Answer> {
    let key = IndexKey {
        label: LABEL,
        prop: VALUE,
    };
    let seek = |predicate| -> Outcome<Answer> {
        let view = database.snapshot_read()?;
        let found = prop_seek(&view, key, &predicate, None)?.ok_or("the index is not online")?;
        Ok(Answer::Nodes(
            found
                .map(|id| id.map(|id| id.0))
                .collect::<Result<_, _>>()?,
        ))
    };
    match (read, start) {
        (
            Read::Adjacency {
                direction: Direction::Out,
                ..
            }
            | Read::First { .. },
            Start::Node(node),
        ) => Ok(Answer::Out(database.out_neighbors(NodeId(node))?)),
        (Read::Adjacency { .. }, Start::Node(node)) => {
            let view = database.snapshot_read()?;
            let found = view
                .in_cursor(node, None, None)?
                .collect::<Result<_, _>>()?;
            Ok(Answer::In(found))
        }
        (Read::TwoHop { .. }, Start::Node(node)) => {
            let view = database.snapshot_read()?;
            let mut paths = Vec::new();
            for first in view.out_cursor(node, None, None)? {
                let (first, middle, _) = first?;
                for second in view.out_cursor(middle, None, None)? {
                    let (second, end, _) = second?;
                    paths.push((first, second, end));
                }
            }
            Ok(Answer::Paths(paths))
        }
        (
            Read::AbsentType { .. },
            Start::Absent(node, relation) | Start::Present(node, relation),
        ) => {
            let degree = database.degree(NodeId(node), 0, RelTypeId(relation))?;
            Ok(Answer::Degree(degree))
        }
        (Read::NodeHit, Start::Node(node)) => Ok(Answer::Node(
            database
                .node(NodeId(node))?
                .map(|row| (row.labels, row.props)),
        )),
        (Read::LabelScan, Start::All) => {
            let view = database.snapshot_read()?;
            let found = label_seek(&view, LABEL, None)?
                .map(|id| id.map(|id| id.0))
                .collect::<Result<_, _>>()?;
            Ok(Answer::Nodes(found))
        }
        (Read::IndexEquality, Start::Values(value, _)) => seek(Predicate::Eq(Value::Int(value))),
        (Read::IndexRange { .. }, Start::Values(first, last)) => seek(Predicate::Range {
            lo: Bound::Included(Value::Int(first)),
            hi: Bound::Included(Value::Int(last)),
        }),
        (Read::FullScan, Start::All) => {
            let view = database.snapshot_read()?;
            let found = view.all_nodes_cursor(None)?.collect::<Result<_, _>>()?;
            Ok(Answer::Nodes(found))
        }
        _ => Err("not a start of this read".into()),
    }
}

/// What a sample must find, one answer to a start.
pub struct Expected {
    #[cfg(test)]
    cell: String,
    answers: BTreeMap<Start, Answer>,
    /// Reads made after a sample's, to show that its misses asked the right node and way.
    controls: Vec<Start>,
}

impl Expected {
    pub fn answer(&self, start: Start) -> Option<&Answer> {
        self.answers.get(&start)
    }

    /// The reads made after a sample's.
    pub fn controls(&self) -> &[Start] {
        &self.controls
    }

    #[cfg(test)]
    pub fn check(&self, start: Start, found: Answer) -> Outcome<()> {
        let expected = self.answers.get(&start);
        if expected.is_some_and(|expected| expected.matches(found)) {
            Ok(())
        } else {
            Err(format!("{}: other rows than expected from {start:?}", self.cell).into())
        }
    }
}

/// The rows of each of `nodes` one way, which must be `degree` to a node.
fn planted_rows(
    fixture: &Fixture,
    (order, held): (Order, u64),
    direction: Direction,
    nodes: &BTreeSet<u64>,
    degree: u64,
) -> Outcome<Rows> {
    let rows = fixture.adjacency(order, held, direction, nodes)?;
    let held_by = |node| rows.get(node).map_or(0, |rows| rows.len() as u64);
    if let Some(node) = nodes.iter().find(|&node| held_by(node) != degree) {
        let found = held_by(node);
        return Err(format!("node {node} has {found} edges here, not {degree}").into());
    }
    Ok(rows)
}

/// What the reads of `samples` must find in a store holding the first `held` edges of an order.
pub fn expected(
    fixture: &Fixture,
    order: Order,
    held: u64,
    cell: &Cell,
    samples: &[Start],
) -> Outcome<Expected> {
    let starts: BTreeSet<Start> = samples.iter().copied().collect();
    let nodes: BTreeSet<u64> = starts
        .iter()
        .filter_map(|start| match start {
            Start::Node(node) | Start::Absent(node, _) => Some(*node),
            _ => None,
        })
        .collect();
    let at = (order, held);
    let edges = |rows: &[(u64, u64, u64)]| -> Outcome<Answer> {
        let mut edges = rows
            .iter()
            .map(|&(edge, relation, other)| Ok((edge, u32::try_from(relation)?, other)))
            .collect::<Outcome<Vec<_>>>()?;
        edges.sort_unstable();
        Ok(Answer::Edges(edges))
    };
    let value = |id| fixture.node(id).and_then(|node| node.value);
    let holding = |wanted: &dyn Fn(u64) -> bool| {
        Answer::Nodes((0..fixture.nodes()).filter(|&id| wanted(id)).collect())
    };

    let mut answers = BTreeMap::new();
    let mut controls = Vec::new();
    match cell.read {
        Read::Adjacency { degree, direction } => {
            let rows = planted_rows(fixture, at, direction, &nodes, degree)?;
            for (node, rows) in rows {
                answers.insert(Start::Node(node), edges(&rows)?);
            }
        }
        Read::First { degree } => {
            let rows = planted_rows(fixture, at, Direction::Out, &nodes, degree)?;
            for (node, rows) in rows {
                answers.insert(Start::Node(node), edges(&rows)?);
            }
        }
        Read::TwoHop { degree } => {
            let first = planted_rows(fixture, at, Direction::Out, &nodes, degree)?;
            let middles = first.values().flatten().map(|row| row.2).collect();
            let second = planted_rows(fixture, at, Direction::Out, &middles, degree)?;
            for (node, rows) in &first {
                let mut paths: Vec<_> = rows
                    .iter()
                    .flat_map(|&(one, _, middle)| {
                        let rows = second.get(&middle).into_iter().flatten();
                        rows.map(move |&(two, _, end)| (one, two, end))
                    })
                    .collect();
                if paths.is_empty() {
                    return Err("a two-hop answer with no rows".into());
                }
                paths.sort_unstable();
                answers.insert(Start::Node(*node), Answer::Paths(paths));
            }
        }
        Read::NodeHit => {
            for &start in &starts {
                if let Start::Node(id) = start {
                    let node = fixture.node(id).ok_or("a hit on no node")?;
                    answers.insert(start, Answer::Node(Some(node_row(node.value))));
                }
            }
        }
        Read::AbsentType { degree } => {
            let rows = planted_rows(fixture, at, Direction::Out, &nodes, degree)?;
            let stored = Stored::new(fixture, order, held)?;
            for &start in &starts {
                if let Start::Absent(node, relation) = start {
                    let rows = rows.get(&node).ok_or("a miss on a node with no edge")?;
                    let of = |wanted| rows.iter().filter(|row| row.1 == wanted).count() as u64;
                    if of(u64::from(relation)) != 0 {
                        return Err("a miss on a type the node has edges of".into());
                    }
                    stored.around(node, u64::from(relation))?;
                    answers.insert(start, Answer::Degree(0));
                    let real = rows.first().ok_or("a miss on a node with no edge")?.1;
                    let control = Start::Present(node, u32::try_from(real)?);
                    answers.insert(control, Answer::Degree(of(real)));
                    controls.push(control);
                }
            }
        }
        Read::LabelScan => {
            answers.insert(Start::All, holding(&|id| value(id).is_some()));
        }
        Read::FullScan => {
            answers.insert(Start::All, holding(&|_| true));
        }
        Read::IndexEquality | Read::IndexRange { .. } => {
            for &start in &starts {
                if let Start::Values(first, last) = start {
                    let within = |id| value(id).is_some_and(|v| (first..=last).contains(&v));
                    answers.insert(start, holding(&within));
                }
            }
        }
    }
    Ok(Expected {
        #[cfg(test)]
        cell: cell.name.clone(),
        answers,
        controls,
    })
}

/// Makes the reads of a sample in order, checks each and returns how many rows they returned.
/// The control reads of misses come after, outside any span a caller times around the sample.
#[cfg(test)]
pub fn run(
    database: &Database,
    cell: &Cell,
    samples: &[Start],
    expected: &Expected,
) -> Outcome<u64> {
    let mut rows = 0;
    for &start in samples {
        let found = read(database, cell.read, start)?;
        rows += found.rows();
        expected.check(start, found)?;
    }
    for &start in &expected.controls {
        expected.check(start, read(database, cell.read, start)?)?;
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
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

    /// The table of the tiny fixture with samples short enough to run.
    fn short_cells(fixture: &Fixture) -> Vec<Cell> {
        let mut cells = cells(fixture);
        for cell in &mut cells {
            cell.count = cell.count.min(12);
            // Two of the three values, so that a range leaves some out.
            if matches!(cell.read, Read::IndexRange { .. }) {
                cell.read = Read::IndexRange { values: 2 };
            }
        }
        cells
    }

    fn named(cells: &[Cell], name: &str) -> Cell {
        cells.iter().find(|cell| cell.name == name).unwrap().clone()
    }

    #[test]
    fn the_real_shapes_have_the_written_out_cells() {
        for (shape, range) in [(Shape::five_million(), 100), (Shape::ten_million(), 100)] {
            let found: Vec<_> = cells(&made(shape))
                .into_iter()
                .map(|cell| (cell.name, cell.count, cell.read))
                .collect();
            let adjacency = |degree, direction| Read::Adjacency { degree, direction };
            let mut written = Vec::new();
            for (way, direction) in [("out", Direction::Out), ("in", Direction::In)] {
                for (degree, count) in [
                    (1, 10_000),
                    (10, 10_000),
                    (100, 10_000),
                    (10_000, 1_000),
                    (1_000_000, 100),
                ] {
                    let name = format!("{way}-{degree}");
                    written.push((name, count, adjacency(degree, direction)));
                }
            }
            for (name, count, read) in [
                ("point-hit", 10_000, Read::NodeHit),
                ("point-miss", 10_000, Read::AbsentType { degree: 1 }),
                ("two-hop", 10_000, Read::TwoHop { degree: 10 }),
                ("label-scan", 100, Read::LabelScan),
                ("index-equality", 1_000, Read::IndexEquality),
                ("index-range", 100, Read::IndexRange { values: range }),
                ("full-scan", 3, Read::FullScan),
                ("first-read", 1, Read::First { degree: 100 }),
            ] {
                written.push((name.to_owned(), count, read));
            }
            assert_eq!(found, written);
        }
    }

    #[test]
    fn every_start_is_drawn_once_before_any_repeats() {
        let fixture = made(Shape::tiny());
        let cells = cells(&fixture);
        let drawn = |name: &str, count, seed| {
            let mut cell = named(&cells, name);
            cell.count = count;
            samples(&fixture, &cell, seed).unwrap()
        };
        let distinct = |starts: &[Start]| starts.iter().copied().collect::<BTreeSet<_>>();

        // Five nodes of degree 3, twice each and then two of them.
        let starts = drawn("out-3", 12, 1);
        let planted: BTreeSet<_> = fixture
            .planted(3, Direction::Out)
            .map(Start::Node)
            .collect();
        assert_eq!(planted.len(), 5);
        assert_eq!(distinct(&starts[..5]), planted);
        assert_eq!(distinct(&starts[5..10]), planted);
        assert_eq!(distinct(&starts[10..]).len(), 2);
        assert_ne!(starts[..5], starts[5..10]);
        assert_eq!(starts, drawn("out-3", 12, 1));
        assert_ne!(starts, drawn("out-3", 12, 2));

        let hits = drawn("point-hit", 60, 1);
        assert_eq!(distinct(&hits), (0..60).map(Start::Node).collect());
        let equal = drawn("index-equality", 3, 1);
        let each: BTreeSet<_> = (0..3).map(|value| Start::Values(value, value)).collect();
        assert_eq!(distinct(&equal), each);
        let mut range = named(&cells, "index-range");
        range.read = Read::IndexRange { values: 2 };
        range.count = 2;
        let ranges = samples(&fixture, &range, 1).unwrap();
        let each = BTreeSet::from([Start::Values(0, 1), Start::Values(1, 2)]);
        assert_eq!(distinct(&ranges), each);
        assert_eq!(drawn("full-scan", 3, 1), [Start::All; 3]);

        for values in [0, 4] {
            range.read = Read::IndexRange { values };
            assert!(samples(&fixture, &range, 1).is_err());
        }
        let mut none = named(&cells, "out-3");
        none.read = Read::Adjacency {
            degree: 2,
            direction: Direction::Out,
        };
        assert!(samples(&fixture, &none, 1).is_err());
    }

    #[test]
    fn a_miss_asks_an_absent_key_among_stored_ones() {
        let fixture = made(Shape::tiny());
        let mut cell = named(&cells(&fixture), "point-miss");
        cell.count = 30;
        assert_eq!(
            samples(&fixture, &cell, 5).unwrap(),
            samples(&fixture, &cell, 5).unwrap()
        );
        // Many seeds, so that each node is asked about every type it may be asked about.
        let starts: BTreeSet<_> = (0..64)
            .flat_map(|seed| samples(&fixture, &cell, seed).unwrap())
            .collect();
        let ones: BTreeSet<_> = fixture.planted(1, Direction::Out).collect();
        let mut types = BTreeSet::new();
        let mut asked = BTreeSet::new();
        for (order, held) in [(Order::Complete, 90), (Order::Burst, 103)] {
            let name = format!("reads-miss-{held}");
            let (_scratch, database, _) = stored(&name, &fixture, order);
            let degree = |node, way, relation| {
                database
                    .degree(NodeId(node), way, RelTypeId(relation))
                    .unwrap()
            };
            // Every key of the family, in the store's order.
            let keys: BTreeSet<_> = (0..60)
                .flat_map(|node| {
                    (0..2).flat_map(move |way| (0..8).map(move |relation| (node, way, relation)))
                })
                .filter(|&(node, way, relation)| degree(node, way, relation) > 0)
                .collect();
            for &start in &starts {
                let Start::Absent(node, relation) = start else {
                    panic!("{start:?}");
                };
                assert!(ones.contains(&node));
                asked.insert(node);
                types.insert(relation);
                assert_eq!(degree(node, 0, relation), 0);
                assert!((0..60).any(|other| other != node && degree(other, 0, relation) > 0));
                assert!(*keys.first().unwrap() < (node, 0, relation));
                assert!(*keys.last().unwrap() > (node, 0, relation));
                let real: u32 = (0..8).map(|ty| degree(node, 0, ty) as u32).sum();
                assert_eq!(real, 1);
            }
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
        }
        assert_eq!(asked, ones);
        assert!(types.len() > 1, "{types:?}");
    }

    #[test]
    fn a_miss_that_is_none_is_refused() {
        let fixture = made(Shape::tiny());
        let cell = named(&cells(&fixture), "point-miss");
        let node = fixture.planted(1, Direction::Out).next().unwrap();
        let ones = BTreeSet::from([node]);
        let rows = fixture.adjacency(Order::Complete, 90, Direction::Out, &ones);
        let has = u32::try_from(rows.unwrap()[&node][0].1).unwrap();
        let refused = |start| {
            let said = expected(&fixture, Order::Complete, 90, &cell, &[start]).err();
            said.unwrap().to_string()
        };
        assert_eq!(
            refused(Start::Absent(node, has)),
            "a miss on a type the node has edges of"
        );
        assert_eq!(
            refused(Start::Absent(node, 8)),
            "a miss on a type no edge has"
        );

        let among = Stored {
            types: BTreeSet::from([1, 3]),
            first: (4, 0, 3),
            last: (9, 0, 1),
        };
        let said = |node, relation| {
            among
                .around(node, relation)
                .map_err(|said| said.to_string())
        };
        let outside = Err("a miss outside the stored keys".to_owned());
        // The first and the last key themselves, and one to each side.
        assert_eq!(said(4, 1), outside);
        assert_eq!(said(4, 3), outside);
        assert_eq!(said(9, 1), outside);
        assert_eq!(said(9, 3), outside);
        assert_eq!(said(5, 1), Ok(()));
        assert_eq!(said(8, 3), Ok(()));
        assert_eq!(said(5, 2), Err("a miss on a type no edge has".to_owned()));
    }

    #[test]
    fn a_miss_is_refused_when_the_node_s_own_count_is_not_there() {
        let fixture = made(Shape::tiny());
        let (_scratch, database, held) = stored("reads-control", &fixture, Order::Complete);
        let mut cell = named(&cells(&fixture), "point-miss");
        cell.count = 3;
        let (starts, expected) = answered(&fixture, Order::Complete, held, &cell);
        assert_eq!(run(&database, &cell, &starts, &expected).unwrap(), 0);
        let Start::Absent(node, _) = starts[0] else {
            panic!("{starts:?}");
        };
        let edge = database.out_neighbors(NodeId(node)).unwrap()[0].0;
        database.delete_edge(edge).unwrap();
        // Every miss still finds nothing.
        for &start in &starts {
            let found = read(&database, cell.read, start).unwrap();
            expected.check(start, found).unwrap();
        }
        let said = run(&database, &cell, &starts, &expected).unwrap_err();
        let said = said.to_string();
        assert!(
            said.starts_with("point-miss: other rows than expected from Present"),
            "{said}"
        );
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    /// A store of one order with all its edges, and its path.
    fn stored(name: &str, fixture: &Fixture, order: Order) -> (Scratch, Database, u64) {
        let scratch = Scratch::new(name);
        let database = arm::create(&scratch.0.join("store"), &Requested::defaults(32 << 20));
        let database = database.unwrap();
        load(&database, fixture, order, 25).unwrap();
        let (base, all) = (fixture.base_edges(order), fixture.edges(order));
        append(&database, fixture, order, base..all, 9, WritePath::Ingest).unwrap();
        (scratch, database, all)
    }

    fn answered(fixture: &Fixture, order: Order, held: u64, cell: &Cell) -> (Vec<Start>, Expected) {
        let starts = samples(fixture, cell, 5).unwrap();
        let expected = expected(fixture, order, held, cell, &starts).unwrap();
        (starts, expected)
    }

    #[test]
    fn every_cell_reads_the_expected_rows_from_both_orders_across_a_reopen() {
        let fixture = made(Shape::tiny());
        let settings = Requested::defaults(32 << 20);
        for (order, held) in [(Order::Complete, 90), (Order::Burst, 103)] {
            let (scratch, database, all) = stored(&format!("reads-{held}"), &fixture, order);
            assert_eq!(all, held);
            let all_cells = short_cells(&fixture);
            assert_eq!(all_cells.len(), 18);
            let read_all = |database: &Database| {
                let mut rows = BTreeMap::new();
                for cell in &all_cells {
                    let (starts, expected) = answered(&fixture, order, held, cell);
                    let read = run(database, cell, &starts, &expected).unwrap();
                    rows.insert(cell.name.clone(), read);
                }
                rows
            };
            let before = read_all(&database);
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
            let database = arm::open(&scratch.0.join("store"), &settings).unwrap();
            assert_eq!(read_all(&database), before);

            // The degree times the reads; 9 paths a start; 9 of 60 nodes labelled, 3 to a value.
            for (name, rows) in [
                ("out-1", 12),
                ("in-3", 36),
                ("out-4", 48),
                ("in-6", 72),
                ("out-8", 96),
                ("two-hop", 108),
                ("point-hit", 12),
                ("point-miss", 0),
                ("label-scan", 108),
                ("index-equality", 36),
                ("index-range", 72),
                ("full-scan", 180),
                ("first-read", 4),
            ] {
                assert_eq!(before[name], rows, "{name}");
            }
            let nodes = |read_of, start| match read(&database, read_of, start).unwrap() {
                Answer::Nodes(mut nodes) => {
                    nodes.sort_unstable();
                    nodes
                }
                other => panic!("{other:?}"),
            };
            let one = Start::Values(1, 1);
            assert_eq!(nodes(Read::IndexEquality, one), [7, 28, 49]);
            let two = Start::Values(1, 2);
            let range = Read::IndexRange { values: 2 };
            assert_eq!(nodes(range, two), [7, 14, 28, 35, 49, 56]);
            let labelled = [0, 7, 14, 21, 28, 35, 42, 49, 56];
            assert_eq!(nodes(Read::LabelScan, Start::All), labelled);
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
        }
    }

    /// The answer with a row taken away, one changed, one repeated, and with none.
    fn spoiled(answer: &Answer) -> Vec<Answer> {
        fn lists<T: Clone>(rows: &[T], change: impl Fn(&mut T)) -> [Vec<T>; 4] {
            let mut changed = rows.to_vec();
            change(&mut changed[0]);
            let mut repeated = rows.to_vec();
            repeated.push(rows[0].clone());
            [rows[1..].to_vec(), changed, repeated, Vec::new()]
        }
        match answer {
            Answer::Edges(rows) => lists(rows, |row| row.2 += 1).map(Answer::Edges).into(),
            Answer::Out(rows) => lists(rows, |row| row.1 .0 += 1).map(Answer::Out).into(),
            Answer::In(rows) => lists(rows, |row| row.1 += 1).map(Answer::In).into(),
            Answer::Degree(degree) => vec![Answer::Degree(degree + 1)],
            Answer::Paths(rows) => lists(rows, |row| row.2 += 1).map(Answer::Paths).into(),
            Answer::Nodes(rows) => lists(rows, |row| *row += 1).map(Answer::Nodes).into(),
            Answer::Node(Some((labels, props))) => {
                let mut other = props.clone();
                other.insert(VALUE, Value::Int(-1));
                let labels_and = |props| Answer::Node(Some((labels.clone(), props)));
                let relabelled = Answer::Node(Some((vec![LabelId(9)], props.clone())));
                vec![labels_and(other), relabelled, Answer::Node(None)]
            }
            Answer::Node(None) => Vec::new(),
        }
    }

    #[test]
    fn another_answer_than_the_expected_one_is_refused_for_every_cell() {
        let fixture = made(Shape::tiny());
        let (_scratch, database, held) = stored("reads-spoiled", &fixture, Order::Complete);
        for cell in short_cells(&fixture) {
            let (starts, expected) = answered(&fixture, Order::Complete, held, &cell);
            let found = read(&database, cell.read, starts[0]).unwrap();
            expected.check(starts[0], found.clone()).unwrap();
            for wrong in spoiled(&found) {
                let said = expected.check(starts[0], wrong.clone()).unwrap_err();
                let said = said.to_string();
                assert!(said.starts_with(&cell.name), "{said}: {wrong:?}");
            }
            // Another kind of answer, and a start that was not sampled.
            let other = match found {
                Answer::Nodes(_) => Answer::Edges(Vec::new()),
                _ => Answer::Nodes(Vec::new()),
            };
            assert!(expected.check(starts[0], other).is_err());
            assert!(expected.check(Start::Node(1_000), found).is_err());
        }
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_missing_edge_in_the_store_is_seen_by_the_reads_that_cross_it() {
        let fixture = made(Shape::tiny());
        let (_scratch, database, held) = stored("reads-missing", &fixture, Order::Complete);
        let cells = short_cells(&fixture);
        let cell = named(&cells, "two-hop");
        let (starts, expected) = answered(&fixture, Order::Complete, held, &cell);
        let Start::Node(start) = starts[0] else {
            panic!("{starts:?}");
        };
        // An edge of a second hop.
        let middle = database.out_neighbors(NodeId(start)).unwrap()[0].1;
        let edge: EdgeId = database.out_neighbors(middle).unwrap()[0].0;
        database.delete_edge(edge).unwrap();
        let said = run(&database, &cell, &starts, &expected).unwrap_err();
        assert!(
            said.to_string().starts_with("two-hop: other rows"),
            "{said}"
        );
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_base_read_before_its_burst_or_a_start_of_another_kind_is_refused() {
        let fixture = made(Shape::tiny());
        let cells = short_cells(&fixture);
        for name in ["out-3", "in-8", "two-hop", "first-read"] {
            let cell = named(&cells, name);
            let starts = samples(&fixture, &cell, 5).unwrap();
            // The burst's base holds each planted node short of its degree.
            let said = expected(&fixture, Order::Burst, 63, &cell, &starts).err();
            let said = said.unwrap().to_string();
            assert!(said.contains(" edges here, not "), "{name}: {said}");
            assert!(expected(&fixture, Order::Burst, 103, &cell, &starts).is_ok());
        }
        let hit = named(&cells, "point-hit");
        let past = [Start::Node(60)];
        assert!(expected(&fixture, Order::Complete, 90, &hit, &past).is_err());

        let (_scratch, database, _) = stored("reads-kind", &fixture, Order::Complete);
        assert!(read(&database, Read::LabelScan, Start::Node(0)).is_err());
        assert!(read(&database, Read::NodeHit, Start::All).is_err());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }
}
