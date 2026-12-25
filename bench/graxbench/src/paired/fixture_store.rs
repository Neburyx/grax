//! The fixture graph in a store: its load, its index and a check of every row against the
//! generator. The same source in both builds.

use std::{collections::BTreeSet, ops::Bound, ops::Range};

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_index::{label_seek, prop_seek, IndexKey, Predicate};
use grax_storage::{Database, JobStatus, SegmentOutcome, TopologyReadProduct};

use super::{
    drive::WritePath,
    fixture::{Fixture, Order},
    second::{Edge, Property, RELATION_TYPES},
    Outcome,
};

/// The ids a new store gives the names, in the order they are interned.
pub(super) const LABEL: LabelId = LabelId(0);
const EDGE_KEYS: [&str; 3] = ["category", "ordering", "characters"];
/// The indexed property, interned after the edges' own.
pub(super) const VALUE: PropKeyId = PropKeyId(3);
/// How many nodes one step of the index build takes.
const INDEX_SEGMENT: u64 = 10_000;

fn intern_names(database: &Database) -> Outcome<()> {
    let write = database.begin_write()?;
    let mut as_expected = write.intern_label("Tagged")? == LABEL;
    for relation in 0..RELATION_TYPES {
        let id = write.intern_reltype(&format!("relation-{relation}"))?;
        as_expected &= id == relation_type(relation)?;
    }
    for (place, name) in EDGE_KEYS.iter().chain(&["value"]).enumerate() {
        as_expected &= write.intern_propkey(name)? == PropKeyId(place.try_into()?);
    }
    if !as_expected {
        return Err("a new store gave a name another id".into());
    }
    write.commit()?;
    Ok(())
}

fn relation_type(relation: u64) -> Outcome<RelTypeId> {
    Ok(RelTypeId(relation.try_into()?))
}

pub(super) fn node_row(value: Option<i64>) -> (Vec<LabelId>, PropMap) {
    match value {
        Some(value) => (vec![LABEL], PropMap::from([(VALUE, Value::Int(value))])),
        None => (Vec::new(), PropMap::new()),
    }
}

fn edge_properties(edge: &Edge) -> Outcome<PropMap> {
    edge.properties
        .iter()
        .map(|(key, value)| {
            let place = EDGE_KEYS
                .iter()
                .position(|known| known == key)
                .ok_or("a property the fixture does not know")?;
            let value = match value {
                Property::Int(value) => Value::Int(*value),
                Property::Text(value) => Value::Str(value.clone()),
            };
            Ok((PropKeyId(place.try_into()?), value))
        })
        .collect()
}

/// Whether two rows hold the same properties. A value has no equality of its own.
pub(super) fn same(found: &PropMap, expected: &PropMap) -> bool {
    format!("{found:?}") == format!("{expected:?}")
}

/// The parts of `range` in runs of `size`, which is not zero.
fn parts(range: Range<u64>, size: u64) -> Outcome<impl Iterator<Item = Range<u64>>> {
    if size == 0 {
        return Err("a commit of no rows".into());
    }
    let step = usize::try_from(size)?;
    let end = range.end;
    Ok(range
        .step_by(step)
        .map(move |from| from..end.min(from.saturating_add(size))))
}

/// Writes the names, the nodes and the order's base into a new store and builds the index,
/// `per_commit` rows to an ordinary commit.
pub fn load(database: &Database, fixture: &Fixture, order: Order, per_commit: u64) -> Outcome<()> {
    load_rows(database, fixture, order, per_commit)?;
    build_index(database, INDEX_SEGMENT)
}

pub(super) fn load_rows(
    database: &Database,
    fixture: &Fixture,
    order: Order,
    per_commit: u64,
) -> Outcome<()> {
    let nodes = parts(0..fixture.nodes(), per_commit)?;
    intern_names(database)?;
    for ids in nodes {
        let write = database.begin_write()?;
        for id in ids {
            let node = fixture.node(id).ok_or("a node past the last")?;
            let (labels, props) = node_row(node.value);
            if write.create_node(labels, props)? != NodeId(id) {
                return Err("a new store gave a node another id".into());
            }
        }
        write.commit()?;
    }
    let base = 0..fixture.base_edges(order);
    append(
        database,
        fixture,
        order,
        base,
        per_commit,
        WritePath::Ordinary,
    )
}

/// Builds the property index, `segment` nodes to a step.
pub(super) fn build_index(database: &Database, segment: u64) -> Outcome<()> {
    let job = database.create_index(LABEL, VALUE)?;
    loop {
        match database.run_index_job_segment(job, segment)? {
            SegmentOutcome::Progressed => {}
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => return Err("the index job did nothing".into()),
        }
    }
    let record = database.snapshot_read()?.index_job(job.get())?;
    finished(record.ok_or("the index job has no record")?.status)
}

/// A completed build is either online or failed.
fn finished(status: JobStatus) -> Outcome<()> {
    match status {
        JobStatus::Online => Ok(()),
        _ => Err(format!("the index build ended {status:?}").into()),
    }
}

/// The edges `ids` of an order, as they are handed to the store.
pub(super) fn rows(
    fixture: &Fixture,
    order: Order,
    ids: Range<u64>,
) -> Outcome<Vec<(NodeId, NodeId, RelTypeId, PropMap)>> {
    ids.map(|id| {
        let edge = fixture.edge(order, id).ok_or("an edge past the order")?;
        Ok((
            NodeId(edge.src),
            NodeId(edge.dst),
            relation_type(edge.relation)?,
            edge_properties(&edge)?,
        ))
    })
    .collect()
}

/// Writes the edges `ids` of an order, which the store must number so.
pub fn append(
    database: &Database,
    fixture: &Fixture,
    order: Order,
    ids: Range<u64>,
    per_commit: u64,
    write_path: WritePath,
) -> Outcome<()> {
    for ids in parts(ids, per_commit)? {
        let edges = rows(fixture, order, ids.clone())?;
        let write = database.begin_write()?;
        let mut given = Vec::with_capacity(edges.len());
        match write_path {
            WritePath::Ordinary => {
                for (src, dst, relation, props) in edges {
                    given.push(write.create_edge(src, dst, relation, props)?.0);
                }
            }
            WritePath::Ingest => write.ingest(|batch| {
                for (src, dst, relation, props) in edges {
                    given.push(batch.create_edge(src, dst, relation, props)?.0);
                }
                Ok(())
            })?,
        }
        if !given.into_iter().eq(ids) {
            return Err("the store gave an edge another id".into());
        }
        write.commit()?;
    }
    Ok(())
}

/// `(edge, relationship type, other end)` of one node's edges one way, by edge id.
type Adjacent = Vec<(u64, u32, u64)>;

/// The edge ids of an order grouped by the node at one end: two flat arrays, so that the whole
/// graph fits in little memory. The rows themselves are generated again when a node is checked.
struct ByNode {
    /// Where each node's ids begin, and the end of the last's.
    starts: Vec<u32>,
    ids: Vec<u32>,
}

impl ByNode {
    /// `ends[id]` is the node of edge `id`.
    fn new(nodes: usize, ends: &[u32]) -> Outcome<Self> {
        let mut starts = vec![0_u32; nodes + 1];
        for &node in ends {
            starts[node as usize + 1] += 1;
        }
        for node in 0..nodes {
            starts[node + 1] += starts[node];
        }
        let mut next = starts.clone();
        let mut ids = vec![0; ends.len()];
        for (id, &node) in ends.iter().enumerate() {
            let at = &mut next[node as usize];
            ids[*at as usize] = u32::try_from(id)?;
            *at += 1;
        }
        Ok(ByNode { starts, ids })
    }

    /// Ascending.
    fn of(&self, node: usize) -> &[u32] {
        &self.ids[self.starts[node] as usize..self.starts[node + 1] as usize]
    }
}

/// Refuses a store that does not hold exactly the nodes, the first `held` edges of the order and
/// the index over them.
pub fn check(database: &Database, fixture: &Fixture, order: Order, held: u64) -> Outcome<()> {
    if held > fixture.edges(order) {
        return Err("more edges than the order has".into());
    }
    let (nodes, edges) = (database.node_count()?, database.edge_count()?);
    if (nodes, edges) != (fixture.nodes(), held) {
        return Err(format!("the store holds {nodes} nodes and {edges} edges").into());
    }
    let expected = |id| fixture.edge(order, id).ok_or("an edge past the order");
    let count = usize::try_from(nodes)?;
    let (out, in_) = {
        let (mut sources, mut destinations) = (Vec::new(), Vec::new());
        for id in 0..held {
            let edge = expected(id)?;
            sources.push(u32::try_from(edge.src)?);
            destinations.push(u32::try_from(edge.dst)?);
        }
        (
            ByNode::new(count, &sources)?,
            ByNode::new(count, &destinations)?,
        )
    };

    let read = database.snapshot_read()?;
    for (at, id) in (0..nodes).enumerate() {
        let (labels, props) = node_row(fixture.node(id).ok_or("a node past the last")?.value);
        let row = database
            .node(NodeId(id))?
            .ok_or_else(|| format!("node {id} is missing"))?;
        if row.labels != labels || !same(&row.props, &props) {
            return Err(format!("node {id}: another label or property").into());
        }
        for (direction, way, by_node) in [(0, "out", &out), (1, "in", &in_)] {
            let wanted = by_node
                .of(at)
                .iter()
                .map(|&edge| {
                    let edge = expected(u64::from(edge))?;
                    let other = if direction == 0 { edge.dst } else { edge.src };
                    Ok((edge.id, relation_type(edge.relation)?.0, other))
                })
                .collect::<Outcome<Adjacent>>()?;
            for relation in 0..RELATION_TYPES {
                let relation = relation_type(relation)?.0;
                let degree = wanted.iter().filter(|edge| edge.1 == relation).count();
                if read.degree(id, direction, Some(relation))? != degree as u64 {
                    return Err(format!("node {id}: another {way} degree").into());
                }
            }
            let cursor = match direction {
                0 => read.out_cursor(id, None, None)?,
                _ => read.in_cursor(id, None, None)?,
            };
            let mut found = cursor
                .map(|row| row.map(|(edge, other, relation)| (edge, relation, other)))
                .collect::<Result<Adjacent, _>>()?;
            found.sort_unstable();
            if found != wanted {
                return Err(format!("node {id}: another {way} adjacency").into());
            }
        }
    }

    for id in 0..held {
        let edge = expected(id)?;
        let row = database
            .edge(EdgeId(id))?
            .ok_or_else(|| format!("edge {id} is missing"))?;
        if (row.src.0, row.dst.0, row.ty) != (edge.src, edge.dst, relation_type(edge.relation)?)
            || !same(&row.props, &edge_properties(&edge)?)
        {
            return Err(format!("edge {id}: another row").into());
        }
    }
    check_index(database, fixture)
}

/// Whether a scan gave exactly the `expected` nodes, which ascend, each of them once.
fn exactly(mut found: Vec<u64>, expected: &[u64]) -> bool {
    found.sort_unstable();
    found == expected
}

/// Refuses an index that is not online or that does not give each value's nodes.
fn check_index(database: &Database, fixture: &Fixture) -> Outcome<()> {
    let value = |id| fixture.node(id).and_then(|node| node.value);
    let labelled: Vec<u64> = (0..fixture.nodes())
        .filter(|&id| value(id).is_some())
        .collect();
    let read = database.snapshot_read()?;
    let found = label_seek(&read, LABEL, None)?
        .map(|id| id.map(|id| id.0))
        .collect::<Result<Vec<_>, _>>()?;
    if !exactly(found, &labelled) {
        return Err("the label scan gives other nodes".into());
    }
    let seek = |predicate| -> Outcome<Vec<u64>> {
        let key = IndexKey {
            label: LABEL,
            prop: VALUE,
        };
        let found = prop_seek(&read, key, &predicate, None)?.ok_or("the index is not online")?;
        Ok(found
            .map(|id| id.map(|id| id.0))
            .collect::<Result<_, _>>()?)
    };
    let all = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    if !exactly(seek(all)?, &labelled) {
        return Err("the index holds other nodes".into());
    }
    let values: BTreeSet<i64> = labelled.iter().filter_map(|&id| value(id)).collect();
    for wanted in values {
        let holders: Vec<u64> = labelled
            .iter()
            .copied()
            .filter(|&id| value(id) == Some(wanted))
            .collect();
        if !exactly(seek(Predicate::Eq(Value::Int(wanted)))?, &holders) {
            return Err(format!("the index gives other nodes for {wanted}").into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        super::{
            fixture::{tests::made, Direction, Shape},
            settings::Requested,
            tests::Scratch,
        },
        *,
    };
    use crate::arm;

    fn settings() -> Requested {
        Requested::defaults(32 << 20)
    }

    fn create(path: &Path) -> Database {
        arm::create(path, &settings()).unwrap()
    }

    fn close(database: Database) {
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    fn refusal(outcome: Outcome<()>) -> String {
        outcome.unwrap_err().to_string()
    }

    #[test]
    fn both_bases_and_the_burst_hold_the_generated_rows_across_a_reopen() {
        let fixture = made(Shape::tiny());
        for (order, base) in [(Order::Complete, 90), (Order::Burst, 63)] {
            let scratch = Scratch::new(&format!("fixture-load-{base}"));
            let path = scratch.0.join("store");
            let database = create(&path);
            load(&database, &fixture, order, 7).unwrap();
            check(&database, &fixture, order, base).unwrap();
            close(database);
            let database = arm::open(&path, &settings()).unwrap();
            check(&database, &fixture, order, base).unwrap();
            if order == Order::Burst {
                append(&database, &fixture, order, 63..103, 9, WritePath::Ingest).unwrap();
                check(&database, &fixture, order, 103).unwrap();
                close(database);
                let database = arm::open(&path, &settings()).unwrap();
                check(&database, &fixture, order, 103).unwrap();
                // The complete base has another end, and fewer edges.
                assert_eq!(
                    refusal(check(&database, &fixture, Order::Complete, 103)),
                    "more edges than the order has"
                );
                let other = refusal(check(&database, &fixture, Order::Complete, 90));
                assert_eq!(other, "the store holds 60 nodes and 103 edges");
                close(database);
            } else {
                // The same number of edges, written in the other order.
                let other = refusal(check(&database, &fixture, Order::Burst, 90));
                assert!(other.starts_with("node "), "{other}");
                close(database);
            }
        }
    }

    /// Loads the complete base, lets `plant` change it, and returns what the check says after a
    /// reopen.
    fn planted(name: &str, plant: impl FnOnce(&Database, &Fixture)) -> String {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new(&format!("fixture-{name}"));
        let path = scratch.0.join("store");
        let database = create(&path);
        load(&database, &fixture, Order::Complete, 40).unwrap();
        plant(&database, &fixture);
        close(database);
        let database = arm::open(&path, &settings()).unwrap();
        let said = refusal(check(&database, &fixture, Order::Complete, 90));
        close(database);
        said
    }

    /// The first edge out of the hub of degree 8, and the hub.
    fn hub_edge(fixture: &Fixture) -> (Edge, u64) {
        let hub = fixture.planted(8, Direction::Out).next().unwrap();
        let edge = (0..90)
            .filter_map(|id| fixture.edge(Order::Complete, id))
            .find(|edge| edge.src == hub)
            .unwrap();
        (edge, hub)
    }

    /// Replaces the edge `of` by one from `src` to `dst` with the same type and properties.
    fn replace(database: &Database, of: &Edge, src: u64, dst: u64) {
        let write = database.begin_write().unwrap();
        write.delete_edge(EdgeId(of.id)).unwrap();
        let relation = relation_type(of.relation).unwrap();
        let props = edge_properties(of).unwrap();
        write
            .create_edge(NodeId(src), NodeId(dst), relation, props)
            .unwrap();
        write.commit().unwrap();
    }

    #[test]
    fn a_planted_missing_edge_is_refused() {
        let said = planted("missing", |database, fixture| {
            let edge = hub_edge(fixture).0;
            database.delete_edge(EdgeId(edge.id)).unwrap();
        });
        assert_eq!(said, "the store holds 60 nodes and 89 edges");
    }

    #[test]
    fn a_planted_wrong_degree_is_refused() {
        // As many edges, one of them from another node: the lowest node that differs is a source.
        let mut nodes = (0, 0);
        let said = planted("degree-out", |database, fixture| {
            let (edge, hub) = hub_edge(fixture);
            let other = (0..60).find(|&id| id != hub && id != edge.dst).unwrap();
            nodes = (hub, other);
            replace(database, &edge, other, edge.dst);
        });
        let first = nodes.0.min(nodes.1);
        assert_eq!(said, format!("node {first}: another out degree"));

        // One of them to another node, with the lowest node that differs a destination.
        let mut first = 0;
        let said = planted("degree-in", |database, fixture| {
            let (edge, other) = (0..90)
                .filter_map(|id| fixture.edge(Order::Complete, id))
                .find_map(|edge| {
                    let other = (0..edge.src).find(|&id| id != edge.dst)?;
                    Some((edge, other))
                })
                .unwrap();
            first = other.min(edge.dst);
            assert!(first < edge.src);
            replace(database, &edge, edge.src, other);
        });
        assert_eq!(said, format!("node {first}: another in degree"));
    }

    /// Two edges of one type change destinations, so that every degree stays: the first whose
    /// lowest node is a destination, or a source. Returns the check's words and that node.
    fn swapped(name: &str, destination_lowest: bool) -> (String, u64) {
        let mut first = 0;
        let said = planted(name, |database, fixture| {
            let edges: Vec<Edge> = (0..90)
                .filter_map(|id| fixture.edge(Order::Complete, id))
                .collect();
            let (one, two) = edges
                .iter()
                .flat_map(|one| edges.iter().map(move |two| (one, two)))
                .find(|(one, two)| {
                    one.relation == two.relation
                        && one.src != two.src
                        && one.dst != two.dst
                        && one.src != two.dst
                        && two.src != one.dst
                        && (one.dst.min(two.dst) < one.src.min(two.src)) == destination_lowest
                })
                .unwrap();
            first = [one.src, one.dst, two.src, two.dst]
                .into_iter()
                .min()
                .unwrap();
            replace(database, one, one.src, two.dst);
            replace(database, two, two.src, one.dst);
        });
        (said, first)
    }

    #[test]
    fn right_degrees_with_another_row_are_refused() {
        let (said, first) = swapped("neighbour-out", false);
        assert_eq!(said, format!("node {first}: another out adjacency"));
        let (said, first) = swapped("neighbour-in", true);
        assert_eq!(said, format!("node {first}: another in adjacency"));

        let said = planted("property", |database, _| {
            let write = database.begin_write().unwrap();
            write
                .set_node_prop(NodeId(1), VALUE, Value::Int(0))
                .unwrap();
            write.commit().unwrap();
        });
        assert_eq!(said, "node 1: another label or property");
    }

    #[test]
    fn edges_are_grouped_by_their_node_in_id_order() {
        let grouped = ByNode::new(4, &[2, 0, 2, 2, 0]).unwrap();
        let of: Vec<_> = (0..4).map(|node| grouped.of(node)).collect();
        assert_eq!(of, [&[1, 4][..], &[], &[0, 2, 3], &[]]);
    }

    #[test]
    fn a_scan_must_give_each_node_once() {
        assert!(exactly(vec![7, 0], &[0, 7]));
        for other in [vec![7, 0, 7], vec![0], vec![0, 7, 8], vec![0, 8]] {
            assert!(!exactly(other, &[0, 7]));
        }
    }

    #[test]
    fn a_build_that_did_not_end_online_is_refused() {
        assert!(finished(JobStatus::Online).is_ok());
        assert_eq!(
            refusal(finished(JobStatus::Failed)),
            "the index build ended Failed"
        );
    }

    #[test]
    fn an_edge_row_that_differs_is_refused() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("fixture-row");
        let database = create(&scratch.0.join("store"));
        load(&database, &fixture, Order::Complete, 90).unwrap();
        // The same adjacency and degrees, with one property of one edge changed.
        let write = database.begin_write().unwrap();
        write
            .set_edge_prop(EdgeId(5), PropKeyId(1), Value::Int(-1))
            .unwrap();
        write.commit().unwrap();
        let said = refusal(check(&database, &fixture, Order::Complete, 90));
        assert_eq!(said, "edge 5: another row");
        close(database);
    }

    #[test]
    fn a_missing_or_other_index_is_refused() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("fixture-index");
        let database = create(&scratch.0.join("store"));
        load_rows(&database, &fixture, Order::Complete, 90).unwrap();
        let said = refusal(check(&database, &fixture, Order::Complete, 90));
        assert_eq!(said, "the index is not online");
        // Nine labelled nodes, two to a step.
        build_index(&database, 2).unwrap();
        check(&database, &fixture, Order::Complete, 90).unwrap();

        let mut shape = Shape::tiny();
        shape.label_every = 6;
        let said = refusal(check_index(&database, &made(shape)));
        assert_eq!(said, "the label scan gives other nodes");
        // The same labelled nodes with other values.
        let mut shape = Shape::tiny();
        shape.per_value = 2;
        let said = refusal(check_index(&database, &made(shape)));
        assert_eq!(said, "the index gives other nodes for 0");
        // A labelled node that the index no longer holds.
        database.remove_node_prop(NodeId(7), VALUE).unwrap();
        let said = refusal(check_index(&database, &fixture));
        assert_eq!(said, "the index holds other nodes");
        close(database);
    }

    #[test]
    fn a_commit_of_nothing_and_an_edge_past_the_order_are_refused() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("fixture-bounds");
        let database = create(&scratch.0.join("store"));
        let said = refusal(load(&database, &fixture, Order::Complete, 0));
        assert_eq!(said, "a commit of no rows");
        // Refused before anything was written.
        load(&database, &fixture, Order::Complete, 90).unwrap();
        let ordinary = WritePath::Ordinary;
        let past = append(&database, &fixture, Order::Complete, 90..91, 1, ordinary);
        assert_eq!(refusal(past), "an edge past the order");
        // An edge the store would number otherwise is not committed.
        let again = append(&database, &fixture, Order::Complete, 0..1, 1, ordinary);
        assert_eq!(refusal(again), "the store gave an edge another id");
        check(&database, &fixture, Order::Complete, 90).unwrap();
        close(database);
    }
}
