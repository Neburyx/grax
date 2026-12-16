//! State rows: small graphs, and the canonical text of what the public read surface reports about
//! each after a close and reopen.
//!
//! The graphs use raw label, type and property ids and intern no names.

use std::collections::BTreeSet;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    Database, IndexReadProduct, SnapshotRead, StorageError, TopologyReadProduct,
    TraversalScanProduct,
};

use super::render_props;
use crate::{datasets, TemporaryDatabaseTarget};

fn reopened_dump(build: fn(&Database) -> Result<(), StorageError>) -> Vec<String> {
    let mut target = TemporaryDatabaseTarget::reserve("reference-state").expect("reserve target");
    let db = Database::create(target.path()).expect("create");
    build(&db).expect("build");
    drop(db);
    let db = Database::open(target.path()).expect("reopen");
    let lines = dump_graph(&db).expect("dump");
    drop(db);
    target.cleanup().expect("cleanup");
    lines
}

pub fn empty() -> Vec<String> {
    reopened_dump(|_| Ok(()))
}

pub fn chain() -> Vec<String> {
    reopened_dump(|db| datasets::build_chain(db, 6).map(drop))
}

pub fn wide_properties() -> Vec<String> {
    reopened_dump(|db| datasets::build_wide(db, 4, 6).map(drop))
}

pub fn supernode() -> Vec<String> {
    reopened_dump(|db| datasets::build_supernode(db, 12).map(drop))
}

pub fn tree() -> Vec<String> {
    reopened_dump(|db| datasets::build_tree(db, 3, 2).map(drop))
}

pub fn complete_graph() -> Vec<String> {
    reopened_dump(|db| datasets::build_complete(db, 4).map(drop))
}

pub fn parallel_edges_and_self_loops() -> Vec<String> {
    reopened_dump(build_parallel_edges_and_self_loops)
}

fn build_parallel_edges_and_self_loops(db: &Database) -> Result<(), StorageError> {
    let w = db.begin_write()?;
    let a = w.create_node(vec![LabelId(0), LabelId(2)], PropMap::new())?;
    let b = w.create_node(vec![LabelId(1)], PropMap::new())?;
    let c = w.create_node(vec![], PropMap::new())?;
    let weight = |n| PropMap::from([(PropKeyId(0), Value::Int(n))]);
    for (src, dst, ty, props) in [
        (a, b, 0, weight(1)),
        (a, b, 0, weight(2)),
        (a, b, 1, PropMap::new()),
        (b, a, 0, PropMap::new()),
        (a, a, 0, weight(3)),
        (a, a, 0, PropMap::new()),
        (a, a, 1, PropMap::new()),
        (c, c, 1, PropMap::new()),
    ] {
        w.create_edge(src, dst, RelTypeId(ty), props)?;
    }
    w.commit()?;
    Ok(())
}

fn list<T: ToString>(items: impl IntoIterator<Item = T>) -> String {
    let items: Vec<String> = items.into_iter().map(|i| i.to_string()).collect();
    format!("[{}]", items.join(","))
}

/// `(edge, other node, type)` in cursor order.
type Adjacency = Vec<(u64, u64, u32)>;

fn adjacency(
    cursor: impl Iterator<Item = Result<(u64, u64, u32), StorageError>>,
) -> Result<Adjacency, StorageError> {
    cursor.collect()
}

fn render_adjacency(entries: &Adjacency) -> String {
    list(entries.iter().map(|(e, n, t)| format!("{e}:{n}:{t}")))
}

/// Every line comes from one snapshot. Database identity and physical sizes are left out.
pub fn dump_graph(db: &Database) -> Result<Vec<String>, StorageError> {
    let view = db.snapshot_read()?;
    let database = db.database_id();
    let nodes: Vec<u64> = view.all_nodes_cursor(None)?.collect::<Result<_, _>>()?;

    let mut records = Vec::new();
    let mut labels = BTreeSet::from([0]);
    let mut types = BTreeSet::from([0]);
    let mut edges = BTreeSet::new();
    for &node in &nodes {
        let record = view.node(NodeId(node), database)?;
        labels.extend(record.iter().flat_map(|r| r.labels.iter().map(|l| l.get())));
        for (edge, _, ty) in adjacency(view.out_cursor(node, None, None)?)? {
            edges.insert(edge);
            types.insert(ty);
        }
        records.push((node, record));
    }

    let mut lines = vec![
        format!("commit_seq {}", view.commit_seq()?),
        format!("node_count {}", view.node_count()?),
        format!("edge_count {}", view.edge_count()?),
        format!("max_degree_upper_bound {}", view.max_degree_upper_bound()?),
        format!("all_nodes {}", list(&nodes)),
    ];
    for (node, record) in records {
        match record {
            Some(r) => lines.push(format!(
                "node {node} labels={} props={}",
                list(r.labels.iter().map(|l| l.get())),
                render_props(&r.props)
            )),
            None => lines.push(format!("node {node} absent")),
        }
        dump_adjacency(&view, node, &types, &mut lines)?;
    }
    for &edge in &edges {
        match view.edge(EdgeId(edge), database)? {
            Some(r) => lines.push(format!(
                "edge {edge} type={} src={} dst={} props={}",
                r.ty.get(),
                r.src.get(),
                r.dst.get(),
                render_props(&r.props)
            )),
            None => lines.push(format!("edge {edge} absent")),
        }
    }
    for label in labels {
        let members: Vec<u64> = view.label_cursor(label, None)?.collect::<Result<_, _>>()?;
        lines.push(format!(
            "label {label} cardinality={} nodes={}",
            view.label_cardinality(LabelId(label))?,
            list(members)
        ));
    }
    for &ty in &types {
        let count = view.reltype_count(RelTypeId(ty))?;
        lines.push(format!("reltype {ty} count={count}"));
    }
    let node = nodes.last().map_or(0, |n| n + 1);
    if view.node(NodeId(node), database)?.is_none() {
        lines.push(format!("node {node} absent"));
    }
    let edge = edges.last().map_or(0, |e| e + 1);
    if view.edge(EdgeId(edge), database)?.is_none() {
        lines.push(format!("edge {edge} absent"));
    }
    Ok(lines)
}

/// Degrees, cursors and pair lookups of one node, without a type filter and then per type.
fn dump_adjacency(
    view: &SnapshotRead,
    node: u64,
    types: &BTreeSet<u32>,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    let filters: Vec<Option<u32>> = [None]
        .into_iter()
        .chain(types.iter().copied().map(Some))
        .collect();
    let mut neighbours = BTreeSet::new();
    for &filter in &filters {
        let name = filter.map_or_else(|| "any".to_owned(), |t| t.to_string());
        let out = adjacency(view.out_cursor(node, filter, None)?)?;
        let inc = adjacency(view.in_cursor(node, filter, None)?)?;
        neighbours.extend(out.iter().chain(&inc).map(|&(_, other, _)| other));
        lines.push(format!(
            "node {node} type={name} degree_out={} degree_in={} self_loops={} out={} in={}",
            view.degree(node, 0, filter)?,
            view.degree(node, 1, filter)?,
            view.self_loop_degree(node, filter)?,
            render_adjacency(&out),
            render_adjacency(&inc)
        ));
    }
    for other in neighbours {
        for &filter in &filters {
            let name = filter.map_or_else(|| "any".to_owned(), |t| t.to_string());
            let render = |pairs: Vec<(u64, u32)>| {
                list(pairs.iter().map(|(edge, ty)| format!("{edge}:{ty}")))
            };
            lines.push(format!(
                "node {node} pair={other} type={name} out={} in={}",
                render(view.pair(node, other, filter, true)?),
                render(view.pair(node, other, filter, false)?)
            ));
        }
    }
    Ok(())
}
