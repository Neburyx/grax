//! State rows: small databases, and the canonical text of what the public read surface reports
//! about each after a close and reopen.
//!
//! The graph-shape rows use raw label, type and property ids and intern no names, and create no
//! index. The dictionary and index sections of the text emit nothing for such a database.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use grax_core::{
    EdgeId, LabelId, MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId, Reservation, Value,
};
use grax_storage::{
    tables, Database, DictKind, IndexReadProduct, SnapshotRead, StorageError, TopologyReadProduct,
    TraversalScanProduct,
};

use super::{quote, render_props};
use crate::{datasets, TemporaryDatabaseTarget};

mod held_views;
mod index_job_stages;
mod mutated;
mod write_view;

pub use held_views::held_views;
pub use index_job_stages::index_job_stages;
pub use write_view::write_view;

pub use mutated::{
    all_value_types, dictionary_names, index_build_failed_and_reclaimed, index_dropped_and_rebuilt,
    index_online, mutations_and_deletes, seeded_mixed_operations, SEED,
};

/// Label and type ids to read even when no live node or edge carries them.
#[derive(Default)]
pub struct Probes {
    pub labels: &'static [u32],
    pub types: &'static [u32],
}

fn reopened_dump(build: fn(&Database) -> Result<(), StorageError>) -> Vec<String> {
    reopened_dump_probing(Probes::default(), build)
}

fn reopened_dump_probing(
    probes: Probes,
    build: fn(&Database) -> Result<(), StorageError>,
) -> Vec<String> {
    let mut target = TemporaryDatabaseTarget::reserve("reference-state").expect("reserve target");
    let db = Database::create(target.path()).expect("create");
    build(&db).expect("build");
    drop(db);
    let db = Database::open(target.path()).expect("reopen");
    let lines = dump_state(&db, &probes).expect("dump");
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

fn presence(found: bool) -> &'static str {
    if found {
        "present"
    } else {
        "absent"
    }
}

/// Every line comes from one snapshot. Database identity and physical sizes are left out.
pub fn dump_state(db: &Database, probes: &Probes) -> Result<Vec<String>, StorageError> {
    dump_view(db, &db.snapshot_read()?, probes)
}

/// [`dump_state`] of a view the caller holds. It opens none.
fn dump_view(
    db: &Database,
    view: &SnapshotRead,
    probes: &Probes,
) -> Result<Vec<String>, StorageError> {
    let database = db.database_id();
    let nodes: Vec<u64> = view.all_nodes_cursor(None)?.collect::<Result<_, _>>()?;

    let mut records = Vec::new();
    let mut labels: BTreeSet<u32> = probes.labels.iter().copied().chain([0]).collect();
    let mut types: BTreeSet<u32> = probes.types.iter().copied().chain([0]).collect();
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
        dump_adjacency(view, node, &types, &mut lines)?;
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

    // Every id up to one past the highest listed one is accounted for. Below the highest, what is
    // left under a missing node's adjacency is read too.
    let listed: BTreeSet<u64> = nodes.iter().copied().collect();
    let end = listed.last().map_or(0, |n| n + 1);
    for node in (0..=end).filter(|n| !listed.contains(n)) {
        let found = view.node(NodeId(node), database)?.is_some();
        lines.push(format!("node {node} {}", presence(found)));
        if node < end {
            dump_adjacency(view, node, &types, &mut lines)?;
        }
    }
    let end = edges.last().map_or(0, |e| e + 1);
    for edge in (0..=end).filter(|e| !edges.contains(e)) {
        let found = view.edge(EdgeId(edge), database)?.is_some();
        lines.push(format!("edge {edge} {}", presence(found)));
    }

    let mut reservation = db.governor().try_reserve(MemoryOwner::Query, 0)?;
    dump_dictionary(view, &mut reservation, &mut lines)?;
    dump_indexes(view, &mut reservation, &mut lines)?;
    Ok(lines)
}

/// Each kind's names with both lookups, then one unused id and one unused name. A kind with no name
/// emits nothing.
fn dump_dictionary(
    view: &SnapshotRead,
    reservation: &mut Reservation,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    const UNUSED: &str = "never interned";
    let kinds = [
        (DictKind::Label, view.list_labels(reservation)?),
        (
            DictKind::RelType,
            view.list_relationship_types(reservation)?,
        ),
        (DictKind::PropKey, view.list_property_keys(reservation)?),
    ];
    for (kind, names) in kinds {
        if names.is_empty() {
            continue;
        }
        let mut next = 0;
        for name in &names {
            let id = view.dict_id_raw(kind, name)?;
            let reverse = match id {
                Some(id) => view.dict_name_raw(kind, id)?,
                None => None,
            };
            next = next.max(id.map_or(0, |id| id + 1));
            lines.push(format!(
                "dictionary {kind:?} name={} id={} reverse={}",
                quote(name),
                optional(id),
                optional(reverse.as_deref().map(quote))
            ));
        }
        let found = view.dict_name_raw(kind, next)?.is_some();
        lines.push(format!("dictionary {kind:?} id={next} {}", presence(found)));
        let found = view.dict_id_raw(kind, UNUSED)?.is_some();
        lines.push(format!(
            "dictionary {kind:?} name={} {}",
            quote(UNUSED),
            presence(found)
        ));
    }
    Ok(())
}

/// Index job ids are read from 0 below this bound; the rows use only a few.
const JOB_PROBE: u32 = 64;

/// Definitions, jobs, and the catalog row, counts and entries of every generation either names. A
/// database with no definition and no job emits nothing.
fn dump_indexes(
    view: &SnapshotRead,
    reservation: &mut Reservation,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    let definitions = view.list_index_definitions(reservation)?;
    let mut jobs = BTreeMap::new();
    for id in 0..JOB_PROBE {
        if let Some(job) = view.index_job(id)? {
            jobs.insert(id, job);
        }
    }
    assert!(
        !jobs.contains_key(&(JOB_PROBE - 1)),
        "index job ids reach the probe bound {JOB_PROBE}"
    );
    if definitions.is_empty() && jobs.is_empty() {
        return Ok(());
    }

    let mut targets = BTreeSet::new();
    let mut generations = BTreeSet::new();
    for d in &definitions {
        let (label, prop) = (d.label.get(), d.prop.get());
        let (index, generation) = (d.index_id.get(), d.generation.get());
        lines.push(format!(
            "index_listed label={label} prop={prop} index={index}:{generation} state={:?}",
            d.state
        ));
        targets.insert((label, prop));
        generations.insert((index, generation));
    }
    let end = jobs.keys().next_back().map_or(0, |id| id + 1);
    for id in 0..=end {
        let Some(job) = jobs.get(&id) else {
            lines.push(format!("index_job {id} absent"));
            continue;
        };
        let (label, prop) = (job.label.get(), job.prop.get());
        let (index, generation) = (job.index_id.get(), job.generation.get());
        lines.push(format!(
            "index_job {id} present kind={:?} index={index}:{generation} label={label} \
             prop={prop} status={:?} error={} progress={}",
            job.kind,
            job.status,
            presence(job.error.is_some()),
            optional(job.progress)
        ));
        targets.insert((label, prop));
        generations.insert((index, generation));
    }
    for (label, prop) in targets {
        let current = view
            .index_definition(label, prop)?
            .map(|(index, generation)| format!("{}:{}", index.get(), generation.get()));
        lines.push(format!(
            "index_definition label={label} prop={prop} {}",
            current.map_or_else(|| "absent".to_owned(), |c| format!("present index={c}"))
        ));
    }
    for (index, generation) in generations {
        let name = format!("{index}:{generation}");
        match view.index_catalog(index, generation)? {
            Some(row) => lines.push(format!(
                "index_catalog {name} present state={:?} error={} watermark={} job={}",
                row.state,
                presence(row.error.is_some()),
                optional(row.watermark),
                optional(row.job_id.map(|j| j.get()))
            )),
            None => lines.push(format!("index_catalog {name} absent")),
        }
        let lo = tables::k_gen(index, generation);
        let hi = tables::k_gen(index, generation + 1);
        let nodes: Vec<u64> = view
            .prop_index_cursor(Bound::Included(&lo[..]), Bound::Excluded(&hi[..]), None)?
            .collect::<Result<_, _>>()?;
        lines.push(format!(
            "index_entries {name} entries={} distinct={} nodes={}",
            view.index_entry_count(index, generation)?,
            view.index_distinct_count(index, generation)?,
            list(nodes)
        ));
    }
    Ok(())
}

fn optional<T: ToString>(value: Option<T>) -> String {
    value.map_or_else(|| "none".to_owned(), |v| v.to_string())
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
