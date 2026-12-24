//! What a write transaction reads of its own pending changes, what another view reads meanwhile,
//! and what is left after the changes are rolled back, dropped or committed.

use std::ops::Bound;

use grax_core::{DatabaseId, EdgeId, LabelId, NodeId, PropMap, RelTypeId, Value};
use grax_storage::{
    order_key, tables, Database, DictKind, IndexReadProduct, QueryReadProduct, StorageError,
    WriteTxn,
};

use super::mutated::run_job;
use super::{list, optional, render_adjacency};
use crate::reference::{quote, render_props};
use crate::TemporaryDatabaseTarget;

/// One past every id the writes allocate, so absences are read too.
const NODES: u64 = 6;
const EDGES: u64 = 5;
const LABELS: u32 = 3;
const TYPES: u32 = 3;
const NAMES: [(DictKind, [&str; 3]); 3] = [
    (DictKind::Label, ["Person", "City", "never interned"]),
    (DictKind::RelType, ["Knows", "Likes", "never interned"]),
    (DictKind::PropKey, ["rank", "age", "never interned"]),
];

pub fn write_view() -> Vec<String> {
    let mut target = TemporaryDatabaseTarget::reserve("reference-state").expect("reserve target");
    let db = Database::create(target.path()).expect("create");
    let lines = run(&db).expect("write view");
    drop(db);
    target.cleanup().expect("cleanup");
    lines
}

/// The committed graph the writers start from, with its one index.
struct Seed {
    nodes: [NodeId; 4],
    edges: [EdgeId; 3],
    index: u32,
    generation: u32,
}

fn seed(db: &Database) -> Result<Seed, StorageError> {
    let w = db.begin_write()?;
    let person = w.intern_label("Person")?;
    let knows = w.intern_reltype("Knows")?;
    let rank = w.intern_propkey("rank")?;
    let ranked = |n| PropMap::from([(rank, Value::Int(n))]);
    let a = w.create_node(vec![person], ranked(1))?;
    let b = w.create_node(vec![person], ranked(2))?;
    let c = w.create_node(vec![person], ranked(3))?;
    let d = w.create_node(vec![], ranked(4))?;
    let ab = w.create_edge(a, b, knows, PropMap::new())?;
    let bc = w.create_edge(b, c, knows, PropMap::new())?;
    let cd = w.create_edge(c, d, knows, PropMap::new())?;
    w.commit()?;
    run_job(db, db.create_index(person, rank)?)?;
    let (index, generation) = db
        .snapshot_read()?
        .index_definition(person.get(), rank.get())?
        .expect("the index is defined");
    Ok(Seed {
        nodes: [a, b, c, d],
        edges: [ab, bc, cd],
        index: index.get(),
        generation: generation.get(),
    })
}

/// New names, a new node and edge, property and label changes, and a node and two edges removed.
fn write(w: &WriteTxn<'_>, seed: &Seed) -> Result<(), StorageError> {
    let [a, b, c, d] = seed.nodes;
    let [ab, bc, _] = seed.edges;
    let person = LabelId(0);
    let city = w.intern_label("City")?;
    let likes = w.intern_reltype("Likes")?;
    let rank = w.intern_propkey("rank")?;
    let age = w.intern_propkey("age")?;
    let e = w.create_node(
        vec![person, city],
        PropMap::from([(rank, Value::Int(2)), (age, Value::Int(7))]),
    )?;
    w.set_node_prop(a, rank, Value::Int(5))?;
    w.add_label(d, person)?;
    w.remove_label(c, person)?;
    w.create_edge(e, a, likes, PropMap::new())?;
    w.delete_edge(ab)?;
    w.delete_edge(bc)?;
    w.delete_node(b)?;
    Ok(())
}

fn run(db: &Database) -> Result<Vec<String>, StorageError> {
    let seed = seed(db)?;
    let database = db.database_id();
    let mut lines = Vec::new();
    let committed = |name: &str, lines: &mut Vec<String>| {
        lines.push(format!("section {name}"));
        project(&db.snapshot_read()?, database, &seed, lines)
    };

    let w = db.begin_write()?;
    write(&w, &seed)?;
    lines.push("section pending writer".to_owned());
    project(&w.local_read(), database, &seed, &mut lines)?;
    committed("pending other", &mut lines)?;
    w.rollback();
    committed("after rollback", &mut lines)?;

    let w = db.begin_write()?;
    write(&w, &seed)?;
    drop(w);
    committed("after drop", &mut lines)?;

    let w = db.begin_write()?;
    write(&w, &seed)?;
    w.commit()?;
    committed("after commit", &mut lines)?;
    Ok(lines)
}

/// Every read here is one that a write view and a snapshot both offer.
fn project<R: QueryReadProduct>(
    view: &R,
    database: DatabaseId,
    seed: &Seed,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    let filters = || [None].into_iter().chain((0..TYPES).map(Some));
    let all: Vec<u64> = view.all_nodes_cursor(None)?.collect::<Result<_, _>>()?;
    lines.push(format!(
        "node_count {} edge_count {} all_nodes {}",
        view.node_count()?,
        view.edge_count()?,
        list(all)
    ));
    for node in 0..NODES {
        match view.node(NodeId(node), database)? {
            Some(r) => lines.push(format!(
                "node {node} labels={} props={}",
                list(r.labels.iter().map(|l| l.get())),
                render_props(&r.props)
            )),
            None => lines.push(format!("node {node} absent")),
        }
        let (mut out, mut inc) = (Vec::new(), Vec::new());
        for filter in filters() {
            let entries = view.out_cursor(node, filter, None)?;
            out.push(render_adjacency(&entries.collect::<Result<_, _>>()?));
            let entries = view.in_cursor(node, filter, None)?;
            inc.push(render_adjacency(&entries.collect::<Result<_, _>>()?));
        }
        lines.push(format!("node {node} out={} in={}", list(out), list(inc)));
    }
    for edge in 0..EDGES {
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
    for label in 0..LABELS {
        let members: Vec<u64> = view.label_cursor(label, None)?.collect::<Result<_, _>>()?;
        lines.push(format!(
            "label {label} cardinality={} nodes={}",
            view.label_cardinality(LabelId(label))?,
            list(members)
        ));
    }
    for ty in 0..TYPES {
        lines.push(format!(
            "reltype {ty} count={}",
            view.reltype_count(RelTypeId(ty))?
        ));
    }
    project_index(view, seed, lines)?;
    for (kind, names) in NAMES {
        for (id, name) in (0..).zip(names) {
            lines.push(format!(
                "dictionary {kind:?} name={} id={} id {id} name={}",
                quote(name),
                optional(view.dict_id_raw(kind, name)?),
                optional(view.dict_name_raw(kind, id)?.as_deref().map(quote))
            ));
        }
    }
    Ok(())
}

fn project_index<R: QueryReadProduct>(
    view: &R,
    seed: &Seed,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    let (index, generation) = (seed.index, seed.generation);
    let definition = view
        .index_definition(0, 0)?
        .map(|(i, g)| format!("{}:{}", i.get(), g.get()));
    let state = view
        .index_catalog(index, generation)?
        .map(|row| format!("{:?}", row.state));
    lines.push(format!(
        "index definition={} state={} entries={} distinct={}",
        optional(definition),
        optional(state),
        view.index_entry_count(index, generation)?,
        view.index_distinct_count(index, generation)?
    ));
    let start = tables::k_gen(index, generation);
    let end = tables::k_gen(index, generation + 1);
    let at = |n, node| {
        let value = order_key::encode(&Value::Int(n)).expect("an integer encodes");
        tables::k_prop_index(index, generation, &value, node)
    };
    let (lo, hi) = (at(2, 0), at(4, u64::MAX));
    for (name, lo, hi) in [("all", &start[..], &end[..]), ("2..=4", &lo, &hi)] {
        let nodes: Vec<u64> = view
            .prop_index_cursor(Bound::Included(lo), Bound::Excluded(hi), None)?
            .collect::<Result<_, _>>()?;
        lines.push(format!("index {name} nodes={}", list(nodes)));
    }
    Ok(())
}
