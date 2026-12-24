//! Several read views held at once across later commits, and a cursor that outlives its view.
//! Everything is read through the views after the last commit.

use grax_core::{EdgeId, NodeId, PropMap, Value};
use grax_storage::{Database, SnapshotRead, StorageError, TraversalScanProduct};

use super::mutated::run_job;
use super::{dump_view, Probes};
use crate::TemporaryDatabaseTarget;

/// Every label and type id the commits below allocate, so each view reads the same ones.
const PROBES: Probes = Probes {
    labels: &[0, 1],
    types: &[0, 1],
};

pub fn held_views() -> Vec<String> {
    let mut target = TemporaryDatabaseTarget::reserve("reference-state").expect("reserve target");
    let db = Database::create(target.path()).expect("create");
    let lines = run(&db).expect("held views");
    drop(db);
    target.cleanup().expect("cleanup");
    lines
}

fn run(db: &Database) -> Result<Vec<String>, StorageError> {
    let text = |value: &str| Value::Str(value.to_owned());

    let w = db.begin_write()?;
    let person = w.intern_label("Person")?;
    let knows = w.intern_reltype("Knows")?;
    let name = w.intern_propkey("name")?;
    let named = |value: &str| PropMap::from([(name, text(value))]);
    let a = w.create_node(vec![person], named("a"))?;
    let b = w.create_node(vec![person], named("b"))?;
    let c = w.create_node(vec![], named("c"))?;
    let ab = w.create_edge(a, b, knows, PropMap::new())?;
    let bc = w.create_edge(b, c, knows, PropMap::new())?;
    w.create_edge(a, a, knows, PropMap::new())?;
    w.commit()?;
    run_job(db, db.create_index(person, name)?)?;
    let first = db.snapshot_read()?;

    let w = db.begin_write()?;
    let city = w.intern_label("City")?;
    w.set_node_prop(a, name, text("a2"))?;
    w.add_label(c, person)?;
    let d = w.create_node(vec![person, city], named("d"))?;
    let cd = w.create_edge(c, d, knows, PropMap::new())?;
    w.delete_edge(bc)?;
    w.commit()?;
    let second = db.snapshot_read()?;

    let w = db.begin_write()?;
    let likes = w.intern_reltype("Likes")?;
    let age = w.intern_propkey("age")?;
    w.create_edge(d, a, likes, PropMap::new())?;
    w.set_node_prop(d, age, Value::Int(7))?;
    w.delete_edge(ab)?;
    w.delete_node(b)?;
    w.commit()?;
    run_job(db, db.drop_index(person, name)?)?;
    let third = db.snapshot_read()?;

    let mut lines = Vec::new();
    for (label, view) in [("first", &first), ("second", &second), ("third", &third)] {
        lines.push(format!("view {label}"));
        lines.extend(dump_view(db, view, &PROBES)?);
    }
    drop((first, second, third));
    cursor_after_its_view(db, db.snapshot_read()?, cd, c, &mut lines)?;
    Ok(lines)
}

/// The cursor is read to its last item and never past it, so only dropping it ends its hold.
fn cursor_after_its_view(
    db: &Database,
    view: SnapshotRead,
    edge: EdgeId,
    node: NodeId,
    lines: &mut Vec<String>,
) -> Result<(), StorageError> {
    let open = |when: &str| format!("open_reads {when} {}", db.open_read_txn_count());
    let held = view.node_count()?;
    lines.push(format!("view cursor commit_seq {}", view.commit_seq()?));
    let mut cursor = view.all_nodes_cursor(None)?;
    let first = cursor.next().expect("a first node")?;
    lines.push(format!("cursor item {first}"));

    // The node set changes while the cursor is part way through it.
    let w = db.begin_write()?;
    w.create_node(vec![], PropMap::new())?;
    w.delete_edge(edge)?;
    w.delete_node(node)?;
    w.commit()?;

    lines.push(open("after commit"));
    drop(view);
    lines.push(open("after view drop"));
    let rest = usize::try_from(held - 1).expect("a small count");
    for item in cursor.by_ref().take(rest) {
        lines.push(format!("cursor item {}", item?));
    }
    lines.push(open("after last item"));
    drop(cursor);
    lines.push(open("after cursor drop"));
    Ok(())
}
