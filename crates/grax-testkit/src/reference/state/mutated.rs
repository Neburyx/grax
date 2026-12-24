//! State rows with every value type, mutations, names and indexes. Index jobs are advanced segment
//! by segment here; no scheduler runs.

use std::collections::BTreeMap;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, IndexJobId, SegmentOutcome, StorageError};

use super::{reopened_dump, reopened_dump_probing, Probes};

/// Seed of the operations behind [`seeded_mixed_operations`].
pub const SEED: u64 = 0x5eed_0001;

const SEGMENT_BATCH: u64 = 2;
const SEGMENT_LIMIT: usize = 64;

pub fn all_value_types() -> Vec<String> {
    reopened_dump(build_all_value_types)
}

pub fn mutations_and_deletes() -> Vec<String> {
    let probes = Probes {
        labels: &[1, 2, 3],
        types: &[1, 2],
    };
    reopened_dump_probing(probes, build_mutations_and_deletes)
}

pub fn dictionary_names() -> Vec<String> {
    reopened_dump(build_dictionary_names)
}

pub fn index_online() -> Vec<String> {
    reopened_dump(build_index_online)
}

pub fn index_dropped_and_rebuilt() -> Vec<String> {
    reopened_dump(build_index_dropped_and_rebuilt)
}

pub fn index_build_failed_and_reclaimed() -> Vec<String> {
    reopened_dump(build_index_build_failed_and_reclaimed)
}

pub fn seeded_mixed_operations() -> Vec<String> {
    let probes = Probes {
        labels: &[1, 2],
        types: &[1, 2],
    };
    reopened_dump_probing(probes, build_seeded_mixed_operations)
}

pub(super) fn run_job(db: &Database, job: IndexJobId) -> Result<(), StorageError> {
    for _ in 0..SEGMENT_LIMIT {
        match db.run_index_job_segment(job, SEGMENT_BATCH)? {
            SegmentOutcome::Progressed => {}
            SegmentOutcome::Completed => return Ok(()),
            SegmentOutcome::NoOp => panic!("{job:?} had nothing to do"),
        }
    }
    panic!("{job:?} did not complete in {SEGMENT_LIMIT} segments")
}

fn props<const N: usize>(entries: [(u32, Value); N]) -> PropMap {
    entries
        .into_iter()
        .map(|(key, value)| (PropKeyId(key), value))
        .collect()
}

fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

fn every_value() -> Vec<Value> {
    let list = Value::List(vec![
        Value::Null,
        Value::Int(1),
        Value::List(vec![Value::Float(-0.0), Value::Bytes(vec![0])]),
        Value::Map(BTreeMap::from([("in list".to_owned(), text("v"))])),
    ]);
    let map = Value::Map(BTreeMap::from([
        (String::new(), Value::Null),
        ("list".to_owned(), list.clone()),
        (
            "map".to_owned(),
            Value::Map(BTreeMap::from([("é".to_owned(), Value::Bool(false))])),
        ),
    ]));
    vec![
        Value::Null,
        Value::Bool(false),
        Value::Bool(true),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Int(0),
        Value::Int(-1),
        Value::Float(f64::from_bits(0x7ff8_0000_0000_0000)),
        Value::Float(f64::from_bits(0xfff8_0000_0000_0001)),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(f64::from_bits(1)),
        Value::Float(f64::MAX),
        text(""),
        text("a\0b\r\n\"c\"\\"),
        text("é e\u{301} \u{6f22}\u{5b57} \u{1d11e}"),
        Value::Bytes(Vec::new()),
        Value::Bytes(vec![0, 1, 13, 10, 255]),
        Value::List(Vec::new()),
        list,
        Value::Map(BTreeMap::new()),
        map,
    ]
}

/// Every value written both ways: with the entity, and by a later property set. The top-level
/// `Null` is written too and is not stored, so the reference holds `Null` only inside containers.
fn build_all_value_types(db: &Database) -> Result<(), StorageError> {
    let all: PropMap = (0..).map(PropKeyId).zip(every_value()).collect();
    let w = db.begin_write()?;
    let created = w.create_node(vec![LabelId(0)], all.clone())?;
    let updated = w.create_node(vec![], PropMap::new())?;
    let with = w.create_edge(created, updated, RelTypeId(0), all.clone())?;
    let without = w.create_edge(updated, created, RelTypeId(0), PropMap::new())?;
    w.commit()?;

    let w = db.begin_write()?;
    for (key, value) in all {
        w.set_node_prop(updated, key, value.clone())?;
        w.set_edge_prop(without, key, value)?;
    }
    w.set_node_prop(created, PropKeyId(1), Value::Null)?;
    w.set_edge_prop(with, PropKeyId(1), Value::Null)?;
    w.commit()?;
    Ok(())
}

fn build_mutations_and_deletes(db: &Database) -> Result<(), StorageError> {
    let w = db.begin_write()?;
    let a = w.create_node(
        vec![LabelId(0), LabelId(1)],
        props([(0, Value::Int(1)), (1, text("x"))]),
    )?;
    let b = w.create_node(vec![LabelId(1)], props([(0, Value::Int(2))]))?;
    let c = w.create_node(vec![LabelId(2)], props([(0, Value::Int(3))]))?;
    let d = w.create_node(vec![], PropMap::new())?;
    let lone = w.create_node(vec![LabelId(0)], props([(0, Value::Int(5))]))?;
    let ab = w.create_edge(a, b, RelTypeId(0), props([(0, Value::Int(1))]))?;
    let ba = w.create_edge(b, a, RelTypeId(0), PropMap::new())?;
    let ac = w.create_edge(a, c, RelTypeId(1), props([(0, Value::Int(2))]))?;
    w.create_edge(c, c, RelTypeId(1), PropMap::new())?;
    w.create_edge(c, b, RelTypeId(0), PropMap::new())?;
    let ad = w.create_edge(a, d, RelTypeId(2), props([(0, Value::Int(3))]))?;
    w.commit()?;

    let w = db.begin_write()?;
    w.set_node_prop(a, PropKeyId(0), Value::Int(10))?;
    w.set_node_prop(a, PropKeyId(2), Value::Bool(true))?;
    w.remove_node_prop(a, PropKeyId(1))?;
    w.remove_node_prop(b, PropKeyId(9))?;
    w.set_edge_prop(ab, PropKeyId(0), Value::Int(11))?;
    w.set_edge_prop(ab, PropKeyId(1), text("added"))?;
    w.remove_edge_prop(ad, PropKeyId(0))?;
    w.add_label(b, LabelId(3))?;
    w.add_label(b, LabelId(1))?;
    w.remove_label(a, LabelId(1))?;
    w.commit()?;

    let w = db.begin_write()?;
    w.set_edge_prop(ac, PropKeyId(1), text("deleted with its node"))?;
    w.delete_edge(ba)?;
    w.remove_label(c, LabelId(2))?;
    w.delete_node(lone)?;
    w.commit()?;

    // Outgoing, incoming and self-loop edges go with the node.
    db.detach_delete(c)?;

    let w = db.begin_write()?;
    let after = w.create_node(vec![LabelId(0)], PropMap::new())?;
    w.create_edge(d, after, RelTypeId(0), PropMap::new())?;
    w.commit()?;
    Ok(())
}

fn build_dictionary_names(db: &Database) -> Result<(), StorageError> {
    let w = db.begin_write()?;
    let person = w.intern_label("Person")?;
    let city = w.intern_label("Citt\u{e0}")?;
    let knows = w.intern_reltype("KNOWS")?;
    let name = w.intern_propkey("name")?;
    assert_eq!(w.intern_label("Person")?, person);
    let a = w.create_node(vec![person], PropMap::from([(name, text("a"))]))?;
    let b = w.create_node(vec![city], PropMap::new())?;
    w.create_edge(a, b, knows, PropMap::new())?;
    w.commit()?;

    let w = db.begin_write()?;
    w.intern_label("RolledBack")?;
    w.intern_reltype("ROLLED_BACK")?;
    w.intern_propkey("rolled_back")?;
    w.rollback();

    // The ids these get show what the rolled-back names left behind.
    let w = db.begin_write()?;
    let company = w.intern_label("Company")?;
    let lives_in = w.intern_reltype("LIVES_IN")?;
    let same_as_a_label = w.intern_propkey("Person")?;
    w.intern_propkey("\u{540d}\u{524d}")?;
    w.intern_label("Unused")?;
    let c = w.create_node(
        vec![company, person],
        PropMap::from([(same_as_a_label, Value::Int(1))]),
    )?;
    w.create_edge(c, b, lives_in, PropMap::new())?;
    w.commit()?;
    Ok(())
}

/// Values whose order keys differ by type, two that are equal across `Int` and `Float`, a node
/// without the property and a node of another label. Entries of each type stay in the index.
fn build_index_online(db: &Database) -> Result<(), StorageError> {
    let w = db.begin_write()?;
    let person = w.intern_label("Person")?;
    let other = w.intern_label("Other")?;
    let age = w.intern_propkey("age")?;
    let node = |label, value: Value| w.create_node(vec![label], PropMap::from([(age, value)]));
    let updated = node(person, Value::Int(30))?;
    node(person, Value::Float(30.0))?;
    let removed = node(person, text("a"))?;
    let unlabelled = node(person, Value::Bool(true))?;
    let deleted = node(person, Value::Int(-5))?;
    node(person, Value::Float(-0.0))?;
    node(person, Value::Int(0))?;
    node(person, text("b"))?;
    node(person, Value::Bool(false))?;
    let relabelled = node(other, Value::Int(30))?;
    w.create_node(vec![person], PropMap::new())?;
    w.commit()?;

    let registration = db.create_index_named("Person", "age")?;
    run_job(db, registration.job_id)?;

    let w = db.begin_write()?;
    w.create_node(vec![person], PropMap::from([(age, Value::Int(7))]))?;
    w.set_node_prop(updated, age, Value::Int(31))?;
    w.remove_node_prop(removed, age)?;
    w.remove_label(unlabelled, person)?;
    w.delete_node(deleted)?;
    w.add_label(relabelled, person)?;
    w.commit()?;
    Ok(())
}

fn build_index_dropped_and_rebuilt(db: &Database) -> Result<(), StorageError> {
    let (label, prop) = (LabelId(1), PropKeyId(1));
    let w = db.begin_write()?;
    let mut nodes: Vec<NodeId> = Vec::new();
    for i in 0..5 {
        nodes.push(w.create_node(vec![label], PropMap::from([(prop, Value::Int(i % 3))]))?);
    }
    w.commit()?;

    run_job(db, db.create_index(label, prop)?)?;
    run_job(db, db.drop_index(label, prop)?)?;

    let w = db.begin_write()?;
    w.set_node_prop(nodes[0], prop, Value::Int(100))?;
    w.delete_node(nodes[1])?;
    w.commit()?;

    run_job(db, db.create_index(label, prop)?)
}

fn build_index_build_failed_and_reclaimed(db: &Database) -> Result<(), StorageError> {
    let (label, prop) = (LabelId(1), PropKeyId(1));
    let w = db.begin_write()?;
    for value in [
        Value::Int(1),
        Value::Int(2),
        Value::List(vec![Value::Int(3)]),
        Value::Int(4),
    ] {
        w.create_node(vec![label], PropMap::from([(prop, value)]))?;
    }
    w.commit()?;

    run_job(db, db.create_index(label, prop)?)?;
    let cleanup = db.reclaim_failed_generations()?;
    assert_eq!(cleanup.len(), 1, "one failed generation to reclaim");
    run_job(db, cleanup[0])
}

/// SplitMix64.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.below(items.len() as u64) as usize])
    }

    /// Indexable values only, so the online index accepts every write.
    fn value(&mut self) -> Value {
        match self.below(4) {
            0 => Value::Int(self.below(7) as i64 - 3),
            1 => Value::Float(self.below(7) as f64 / 2.0),
            2 => Value::Bool(self.below(2) == 0),
            _ => text(["", "a", "b"][self.below(3) as usize]),
        }
    }
}

/// The live ids the operations choose from.
#[derive(Clone, Default)]
struct Live {
    nodes: Vec<NodeId>,
    edges: Vec<(EdgeId, NodeId, NodeId)>,
}

fn build_seeded_mixed_operations(db: &Database) -> Result<(), StorageError> {
    const TRANSACTIONS: u64 = 10;
    const OPERATIONS: u64 = 16;
    const ROLLED_BACK: u64 = 6;

    run_job(db, db.create_index(LabelId(0), PropKeyId(0))?)?;

    let mut random = Random(SEED);
    let mut live = Live::default();
    for transaction in 0..TRANSACTIONS {
        let before = live.clone();
        let w = db.begin_write()?;
        for _ in 0..OPERATIONS {
            let key = PropKeyId(random.below(3) as u32);
            let label = LabelId(random.below(3) as u32);
            match random.below(12) {
                0..=2 => {
                    let mut labels = vec![label];
                    if random.below(2) == 0 {
                        labels.push(LabelId(0));
                    }
                    let props = PropMap::from([(key, random.value())]);
                    live.nodes.push(w.create_node(labels, props)?);
                }
                3 | 4 => {
                    let ends = (random.pick(&live.nodes), random.pick(&live.nodes));
                    if let (Some(src), Some(dst)) = ends {
                        let ty = RelTypeId(random.below(3) as u32);
                        let props = PropMap::from([(key, random.value())]);
                        let edge = w.create_edge(src, dst, ty, props)?;
                        live.edges.push((edge, src, dst));
                    }
                }
                5 => {
                    if let Some(node) = random.pick(&live.nodes) {
                        w.set_node_prop(node, key, random.value())?;
                    }
                }
                6 => {
                    if let Some(node) = random.pick(&live.nodes) {
                        w.remove_node_prop(node, key)?;
                    }
                }
                7 => {
                    if let Some(node) = random.pick(&live.nodes) {
                        w.add_label(node, label)?;
                    }
                }
                8 => {
                    if let Some(node) = random.pick(&live.nodes) {
                        w.remove_label(node, label)?;
                    }
                }
                9 => {
                    if let Some((edge, ..)) = random.pick(&live.edges) {
                        w.set_edge_prop(edge, key, random.value())?;
                    }
                }
                10 => {
                    if let Some((edge, ..)) = random.pick(&live.edges) {
                        w.delete_edge(edge)?;
                        live.edges.retain(|&(e, ..)| e != edge);
                    }
                }
                _ => {
                    if let Some(node) = random.pick(&live.nodes) {
                        w.detach_delete(node)?;
                        live.nodes.retain(|&n| n != node);
                        live.edges
                            .retain(|&(_, src, dst)| src != node && dst != node);
                    }
                }
            }
        }
        if transaction == ROLLED_BACK {
            w.rollback();
            live = before;
        } else {
            w.commit()?;
        }
    }
    Ok(())
}
