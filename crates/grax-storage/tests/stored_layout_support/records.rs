//! Node and edge records and the six dictionary families, through each write that stores them.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, RelTypeId, Value};
use grax_storage::{EdgeRecord, NodeRecord};

use super::closure::RECORD_SCRIPT;
use super::expected::*;
use super::Store;

const SECOND_LABEL: u32 = LABEL + 1;

/// One property of each value kind, `Null` nested only.
fn every_kind() -> BTreeMap<PropKeyId, Value> {
    let values = [
        Value::Bool(true),
        Value::Int(i64::MIN),
        Value::Float(-0.0),
        Value::Float(f64::from_bits(0x7FF8_0000_0000_0001)),
        Value::Str("\u{e9}\0x".into()),
        Value::Bytes(vec![0x00, 0xFF]),
        Value::List(vec![Value::Int(1), Value::Null]),
        Value::Map(BTreeMap::from([
            ("a".to_owned(), Value::Str(String::new())),
            ("k".to_owned(), Value::Null),
        ])),
    ];
    (1..).map(PropKeyId).zip(values).collect()
}

/// A new value kind or record field stops this from compiling until its bytes are recorded.
fn kinds(value: &Value, found: &mut BTreeSet<&'static str>) {
    let kind = match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Str(_) => "str",
        Value::Bytes(_) => "bytes",
        Value::List(items) => {
            items.iter().for_each(|item| kinds(item, found));
            "list"
        }
        Value::Map(entries) => {
            entries.values().for_each(|item| kinds(item, found));
            "map"
        }
    };
    found.insert(kind);
}

#[test]
fn the_recorded_properties_hold_every_value_kind() {
    // Read from the recorded bytes, so that a vector lacking a kind cannot pass.
    let NodeRecord { labels: _, props } =
        postcard::from_bytes(&hex(NODE_EVERY_KIND)).expect("the recorded node");
    let EdgeRecord {
        src: _,
        dst: _,
        ty: _,
        props: _,
    } = EdgeRecord {
        src: NodeId(0),
        dst: NodeId(0),
        ty: RelTypeId(0),
        props: BTreeMap::new(),
    };
    let mut found = BTreeSet::new();
    props.values().for_each(|value| kinds(value, &mut found));
    assert_eq!(found.len(), 8, "{found:?}");
}

#[test]
fn each_record_and_dictionary_write_stores_the_recorded_bytes() {
    let mut store = Store::seeded();
    let (x, y) = (NODE, NODE + 1);
    let node = |store: &mut Store, id: u64, record: &str| {
        store.rows.alter("nodes", &id.to_be_bytes(), &hex(record));
    };
    let edge = |store: &mut Store, record: &str| {
        store.rows.alter("edges", &EDGE.to_be_bytes(), &hex(record));
    };

    let txn = store.db().begin_write().unwrap();
    assert_eq!(txn.intern_label("A").unwrap(), LabelId(LABEL));
    assert_eq!(txn.intern_label("B").unwrap(), LabelId(SECOND_LABEL));
    assert_eq!(txn.intern_reltype("R").unwrap(), RelTypeId(RELTYPE));
    assert_eq!(txn.intern_propkey("p").unwrap(), PropKeyId(PROPKEY));
    txn.commit().unwrap();
    store.rows.add_all(&name_rows());
    store.rows.add_all(&[
        row("label_fwd", *b"B", SECOND_LABEL.to_be_bytes()),
        row("label_rev", SECOND_LABEL.to_be_bytes(), *b"B"),
    ]);
    store.rows.commit(&[
        ("next_label_id", 2),
        ("next_reltype_id", 1),
        ("next_propkey_id", 1),
    ]);
    store.check("names interned");

    let created_node = [("next_node_id", 1), ("stat_node_count", 1)];
    let labels = vec![LabelId(SECOND_LABEL), LabelId(LABEL), LabelId(SECOND_LABEL)];
    let mut props = every_kind();
    props.insert(PropKeyId(9), Value::Null);
    assert_eq!(store.db().create_node(labels, props).unwrap(), NodeId(x));
    store.rows.add_all(&[
        row("nodes", x.to_be_bytes(), hex(NODE_EVERY_KIND)),
        label_row(LABEL, x),
        label_row(SECOND_LABEL, x),
    ]);
    let first = LABEL.to_be_bytes();
    let second = SECOND_LABEL.to_be_bytes();
    store.rows.count("stat_label_count", &first, 1);
    store.rows.count("stat_label_count", &second, 1);
    store.rows.commit(&created_node);
    store.check("node with every value kind");

    let made = store.db().create_node(Vec::new(), BTreeMap::new()).unwrap();
    assert_eq!(made, NodeId(y));
    store.rows.add_all(&[node_row(y)]);
    store.rows.commit(&created_node);
    store.check("empty node");

    store
        .db()
        .add_label(NodeId(y), LabelId(SECOND_LABEL))
        .unwrap();
    node(&mut store, y, NODE_SECOND_LABEL);
    store.rows.add_all(&[label_row(SECOND_LABEL, y)]);
    store.rows.count("stat_label_count", &second, 2);
    store.rows.commit(&[]);
    store.check("second label added");

    store.db().add_label(NodeId(y), LabelId(LABEL)).unwrap();
    node(&mut store, y, NODE_BOTH_LABELS);
    store.rows.add_all(&[label_row(LABEL, y)]);
    store.rows.count("stat_label_count", &first, 2);
    store.rows.commit(&[]);
    store.check("first label added");

    store
        .db()
        .remove_label(NodeId(y), LabelId(SECOND_LABEL))
        .unwrap();
    node(&mut store, y, NODE_FIRST_LABEL);
    store.rows.remove_all(&[label_row(SECOND_LABEL, y)]);
    store.rows.count("stat_label_count", &second, 1);
    store.rows.commit(&[]);
    store.check("second label removed");

    store
        .db()
        .set_node_prop(NodeId(y), PropKeyId(1), Value::Int(-1))
        .unwrap();
    node(&mut store, y, NODE_INT_PROPERTY);
    store.rows.commit(&[]);
    store.check("node property set");

    store
        .db()
        .remove_node_prop(NodeId(y), PropKeyId(1))
        .unwrap();
    node(&mut store, y, NODE_FIRST_LABEL);
    store.rows.commit(&[]);
    store.check("node property removed");

    let props = BTreeMap::from([(PropKeyId(1), Value::Int(1)), (PropKeyId(9), Value::Null)]);
    let made = store
        .db()
        .create_edge(NodeId(x), NodeId(y), RelTypeId(RELTYPE), props)
        .unwrap();
    assert_eq!(made, EdgeId(EDGE));
    store
        .rows
        .add_all(&adjacency_rows(EDGE, x, y, EDGE_ONE_PROPERTY));
    store.rows.count("degree", &degree_key(x, 0, RELTYPE), 1);
    store.rows.count("degree", &degree_key(y, 1, RELTYPE), 1);
    let ty = RELTYPE.to_be_bytes();
    store.rows.count("stat_reltype_count", &ty, 1);
    let created_edge = [
        ("next_edge_id", 1),
        ("stat_edge_count", 1),
        ("stat_edges_created", 1),
    ];
    store.rows.commit(&created_edge);
    store.check("edge created");

    store
        .db()
        .set_edge_prop(EdgeId(EDGE), PropKeyId(2), Value::Str("x".into()))
        .unwrap();
    edge(&mut store, EDGE_TWO_PROPERTIES);
    store.rows.commit(&[]);
    store.check("edge property set");

    store
        .db()
        .remove_edge_prop(EdgeId(EDGE), PropKeyId(1))
        .unwrap();
    edge(&mut store, EDGE_SECOND_PROPERTY);
    store.rows.commit(&[]);
    store.check("first edge property removed");

    store
        .db()
        .remove_edge_prop(EdgeId(EDGE), PropKeyId(2))
        .unwrap();
    edge(&mut store, EDGE_PLAIN);
    store.rows.commit(&[]);
    store.check("second edge property removed");

    let (third, fourth) = (NODE + 2, NODE + 3);
    let txn = store.db().begin_write().unwrap();
    txn.ingest(|batch| {
        let a = batch.create_node(vec![LabelId(LABEL)], BTreeMap::new())?;
        let b = batch.create_node(vec![LabelId(LABEL)], BTreeMap::new())?;
        assert_eq!((a, b), (NodeId(third), NodeId(fourth)));
        batch.create_edge(a, b, RelTypeId(RELTYPE), BTreeMap::new())
    })
    .unwrap();
    txn.commit().unwrap();
    for id in [third, fourth] {
        store.rows.add_all(&[
            row("nodes", id.to_be_bytes(), hex(NODE_FIRST_LABEL)),
            label_row(LABEL, id),
        ]);
    }
    store.rows.count("stat_label_count", &first, 4);
    store.rows.add_all(&adjacency_rows(
        EDGE + 1,
        third,
        fourth,
        EDGE_BETWEEN_LATER_NODES,
    ));
    store
        .rows
        .count("degree", &degree_key(third, 0, RELTYPE), 1);
    store
        .rows
        .count("degree", &degree_key(fourth, 1, RELTYPE), 1);
    store.rows.count("stat_reltype_count", &ty, 2);
    store.rows.commit(&[
        ("next_node_id", 2),
        ("stat_node_count", 2),
        ("next_edge_id", 1),
        ("stat_edge_count", 1),
        ("stat_edges_created", 1),
    ]);
    store.check("bulk ingested");

    store.wrote(&RECORD_SCRIPT);
}
