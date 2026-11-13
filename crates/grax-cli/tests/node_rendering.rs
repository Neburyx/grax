//! External integration coverage for `grax_cli::render_node` — proves the compact node grammar,
//! label/property ordering, and delegation to `render_value` from outside the crate.

#![forbid(unsafe_code)]

use grax::{DatabaseId, LabelId, NodeId, NodeSnapshot, PropKeyId, PropMap, Value};
use grax_cli::{render_node, OwnedEntityNames};
use grax_wire::EntityNameResolver;

fn snapshot(labels: Vec<LabelId>, props: PropMap) -> NodeSnapshot {
    NodeSnapshot {
        db: DatabaseId(1),
        id: NodeId(1),
        labels,
        props,
    }
}

#[test]
fn renders_the_worked_single_label_single_property_example() {
    let mut names = OwnedEntityNames::new();
    names.insert_label(LabelId(1), "Person");
    names.insert_propkey(PropKeyId(1), "name");

    let mut props = PropMap::new();
    props.insert(PropKeyId(1), Value::Str("Ada".to_string()));
    let node = snapshot(vec![LabelId(1)], props);

    let resolver: &dyn EntityNameResolver = &names;
    let result: Result<String, grax_wire::WireError> = render_node(&node, resolver);
    assert_eq!(result.unwrap(), "(:Person {name:\"Ada\"})");
    // Rendering the same borrowed inputs again produces the same result.
    assert_eq!(
        render_node(&node, resolver).unwrap(),
        "(:Person {name:\"Ada\"})"
    );
}

#[test]
fn preserves_label_vector_and_numeric_property_order_while_delegating_values() {
    let mut names = OwnedEntityNames::new();
    names.insert_label(LabelId(20), "Zebra");
    names.insert_label(LabelId(10), "Alpha");
    names.insert_propkey(PropKeyId(2), "zeta");
    names.insert_propkey(PropKeyId(20), "alpha");

    let mut zeta_map = std::collections::BTreeMap::new();
    zeta_map.insert("line\n".to_string(), Value::Float(f64::NEG_INFINITY));

    let mut props = PropMap::new();
    // Insert in an order distinct from both ascending PropKeyId and resolved-name order.
    props.insert(PropKeyId(20), Value::Int(1));
    props.insert(PropKeyId(2), Value::Map(zeta_map));

    // Label vector order is [20, 10] — neither ascending id order (10, 20) nor alphabetical
    // resolved-name order (Alpha, Zebra) — to prove vector order is preserved verbatim.
    let node = snapshot(vec![LabelId(20), LabelId(10)], props);

    let resolver: &dyn EntityNameResolver = &names;
    let rendered = render_node(&node, resolver).unwrap();
    assert_eq!(
        rendered,
        "(:Zebra:Alpha {zeta:{\"line\\n\": -Infinity}, alpha:1})"
    );
}

#[test]
fn renders_zero_labels_without_a_placeholder() {
    let mut names = OwnedEntityNames::new();
    names.insert_propkey(PropKeyId(1), "name");

    let mut props = PropMap::new();
    props.insert(PropKeyId(1), Value::Str("Ada".to_string()));
    let node = snapshot(Vec::new(), props);

    let resolver: &dyn EntityNameResolver = &names;
    assert_eq!(render_node(&node, resolver).unwrap(), "({name:\"Ada\"})");
}

#[test]
fn omits_empty_property_blocks_for_labeled_and_bare_nodes() {
    let mut names = OwnedEntityNames::new();
    names.insert_label(LabelId(1), "Person");
    let resolver: &dyn EntityNameResolver = &names;

    let labeled_empty_props = snapshot(vec![LabelId(1)], PropMap::new());
    assert_eq!(
        render_node(&labeled_empty_props, resolver).unwrap(),
        "(:Person)"
    );

    // An empty resolver succeeds here: no label or property lookup is attempted for a node with
    // neither, proving the zero/zero case performs no unnecessary resolution and does not panic.
    let empty_names = OwnedEntityNames::new();
    let bare = snapshot(Vec::new(), PropMap::new());
    assert_eq!(render_node(&bare, &empty_names).unwrap(), "()");
}
