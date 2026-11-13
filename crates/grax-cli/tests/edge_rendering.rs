//! External integration coverage for `grax_cli::render_edge` — proves the compact standalone edge
//! grammar, numeric property ordering, and delegation to `render_value` from outside the crate.

#![forbid(unsafe_code)]

use grax::{DatabaseId, EdgeId, EdgeSnapshot, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_cli::{render_edge, OwnedEntityNames};
use grax_wire::EntityNameResolver;

fn edge(db: u128, id: u64, ty: RelTypeId, src: u64, dst: u64, props: PropMap) -> EdgeSnapshot {
    EdgeSnapshot {
        db: DatabaseId(db),
        id: EdgeId(id),
        ty,
        src: NodeId(src),
        dst: NodeId(dst),
        props,
    }
}

#[test]
fn renders_the_worked_example_repeatably_and_ignores_identity_and_endpoints() {
    let mut names = OwnedEntityNames::new();
    names.insert_reltype(RelTypeId(8), "KNOWS");
    names.insert_propkey(PropKeyId(10), "since");

    let mut props = PropMap::new();
    props.insert(PropKeyId(10), Value::Int(2020));
    let first = edge(1, 1, RelTypeId(8), 1, 2, props.clone());

    let resolver: &dyn EntityNameResolver = &names;
    let result: Result<String, grax_wire::WireError> = render_edge(&first, resolver);
    assert_eq!(result.unwrap(), "[:KNOWS {since:2020}]");
    // Rendering the same borrowed inputs again produces the same result.
    assert_eq!(
        render_edge(&first, resolver).unwrap(),
        "[:KNOWS {since:2020}]"
    );

    // Changing only identity/endpoint fields leaves the rendered string unchanged.
    let second = edge(99, 42, RelTypeId(8), 7, 8, props);
    assert_eq!(
        render_edge(&second, resolver).unwrap(),
        "[:KNOWS {since:2020}]"
    );
}

#[test]
fn omits_the_property_block_when_properties_are_empty() {
    let mut names = OwnedEntityNames::new();
    names.insert_reltype(RelTypeId(8), "KNOWS");

    let bare = edge(1, 1, RelTypeId(8), 1, 2, PropMap::new());
    let resolver: &dyn EntityNameResolver = &names;
    assert_eq!(render_edge(&bare, resolver).unwrap(), "[:KNOWS]");
}

#[test]
fn preserves_numeric_property_order_and_delegates_nested_values() {
    let mut names = OwnedEntityNames::new();
    names.insert_reltype(RelTypeId(8), "KNOWS");
    names.insert_propkey(PropKeyId(2), "zeta");
    names.insert_propkey(PropKeyId(20), "alpha");

    let mut zeta_map = std::collections::BTreeMap::new();
    zeta_map.insert("line\n".to_string(), Value::Float(f64::NEG_INFINITY));

    let mut props = PropMap::new();
    // Insert in reverse of ascending PropKeyId order; displayed names sort oppositely too.
    props.insert(PropKeyId(20), Value::Int(1));
    props.insert(PropKeyId(2), Value::Map(zeta_map));

    let with_props = edge(1, 1, RelTypeId(8), 1, 2, props);
    let resolver: &dyn EntityNameResolver = &names;
    let rendered = render_edge(&with_props, resolver).unwrap();
    assert_eq!(
        rendered,
        "[:KNOWS {zeta:{\"line\\n\": -Infinity}, alpha:1}]"
    );
}
