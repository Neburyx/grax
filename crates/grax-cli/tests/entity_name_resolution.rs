//! External integration coverage for `grax_cli::OwnedEntityNames` — proves the owned resolver seam
//! is usable from outside the crate and matches the wire trait's exact miss contract.

#![forbid(unsafe_code)]

use grax::{LabelId, PropKeyId, RelTypeId};
use grax_cli::OwnedEntityNames;
use grax_wire::{EntityNameResolver, WireError};

#[test]
fn owns_and_resolves_all_name_kinds_through_the_public_trait() {
    let mut table = OwnedEntityNames::new();
    let label_source = String::from("Person");
    let reltype_source = String::from("KNOWS");
    let propkey_source = String::from("name");
    table.insert_label(LabelId(1), label_source.as_str());
    table.insert_reltype(RelTypeId(2), reltype_source.as_str());
    table.insert_propkey(PropKeyId(3), propkey_source.as_str());
    // The table must own its names: resolution still succeeds after the sources are gone.
    drop(label_source);
    drop(reltype_source);
    drop(propkey_source);

    let resolver: &dyn EntityNameResolver = &table;
    assert_eq!(resolver.label(LabelId(1)).unwrap(), "Person");
    assert_eq!(resolver.reltype(RelTypeId(2)).unwrap(), "KNOWS");
    assert_eq!(resolver.propkey(PropKeyId(3)).unwrap(), "name");
}

#[test]
fn returns_exact_typed_errors_for_missing_names() {
    let table = OwnedEntityNames::new();
    let resolver: &dyn EntityNameResolver = &table;

    assert_eq!(
        resolver.label(LabelId(10)).unwrap_err(),
        WireError::UnresolvedName {
            kind: "label",
            id: 10
        }
    );
    assert_eq!(
        resolver.reltype(RelTypeId(20)).unwrap_err(),
        WireError::UnresolvedName {
            kind: "relationship type",
            id: 20
        }
    );
    assert_eq!(
        resolver.propkey(PropKeyId(30)).unwrap_err(),
        WireError::UnresolvedName {
            kind: "property key",
            id: 30
        }
    );
}

#[test]
fn keeps_equal_numeric_ids_in_independent_namespaces() {
    let mut table = OwnedEntityNames::new();
    table.insert_label(LabelId(7), "Person");

    {
        let resolver: &dyn EntityNameResolver = &table;
        assert_eq!(resolver.label(LabelId(7)).unwrap(), "Person");
        assert_eq!(
            resolver.reltype(RelTypeId(7)).unwrap_err(),
            WireError::UnresolvedName {
                kind: "relationship type",
                id: 7
            }
        );
        assert_eq!(
            resolver.propkey(PropKeyId(7)).unwrap_err(),
            WireError::UnresolvedName {
                kind: "property key",
                id: 7
            }
        );
    }

    table.insert_reltype(RelTypeId(7), "KNOWS");
    table.insert_propkey(PropKeyId(7), "name");

    let resolver: &dyn EntityNameResolver = &table;
    assert_eq!(resolver.label(LabelId(7)).unwrap(), "Person");
    assert_eq!(resolver.reltype(RelTypeId(7)).unwrap(), "KNOWS");
    assert_eq!(resolver.propkey(PropKeyId(7)).unwrap(), "name");
}

#[test]
fn replaces_only_the_reinserted_typed_name() {
    let mut table = OwnedEntityNames::new();
    table.insert_label(LabelId(1), "Person");
    table.insert_reltype(RelTypeId(2), "KNOWS");
    table.insert_propkey(PropKeyId(3), "name");

    table.insert_label(LabelId(1), "Organization");

    let resolver: &dyn EntityNameResolver = &table;
    assert_eq!(resolver.label(LabelId(1)).unwrap(), "Organization");
    assert_eq!(resolver.reltype(RelTypeId(2)).unwrap(), "KNOWS");
    assert_eq!(resolver.propkey(PropKeyId(3)).unwrap(), "name");
}
