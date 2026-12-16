//! Compare the selected engine's graph state with the recorded references, one test per row.

use std::path::Path;

use grax_testkit::reference::{self, state, Fixture, Refusal, REFERENCE_DIR};

const TARGET: &str = env!("CARGO_CRATE_NAME");

fn check(row: &str, produced: Vec<String>) {
    reference::check_row("state", row, TARGET, None, &produced);
}

#[test]
fn empty_matches_reference() {
    check("empty", state::empty());
}

#[test]
fn chain_matches_reference() {
    check("chain", state::chain());
}

#[test]
fn wide_properties_matches_reference() {
    check("wide_properties", state::wide_properties());
}

#[test]
fn supernode_matches_reference() {
    check("supernode", state::supernode());
}

#[test]
fn tree_matches_reference() {
    check("tree", state::tree());
}

#[test]
fn complete_graph_matches_reference() {
    check("complete_graph", state::complete_graph());
}

#[test]
fn parallel_edges_and_self_loops_matches_reference() {
    check(
        "parallel_edges_and_self_loops",
        state::parallel_edges_and_self_loops(),
    );
}

#[test]
fn an_altered_value_fails_the_comparison() {
    let row = reference::row("state", "chain");
    let produced = state::chain();
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, &produced)
        .expect("unaltered reference passes");

    let at = fixture
        .lines
        .iter()
        .position(|l| l == "node_count 6")
        .expect("the chain has six nodes");
    fixture.lines[at] = "node_count 7".to_owned();
    fixture.reseal();

    match fixture.verify(row, None, &produced) {
        Err(Refusal::Differs { line, .. }) => assert_eq!(line, at + 1),
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn listing_matches_registry() {
    reference::assert_listing(
        TARGET,
        &[
            "an_altered_value_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
