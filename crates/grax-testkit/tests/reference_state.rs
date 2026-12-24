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
fn all_value_types_matches_reference() {
    check("all_value_types", state::all_value_types());
}

#[test]
fn mutations_and_deletes_matches_reference() {
    check("mutations_and_deletes", state::mutations_and_deletes());
}

#[test]
fn dictionary_names_matches_reference() {
    check("dictionary_names", state::dictionary_names());
}

#[test]
fn index_online_matches_reference() {
    check("index_online", state::index_online());
}

#[test]
fn index_dropped_and_rebuilt_matches_reference() {
    check(
        "index_dropped_and_rebuilt",
        state::index_dropped_and_rebuilt(),
    );
}

#[test]
fn index_build_failed_and_reclaimed_matches_reference() {
    check(
        "index_build_failed_and_reclaimed",
        state::index_build_failed_and_reclaimed(),
    );
}

#[test]
fn seeded_mixed_operations_matches_reference() {
    reference::check_row(
        "state",
        "seeded_mixed_operations",
        TARGET,
        Some(state::SEED),
        &state::seeded_mixed_operations(),
    );
}

#[test]
fn held_views_matches_reference() {
    check("held_views", state::held_views());
}

#[test]
fn write_view_matches_reference() {
    check("write_view", state::write_view());
}

#[test]
fn index_job_stages_matches_reference() {
    check("index_job_stages", state::index_job_stages());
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
fn an_altered_index_value_fails_the_comparison() {
    let row = reference::row("state", "index_online");
    let produced = state::index_online();
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, &produced)
        .expect("unaltered reference passes");

    let at = fixture
        .lines
        .iter()
        .position(|l| l.starts_with("index_entries "))
        .expect("an index has entries");
    fixture.lines[at].push_str(" altered");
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
            "an_altered_index_value_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
