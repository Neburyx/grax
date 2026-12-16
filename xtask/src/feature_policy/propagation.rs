//! How a backend selection resolves in each consumer's own build, and across the whole workspace.
//!
//! A consumer's declarations are read in [`super::support_forwarding`]. This module reads what Cargo
//! resolves from them, under both selections (see [`Selection`]): a selection must resolve its own
//! backend feature of `grax-storage` and its own engine and nothing else, so a forgotten forward
//! (no backend), an edge that enables defaults, a second backend, or a test-only feature or dev or
//! build edge that brings the other engine in each fail. Every consumer is read, so the packages
//! that serve (the facade, the CLI, the server) and the benchmark crate are covered like the
//! libraries.
//!
//! Two kinds of evidence, because each sees what the other cannot:
//! - per consumer, `cargo tree -p <consumer>`: one consumer's own build, where a missing forward is
//!   visible (in the workspace union another member's forward would enable the backend);
//! - the whole workspace, [`ResolvedGraph`] from `cargo metadata`: every member at once, where an
//!   absent engine is an empty set and not a failed query, and where a direct dependent of the wrong
//!   engine can be named with its edge kind.

use std::collections::BTreeSet;

use super::resolved_graph::{load_resolved, ResolvedGraph, Selection};
use super::support_forwarding::CONSUMERS;
use super::{
    cargo_stdout, names_below_root, parse_depth_tree, parse_feature_tree, Read, RootedQuery,
    Violation, ENGINE, ROCKSDB, STORAGE, TREE_PREFIX_ARGS,
};

/// The features of `grax-storage` that select no backend and may resolve in any selection.
const TEST_ONLY_FEATURES: [&str; 1] = ["fault-injection"];

/// What one consumer's own build resolves under one selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerResolution {
    pub consumer: String,
    pub selection: Selection,
    /// Every `grax-storage` feature resolved in the consumer's normal and dev build.
    pub storage_features: BTreeSet<String>,
    /// Which of the two engine crates the consumer's normal, dev and build graph contains.
    pub engines: BTreeSet<String>,
}

const STORAGE_FEATURES_PROBE: RootedQuery = RootedQuery {
    label: "storage-features",
    root: STORAGE,
    read: Read::RootFeatures,
    args: &[],
};

/// The `cargo tree` arguments for one consumer and selection: the inverse feature tree of
/// `grax-storage` (`features`), or the consumer's whole graph (the engines present).
pub fn cell_args(
    consumer: &'static str,
    selection: Selection,
    features: bool,
) -> Vec<&'static str> {
    let mut args = TREE_PREFIX_ARGS.to_vec();
    args.extend(["-p", consumer]);
    args.extend(selection.args());
    if features {
        args.extend([
            "-e",
            "normal,dev,features",
            "--target",
            "all",
            "-i",
            STORAGE,
        ]);
    } else {
        args.extend(["-e", "normal,dev,build", "--target", "all"]);
    }
    args
}

/// Parse the two trees of one cell. A tree whose root is not the expected package is incomplete
/// evidence, not an empty result.
pub fn parse_cell(
    consumer: &'static str,
    selection: Selection,
    features_tree: &str,
    graph_tree: &str,
) -> Result<ConsumerResolution, Violation> {
    let storage_features =
        names_below_root(&parse_feature_tree(features_tree)?, &STORAGE_FEATURES_PROBE)?;
    let graph_probe = RootedQuery {
        label: "consumer-graph",
        root: consumer,
        read: Read::All,
        args: &[],
    };
    let engines = names_below_root(&parse_depth_tree(graph_tree)?, &graph_probe)?
        .into_iter()
        .filter(|name| name == ENGINE || name == ROCKSDB)
        .collect();
    Ok(ConsumerResolution {
        consumer: consumer.to_owned(),
        selection,
        storage_features,
        engines,
    })
}

/// Read one cell from the live graph.
pub fn consumer_resolution(
    consumer: &'static str,
    selection: Selection,
) -> Result<ConsumerResolution, Violation> {
    let features = cargo_stdout(&cell_args(consumer, selection, true))?;
    let graph = cargo_stdout(&cell_args(consumer, selection, false))?;
    parse_cell(consumer, selection, &features, &graph)
}

fn check_cell(cell: &ConsumerResolution) -> Vec<Violation> {
    let selection = cell.selection;
    let who = format!(
        "{} under the {} selection",
        cell.consumer,
        selection.label()
    );
    let mut violations = Vec::new();
    if cell.storage_features.is_empty() {
        violations.push(Violation(format!(
            "{who} resolves no {STORAGE} backend feature (zero selection)"
        )));
    } else if !cell.storage_features.contains(selection.backend()) {
        violations.push(Violation(format!(
            "{who} does not resolve {STORAGE} feature {}",
            selection.backend()
        )));
    }
    for feature in &cell.storage_features {
        if feature != selection.backend() && !TEST_ONLY_FEATURES.contains(&feature.as_str()) {
            violations.push(Violation(format!(
                "{who} resolves {STORAGE} feature {feature}, which is not allowed"
            )));
        }
    }
    if !cell.engines.contains(selection.engine()) {
        violations.push(Violation(format!(
            "{who} resolves no {} dependency",
            selection.engine()
        )));
    }
    if cell.engines.contains(selection.other_engine()) {
        violations.push(Violation(format!(
            "{who} resolves {}, the other engine",
            selection.other_engine()
        )));
    }
    violations
}

/// Every consumer, under each selection, resolves its own backend and engine only. Each cell must be
/// present exactly once.
pub fn check_consumer_resolution(cells: &[ConsumerResolution]) -> Vec<Violation> {
    let mut violations = Vec::new();
    for consumer in &CONSUMERS {
        for selection in Selection::ALL {
            let found: Vec<&ConsumerResolution> = cells
                .iter()
                .filter(|cell| cell.consumer == consumer.name && cell.selection == selection)
                .collect();
            match found.as_slice() {
                [cell] => violations.extend(check_cell(cell)),
                _ => violations.push(Violation(format!(
                    "incomplete graph evidence: {} resolution cells for {} under the {} selection",
                    found.len(),
                    consumer.name,
                    selection.label()
                ))),
            }
        }
    }
    violations
}

/// Under a selection the workspace resolves its own engine and not the other; a second engine names
/// the packages that depend on it directly.
pub fn check_workspace_resolution(selection: Selection, graph: &ResolvedGraph) -> Vec<Violation> {
    let who = format!("the workspace under the {} selection", selection.label());
    let mut violations = Vec::new();
    if !graph.packages.contains(selection.engine()) {
        violations.push(Violation(format!(
            "{who} resolves no {}",
            selection.engine()
        )));
    }
    let other = selection.other_engine();
    if graph.packages.contains(other) {
        let dependents = graph.dependents(other);
        if dependents.is_empty() {
            violations.push(Violation(format!("{who} resolves {other}")));
        }
        for (name, kind) in dependents {
            violations.push(Violation(format!(
                "{name} depends on {other} ({kind:?}) in {who}"
            )));
        }
    }
    violations
}

/// The resolution rules over live evidence: every consumer's cells, then the workspace.
pub fn propagation_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut cells = Vec::new();
    for consumer in &CONSUMERS {
        for selection in Selection::ALL {
            match consumer_resolution(consumer.name, selection) {
                Ok(cell) => cells.push(cell),
                Err(error) => violations.push(error),
            }
        }
    }
    violations.extend(check_consumer_resolution(&cells));
    for selection in Selection::ALL {
        match load_resolved(selection) {
            Ok(graph) => violations.extend(check_workspace_resolution(selection, &graph)),
            Err(error) => violations.push(error),
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::super::support_forwarding::RESOLUTION_QUERIES;
    use super::super::{DependencyKind, BACKEND_FEATURE, ROCKSDB_BACKEND_FEATURE};
    use super::*;

    fn cell(consumer: &str, selection: Selection) -> ConsumerResolution {
        ConsumerResolution {
            consumer: consumer.to_owned(),
            selection,
            storage_features: BTreeSet::from([selection.backend().to_owned()]),
            engines: BTreeSet::from([selection.engine().to_owned()]),
        }
    }

    fn correct() -> Vec<ConsumerResolution> {
        CONSUMERS
            .iter()
            .flat_map(|consumer| Selection::ALL.map(|selection| cell(consumer.name, selection)))
            .collect()
    }

    /// The messages when `consumer` resolves exactly these features and engines under `selection`.
    fn resolving(
        consumer: &str,
        selection: Selection,
        features: &[&str],
        engines: &[&str],
    ) -> Vec<String> {
        let mut cells = correct();
        let target = cells
            .iter_mut()
            .find(|cell| cell.consumer == consumer && cell.selection == selection)
            .unwrap();
        target.storage_features = features.iter().map(|f| (*f).to_owned()).collect();
        target.engines = engines.iter().map(|e| (*e).to_owned()).collect();
        check_consumer_resolution(&cells)
            .into_iter()
            .map(|violation| violation.0)
            .collect()
    }

    #[test]
    fn the_expected_resolution_passes_with_a_test_only_feature() {
        assert_eq!(check_consumer_resolution(&correct()), Vec::new());
        for selection in Selection::ALL {
            assert_eq!(
                resolving(
                    "grax-query",
                    selection,
                    &[selection.backend(), "fault-injection"],
                    &[selection.engine()]
                ),
                Vec::<String>::new()
            );
        }
    }

    #[test]
    fn a_forgotten_forward_resolves_no_backend() {
        for consumer in &CONSUMERS {
            assert_eq!(
                resolving(consumer.name, Selection::Rocksdb, &[], &[]),
                [
                    format!(
                        "{} under the rocksdb selection resolves no {STORAGE} backend feature \
                         (zero selection)",
                        consumer.name
                    ),
                    format!(
                        "{} under the rocksdb selection resolves no {ROCKSDB} dependency",
                        consumer.name
                    ),
                ]
            );
        }
    }

    #[test]
    fn a_forgotten_default_edge_resolves_the_first_backend_under_a_second_selection() {
        let who = "grax-cli under the rocksdb selection";
        assert_eq!(
            resolving(
                "grax-cli",
                Selection::Rocksdb,
                &[ROCKSDB_BACKEND_FEATURE, BACKEND_FEATURE, "default"],
                &[ROCKSDB, ENGINE]
            ),
            [
                format!("{who} resolves {STORAGE} feature {BACKEND_FEATURE}, which is not allowed"),
                format!("{who} resolves {STORAGE} feature default, which is not allowed"),
                format!("{who} resolves {ENGINE}, the other engine"),
            ]
        );
    }

    #[test]
    fn a_planted_tree_with_an_inherited_default_edge_fails_from_raw_text() {
        // What `cargo tree` prints when a consumer's edge to storage keeps its defaults, in a graph
        // that selected the second backend: `default` and the first backend resolve beside it.
        let features = format!(
            "0{STORAGE} v0.1.0 (/w)\n\
             1{STORAGE} feature \"{ROCKSDB_BACKEND_FEATURE}\"\n\
             1{STORAGE} feature \"{BACKEND_FEATURE}\"\n\
             2{STORAGE} feature \"default\"\n\
             3grax-cli feature \"default\" (command-line)\n"
        );
        let graph = format!(
            "0grax-cli v0.1.0 (/w)\n1{STORAGE} v0.1.0 (/w)\n2{ROCKSDB} v0.25.0\n2{ENGINE} v4.0.0\n"
        );
        let found = parse_cell("grax-cli", Selection::Rocksdb, &features, &graph).unwrap();
        let who = "grax-cli under the rocksdb selection";
        assert_eq!(
            check_cell(&found),
            [
                Violation(format!(
                    "{who} resolves {STORAGE} feature {BACKEND_FEATURE}, which is not allowed"
                )),
                Violation(format!(
                    "{who} resolves {STORAGE} feature default, which is not allowed"
                )),
                Violation(format!("{who} resolves {ENGINE}, the other engine")),
            ]
        );
    }

    #[test]
    fn the_other_engine_below_a_consumer_is_rejected_whatever_brings_it() {
        // The feature tree is clean; only the graph tree names the other engine: first as a direct
        // dependency of the consumer (a dev or build edge reads the same), then deep in another crate.
        let features =
            format!("0{STORAGE} v0.1.0 (/w)\n1{STORAGE} feature \"{ROCKSDB_BACKEND_FEATURE}\"\n");
        for graph in [
            format!(
                "0grax-server v0.1.0 (/w)\n1{STORAGE} v0.1.0 (/w)\n2{ROCKSDB} v0.25.0\n1{ENGINE} v4.0.0\n"
            ),
            format!(
                "0grax-server v0.1.0 (/w)\n1{STORAGE} v0.1.0 (/w)\n2{ROCKSDB} v0.25.0\n\
                 1grax-testkit v0.1.0 (/w)\n2some-crate v1.0.0\n3{ENGINE} v4.0.0\n"
            ),
        ] {
            let found = parse_cell("grax-server", Selection::Rocksdb, &features, &graph).unwrap();
            assert_eq!(
                check_cell(&found),
                [Violation(format!(
                    "grax-server under the rocksdb selection resolves {ENGINE}, the other engine"
                ))]
            );
        }
    }

    #[test]
    fn a_dual_selection_is_rejected_in_both_selections() {
        for selection in Selection::ALL {
            let other_feature = if selection == Selection::Default {
                ROCKSDB_BACKEND_FEATURE
            } else {
                BACKEND_FEATURE
            };
            let found = resolving(
                "grax-server",
                selection,
                &[selection.backend(), other_feature],
                &[ENGINE, ROCKSDB],
            );
            let who = format!("grax-server under the {} selection", selection.label());
            assert_eq!(
                found,
                [
                    format!(
                        "{who} resolves {STORAGE} feature {other_feature}, which is not allowed"
                    ),
                    format!(
                        "{who} resolves {}, the other engine",
                        selection.other_engine()
                    ),
                ]
            );
        }
    }

    #[test]
    fn a_test_only_feature_that_resolves_the_other_engine_is_rejected() {
        // The shape of a test-only feature that enables the first backend in a graph that selected
        // the second: the feature and the engine both appear, with no `default` marker.
        let found = resolving(
            "grax-query",
            Selection::Rocksdb,
            &[ROCKSDB_BACKEND_FEATURE, "fault-injection", BACKEND_FEATURE],
            &[ROCKSDB, ENGINE],
        );
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found[0].ends_with(&format!("{BACKEND_FEATURE}, which is not allowed")));
        assert!(found[1].ends_with(&format!("resolves {ENGINE}, the other engine")));
    }

    #[test]
    fn the_default_selection_resolving_the_second_backend_is_rejected() {
        let who = "graxbench under the default selection";
        assert_eq!(
            resolving(
                "graxbench",
                Selection::Default,
                &[ROCKSDB_BACKEND_FEATURE],
                &[ROCKSDB]
            ),
            [
                format!("{who} does not resolve {STORAGE} feature {BACKEND_FEATURE}"),
                format!(
                    "{who} resolves {STORAGE} feature {ROCKSDB_BACKEND_FEATURE}, which is not allowed"
                ),
                format!("{who} resolves no {ENGINE} dependency"),
                format!("{who} resolves {ROCKSDB}, the other engine"),
            ]
        );
    }

    #[test]
    fn a_missing_or_doubled_cell_is_incomplete_evidence() {
        let mut missing = correct();
        missing
            .retain(|cell| !(cell.consumer == "grax-cli" && cell.selection == Selection::Rocksdb));
        assert_eq!(
            check_consumer_resolution(&missing),
            [Violation(
                "incomplete graph evidence: 0 resolution cells for grax-cli under the rocksdb \
                 selection"
                    .to_owned()
            )]
        );
        let mut doubled = correct();
        doubled.push(cell("grax", Selection::Default));
        assert_eq!(
            check_consumer_resolution(&doubled),
            [Violation(
                "incomplete graph evidence: 2 resolution cells for grax under the default \
                 selection"
                    .to_owned()
            )]
        );
    }

    fn graph(engine: &str, extra: &[(&str, &str, DependencyKind)]) -> ResolvedGraph {
        let mut graph = ResolvedGraph::default();
        graph
            .packages
            .extend(["grax".to_owned(), STORAGE.to_owned(), engine.to_owned()]);
        graph.edges.push((
            STORAGE.to_owned(),
            engine.to_owned(),
            DependencyKind::Normal,
        ));
        for (from, to, kind) in extra {
            graph.packages.insert((*to).to_owned());
            graph
                .edges
                .push(((*from).to_owned(), (*to).to_owned(), *kind));
        }
        graph
    }

    #[test]
    fn each_selection_resolves_its_own_engine_in_the_workspace() {
        for selection in Selection::ALL {
            assert_eq!(
                check_workspace_resolution(selection, &graph(selection.engine(), &[])),
                Vec::new()
            );
        }
    }

    #[test]
    fn a_second_engine_in_the_workspace_graph_names_its_dependents() {
        let planted = graph(
            ROCKSDB,
            &[
                ("grax-query", ENGINE, DependencyKind::Dev),
                ("graxbench", ENGINE, DependencyKind::Normal),
                ("grax-cli", ENGINE, DependencyKind::Build),
            ],
        );
        let who = "the workspace under the rocksdb selection";
        assert_eq!(
            check_workspace_resolution(Selection::Rocksdb, &planted),
            [
                Violation(format!("grax-query depends on {ENGINE} (Dev) in {who}")),
                Violation(format!("graxbench depends on {ENGINE} (Normal) in {who}")),
                Violation(format!("grax-cli depends on {ENGINE} (Build) in {who}")),
            ]
        );
        let mut orphan = graph(ROCKSDB, &[]);
        orphan.packages.insert(ENGINE.to_owned());
        assert_eq!(
            check_workspace_resolution(Selection::Rocksdb, &orphan),
            [Violation(format!("{who} resolves {ENGINE}"))]
        );
    }

    #[test]
    fn a_selection_that_reaches_no_engine_is_rejected() {
        let mut none = ResolvedGraph::default();
        none.packages.insert(STORAGE.to_owned());
        for selection in Selection::ALL {
            assert_eq!(
                check_workspace_resolution(selection, &none),
                [Violation(format!(
                    "the workspace under the {} selection resolves no {}",
                    selection.label(),
                    selection.engine()
                ))]
            );
        }
        // The default selection resolving only the second engine: no first engine, and the second
        // engine's direct dependent is named.
        assert_eq!(
            check_workspace_resolution(Selection::Default, &graph(ROCKSDB, &[])),
            [
                Violation(format!(
                    "the workspace under the default selection resolves no {ENGINE}"
                )),
                Violation(format!(
                    "{STORAGE} depends on {ROCKSDB} (Normal) in the workspace under the default \
                     selection"
                )),
            ]
        );
    }

    #[test]
    fn malformed_resolution_evidence_is_rejected() {
        let features = "0grax-storage v0.1.0 (/w)\n1grax-storage feature \"fault-injection\"\n";
        let graph =
            format!("0grax-cli v0.1.0 (/w)\n1grax-storage v0.1.0 (/w)\n2{ROCKSDB} v0.25.0\n");
        assert!(parse_cell("grax-cli", Selection::Rocksdb, features, &graph).is_ok());
        assert!(parse_cell("grax", Selection::Rocksdb, features, &graph).is_err());
        assert!(parse_cell("grax-cli", Selection::Rocksdb, "", &graph).is_err());
        assert!(parse_cell("grax-cli", Selection::Rocksdb, features, "").is_err());
        let wrong_root = "0grax-query v0.1.0 (/w)\n1grax-query feature \"x\"\n";
        assert!(parse_cell("grax-cli", Selection::Rocksdb, wrong_root, &graph).is_err());
    }

    #[test]
    fn a_cell_reads_the_storage_features_and_the_engines_of_raw_trees() {
        let features = format!(
            "0{STORAGE} v0.1.0 (/w)\n\
             1{STORAGE} feature \"{ROCKSDB_BACKEND_FEATURE}\"\n\
             2grax-cli feature \"{ROCKSDB_BACKEND_FEATURE}\" (command-line)\n\
             1{STORAGE} feature \"fault-injection\"\n\
             2grax-query v0.1.0 (/w)\n"
        );
        let graph = format!(
            "0grax-cli v0.1.0 (/w)\n1{STORAGE} v0.1.0 (/w)\n2{ROCKSDB} v0.25.0\n\
             3librocksdb-sys v0.17.0\n1serde v1.0.0\n"
        );
        let found = parse_cell("grax-cli", Selection::Rocksdb, &features, &graph).unwrap();
        assert_eq!(
            found.storage_features,
            BTreeSet::from([
                ROCKSDB_BACKEND_FEATURE.to_owned(),
                "fault-injection".to_owned()
            ])
        );
        assert_eq!(found.engines, BTreeSet::from([ROCKSDB.to_owned()]));
        assert_eq!(check_cell(&found), Vec::new());
    }

    #[test]
    fn the_cell_queries_pin_their_package_selection_kinds_and_target() {
        let prefix = "tree --locked --prefix depth --color never";
        assert_eq!(
            cell_args("grax-cli", Selection::Default, true).join(" "),
            format!("{prefix} -p grax-cli -e normal,dev,features --target all -i grax-storage")
        );
        assert_eq!(
            cell_args("graxbench", Selection::Rocksdb, true).join(" "),
            format!(
                "{prefix} -p graxbench --no-default-features --features backend-rocksdb \
                 -e normal,dev,features --target all -i grax-storage"
            )
        );
        assert_eq!(
            cell_args("grax-server", Selection::Rocksdb, false).join(" "),
            format!(
                "{prefix} -p grax-server --no-default-features --features backend-rocksdb \
                 -e normal,dev,build --target all"
            )
        );
    }

    #[test]
    fn the_default_testkit_cell_runs_the_strict_support_query() {
        // The stricter default-selection query of the support crates (exactly the backend feature,
        // no test-only one) is the same command as the testkit cell, so the cell covers it and the
        // two cannot drift apart unnoticed.
        let strict = RESOLUTION_QUERIES
            .iter()
            .find(|query| query.label == "grax-testkit-dev")
            .expect("the strict testkit query exists");
        assert_eq!(
            cell_args("grax-testkit", Selection::Default, true),
            strict.command_args()
        );
    }

    #[test]
    fn the_live_workspace_satisfies_the_propagation_policy() {
        assert_eq!(propagation_violations(), Vec::new());
    }
}
