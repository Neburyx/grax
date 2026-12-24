#![forbid(unsafe_code)]
//! Replays a small input derived from the frozen logical workload on the product storage, against
//! expectations the workload crate computes without the product.
//!
//! The ignored tests replay the same edges on the frozen node domain, run once by hand. They need
//! `GRAX_REPLAY_STORES`, a folder for the stores, and `GRAX_REPLAY_LOGS`, a folder that survives
//! the machine stopping.

#[path = "../../../bench/frozen-replay/mapping.rs"]
#[allow(dead_code, reason = "shared with another build that uses other parts")]
mod mapping;
#[path = "../../../bench/frozen-replay/observe.rs"]
#[allow(dead_code, reason = "shared with another build that uses other parts")]
mod observe;
#[path = "../../../bench/frozen-replay/projection.rs"]
#[allow(dead_code, reason = "shared with another build that uses other parts")]
mod projection;

mod frozen_replay_case;

use std::path::{Path, PathBuf};
use std::process::Command;

use frozen_replay_case::{run_case, Case, Folders, Plant};
use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;
use mapping::{Commit, NODES_PER_COMMIT};
use observe::Observer;
use projection::{BASE_EDGES, EDGES, PAYLOADS, REMAPPED_GRAPH_SHA256, REMAPPED_NODES};
use rocksdb_spike_workload::{
    verify_codecs, verify_manifest_digest, EdgeInput, EdgeStream, GraphState, Manifest,
    PayloadKind, Regime, StoredValue,
};

type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// Compare `rows` with what `edges` should have left on `node_count` nodes. Each family's rows are
/// dropped once compared.
fn observe_rows(
    rows: Rows,
    node_count: u64,
    payload: PayloadKind,
    edges: &[EdgeInput],
    commit_sequence: u64,
    state: &GraphState,
) -> Result<projection::Bootstrap, String> {
    let mut observer = Observer::new(payload, node_count, edges, commit_sequence)?;
    for (family, rows) in rows {
        observer.family(family, rows)?;
    }
    observer.finish(state)
}

/// Close the store and open it again.
fn reopen(db: Database, path: &Path) -> Database {
    db.close().unwrap();
    Database::open(path).unwrap()
}

/// The reopened store must hold exactly what `edges` should have left, bootstrap included.
fn assert_stored(
    db: &Database,
    node_count: u64,
    payload: PayloadKind,
    edges: &[EdgeInput],
    commit_sequence: u64,
    state: &GraphState,
) {
    let rows = db.store_rows_for_test().unwrap();
    assert_eq!(
        observe_rows(rows, node_count, payload, edges, commit_sequence, state).unwrap(),
        projection::bootstrap(node_count).unwrap()
    );
}

#[test]
fn the_codecs_the_input_and_the_expected_graph_are_pinned() {
    // The workload crate is built here with this workspace's serializer, not with its own.
    verify_codecs().unwrap();
    verify_manifest_digest(&Manifest::frozen()).unwrap();

    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    assert_eq!(edges.len() as u64, EDGES);
    assert!(edges.iter().map(|edge| edge.edge_id).eq(0..EDGES));
    assert!(edges
        .iter()
        .all(|edge| edge.src < REMAPPED_NODES && edge.dst < REMAPPED_NODES));
    assert!(edges.iter().any(|edge| edge.src > 255));
    assert!(edges[999].self_loop);
    // The frozen one at ordinal 999 and those the fold makes.
    assert_eq!(edges.iter().filter(|edge| edge.self_loop).count(), 6);

    let manifest = Manifest::frozen();
    let stream = EdgeStream::new(&manifest, 0).unwrap();
    assert!(projection::prefix_edges(manifest.node_count().unwrap())
        .unwrap()
        .into_iter()
        .eq(stream.iter().take(EDGES as usize)));

    let bootstrap = projection::bootstrap(REMAPPED_NODES).unwrap();
    assert_eq!(bootstrap.node_count, 300);
    assert_eq!(bootstrap.next_node_id, 300);
    // 300 rows of an 8-byte key and a 2-byte record; two names of 12 and 15 bytes with 8-byte values.
    assert_eq!(bootstrap.node_table_bytes, 3_000);
    assert_eq!(bootstrap.metadata_bytes, 43);

    for (payload, after_base, after_all) in REMAPPED_GRAPH_SHA256 {
        let state = |edges: &[_], initial| {
            projection::replay(
                REMAPPED_NODES,
                edges,
                payload,
                Regime::Server,
                32,
                0,
                initial,
            )
            .unwrap()
            .report
            .expected_graph_state
        };
        let base = state(&edges[..BASE_EDGES], None);
        assert_eq!(base.graph_sha256, after_base, "{payload:?} base");
        let all = state(&edges, None);
        assert_eq!(all.graph_sha256, after_all, "{payload:?} all");
        assert_eq!(state(&edges[BASE_EDGES..], Some(&base)), all);
    }
}

#[test]
fn a_bootstrap_larger_than_one_commit_keeps_its_ids() {
    let target = TemporaryDatabaseTarget::reserve("frozen-bootstrap").unwrap();
    let db = Database::create(target.path()).unwrap();
    let nodes = NODES_PER_COMMIT + 1;
    assert_eq!(mapping::bootstrap_nodes(&db, nodes).unwrap(), 2);
    assert_eq!(db.node_count().unwrap(), nodes);
    db.close().unwrap();
}

#[test]
fn a_value_the_payloads_never_hold_is_refused() {
    assert!(mapping::product_value(StoredValue::Null).is_err());
}

#[test]
fn both_write_paths_commit_the_expected_groups_and_leave_the_expected_store() {
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let cells = [
        (Regime::Server, 32, [vec![32; 31], vec![9]].concat()),
        (Regime::Ingest, 1_000, vec![1_000, 1]),
    ];
    for payload in PAYLOADS {
        for (regime, setting, sizes) in &cells {
            let cell = format!("{payload:?} {regime:?}");
            let target = TemporaryDatabaseTarget::reserve("frozen-replay").unwrap();
            let db = Database::create(target.path()).unwrap();
            let initial = mapping::bootstrap_nodes(&db, REMAPPED_NODES).unwrap();
            assert_eq!(initial, 1, "one bootstrap commit");
            assert_eq!(db.node_count().unwrap(), REMAPPED_NODES);

            let replay = projection::replay(
                REMAPPED_NODES,
                &edges,
                payload,
                *regime,
                *setting,
                initial,
                None,
            )
            .unwrap();
            let commits = mapping::write_transactions(&db, &replay.transactions, payload).unwrap();

            let expected: Vec<Commit> = (initial + 1..)
                .zip(sizes)
                .map(|(sequence, &edges)| Commit { edges, sequence })
                .collect();
            assert_eq!(commits, expected, "{cell}");
            let grouping = observe::grouping(
                &replay,
                REMAPPED_NODES,
                None,
                &commits,
                db.commit_seq().unwrap(),
            )
            .unwrap();
            // Nine mutations an edge, one a self-loop and one a commit, or the ingest's fewer.
            if *regime == Regime::Server {
                assert_eq!(
                    grouping.derived.0.key_mutation_count,
                    9 * EDGES + 6 + commits.len() as u64,
                    "{cell}"
                );
            }

            let db = reopen(db, target.path());
            assert_stored(
                &db,
                REMAPPED_NODES,
                payload,
                &edges,
                grouping.observed.identity.final_commit_sequence,
                &replay.report.expected_graph_state,
            );
            db.close().unwrap();
        }
    }
}

#[test]
fn a_base_written_edge_by_edge_continues_by_bulk_ingest_after_a_reopen() {
    let payload = PayloadKind::ImdbThreeProperty;
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let target = TemporaryDatabaseTarget::reserve("frozen-continuation").unwrap();
    let db = Database::create(target.path()).unwrap();
    let initial = mapping::bootstrap_nodes(&db, REMAPPED_NODES).unwrap();

    let base = projection::replay(
        REMAPPED_NODES,
        &edges[..BASE_EDGES],
        payload,
        Regime::Server,
        32,
        initial,
        None,
    )
    .unwrap();
    let commits = mapping::write_transactions(&db, &base.transactions, payload).unwrap();
    observe::grouping(
        &base,
        REMAPPED_NODES,
        None,
        &commits,
        db.commit_seq().unwrap(),
    )
    .unwrap();
    let base_sequence = base.report.physical_commits.final_commit_sequence;
    let base_state = &base.report.expected_graph_state;
    let db = reopen(db, target.path());
    assert_stored(
        &db,
        REMAPPED_NODES,
        payload,
        &edges[..BASE_EDGES],
        base_sequence,
        base_state,
    );

    let interval = projection::replay(
        REMAPPED_NODES,
        &edges[BASE_EDGES..],
        payload,
        Regime::Ingest,
        100,
        base_sequence,
        Some(base_state),
    )
    .unwrap();
    let commits = mapping::write_transactions(&db, &interval.transactions, payload).unwrap();
    let sizes: Vec<u64> = commits.iter().map(|commit| commit.edges).collect();
    assert_eq!(sizes, [100, 100, 100, 100, 100, 1]);
    observe::grouping(
        &interval,
        REMAPPED_NODES,
        Some(base_state),
        &commits,
        db.commit_seq().unwrap(),
    )
    .unwrap();
    let db = reopen(db, target.path());
    assert_stored(
        &db,
        REMAPPED_NODES,
        payload,
        &edges,
        interval.report.physical_commits.final_commit_sequence,
        &interval.report.expected_graph_state,
    );
    db.close().unwrap();
}

/// A store on the small domain with `edges` written at one grouping setting.
fn written(
    edges: &[EdgeInput],
    regime: Regime,
    setting: u64,
) -> (
    TemporaryDatabaseTarget,
    Database,
    projection::Replay,
    Vec<Commit>,
) {
    let payload = PayloadKind::ImdbThreeProperty;
    let target = TemporaryDatabaseTarget::reserve("frozen-grouping").unwrap();
    let db = Database::create(target.path()).unwrap();
    let initial = mapping::bootstrap_nodes(&db, REMAPPED_NODES).unwrap();
    let replay = projection::replay(
        REMAPPED_NODES,
        edges,
        payload,
        regime,
        setting,
        initial,
        None,
    )
    .unwrap();
    let commits = mapping::write_transactions(&db, &replay.transactions, payload).unwrap();
    (target, db, replay, commits)
}

#[test]
fn every_grouping_setting_commits_as_the_oracle_schedules() {
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let tens = [vec![10; 100], vec![1]].concat();
    let cells = [
        (Regime::Server, 1, vec![1; 1_001]),
        (Regime::Server, 8, [vec![8; 125], vec![1]].concat()),
        (Regime::Ingest, 1, vec![1; 1_001]),
        (Regime::Ingest, 10, tens),
        (Regime::Ingest, 100, [vec![100; 10], vec![1]].concat()),
        (Regime::Ingest, 10_000, vec![1_001]),
    ];
    for (regime, setting, sizes) in cells {
        let (_target, db, replay, commits) = written(&edges, regime, setting);
        let observed: Vec<u64> = commits.iter().map(|commit| commit.edges).collect();
        assert_eq!(observed, sizes, "{regime:?} {setting}");
        let grouping = observe::grouping(
            &replay,
            REMAPPED_NODES,
            None,
            &commits,
            db.commit_seq().unwrap(),
        )
        .unwrap();
        assert_eq!(
            grouping.observed.identity.final_commit_sequence,
            1 + sizes.len() as u64,
            "{regime:?} {setting}"
        );
        db.close().unwrap();
    }
}

#[test]
fn a_wrong_group_or_sequence_is_refused() {
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let (_target, db, mut replay, commits) = written(&edges, Regime::Server, 32);
    let last = db.commit_seq().unwrap();
    db.close().unwrap();
    let refusal = |replay: &projection::Replay, commits: &[Commit], last: u64| {
        observe::grouping(replay, REMAPPED_NODES, None, commits, last).unwrap_err()
    };

    // One edge committed late: the totals still agree.
    let mut moved = commits.clone();
    moved[1].edges -= 1;
    moved[2].edges += 1;
    assert_eq!(
        refusal(&replay, &moved, last),
        "commit 2: expected 32 edges, observed 31"
    );
    let mut skipped = commits.clone();
    skipped[1].sequence += 1;
    assert_eq!(
        refusal(&replay, &skipped, last),
        "commit 2: expected sequence 3, observed 4"
    );
    assert_eq!(
        refusal(&replay, &commits[..31], last),
        "expected 32 commits, observed 31"
    );
    assert_eq!(
        refusal(&replay, &commits, last + 1),
        "commit sequence drifted: expected 33, observed 34"
    );
    // The digest is compared too.
    replay.report.physical_commits.grouping_sha256 = "0".repeat(64);
    let found = refusal(&replay, &commits, last);
    assert!(
        found.starts_with("physical commit identity mismatch"),
        "{found}"
    );
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn family<'a>(rows: &'a mut Rows, name: &str) -> &'a mut Vec<(Vec<u8>, Vec<u8>)> {
    &mut rows
        .iter_mut()
        .find(|(family, _)| *family == name)
        .unwrap()
        .1
}

#[test]
fn each_planted_difference_is_refused_and_named() {
    let payload = PayloadKind::ImdbThreeProperty;
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let target = TemporaryDatabaseTarget::reserve("frozen-planted").unwrap();
    let db = Database::create(target.path()).unwrap();
    let initial = mapping::bootstrap_nodes(&db, REMAPPED_NODES).unwrap();
    let replay = projection::replay(
        REMAPPED_NODES,
        &edges,
        payload,
        Regime::Ingest,
        1_000,
        initial,
        None,
    )
    .unwrap();
    mapping::write_transactions(&db, &replay.transactions, payload).unwrap();
    let sequence = replay.report.physical_commits.final_commit_sequence;
    let state = &replay.report.expected_graph_state;
    let db = reopen(db, target.path());
    let stored = db.store_rows_for_test().unwrap();
    db.close().unwrap();

    let refusal = |plant: &dyn Fn(&mut Rows)| {
        let mut rows = stored.clone();
        plant(&mut rows);
        observe_rows(rows, REMAPPED_NODES, payload, &edges, sequence, state).unwrap_err()
    };
    let mut original = stored.clone();

    let (key, value) = family(&mut original, "edges")[3].clone();
    let mut changed = value.clone();
    *changed.last_mut().unwrap() ^= 1;
    assert_eq!(
        refusal(&|rows| family(rows, "edges")[3].1 = changed.clone()),
        format!(
            "family edges, key {}: expected {}, observed {}",
            hex(&key),
            hex(&value),
            hex(&changed)
        )
    );

    let (key, value) = family(&mut original, "out_adj")[7].clone();
    assert_eq!(
        refusal(&|rows| {
            family(rows, "out_adj").remove(7);
        }),
        format!(
            "family out_adj, key {}: expected {}, observed no row",
            hex(&key),
            hex(&value)
        )
    );

    // A counter no edge made, between two real ones: the relationship type after the last.
    let degrees = family(&mut original, "degree");
    let at = (degrees.len() / 2..degrees.len())
        .find(|&at| degrees[at - 1].0[..9] != degrees[at].0[..9])
        .unwrap();
    let extra = [&degrees[at - 1].0[..9], &8u32.to_be_bytes()].concat();
    let one = 1u64.to_be_bytes().to_vec();
    assert_eq!(
        refusal(&|rows| family(rows, "degree").insert(at, (extra.clone(), one.clone()))),
        format!(
            "family degree, key {}: expected no row, observed {}",
            hex(&extra),
            hex(&one)
        )
    );

    // An inactive table, which the oracle refuses by its row count.
    assert_eq!(
        refusal(&|rows| family(rows, "label_fwd").push((vec![1], vec![2]))),
        "family label_fwd, key 01: expected no row, observed 02; \
         inactive table label_fwd is not empty"
    );
    // The family the frozen workload does not know.
    assert_eq!(
        refusal(&|rows| family(rows, "stat_index_value_count").push((vec![1], vec![2]))),
        "family stat_index_value_count, key 01: expected no row, observed 02"
    );

    // The last row of a family, so nothing observed follows the gap.
    assert_eq!(
        refusal(&|rows| {
            family(rows, "nodes").pop();
        }),
        "family nodes, key 000000000000012b: expected 0000, observed no row"
    );

    assert_eq!(
        refusal(&|rows| {
            let meta = family(rows, "meta");
            let count = meta.iter_mut().find(|(key, _)| key == b"stat_edge_count");
            count.unwrap().1 = 7u64.to_be_bytes().to_vec();
        }),
        "family meta, key stat_edge_count: expected 00000000000003e9, observed 0000000000000007"
    );

    assert_eq!(
        refusal(&|rows| rows.retain(|(name, _)| *name != "index_jobs")),
        "family index_jobs was not presented"
    );

    // Rows as they should be, against the oracle's state for another input.
    let other = projection::replay(
        REMAPPED_NODES,
        &edges[..BASE_EDGES],
        payload,
        Regime::Server,
        32,
        initial,
        None,
    )
    .unwrap();
    let found = observe_rows(
        stored.clone(),
        REMAPPED_NODES,
        payload,
        &edges,
        sequence,
        &other.report.expected_graph_state,
    )
    .unwrap_err();
    assert!(found.starts_with("component edge_records: "), "{found}");
}

#[test]
#[ignore = "run once by hand: a store of 1,628,665 nodes"]
fn replay_frozen_prefix_imdb_edge_by_edge() {
    replay_on_the_frozen_domain(&frozen_replay_case::IMDB_EDGE_BY_EDGE);
}

#[test]
#[ignore = "run once by hand: a store of 1,628,665 nodes"]
fn replay_frozen_prefix_imdb_bulk_ingest() {
    replay_on_the_frozen_domain(&frozen_replay_case::IMDB_BULK);
}

#[test]
#[ignore = "run once by hand: a store of 1,628,665 nodes"]
fn replay_frozen_prefix_graxbench_edge_by_edge() {
    replay_on_the_frozen_domain(&frozen_replay_case::GRAXBENCH_EDGE_BY_EDGE);
}

#[test]
#[ignore = "run once by hand: a store of 1,628,665 nodes"]
fn replay_frozen_prefix_graxbench_bulk_ingest() {
    replay_on_the_frozen_domain(&frozen_replay_case::GRAXBENCH_BULK);
}

fn replay_on_the_frozen_domain(case: &Case) {
    let folder = |name: &str| {
        PathBuf::from(std::env::var_os(name).unwrap_or_else(|| panic!("{name} must be set")))
    };
    let folders = Folders {
        stores: folder("GRAX_REPLAY_STORES"),
        logs: folder("GRAX_REPLAY_LOGS"),
    };
    let nodes = Manifest::frozen().node_count().unwrap();
    assert_eq!(
        run_case(nodes, case, &folders, Plant::Nothing),
        "RESULT PASS"
    );
}

/// A folder of this process's own, removed when the test ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let name = format!("grax-frozen-replay-{tag}-{}", std::process::id());
        let root = std::env::temp_dir().join(name);
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn folders(&self) -> Folders {
        Folders {
            stores: self.0.join("stores"),
            logs: self.0.join("logs"),
        }
    }

    fn log(&self, case: &Case) -> String {
        std::fs::read_to_string(self.0.join("logs").join(format!("{}.log", case.name))).unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn every_case_passes_on_the_small_domain_and_removes_its_store() {
    let scratch = Scratch::new("pass");
    let folders = scratch.folders();
    for case in [
        frozen_replay_case::IMDB_EDGE_BY_EDGE,
        frozen_replay_case::IMDB_BULK,
        frozen_replay_case::GRAXBENCH_EDGE_BY_EDGE,
        frozen_replay_case::GRAXBENCH_BULK,
    ] {
        let result = run_case(REMAPPED_NODES, &case, &folders, Plant::Nothing);
        assert_eq!(result, "RESULT PASS", "{}", case.name);
        let log = scratch.log(&case);
        assert!(
            log.ends_with("compared\nRESULT PASS\nstore removed\n"),
            "{log}"
        );
        let edge_by_edge = case.regime == Regime::Server;
        let (commits, smallest, largest, last) = if edge_by_edge {
            (32, 9, 32, 9)
        } else {
            (2, 1, 1_000, 1)
        };
        let (_, _, graph) = REMAPPED_GRAPH_SHA256
            .into_iter()
            .find(|(payload, ..)| *payload == case.payload)
            .unwrap();
        for line in [
            "bootstrap sequence 1\n".to_string(),
            format!(
                "observed commits {commits}, final sequence {}\n",
                1 + commits
            ),
            format!("observed group smallest {smallest}, largest {largest}, last {last}\n"),
            "observed grouping sha256 ".to_string(),
            "derived, not read from the store: RunDenominators { input_edge_count: 1001, "
                .to_string(),
            format!("observed graph_sha256 {graph}, equal to the oracle's\n"),
            "observed Bootstrap { node_count: 300, next_node_id: 300, node_table_bytes: 3000, \
             metadata_bytes: 43 }\n"
                .to_string(),
        ] {
            assert!(log.contains(&line), "{line} is not in {log}");
        }
        assert!(!folders.stores.join(case.name).exists());
    }
}

#[test]
fn a_difference_keeps_the_store_and_copies_it_beside_the_log() {
    let scratch = Scratch::new("difference");
    let folders = scratch.folders();
    for (case, plant, found) in [
        (
            frozen_replay_case::IMDB_BULK,
            Plant::ChangedRecord,
            "family edges, key 0000000000000003: ",
        ),
        (
            frozen_replay_case::GRAXBENCH_BULK,
            Plant::StrayNode,
            "node 0 was given id 1",
        ),
    ] {
        let result = run_case(REMAPPED_NODES, &case, &folders, plant);
        assert!(
            result.starts_with(&format!("RESULT DIFFERENCE: {found}")),
            "{result}"
        );
        let copy = folders.logs.join(format!("{}-store", case.name));
        let log = scratch.log(&case);
        let copied = format!("{result}\nkept store copied to {}\n", copy.display());
        assert!(log.ends_with(&copied), "{log}");
        assert!(folders.stores.join(case.name).exists());
        // The copy is a whole store.
        Database::open(&copy).unwrap().close().unwrap();
    }
}

#[test]
fn a_difference_in_the_commits_does_not_stop_the_row_comparison() {
    let case = frozen_replay_case::IMDB_EDGE_BY_EDGE;
    let commits = "commit 1: expected 32 edges, observed 31";
    for (plant, rows) in [
        (Plant::WrongGroup, "the rows match"),
        (
            Plant::WrongGroupAndRecord,
            "family edges, key 0000000000000003: ",
        ),
    ] {
        let scratch = Scratch::new("group");
        let result = run_case(REMAPPED_NODES, &case, &scratch.folders(), plant);
        let found = format!("RESULT DIFFERENCE: {commits}; {rows}");
        assert!(result.starts_with(&found), "{result}");
        let log = scratch.log(&case);
        assert!(
            log.contains(&format!("grouping differs: {commits}\n")),
            "{log}"
        );
    }
}

#[test]
fn a_failed_copy_is_logged_after_the_result_and_does_not_replace_it() {
    let scratch = Scratch::new("copy");
    let folders = scratch.folders();
    let case = frozen_replay_case::IMDB_EDGE_BY_EDGE;
    std::fs::create_dir(&folders.logs).unwrap();
    std::fs::write(folders.logs.join(format!("{}-store", case.name)), "taken").unwrap();
    let result = run_case(REMAPPED_NODES, &case, &folders, Plant::ChangedRecord);
    assert!(result.starts_with("RESULT DIFFERENCE: "), "{result}");
    let log = scratch.log(&case);
    assert!(log.contains(&format!("{result}\nCOPY FAILED: ")), "{log}");
    assert!(folders.stores.join(case.name).exists());
}

#[test]
fn a_failed_operation_is_an_error_and_not_a_difference() {
    let scratch = Scratch::new("error");
    let folders = scratch.folders();
    let case = frozen_replay_case::IMDB_EDGE_BY_EDGE;
    // A file where the stores' folder should be.
    std::fs::write(&folders.stores, "").unwrap();
    let result = run_case(REMAPPED_NODES, &case, &folders, Plant::Nothing);
    assert!(result.starts_with("RESULT ERROR: "), "{result}");
    assert!(scratch.log(&case).ends_with(&format!("{result}\n")));
}

#[test]
fn a_process_that_stops_leaves_a_log_without_a_result() {
    const CHILD: &str = "GRAX_REPLAY_ABORT_UNDER";
    const NAME: &str = "a_process_that_stops_leaves_a_log_without_a_result";
    let case = frozen_replay_case::IMDB_BULK;
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let folders = Folders {
            stores: root.join("stores"),
            logs: root.join("logs"),
        };
        run_case(REMAPPED_NODES, &case, &folders, Plant::Abort);
        unreachable!("the case aborts the process");
    }
    let scratch = Scratch::new("abort");
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME])
        .env(CHILD, &scratch.0)
        .output()
        .unwrap();
    assert!(!child.status.success());
    let log = scratch.log(&case);
    assert!(log.ends_with("bootstrapped\nwritten\n"), "{log}");
    assert!(!log.contains("RESULT"), "{log}");
}
