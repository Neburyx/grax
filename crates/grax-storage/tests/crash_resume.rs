//! A process that aborts between two segments of an index job leaves exactly the committed segments'
//! work, and a scheduler on the reopened store finishes it. A process abort leaves the OS page cache
//! intact, so this says nothing about power loss.
#![cfg(unix)]

mod bounded_support;
mod commit_matrix;
mod index_state_support;
mod rows_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, run_within, Scheduler};
use commit_matrix::process::{
    assert_aborted, publish, publish_baseline, read_baseline, read_published, spawn_child,
    terminate_within, Published, BASELINE,
};
use commit_matrix::Rows;
use grax_core::{LabelId, NodeId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{
    CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobKind,
    JobStatus, SchedulerConfig, SegmentOutcome,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use index_state_support::*;
use rows_support::rows_and_uuid;
use segment_support::{parked, wait_until_within, LABEL, PROP};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const ENTRY: &str = "crash_child_entrypoint";
/// How long the child may take, far more than it needs; past it the parent kills it and fails.
const CHILD_BOUND: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(10);
/// A finished index that nothing after the seed works on.
const OTHER: LabelId = LabelId(2);
const OTHER_VALUES: [i64; 2] = [7, 8];
/// The values of the nodes the interrupted job is over, in node order.
const VALUES: [i64; 11] = [3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5];

/// The values the cleanup is over. In key order the first six entries end inside the run of
/// value 5, so which of those are left depends on node order.
const CLEANUP_VALUES: [i64; 11] = [3, 1, 5, 1, 5, 9, 2, 6, 5, 3, 5];

/// A job the child leaves part way, by the name the child is given.
struct Scenario {
    name: &'static str,
    values: [i64; 11],
    /// Runs the job part way and publishes what it registered.
    work: fn(&Database, &Path),
    /// What the child commits after the seed: one for each of its statements and segments.
    commits: u64,
}

/// The registration and two segments of the build.
const BACKFILL: Scenario = Scenario {
    name: "backfill",
    values: VALUES,
    work: backfill_two_segments,
    commits: 3,
};

/// The build's registration and only segment, the drop and two segments of the cleanup.
const CLEANUP: Scenario = Scenario {
    name: "cleanup",
    values: CLEANUP_VALUES,
    work: cleanup_two_segments,
    commits: 5,
};

/// What the child publishes before the job under test exists.
const SEEDED: &str = "seeded";
/// The job under test and the generation it names, published when it is registered.
const REGISTERED: &str = "registered";
/// The commit sequence once both segments have committed.
const COMMITTED: &str = "committed";

struct Seeded {
    nodes: Vec<NodeId>,
    others: Vec<NodeId>,
    other: Target,
    other_job: IndexJobId,
    commit_seq: u64,
}

impl Seeded {
    fn encode(&self) -> Vec<u64> {
        let ids = self.nodes.iter().chain(&self.others).map(|node| node.get());
        ids.chain([
            u64::from(self.other.index.get()),
            u64::from(self.other.generation.get()),
            u64::from(self.other_job.get()),
            self.commit_seq,
        ])
        .collect()
    }

    fn decode(numbers: &[u64]) -> Self {
        let (nodes, rest) = numbers.split_at(VALUES.len());
        let (others, rest) = rest.split_at(OTHER_VALUES.len());
        let [index, generation, job, commit_seq] = rest.try_into().expect("four more numbers");
        Seeded {
            nodes: nodes.iter().copied().map(NodeId).collect(),
            others: others.iter().copied().map(NodeId).collect(),
            other: named(index, generation, OTHER),
            other_job: IndexJobId(job.try_into().unwrap()),
            commit_seq,
        }
    }
}

fn named(index: u64, generation: u64, label: LabelId) -> Target {
    Target {
        index: IndexId(index.try_into().unwrap()),
        generation: Generation(generation.try_into().unwrap()),
        label,
        prop: PROP,
    }
}

fn add(db: &Database, label: LabelId, value: i64) -> NodeId {
    let props = BTreeMap::from([(PROP, Value::Int(value))]);
    let node = db.create_node(vec![label], props).unwrap();
    lane_is_free(db);
    node
}

/// The other index, finished, and the nodes of the job under test.
fn seed(db: &Database, values: [i64; 11]) -> Seeded {
    let others = OTHER_VALUES.map(|value| add(db, OTHER, value)).to_vec();
    let other_job = db.create_index(OTHER, PROP).unwrap();
    lane_is_free(db);
    run_within(db, other_job, 100, 1);
    lane_is_free(db);
    let nodes = values.map(|value| add(db, LABEL, value)).to_vec();
    Seeded {
        nodes,
        others,
        other: target(db, OTHER, PROP),
        other_job,
        commit_seq: db.commit_seq().unwrap(),
    }
}

fn publish_numbers(database: &Path, name: &str, numbers: &[u64]) {
    let bytes: Vec<u8> = numbers.iter().flat_map(|n| n.to_be_bytes()).collect();
    publish(database, name, &bytes);
}

fn read_numbers(database: &Path, name: &str) -> Vec<u64> {
    let bytes = read_published(database, name).unwrap_or_else(|| panic!("the child's {name}"));
    let (chunks, rest) = bytes.as_chunks();
    assert!(rest.is_empty());
    chunks.iter().copied().map(u64::from_be_bytes).collect()
}

/// Publishes the job under test, its generation and the job that built it.
fn register(path: &Path, job: IndexJobId, of: Target, build: IndexJobId) {
    let registered = [
        u64::from(job.get()),
        u64::from(of.index.get()),
        u64::from(of.generation.get()),
        u64::from(build.get()),
    ];
    publish_numbers(path, REGISTERED, &registered);
}

fn two_segments(db: &Database, job: IndexJobId) {
    for _ in 0..2 {
        let outcome = db.run_index_job_segment(job, 3).unwrap();
        assert_eq!(outcome, SegmentOutcome::Progressed);
        lane_is_free(db);
    }
}

/// Registers the build and commits two segments of three nodes.
fn backfill_two_segments(db: &Database, path: &Path) {
    let build = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    register(path, build, target(db, LABEL, PROP), build);
    two_segments(db, build);
}

/// Builds the index, drops it and commits two segments of three entries.
fn cleanup_two_segments(db: &Database, path: &Path) {
    let build = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    let of = target(db, LABEL, PROP);
    run_within(db, build, 100, 1);
    lane_is_free(db);
    let cleanup = db.drop_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    register(path, cleanup, of, build);
    two_segments(db, cleanup);
}

/// The child when `GRAX_CRASH_SCENARIO` names a scenario; otherwise it passes without doing
/// anything.
#[test]
fn crash_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let db = Database::create(&path).expect("child create");
    let scenario = [BACKFILL, CLEANUP]
        .into_iter()
        .find(|known| known.name == scenario)
        .unwrap_or_else(|| panic!("unknown scenario: {scenario}"));
    let seeded = seed(&db, scenario.values);
    publish_numbers(&path, SEEDED, &seeded.encode());
    publish_baseline(&path, &db);
    (scenario.work)(&db, &path);
    publish_numbers(&path, COMMITTED, &[db.commit_seq().unwrap()]);
    std::process::abort();
}

/// What an aborted child left: its store, and what it published on the way.
struct Crashed {
    authority: TemporaryCleanupAuthority,
    seeded: Seeded,
    baseline: Rows,
    job: IndexJobId,
    of: Target,
    /// The job that built the generation; the job under test itself for a backfill.
    build: IndexJobId,
    committed: u64,
    /// How many commits the scenario makes after the seed.
    commits: u64,
}

/// Runs `scenario` in a child, which must end by abort having published everything.
fn crashed(scenario: &Scenario) -> Crashed {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("crash-resume").unwrap());
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[SEEDED, BASELINE, REGISTERED, COMMITTED]);
    let running = spawn_child(&authority, ENTRY, scenario.name);
    assert_aborted(terminate_within(running, CHILD_BOUND).status());
    let [job, index, generation, build] = read_numbers(&path, REGISTERED)
        .try_into()
        .expect("four numbers");
    let [committed] = read_numbers(&path, COMMITTED)
        .try_into()
        .expect("one number");
    let seeded = Seeded::decode(&read_numbers(&path, SEEDED));
    let baseline = read_baseline(&path);
    drop(published);
    Crashed {
        authority,
        seeded,
        baseline,
        job: IndexJobId(job.try_into().unwrap()),
        of: named(index, generation, LABEL),
        build: IndexJobId(build.try_into().unwrap()),
        committed,
        commits: scenario.commits,
    }
}

/// Opens what the child left, which must be the scenario's commits and no other.
fn reopen(crashed: &Crashed) -> OwnedTemporaryDatabase<Arc<Database>> {
    assert_eq!(
        crashed.committed,
        crashed.seeded.commit_seq + crashed.commits
    );
    let owned = OwnedTemporaryDatabase::create(&crashed.authority, |path| {
        Database::open(path).map(Arc::new)
    })
    .expect("reopen after the abort");
    assert_eq!(owned.handle().commit_seq().unwrap(), crashed.committed);
    owned
}

/// `(value, node)` for the first `count` nodes of the job under test.
fn held(seeded: &Seeded, count: usize) -> Vec<(i64, NodeId)> {
    VALUES
        .into_iter()
        .zip(seeded.nodes.iter().copied())
        .take(count)
        .collect()
}

/// The whole state of the build once the first `count` nodes are covered.
fn building(crashed: &Crashed, count: usize) -> State {
    let held = held(&crashed.seeded, count);
    let distinct: BTreeSet<i64> = held.iter().map(|(value, _)| *value).collect();
    State {
        row: row(
            IndexState::Building,
            Some(held.last().unwrap().1.get()),
            crashed.job,
        ),
        entries: pairs(&held),
        entry_count: count as u64,
        distinct_count: distinct.len() as u64,
    }
}

/// The other index is still registered as it was, and holds what the seed gave it.
fn assert_other_unchanged(db: &Database, seeded: &Seeded) {
    let now = target(db, OTHER, PROP);
    assert_eq!(
        (now.index, now.generation),
        (seeded.other.index, seeded.other.generation)
    );
    let [first, second] = seeded.others[..] else {
        panic!("two other nodes")
    };
    let finished = State {
        row: row(IndexState::Online, Some(second.get()), seeded.other_job),
        entries: pairs(&[(OTHER_VALUES[0], first), (OTHER_VALUES[1], second)]),
        entry_count: 2,
        distinct_count: 2,
    };
    assert_eq!(state(db, now), finished);
    assert_eq!(statistic_rows(db, now), 2);
    let done = record(now, JobKind::Create, JobStatus::Online, Some(second.get()));
    assert_eq!(job(db, seeded.other_job), done);
}

/// The catalog row and what a seek over the whole index returns, both from one snapshot.
fn row_and_offer(db: &Database, of: Target) -> (Option<CatalogRow>, Option<Vec<u64>>) {
    let view = db.snapshot_read().unwrap();
    let key = IndexKey {
        label: of.label,
        prop: of.prop,
    };
    let all = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let found = prop_seek(&view, key, &all, None).unwrap().map(|found| {
        let mut found: Vec<u64> = found.map(|node| node.unwrap().get()).collect();
        found.sort_unstable();
        found
    });
    let row = view
        .index_catalog(of.index.get(), of.generation.get())
        .unwrap();
    (row, found)
}

#[test]
fn an_abort_after_two_backfill_segments_leaves_exactly_their_work() {
    let crashed = crashed(&BACKFILL);
    let owned = reopen(&crashed);
    let db = owned.handle();

    let now = target(db, LABEL, PROP);
    assert_eq!(
        (now.index, now.generation),
        (crashed.of.index, crashed.of.generation)
    );
    assert_eq!(state(db, now), building(&crashed, 6));
    assert_eq!(statistic_rows(db, now), 2);
    let sixth = crashed.seeded.nodes[5].get();
    let working = record(now, JobKind::Create, JobStatus::Building, Some(sixth));
    assert_eq!(job(db, crashed.job), working);
    assert_eq!(offered(db, now), None);
    assert_other_unchanged(db, &crashed.seeded);
    let nodes = |rows: &Rows| rows.iter().find(|(name, _)| *name == "nodes").cloned();
    let left = db.store_rows_for_test().unwrap();
    assert_eq!(nodes(&left), nodes(&crashed.baseline));
}

/// Opens the barrier when dropped, so a failed assertion never leaves the worker blocked.
struct Open(Arc<Database>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

/// The rows of a store where the same seed was built without interruption.
fn uninterrupted(values: [i64; 11]) -> (OwnedTemporaryDatabase<Arc<Database>>, Seeded, IndexJobId) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("crash-control").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    let seeded = seed(db, values);
    let build = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    run_within(db, build, 100, 1);
    lane_is_free(db);
    (owned, seeded, build)
}

#[test]
fn a_scheduler_alone_finishes_a_build_an_abort_interrupted() {
    let crashed = crashed(&BACKFILL);
    let owned = reopen(&crashed);
    let db = owned.handle();
    let of = crashed.of;
    assert_eq!(row_and_offer(db, of), (building(&crashed, 6).row, None));

    db.arm_segment_gate_for_test();
    let config = SchedulerConfig {
        batch_size: 2,
        ..parked()
    };
    let mut s = Scheduler::spawn(db, config);
    // Declared after the scheduler, so it opens the barrier first on every exit path.
    let _open = Open(db.clone());
    let online = || {
        row_and_offer(db, of)
            .0
            .is_some_and(|row| row.state == IndexState::Online)
    };
    // Five nodes are left, in segments of two.
    for (arrival, covered) in [(1, 6), (2, 8), (3, 10)] {
        assert!(wait_until_within(STOP, || {
            db.segment_gate_arrivals_for_test() >= arrival || online()
        }));
        assert_eq!(db.segment_gate_arrivals_for_test(), arrival);
        assert_eq!(
            row_and_offer(db, of),
            (building(&crashed, covered).row, None)
        );
        db.pass_segment_gate_for_test();
    }
    assert!(wait_until_within(STOP, || {
        db.segment_gate_arrivals_for_test() > 3 || online()
    }));
    db.release_segment_gate_for_test();
    s.stop();
    assert_eq!((s.segments_started(), s.consecutive_failures()), (3, 0));
    assert_eq!(db.segment_gate_arrivals_for_test(), 3);
    lane_is_free(db);
    // One commit for each segment, and nothing else.
    assert_eq!(db.commit_seq().unwrap(), crashed.committed + 3);

    let held = held(&crashed.seeded, VALUES.len());
    let last = held.last().unwrap().1.get();
    let complete = State {
        row: row(IndexState::Online, Some(last), crashed.job),
        entries: pairs(&held),
        entry_count: 11,
        distinct_count: 7,
    };
    assert_eq!(state(db, of), complete);
    let done = record(of, JobKind::Create, JobStatus::Online, Some(last));
    assert_eq!(job(db, crashed.job), done);
    let ids: Vec<u64> = crashed.seeded.nodes.iter().map(|node| node.get()).collect();
    assert_eq!(offered(db, of), Some(ids));
    assert_other_unchanged(db, &crashed.seeded);

    let (control, seeded, _) = uninterrupted(VALUES);
    assert_eq!(seeded.nodes, crashed.seeded.nodes);
    let (rows, _) = rows_and_uuid(db);
    let (expected, _) = rows_and_uuid(control.handle());
    assert_eq!(rows, expected);
}

/// The nodes of the job under test in key order, which is the order a cleanup removes them in.
fn in_key_order(seeded: &Seeded) -> Vec<(i64, NodeId)> {
    let mut entries: Vec<(i64, NodeId)> = CLEANUP_VALUES
        .into_iter()
        .zip(seeded.nodes.iter().copied())
        .collect();
    entries.sort_by_key(|(value, node)| (*value, node.get()));
    entries
}

/// The whole state of the dropped generation once `removed` entries are gone.
fn cleaning(crashed: &Crashed, removed: usize) -> State {
    let left = in_key_order(&crashed.seeded).split_off(removed);
    let distinct: BTreeSet<i64> = left.iter().map(|(value, _)| *value).collect();
    State {
        row: row(IndexState::Dropping, Some(removed as u64), crashed.job),
        entries: pairs(&left),
        entry_count: left.len() as u64,
        distinct_count: distinct.len() as u64,
    }
}

fn definition(db: &Database) -> Option<(IndexId, Generation)> {
    let view = db.snapshot_read().unwrap();
    view.index_definition(LABEL.get(), PROP.get()).unwrap()
}

/// The `meta` keys a build and a drop must change, and the store's identity.
const CHANGING_META: [&[u8]; 4] = [
    b"next_index_id",
    b"next_index_job_id",
    b"commit_seq",
    b"uuid",
];

/// The value of the `meta` row `key`, which must exist.
fn meta<'a>(rows: &'a Rows, key: &[u8]) -> &'a [u8] {
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    let found = meta.iter().find(|(known, _)| known == key);
    &found.unwrap_or_else(|| panic!("no meta row {key:?}")).1
}

/// Every row that holds no index data, apart from [`CHANGING_META`].
fn base(rows: &Rows) -> Rows {
    const INDEX: [&str; 8] = [
        "prop_index",
        "index_by_definition",
        "index_next_generation",
        "index_catalog",
        "index_jobs",
        "stat_index_entry_count",
        "stat_index_distinct_count",
        "stat_index_value_count",
    ];
    for family in INDEX {
        assert!(rows.iter().any(|(name, _)| *name == family), "{family}");
    }
    for key in CHANGING_META {
        meta(rows, key);
    }
    let mut kept = rows.clone();
    kept.retain(|(name, _)| !INDEX.contains(name));
    for (name, family) in &mut kept {
        if *name == "meta" {
            family.retain(|(key, _)| !CHANGING_META.contains(&key.as_slice()));
        }
    }
    kept
}

/// Outside the index data the store is as it was before the build, but for the commit sequence and
/// the two indexes and three jobs now ever allocated.
fn assert_base_kept(db: &Database, crashed: &Crashed) {
    let left = db.store_rows_for_test().unwrap();
    assert_eq!(base(&left), base(&crashed.baseline));
    assert_eq!(meta(&left, b"uuid"), meta(&crashed.baseline, b"uuid"));
    assert_eq!(meta(&left, b"next_index_id"), 2u64.to_be_bytes());
    assert_eq!(meta(&left, b"next_index_job_id"), 3u64.to_be_bytes());
}

/// The build's job stays as the finished build left it.
fn assert_built_job(db: &Database, crashed: &Crashed) {
    let last = crashed.seeded.nodes.last().unwrap().get();
    let done = record(crashed.of, JobKind::Create, JobStatus::Online, Some(last));
    assert_eq!(job(db, crashed.build), done);
}

#[test]
fn an_abort_after_two_cleanup_segments_leaves_exactly_the_rest() {
    let crashed = crashed(&CLEANUP);
    let owned = reopen(&crashed);
    let db = owned.handle();
    let of = crashed.of;

    assert_eq!(definition(db), None);
    assert_eq!(state(db, of), cleaning(&crashed, 6));
    assert_eq!(statistic_rows(db, of), 2);
    let working = record(of, JobKind::Drop, JobStatus::Dropping, Some(6));
    assert_eq!(job(db, crashed.job), working);
    assert_built_job(db, &crashed);
    assert_eq!(offered(db, of), None);
    assert_other_unchanged(db, &crashed.seeded);
    assert_base_kept(db, &crashed);
}

#[test]
fn a_scheduler_alone_finishes_a_cleanup_an_abort_interrupted() {
    let crashed = crashed(&CLEANUP);
    let owned = reopen(&crashed);
    let db = owned.handle();
    let of = crashed.of;
    assert_eq!(row_and_offer(db, of), (cleaning(&crashed, 6).row, None));

    db.arm_segment_gate_for_test();
    let config = SchedulerConfig {
        batch_size: 2,
        ..parked()
    };
    let mut s = Scheduler::spawn(db, config);
    // Declared after the scheduler, so it opens the barrier first on every exit path.
    let _open = Open(db.clone());
    let gone = || row_and_offer(db, of).0.is_none();
    // Five entries are left, in segments of two.
    for (arrival, removed) in [(1, 6), (2, 8), (3, 10)] {
        assert!(wait_until_within(STOP, || {
            db.segment_gate_arrivals_for_test() >= arrival || gone()
        }));
        assert_eq!(db.segment_gate_arrivals_for_test(), arrival);
        assert_eq!(
            row_and_offer(db, of),
            (cleaning(&crashed, removed).row, None)
        );
        db.pass_segment_gate_for_test();
    }
    assert!(wait_until_within(STOP, || {
        db.segment_gate_arrivals_for_test() > 3 || gone()
    }));
    db.release_segment_gate_for_test();
    s.stop();
    assert_eq!((s.segments_started(), s.consecutive_failures()), (3, 0));
    assert_eq!(db.segment_gate_arrivals_for_test(), 3);
    lane_is_free(db);
    // One commit for each segment, and nothing else.
    assert_eq!(db.commit_seq().unwrap(), crashed.committed + 3);

    let empty = State {
        row: None,
        entries: Vec::new(),
        entry_count: 0,
        distinct_count: 0,
    };
    assert_eq!(state(db, of), empty);
    assert_eq!(statistic_rows(db, of), 0);
    assert_eq!(value_rows(db, of), 0);
    assert_eq!(definition(db), None);
    assert_eq!(offered(db, of), None);
    let removed = record(of, JobKind::Drop, JobStatus::Removed, Some(11));
    assert_eq!(job(db, crashed.job), removed);
    assert_built_job(db, &crashed);
    assert_other_unchanged(db, &crashed.seeded);
    assert_base_kept(db, &crashed);

    let (control, seeded, build) = uninterrupted(CLEANUP_VALUES);
    assert_eq!(seeded.nodes, crashed.seeded.nodes);
    assert_eq!(build, crashed.build);
    let control = control.handle();
    let cleanup = control.drop_index(LABEL, PROP).unwrap();
    lane_is_free(control);
    run_within(control, cleanup, 100, 1);
    let (rows, _) = rows_and_uuid(db);
    let (expected, _) = rows_and_uuid(control);
    assert_eq!(rows, expected);
}
