//! The engine keeps accepting and keeping writes while the write-buffer manager is over its soft
//! limit and flushes cycle. Every scenario that could stall runs in a child process the parent
//! waits for under a bound and kills if it does not finish, so a stall fails the test instead of
//! hanging it; the recovery legs run in bounded children too. The overshoot is recorded, never
//! asserted as a bound.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use commit_matrix::process::{
    assert_killed, await_marker, publish, read_published, spawn_child, terminate_within, Published,
    BOUND,
};
use commit_matrix::FAMILIES;
use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::order_key;
use grax_storage::tables::k_prop_index;
use grax_storage::{
    Availability, CommitEffects, Database, EffectsSink, IndexReadProduct, IndexState, MemoryConfig,
    SegmentOutcome, TraversalScanProduct, WriteLimits, WriteTxn,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

const MIB: usize = 1 << 20;
const DONE: i32 = 42;
const EXIT_NOT_KILLED: i32 = 4;
const EXIT_NO_QUEUE: i32 = 6;
/// The writer's own limit, so one that is never killed ends with a distinct exit code.
const CHILD_LIMIT: Duration = Duration::from_secs(90);
/// How long a round waits for the other writers to queue behind the one holding the gate.
const QUEUE_BOUND: Duration = Duration::from_secs(30);
/// A 4 MiB manager limit and 128 KiB family buffers.
const BUDGET: usize = 16 * MIB;
const NODES: u64 = 8;
const WRITE_BYTES: usize = 512 * 1024;

/// The names the workload interns, and so the ids the dictionaries hand out.
struct Names {
    label: LabelId,
    key: PropKeyId,
    blob: PropKeyId,
    chain: RelTypeId,
    own: RelTypeId,
}

fn config(store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling: 1 << 30,
        store_cache,
        ..MemoryConfig::default()
    }
}

fn open_or_create(path: &Path, store_cache: usize, create: bool) -> Database {
    let (limits, sink) = (WriteLimits::default(), Box::new(Discard));
    if create {
        Database::create_recording_statistics_for_test(path, limits, config(store_cache), sink)
    } else {
        Database::open_with_config(path, limits, config(store_cache), sink)
    }
    .unwrap()
}

/// Interns every name and builds an index to completion, so the dictionary, statistics and index
/// families are all written by the workload.
fn names(db: &Database) -> Names {
    let txn = db.begin_write().unwrap();
    let names = Names {
        label: txn.intern_label("Item").unwrap(),
        key: txn.intern_propkey("tag").unwrap(),
        blob: txn.intern_propkey("payload").unwrap(),
        chain: txn.intern_reltype("NEXT").unwrap(),
        own: txn.intern_reltype("SELF").unwrap(),
    };
    txn.commit().unwrap();
    let fixed = Names::fixed();
    assert_eq!(
        (names.label, names.key, names.blob, names.chain, names.own),
        (fixed.label, fixed.key, fixed.blob, fixed.chain, fixed.own)
    );
    names
}

impl Names {
    /// The ids the dictionaries hand out for the names, in the order `names` interns them in an
    /// empty store; a recovered store is read through these, never by interning again.
    fn fixed() -> Names {
        Names {
            label: LabelId(0),
            key: PropKeyId(0),
            blob: PropKeyId(1),
            chain: RelTypeId(0),
            own: RelTypeId(1),
        }
    }
}

fn build_index(db: &Database, names: &Names) {
    let job = db.create_index(names.label, names.key).unwrap();
    assert_eq!(
        db.run_index_job_segment(job, 10).unwrap(),
        SegmentOutcome::Completed
    );
}

fn payload(tag: i64) -> u8 {
    (tag % 251) as u8
}

/// Stages `NODES` indexed nodes tagged `tag` carrying `bytes` bytes, a chain edge between
/// consecutive ones and a self-loop on the last.
fn stage(txn: &WriteTxn<'_>, names: &Names, tag: i64, bytes: usize) {
    let mut previous: Option<NodeId> = None;
    for _ in 0..NODES {
        let props = PropMap::from([
            (names.key, Value::Int(tag)),
            (names.blob, Value::Bytes(vec![payload(tag); bytes])),
        ]);
        let id = txn.create_node(vec![names.label], props).expect("node");
        if let Some(previous) = previous {
            txn.create_edge(previous, id, names.chain, PropMap::new())
                .expect("chain edge");
        }
        previous = Some(id);
    }
    let last = previous.unwrap();
    txn.create_edge(last, last, names.own, PropMap::new())
        .expect("self loop");
}

fn commit_batch(db: &Database, names: &Names, tag: i64, bytes: usize) {
    let txn = db.begin_write().expect("begin");
    stage(&txn, names, tag, bytes);
    txn.commit().expect("commit");
}

/// Every node and edge the store holds, read from a snapshot, against what the workload wrote:
/// each node has its batch's exact payload (`length(tag)` bytes of the byte the tag implies), each
/// batch has `NODES` consecutive node ids, the `NODES - 1` chain edges between them and one
/// self-loop on the last, and nothing else exists. Returns the nodes per tag.
fn verify_graph(
    db: &Database,
    names: &Names,
    length: &dyn Fn(i64) -> usize,
) -> BTreeMap<i64, Vec<u64>> {
    let view = db.snapshot_read().unwrap();
    let database = db.database_id();
    let ids: Vec<u64> = view
        .all_nodes_cursor(None)
        .unwrap()
        .map(|id| id.unwrap())
        .collect();
    assert_eq!(ids.len() as u64, view.node_count().unwrap());
    let mut nodes: BTreeMap<i64, Vec<u64>> = BTreeMap::new();
    for id in ids {
        let node = view.node(NodeId(id), database).unwrap().expect("a node");
        let Some(Value::Int(tag)) = node.props.get(&names.key) else {
            panic!("node {id} has no tag");
        };
        let Some(Value::Bytes(bytes)) = node.props.get(&names.blob) else {
            panic!("node {id} has no payload");
        };
        assert_eq!(bytes.len(), length(*tag), "node {id}: payload length");
        assert!(bytes.iter().all(|byte| *byte == payload(*tag)), "node {id}");
        assert_eq!(node.labels, vec![names.label]);
        assert_eq!(node.props.len(), 2);
        nodes.entry(*tag).or_default().push(id);
    }
    let mut chain = BTreeMap::new();
    let mut own = BTreeMap::new();
    let edges = view.edge_count().unwrap();
    for id in 0..edges {
        let edge = view
            .edge(grax_core::EdgeId(id), database)
            .unwrap()
            .expect("an edge");
        assert!(edge.props.is_empty());
        let (src, dst) = (edge.src.get(), edge.dst.get());
        if edge.ty == names.own {
            assert_eq!(src, dst, "edge {id}");
            assert!(own.insert(src, ()).is_none(), "a second self-loop on {src}");
        } else {
            assert_eq!(edge.ty, names.chain, "edge {id}");
            assert!(chain.insert((src, dst), ()).is_none(), "edge {id} repeats");
        }
    }
    let mut per_tag = BTreeMap::new();
    let (mut chains, mut loops) = (0, 0);
    for (tag, ids) in &nodes {
        let mut ids = ids.clone();
        ids.sort_unstable();
        assert_eq!(ids.len() as u64, NODES, "batch {tag} is incomplete");
        assert!(
            ids.windows(2).all(|pair| pair[1] == pair[0] + 1),
            "batch {tag}"
        );
        for pair in ids.windows(2) {
            assert!(
                chain.contains_key(&(pair[0], pair[1])),
                "batch {tag}: a chain edge"
            );
            chains += 1;
        }
        assert!(
            own.contains_key(ids.last().unwrap()),
            "batch {tag}: the self-loop"
        );
        loops += 1;
        per_tag.insert(*tag, ids);
    }
    assert_eq!(
        (chains, loops),
        (chain.len(), own.len()),
        "edges outside a batch"
    );
    per_tag
}

/// The tags in write order each occupy their own consecutive run of node ids, as one sequential
/// writer allocates them.
fn assert_sequential(per_tag: &BTreeMap<i64, Vec<u64>>, order: &[i64]) {
    assert_eq!(per_tag.keys().copied().collect::<Vec<_>>(), {
        let mut sorted = order.to_vec();
        sorted.sort_unstable();
        sorted
    });
    for (position, tag) in order.iter().enumerate() {
        let first = position as u64 * NODES;
        assert_eq!(
            per_tag[tag],
            (first..first + NODES).collect::<Vec<_>>(),
            "tag {tag}"
        );
    }
}

/// Both directions of every dictionary hold exactly the names the workload interned, with the ids
/// they were given, read from the rows without interning anything.
fn verify_dictionaries(db: &Database, names: &Names) {
    let rows = db.store_rows_for_test().unwrap();
    let rows_of = |family: &str| -> Vec<(Vec<u8>, Vec<u8>)> {
        rows.iter()
            .find(|(name, _)| *name == family)
            .unwrap()
            .1
            .clone()
    };
    let sorted = |mut rows: Vec<(Vec<u8>, Vec<u8>)>| {
        rows.sort();
        rows
    };
    let pair = |name: &str, id: u32| (name.as_bytes().to_vec(), id.to_be_bytes().to_vec());
    let reverse = |name: &str, id: u32| (id.to_be_bytes().to_vec(), name.as_bytes().to_vec());
    let expected = [
        ("label_fwd", vec![pair("Item", names.label.0)]),
        (
            "propkey_fwd",
            vec![pair("tag", names.key.0), pair("payload", names.blob.0)],
        ),
        (
            "reltype_fwd",
            vec![pair("NEXT", names.chain.0), pair("SELF", names.own.0)],
        ),
    ];
    for (family, expected) in expected {
        assert_eq!(sorted(rows_of(family)), sorted(expected), "{family}");
    }
    let expected = [
        ("label_rev", vec![reverse("Item", names.label.0)]),
        (
            "propkey_rev",
            vec![
                reverse("tag", names.key.0),
                reverse("payload", names.blob.0),
            ],
        ),
        (
            "reltype_rev",
            vec![reverse("NEXT", names.chain.0), reverse("SELF", names.own.0)],
        ),
    ];
    for (family, expected) in expected {
        assert_eq!(sorted(rows_of(family)), sorted(expected), "{family}");
    }
}

/// The index is online and its entries are exactly one per node: the tag, the node and the
/// generation the definition names.
fn verify_index(db: &Database, names: &Names, per_tag: &BTreeMap<i64, Vec<u64>>) {
    let view = db.snapshot_read().unwrap();
    let (id, generation) = view
        .index_definition(names.label.0, names.key.0)
        .unwrap()
        .expect("the index definition");
    let entry = view
        .index_catalog(id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(entry.state, IndexState::Online);
    drop(view);
    let mut expected: Vec<Vec<u8>> = per_tag
        .iter()
        .flat_map(|(tag, ids)| {
            ids.iter().map(|node| {
                k_prop_index(
                    id.get(),
                    generation.get(),
                    &order_key::encode(&Value::Int(*tag)).unwrap(),
                    *node,
                )
            })
        })
        .collect();
    expected.sort();
    let rows = db.store_rows_for_test().unwrap();
    let mut keys: Vec<Vec<u8>> = rows
        .iter()
        .find(|(name, _)| *name == "prop_index")
        .unwrap()
        .1
        .iter()
        .map(|(key, _)| key.clone())
        .collect();
    keys.sort();
    assert_eq!(keys, expected, "the index entries");
}

/// The write-buffer figures as one line, kept by the parent for the record.
fn overshoot(db: &Database, stage: &str) -> String {
    format!("{stage}: {:?}\n", db.engine_memory().unwrap().write_buffers)
}

/// Runs in the child of every scenario.
#[test]
fn engine_liveness_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = std::path::PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let (kind, budget) = match scenario.split_once('-') {
        Some((kind, mib)) => (kind.to_owned(), mib.parse::<usize>().unwrap() * MIB),
        None => (scenario.clone(), BUDGET),
    };
    match kind.as_str() {
        "cycles" => cycles_scenario(&path),
        "contention" => contention_scenario(&path),
        "write" => write_scenario(&path, budget),
        "recover" => recover_scenario(&path, budget),
        _ => return,
    }
    std::process::exit(DONE);
}

/// Flush cycles with every family written, a cursor and a snapshot held across them.
fn cycles_scenario(path: &Path) {
    let db = open_or_create(path, BUDGET, true);
    let names = names(&db);
    build_index(&db, &names);
    commit_batch(&db, &names, 0, 1024);
    let held = db.snapshot_read().unwrap();
    let mut cursor = held.all_nodes_cursor(None).unwrap();
    let consumed: Vec<u64> = (0..3).map(|_| cursor.next().unwrap().unwrap()).collect();
    assert_eq!(consumed, vec![0, 1, 2]);

    let mut report = String::new();
    let mut requests = vec![db.manager_flush_requests_for_test()];
    for cycle in 0..5i64 {
        // Each commit holds more than the 4 MiB manager limit in the nodes family.
        for half in 0..2 {
            commit_batch(&db, &names, 1 + cycle * 2 + half, 700 * 1024);
        }
        db.settle_background_work_for_test()
            .expect("flushes settle");
        requests.push(db.manager_flush_requests_for_test());
        report += &overshoot(&db, &format!("cycle {cycle}"));
        publish(path, "overshoot", report.as_bytes());
    }
    let rises = requests.windows(2).filter(|pair| pair[1] > pair[0]).count();
    assert_eq!(requests[0], 0, "no flush was requested before the cycles");
    assert!(
        requests[1] > 0 && rises >= 3,
        "flush requests: {requests:?}"
    );

    // The cursor and the snapshot opened before every flush still see exactly what they saw.
    let rest: Vec<u64> = cursor.map(|id| id.unwrap()).collect();
    assert_eq!(rest, (3..NODES).collect::<Vec<_>>());
    assert_eq!(held.node_count().unwrap(), NODES);
    drop(held);

    // All 24 families hold rows, and every one has flushed to a table file.
    let rows = db.store_rows_for_test().unwrap();
    for (name, family) in &rows {
        assert!(!family.is_empty(), "{name} was never written");
    }
    assert_eq!(rows.len(), FAMILIES.len());
    let files = db.live_table_files_for_test().unwrap();
    for name in FAMILIES {
        assert!(
            files.iter().any(|file| file.family == name),
            "{name} has no table file"
        );
    }
    let per_tag = verify_graph(&db, &names, &|tag| if tag == 0 { 1024 } else { 700 * 1024 });
    assert_sequential(&per_tag, &(0..=10).collect::<Vec<_>>());
    verify_dictionaries(&db, &names);
    verify_index(&db, &names, &per_tag);
    // And the store takes another commit.
    commit_batch(&db, &names, 99, 1024);
    db.verify_consistency_for_test().unwrap();
}

/// Writers queue behind the one holding the write gate while flushes cycle: each round the
/// holder waits until the others are queued (seen through the gate), then every commit lands.
fn contention_scenario(path: &Path) {
    const ROUNDS: i64 = 6;
    const QUEUED: usize = 3;
    let db = open_or_create(path, BUDGET, true);
    let names = names(&db);
    build_index(&db, &names);
    let mut report = String::new();
    for round in 0..ROUNDS {
        std::thread::scope(|scope| {
            let holder = db.begin_write().expect("holder");
            for worker in 1..=QUEUED as i64 {
                let (db, names) = (&db, &names);
                scope.spawn(move || {
                    commit_batch(db, names, round * 10 + worker, 300 * 1024);
                });
            }
            let start = Instant::now();
            while db.write_gate_waiters().foreground < QUEUED {
                if start.elapsed() > QUEUE_BOUND {
                    std::process::exit(EXIT_NO_QUEUE);
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            stage(&holder, &names, round * 10, 300 * 1024);
            holder.commit().expect("holder commit");
        });
        report += &overshoot(&db, &format!("round {round}"));
        publish(path, "overshoot", report.as_bytes());
    }
    db.settle_background_work_for_test().unwrap();
    assert!(db.manager_flush_requests_for_test() > 0);
    let per_tag = verify_graph(&db, &names, &|_| 300 * 1024);
    let expected: Vec<i64> = (0..ROUNDS)
        .flat_map(|round| (0..=QUEUED as i64).map(move |worker| round * 10 + worker))
        .collect();
    assert_eq!(per_tag.keys().copied().collect::<Vec<_>>(), expected);
    // Each batch took its own run of ids, whichever order the writers were admitted in.
    let mut all: Vec<u64> = per_tag.values().flatten().copied().collect();
    all.sort_unstable();
    assert_eq!(all, (0..expected.len() as u64 * NODES).collect::<Vec<_>>());
    verify_dictionaries(&db, &names);
    verify_index(&db, &names, &per_tag);
    db.verify_consistency_for_test().unwrap();
}

/// Commits batches until killed. After each it publishes how many it finished; it publishes
/// `ready` once enough landed and the manager has asked for a flush.
fn write_scenario(path: &Path, budget: usize) {
    let db = open_or_create(path, budget, true);
    let names = names(&db);
    build_index(&db, &names);
    publish(path, "setup", &db.commit_seq().unwrap().to_be_bytes());
    let started = Instant::now();
    let mut done = 0i64;
    loop {
        commit_batch(&db, &names, done, WRITE_BYTES);
        done += 1;
        publish(path, "commits", &done.to_be_bytes());
        publish(path, "overshoot", overshoot(&db, "writer").as_bytes());
        if done >= 12 && db.manager_flush_requests_for_test() > 0 {
            publish(path, "ready", b"");
        }
        if started.elapsed() > CHILD_LIMIT {
            std::process::exit(EXIT_NOT_KILLED);
        }
    }
}

fn count(bytes: Vec<u8>) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

/// Reopens a killed store under `budget` and reads it back before writing anything.
fn recover_scenario(path: &Path, budget: usize) {
    let published = count(read_published(path, "commits").expect("the writer's count")) as i64;
    let setup = count(read_published(path, "setup").expect("the setup sequence"));
    let db = open_or_create(path, budget, false);
    let memory = db.engine_memory().unwrap();
    assert_eq!(memory.shared_cache.configured_capacity, budget);
    assert_eq!(memory.write_buffers.configured_limit, budget / 4);
    assert!(matches!(
        memory.cache_capacity,
        Ok(Availability::Available(capacity)) if capacity == budget
    ));
    publish(path, "recovered", overshoot(&db, "recovered").as_bytes());
    // Nothing has been written since the reopen: the dictionaries and the index are what the
    // writer left, read through the ids the dictionaries handed out.
    let names = Names::fixed();
    verify_dictionaries(&db, &names);
    // Every acknowledged batch is there whole, in its own run of ids; the one in flight at the
    // kill is whole or absent, and the commit sequence and the index entries say the same.
    let per_tag = verify_graph(&db, &names, &|_| WRITE_BYTES);
    let tags: Vec<i64> = per_tag.keys().copied().collect();
    assert!(
        tags == (0..published).collect::<Vec<_>>() || tags == (0..=published).collect::<Vec<_>>(),
        "batches after the kill: {tags:?}, published {published}"
    );
    assert_sequential(&per_tag, &tags);
    verify_index(&db, &names, &per_tag);
    assert_eq!(db.commit_seq().unwrap(), setup + tags.len() as u64);
    db.verify_consistency_for_test().unwrap();
    // And the store takes a commit.
    commit_batch(&db, &names, 1_000, 1024);
    let after = verify_graph(&db, &names, &|tag| {
        if tag == 1_000 {
            1024
        } else {
            WRITE_BYTES
        }
    });
    let mut order = tags.clone();
    order.push(1_000);
    assert_sequential(&after, &order);
    verify_index(&db, &names, &after);
}

fn run_child(name: &str, scenario: &str) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let path = authority.path().unwrap();
    let published = Published::new(
        &path,
        &["overshoot", "commits", "ready", "setup", "recovered"],
    );
    let running = spawn_child(&authority, "engine_liveness_child_entrypoint", scenario);
    let terminated = terminate_within(running, BOUND);
    let status = terminated.status();
    let report = read_published(&path, "overshoot").expect("the child's overshoot samples");
    eprintln!("{scenario}:\n{}", String::from_utf8_lossy(&report));
    drop(published);
    assert_eq!(status.code(), Some(DONE), "{status:?}");
}

#[test]
fn flush_cycles_write_every_family_and_keep_a_cursor_and_a_snapshot_consistent() {
    run_child("engine-liveness-cycles", "cycles");
}

#[test]
fn queued_writers_all_commit_while_flushes_cycle() {
    run_child("engine-liveness-contention", "contention");
}

/// A store killed under flush pressure at one budget reopens at the same, a smaller and a larger
/// one, with every acknowledged batch whole.
fn killed_then_recovered_under(recover_mib: usize) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("engine-liveness-kill").unwrap(),
    );
    let path = authority.path().unwrap();
    let published = Published::new(
        &path,
        &["commits", "ready", "setup", "overshoot", "recovered"],
    );
    let running = spawn_child(&authority, "engine_liveness_child_entrypoint", "write-32");
    let running = await_marker(running, &path, "ready", BOUND);
    let terminated = running
        .kill_and_wait()
        .expect("the child must be terminated");
    assert_killed(terminated.status());
    let authority = terminated.into_authority();
    let running = spawn_child(
        &authority,
        "engine_liveness_child_entrypoint",
        &format!("recover-{recover_mib}"),
    );
    let recovered = terminate_within(running, BOUND);
    let status = recovered.status();
    for name in ["overshoot", "recovered"] {
        let report = read_published(&path, name).expect("an overshoot sample");
        eprintln!("{name}: {}", String::from_utf8_lossy(&report));
    }
    drop(published);
    assert_eq!(status.code(), Some(DONE), "{status:?}");
}

#[test]
fn a_store_killed_under_flush_pressure_recovers_at_the_same_budget() {
    killed_then_recovered_under(32);
}

#[test]
fn a_store_killed_under_flush_pressure_recovers_at_a_smaller_budget() {
    killed_then_recovered_under(16);
}

#[test]
fn a_store_killed_under_flush_pressure_recovers_at_a_larger_budget() {
    killed_then_recovered_under(64);
}
