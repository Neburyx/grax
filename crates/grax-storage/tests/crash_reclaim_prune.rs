//! A process that aborts between two chunks of job history pruning, or of failed-generation
//! reclamation, leaves the first chunk's writes and nothing else, and both the public call and the
//! scheduler finish the rest. A process abort leaves the OS page cache intact, so this says nothing
//! about power loss.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::process::{
    assert_aborted, publish, publish_baseline, read_baseline, read_published, spawn_child,
    terminate_within, Published, BASELINE,
};
use commit_matrix::Rows;
use grax_core::{LabelId, MemoryOwner, PropKeyId, Value};
use grax_storage::tables::{k_gen, k_index_def};
use grax_storage::{
    CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexScheduler,
    IndexState, JobKind, JobRecord, JobStatus, SchedulerConfig, SegmentOutcome, WriteLimits,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const ENTRY: &str = "prune_child_entrypoint";
const IN_GAP: &str = "gap";
/// Published by a child that did all of its scenario, naming it.
const DONE: &str = "done";
/// The child's exit code when pruning returned, so it never aborted.
const EXIT_NOT_ABORTED: i32 = 3;
/// How long any child may take, far more than it needs; past it the parent kills it and fails.
const CHILD_BOUND: Duration = Duration::from_secs(30);

/// Two records may stay, and one commit deletes at most two.
fn limits() -> WriteLimits {
    WriteLimits {
        max_index_job_history: 2,
        max_write_mutations: 2,
        ..WriteLimits::default()
    }
}

/// Records 1 to 10, one commit each: all finished but 1 and 5, which stay running.
fn seed(db: &Database) {
    for id in 1..=10 {
        let status = match id {
            1 | 5 => JobStatus::Building,
            _ => JobStatus::Removed,
        };
        let record = JobRecord {
            kind: JobKind::Create,
            index_id: IndexId(1),
            generation: Generation(1),
            label: LabelId(1),
            prop: PropKeyId(1),
            status,
            error: None,
            progress: None,
        };
        let w = db.begin_write().unwrap();
        w.set_index_job(IndexJobId(id), &record).unwrap();
        w.commit().unwrap();
    }
}

fn open(path: &Path) -> Database {
    Database::open_with_limits(path, limits()).expect("open the store")
}

fn left(db: &Database) -> Vec<u32> {
    let read = db.snapshot_read().unwrap();
    (1..=10)
        .filter(|id| read.index_job(*id).unwrap().is_some())
        .collect()
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

// Everything that can block on the write lane or a scheduler runs in a child, so that a parent
// bounds it.

fn abort_between_chunks(path: &Path) -> ! {
    let db = Database::create_with_limits(path, limits()).expect("child create");
    seed(&db);
    publish_baseline(path, &db);
    let at = path.to_owned();
    db.arm_prune_gap_hook_at_for_test(1, move |db| {
        publish(&at, IN_GAP, &db.commit_seq().unwrap().to_be_bytes());
        std::process::abort();
    });
    let _ = db.prune_index_job_history();
    std::process::exit(EXIT_NOT_ABORTED);
}

fn prune_uninterrupted(path: &Path) {
    let db = Database::create_with_limits(path, limits()).expect("child create");
    seed(&db);
    let seq = db.commit_seq().unwrap();
    assert_eq!(db.prune_index_job_history().unwrap(), 6);
    assert_eq!(db.commit_seq().unwrap(), seq + 3);
}

fn finish_by_call(path: &Path) {
    let db = open(path);
    assert_eq!(db.prune_index_job_history().unwrap(), 4);
    assert_eq!(db.prune_index_job_history().unwrap(), 0);
    assert_eq!(staged(&db), 0);
}

/// Runs a scheduler on `db` until it completes a sweep, then `check`, and shuts it down.
fn swept(db: Arc<Database>, check: impl FnOnce(&Database)) {
    let config = SchedulerConfig {
        poll_interval: Duration::from_secs(3600),
        base_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
        ..SchedulerConfig::default()
    };
    let scheduler = IndexScheduler::spawn_with_config(db.clone(), config).unwrap();

    // Completed only by a sweep that began after it, found nothing due and was refused nothing.
    scheduler.deliver_post_commit_wake_for_test(1);
    let end = Instant::now() + Duration::from_secs(10);
    while scheduler.completed_post_commit_wake() < 1 {
        assert!(Instant::now() < end, "no completed sweep within the bound");
        thread::yield_now();
    }

    check(&db);
    assert_eq!(scheduler.consecutive_failures(), 0);
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
    assert_eq!(staged(&db), 0);
}

fn finish_by_scheduler(path: &Path) {
    swept(Arc::new(open(path)), |db| {
        assert_eq!(left(db), [1, 5, 9, 10]);
    });
}

// Reclamation: three failed generations, whose build jobs are 0 to 2 and cleanup jobs 3 to 5.

/// Retiring a generation takes four writes, so one commit retires two.
fn reclaim_limits() -> WriteLimits {
    WriteLimits {
        max_write_mutations: 11,
        ..WriteLimits::default()
    }
}

fn run_job(db: &Database, job: IndexJobId) {
    let ended =
        (0..4).any(|_| db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Progressed);
    assert!(ended, "job {job:?} did not end");
}

/// Each index is over one node whose value cannot be encoded, so its build fails.
fn seed_failed(db: &Database) {
    for label in 1..=3 {
        let props = BTreeMap::from([(PropKeyId(1), Value::Map(Default::default()))]);
        db.create_node(vec![LabelId(label)], props).unwrap();
        run_job(db, db.create_index(LabelId(label), PropKeyId(1)).unwrap());
    }
}

/// Every cleanup job there is, one for each generation, ran to `Removed`.
fn cleaned_up(db: &Database) {
    let read = db.snapshot_read().unwrap();
    let job = |id| read.index_job(id).unwrap();
    for (build, cleanup) in [(0, 3), (1, 4), (2, 5)] {
        let (build, cleanup) = (job(build).unwrap(), job(cleanup).unwrap());
        assert_eq!(cleanup.kind, JobKind::Drop);
        assert_eq!(cleanup.status, JobStatus::Removed);
        assert_eq!(
            (cleanup.index_id, cleanup.generation),
            (build.index_id, build.generation)
        );
        let (index, generation) = (build.index_id.get(), build.generation.get());
        assert_eq!(read.index_catalog(index, generation).unwrap(), None);
    }
    assert_eq!(job(6), None);
}

fn open_reclaiming(path: &Path) -> Database {
    Database::open_with_limits(path, reclaim_limits()).expect("open the store")
}

fn abort_between_reclaim_chunks(path: &Path) -> ! {
    let db = Database::create_with_limits(path, reclaim_limits()).expect("child create");
    seed_failed(&db);
    publish_baseline(path, &db);
    let at = path.to_owned();
    db.arm_reclaim_gap_hook_at_for_test(1, move |db| {
        publish(&at, IN_GAP, &db.commit_seq().unwrap().to_be_bytes());
        std::process::abort();
    });
    let _ = db.reclaim_failed_generations();
    std::process::exit(EXIT_NOT_ABORTED);
}

fn reclaim_uninterrupted(path: &Path) {
    let db = Database::create_with_limits(path, reclaim_limits()).expect("child create");
    seed_failed(&db);
    let seq = db.commit_seq().unwrap();
    let cleanups = db.reclaim_failed_generations().unwrap();
    assert_eq!(cleanups, [3, 4, 5].map(IndexJobId));
    assert_eq!(db.commit_seq().unwrap(), seq + 2);
    for job in cleanups {
        run_job(&db, job);
    }
    cleaned_up(&db);
}

fn finish_reclaim_by_call(path: &Path) {
    let db = open_reclaiming(path);
    assert_eq!(db.reclaim_failed_generations().unwrap(), [IndexJobId(5)]);
    assert_eq!(db.reclaim_failed_generations().unwrap(), []);
    for job in [3, 4, 5] {
        run_job(&db, IndexJobId(job));
    }
    cleaned_up(&db);
    assert_eq!(staged(&db), 0);
}

fn finish_reclaim_by_scheduler(path: &Path) {
    swept(Arc::new(open_reclaiming(path)), cleaned_up);
}

/// The child when `GRAX_CRASH_SCENARIO` names a scenario; otherwise it passes without doing
/// anything.
#[test]
fn prune_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    match scenario.as_str() {
        "abort" => abort_between_chunks(&path),
        "uninterrupted" => prune_uninterrupted(&path),
        "call" => finish_by_call(&path),
        "scheduler" => finish_by_scheduler(&path),
        "reclaim-abort" => abort_between_reclaim_chunks(&path),
        "reclaim-uninterrupted" => reclaim_uninterrupted(&path),
        "reclaim-call" => finish_reclaim_by_call(&path),
        "reclaim-scheduler" => finish_reclaim_by_scheduler(&path),
        other => panic!("unknown scenario: {other}"),
    }
    publish(&path, DONE, scenario.as_bytes());
}

/// Runs `scenario` in a child, which must end by itself, successfully, having done all of it.
fn run(authority: &TemporaryCleanupAuthority, scenario: &str) {
    let path = authority.path().unwrap();
    let _published = Published::new(&path, &[DONE]);
    let running = spawn_child(authority, ENTRY, scenario);
    let status = terminate_within(running, CHILD_BOUND).status();
    assert!(status.success(), "{scenario}: {status:?}");
    assert_eq!(
        read_published(&path, DONE),
        Some(scenario.as_bytes().to_vec())
    );
}

fn meta_row<'a>(rows: &'a mut Rows, key: &str) -> &'a mut Vec<u8> {
    let (_, meta) = rows.iter_mut().find(|(name, _)| *name == "meta").unwrap();
    let row = meta.iter_mut().find(|(k, _)| k == key.as_bytes()).unwrap();
    &mut row.1
}

/// What a closed store holds in Grax's own column families (the engine's `default` family, which
/// Grax never writes, is not read), with the store's own id apart, which no two stores share.
struct Stored {
    rows: Rows,
    uuid: Vec<u8>,
    left: Vec<u32>,
    commit_seq: u64,
}

fn stored(path: &Path) -> Stored {
    let db = open(path);
    let mut rows = db.store_rows_for_test().unwrap();
    let uuid = meta_row(&mut rows, "uuid").clone();
    let (_, meta) = rows.iter_mut().find(|(name, _)| *name == "meta").unwrap();
    let before = meta.len();
    meta.retain(|(key, _)| key != b"uuid");
    assert_eq!(meta.len(), before - 1);
    Stored {
        rows,
        uuid,
        left: left(&db),
        commit_seq: db.commit_seq().unwrap(),
    }
}

fn reserve(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

/// Runs the child to its abort and checks what it left: the store's authority and its id.
fn crashed() -> (TemporaryCleanupAuthority, Vec<u8>) {
    let authority = reserve("crash-prune");
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[BASELINE, IN_GAP]);
    let running = spawn_child(&authority, ENTRY, "abort");
    assert_aborted(terminate_within(running, CHILD_BOUND).status());
    let in_gap = read_published(&path, IN_GAP).expect("the child reached the gap");
    let in_gap = u64::from_be_bytes(in_gap.try_into().unwrap());

    // What the child had stored before pruning, less the first chunk, one commit on.
    let mut expected = read_baseline(&path);
    drop(published);
    let counter = meta_row(&mut expected, "commit_seq");
    let seeded = u64::from_be_bytes(counter.as_slice().try_into().unwrap());
    assert_eq!(in_gap, seeded + 1);
    *counter = in_gap.to_be_bytes().to_vec();
    let (_, jobs) = expected
        .iter_mut()
        .find(|(name, _)| *name == "index_jobs")
        .unwrap();
    let chunk = [2u32, 3].map(|id| id.to_be_bytes().to_vec());
    assert_eq!(jobs.len(), 10);
    jobs.retain(|(key, _)| !chunk.contains(key));
    assert_eq!(jobs.len(), 8);

    let db = open(&path);
    assert!(
        db.store_rows_for_test().unwrap() == expected,
        "rows after the abort"
    );
    assert_eq!(db.commit_seq().unwrap(), in_gap);
    assert_eq!(left(&db), [1, 4, 5, 6, 7, 8, 9, 10]);
    assert_eq!(staged(&db), 0);
    let uuid = meta_row(&mut expected, "uuid").clone();
    (authority, uuid)
}

/// A store seeded alike whose pruning nothing interrupted.
fn uninterrupted() -> Stored {
    let authority = reserve("crash-prune-control");
    run(&authority, "uninterrupted");
    let stored = stored(&authority.path().unwrap());
    assert_eq!(stored.left, [1, 5, 9, 10]);
    authority.checked_cleanup().unwrap();
    stored
}

/// Crashes a store, lets `scenario` finish it, and compares it with the uninterrupted one.
fn finishes_after_an_abort(scenario: &str) {
    let (authority, uuid) = crashed();
    let control = uninterrupted();

    run(&authority, scenario);

    let finished = stored(&authority.path().unwrap());
    assert_eq!(finished.uuid, uuid);
    assert_eq!(finished.left, [1, 5, 9, 10]);
    assert_eq!(finished.commit_seq, control.commit_seq);
    assert!(finished.rows == control.rows, "rows after {scenario}");
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_call_after_an_abort_between_chunks_prunes_the_rest() {
    finishes_after_an_abort("call");
}

#[test]
fn a_scheduler_after_an_abort_between_chunks_prunes_the_rest() {
    finishes_after_an_abort("scheduler");
}

/// Takes the row under `key` of `family`, which must be there.
fn take_row(rows: &mut Rows, family: &str, key: &[u8]) -> Vec<u8> {
    let (_, rows) = rows.iter_mut().find(|(name, _)| *name == family).unwrap();
    let at = rows.iter().position(|(k, _)| k == key);
    rows.remove(at.unwrap_or_else(|| panic!("{family} has no row {key:?}")))
        .1
}

fn row<'a>(rows: &'a Rows, family: &str, key: &[u8]) -> &'a [u8] {
    let (_, rows) = rows.iter().find(|(name, _)| *name == family).unwrap();
    let found = rows.iter().find(|(k, _)| k == key);
    &found
        .unwrap_or_else(|| panic!("{family} has no row {key:?}"))
        .1
}

/// The store's records are postcard.
fn decoded<T: DeserializeOwned>(bytes: &[u8]) -> T {
    postcard::from_bytes(bytes).expect("a stored record")
}

fn encoded<T: Serialize>(record: &T) -> Vec<u8> {
    postcard::to_stdvec(record).expect("a record")
}

fn absent(rows: &Rows, family: &str, key: &[u8]) -> bool {
    let (_, rows) = rows.iter().find(|(name, _)| *name == family).unwrap();
    rows.iter().all(|(k, _)| k != key)
}

/// Runs the reclaiming child to its abort and checks what it left against what it had stored
/// before the call, row by row: the store's authority and its id.
fn reclaim_crashed() -> (TemporaryCleanupAuthority, Vec<u8>) {
    let authority = reserve("crash-reclaim");
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[BASELINE, IN_GAP]);
    let running = spawn_child(&authority, ENTRY, "reclaim-abort");
    assert_aborted(terminate_within(running, CHILD_BOUND).status());
    let in_gap = read_published(&path, IN_GAP).expect("the child reached the gap");
    let in_gap = u64::from_be_bytes(in_gap.try_into().unwrap());
    let mut before = read_baseline(&path);
    drop(published);

    let db = open_reclaiming(&path);
    let mut after = db.store_rows_for_test().unwrap();
    let number = |bytes: &[u8]| u64::from_be_bytes(bytes.try_into().unwrap());

    // The rows the first chunk changed, each taken out of both stores and checked.
    let seeded = number(&take_row(&mut before, "meta", b"commit_seq"));
    assert_eq!(
        number(&take_row(&mut after, "meta", b"commit_seq")),
        seeded + 1
    );
    assert_eq!(in_gap, seeded + 1);
    let next = b"next_index_job_id";
    let handed_out = number(&take_row(&mut before, "meta", next));
    assert_eq!(number(&take_row(&mut after, "meta", next)), handed_out + 2);
    // What is expected of each comes from the baseline, never from the store under test.
    for (label, build, cleanup) in [(1, 0u32, 3u32), (2, 1, 4)] {
        let old: JobRecord = decoded(row(&before, "index_jobs", &build.to_be_bytes()));
        let definition = k_index_def(label, 1);
        take_row(&mut before, "index_by_definition", &definition);
        assert!(absent(&after, "index_by_definition", &definition));

        let generation = k_gen(old.index_id.get(), old.generation.get());
        let failed: CatalogRow = decoded(&take_row(&mut before, "index_catalog", &generation));
        assert_eq!(failed.state, IndexState::Failed);
        assert!(failed.error.is_some(), "the build's failure is stored");
        let expected = CatalogRow {
            state: IndexState::Dropping,
            error: failed.error,
            watermark: None,
            job_id: Some(IndexJobId(cleanup)),
        };
        let kept = take_row(&mut after, "index_catalog", &generation);
        assert_eq!(kept, encoded(&expected));

        let id = cleanup.to_be_bytes();
        assert!(absent(&before, "index_jobs", &id));
        let expected = JobRecord {
            kind: JobKind::Drop,
            index_id: old.index_id,
            generation: old.generation,
            label: LabelId(label),
            prop: PropKeyId(1),
            status: JobStatus::Dropping,
            error: None,
            progress: None,
        };
        assert_eq!(take_row(&mut after, "index_jobs", &id), encoded(&expected));
    }
    assert!(after == before, "another row changed before the abort");
    assert_eq!(staged(&db), 0);
    let uuid = meta_row(&mut before, "uuid").clone();
    (authority, uuid)
}

/// Crashes a reclaiming store, lets `scenario` finish it, and compares it with one nothing
/// interrupted.
fn finishes_reclaiming_after_an_abort(scenario: &str) {
    let (authority, uuid) = reclaim_crashed();
    let control = reserve("crash-reclaim-control");
    run(&control, "reclaim-uninterrupted");
    let expected = stored(&control.path().unwrap());
    control.checked_cleanup().unwrap();

    run(&authority, scenario);

    let finished = stored(&authority.path().unwrap());
    assert_eq!(finished.uuid, uuid);
    assert_eq!(finished.commit_seq, expected.commit_seq);
    // All but each store's own id.
    assert!(finished.rows == expected.rows, "rows after {scenario}");
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_call_after_an_abort_between_chunks_reclaims_the_rest() {
    finishes_reclaiming_after_an_abort("reclaim-call");
}

#[test]
fn a_scheduler_after_an_abort_between_chunks_reclaims_the_rest() {
    finishes_reclaiming_after_an_abort("reclaim-scheduler");
}
