//! Backfill and cleanup segments are held to the database's write limits, and a segment size that
//! can never run is refused. Each segment kind is proved at its exact cost: a reference segment
//! under default limits yields the mutation and byte cost from the rows it wrote or removed, a store
//! capped at exactly that cost completes the segment, and a store capped one below refuses it with
//! every persisted row unchanged.
#![cfg(unix)]

use grax_core::{ErrorCode, LabelId, PropKeyId, Value};
use grax_storage::{
    Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexScheduler, IndexState,
    JobKind, JobRecord, JobStatus, SchedulerConfig, SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

type Props = BTreeMap<PropKeyId, Value>;
type Rows = [(Vec<u8>, Vec<u8>)];
type StoreRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);
const OTHER: PropKeyId = PropKeyId(2);
const DEFAULT_MUTATIONS: u64 = 1_000_000;
const DEFAULT_BYTES: u64 = 268_435_456;

#[derive(Clone, Copy)]
enum Kind {
    Backfill,
    Cleanup,
}

struct Fixture {
    owned: OwnedTemporaryDatabase<Database>,
    job: IndexJobId,
    index: IndexId,
    generation: Generation,
}

impl Fixture {
    fn db(&self) -> &Database {
        self.owned.handle()
    }

    fn rows(&self) -> StoreRows {
        self.db().store_rows_for_test().unwrap()
    }

    fn entries(&self) -> u64 {
        self.db()
            .snapshot_read()
            .unwrap()
            .index_entry_count(self.index.get(), self.generation.get())
            .unwrap()
    }
}

fn family<'a>(rows: &'a StoreRows, name: &str) -> &'a Rows {
    &rows
        .iter()
        .find(|(family, _)| *family == name)
        .unwrap_or_else(|| panic!("no family {name}"))
        .1
}

fn node(db: &Database, prop: PropKeyId, value: Value) {
    let mut props = Props::new();
    props.insert(prop, value);
    db.create_node(vec![LABEL], props).unwrap();
}

fn definition(db: &Database) -> (IndexId, Generation) {
    db.snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap()
}

fn finish(db: &Database, job: IndexJobId) {
    while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
}

/// Seeds under default limits, then reopens under `limits`. A cleanup fixture has a finished
/// backfill and a pending drop; a backfill fixture has a pending build.
fn fixture(tag: &str, limits: WriteLimits, values: Vec<Value>, kind: Kind) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut ids = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for value in values {
            node(&db, PROP, value);
        }
        let mut job = db.create_index(LABEL, PROP)?;
        let (index, generation) = definition(&db);
        if let Kind::Cleanup = kind {
            finish(&db, job);
            job = db.drop_index(LABEL, PROP)?;
        }
        ids = Some((job, index, generation));
        drop(db);
        Database::open_with_limits(path, limits)
    })
    .unwrap();
    let (job, index, generation) = ids.unwrap();
    Fixture {
        owned,
        job,
        index,
        generation,
    }
}

fn ints(n: i64) -> Vec<Value> {
    (0..n).map(Value::Int).collect()
}

fn big_strings(n: usize) -> Vec<Value> {
    (0..n)
        .map(|i| Value::Str(format!("{i:03}{}", "x".repeat(300))))
        .collect()
}

fn limits(mutations: u64, bytes: u64) -> WriteLimits {
    WriteLimits {
        max_write_mutations: mutations,
        max_write_bytes: bytes,
        ..WriteLimits::default()
    }
}

/// The logical cost of the segment that turned `before` into `after`, from the persisted rows:
/// four mutations per entry (the entry, its value's count and the two statistics, every value being
/// distinct), the
/// catalog and job rows written, or the catalog and statistic rows removed on the final cleanup
/// segment. Bytes follow the helpers' own accounting: twice the entry key length (the value's count
/// row is as long) plus 16, 8 plus the
/// encoded catalog row, 4 plus the encoded job row, and 8 + 16 for the terminal removals.
fn segment_cost(before: &StoreRows, after: &StoreRows, job: IndexJobId) -> (u64, u64) {
    let keys = |rows: &StoreRows| -> Vec<Vec<u8>> {
        family(rows, "prop_index")
            .iter()
            .map(|(key, _)| key.clone())
            .collect()
    };
    let (old, new) = (keys(before), keys(after));
    let touched: Vec<&Vec<u8>> = old
        .iter()
        .filter(|key| !new.contains(key))
        .chain(new.iter().filter(|key| !old.contains(key)))
        .collect();
    let entries = touched.len() as u64;
    let job_row = family(after, "index_jobs")
        .iter()
        .find(|(key, _)| *key == job.get().to_be_bytes())
        .map(|(_, value)| value.len() as u64)
        .expect("the job row exists after the segment");
    let (catalog_mutations, catalog_bytes) = match family(after, "index_catalog").first() {
        Some((_, value)) => (1, 8 + value.len() as u64),
        None => (3, 8 + 16),
    };
    let key_bytes: u64 = touched.iter().map(|key| key.len() as u64).sum();
    (
        4 * entries + catalog_mutations + 1,
        2 * key_bytes + 16 * entries + catalog_bytes + 4 + job_row,
    )
}

/// The rows a completed or refused segment is compared on between independently built stores.
const SEGMENT_FAMILIES: [&str; 6] = [
    "prop_index",
    "index_catalog",
    "index_jobs",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "stat_index_value_count",
];

/// Runs one segment under default limits to learn its exact cost, then proves a store capped at
/// that cost (each dimension alone) completes it identically and a store capped one below refuses it
/// with every persisted row unchanged and the lane usable.
fn exact_cost_boundary(
    tag: &str,
    kind: Kind,
    values: impl Fn() -> Vec<Value>,
    size: u64,
    outcome: SegmentOutcome,
    mutations: u64,
) {
    let reference = fixture(
        &format!("{tag}-ref"),
        WriteLimits::default(),
        values(),
        kind,
    );
    let before = reference.rows();
    assert_eq!(
        reference
            .db()
            .run_index_job_segment(reference.job, size)
            .unwrap(),
        outcome
    );
    let after = reference.rows();
    let (m, b) = segment_cost(&before, &after, reference.job);
    assert_eq!(m, mutations, "{tag}: the derived mutation cost");

    for (dimension, cap) in [
        ("mutations", limits(m, DEFAULT_BYTES)),
        ("bytes", limits(DEFAULT_MUTATIONS, b)),
    ] {
        let exact = fixture(&format!("{tag}-{dimension}"), cap, values(), kind);
        assert_eq!(
            exact.db().run_index_job_segment(exact.job, size).unwrap(),
            outcome,
            "{tag}: a cap of exactly the cost ({dimension}) completes"
        );
        let done = exact.rows();
        for name in SEGMENT_FAMILIES {
            assert_eq!(family(&done, name), family(&after, name), "{tag}: {name}");
        }
    }
    for (dimension, cap) in [
        ("mutations", limits(m - 1, DEFAULT_BYTES)),
        ("bytes", limits(DEFAULT_MUTATIONS, b - 1)),
    ] {
        let below = fixture(&format!("{tag}-below-{dimension}"), cap, values(), kind);
        let db = below.db();
        let (rows, refused, turns) = (
            below.rows(),
            db.refused_writes_for_test(),
            db.commit_seq().unwrap(),
        );
        let error = db.run_index_job_segment(below.job, size).unwrap_err();
        assert!(
            matches!(error, StorageError::WriteTooLarge { .. }),
            "{tag}: {error:?}"
        );
        assert_eq!(error.code(), ErrorCode::WriteTooLarge);
        assert_eq!(
            below.rows(),
            rows,
            "{tag}: a refusal changed persisted rows"
        );
        assert_eq!(db.refused_writes_for_test(), refused);
        assert_eq!(db.commit_seq().unwrap(), turns);
        drop(db.begin_write().unwrap());
    }
}

#[test]
fn backfill_progress_segments_are_charged_at_their_exact_cost() {
    for (tag, values) in [("bf-prog-int", ints(6)), ("bf-prog-big", big_strings(6))] {
        exact_cost_boundary(
            tag,
            Kind::Backfill,
            || values.clone(),
            4,
            SegmentOutcome::Progressed,
            18,
        );
    }
}

#[test]
fn backfill_final_segments_are_charged_at_their_exact_cost() {
    for (tag, values) in [("bf-final-int", ints(6)), ("bf-final-big", big_strings(3))] {
        let n = values.len() as u64;
        exact_cost_boundary(
            tag,
            Kind::Backfill,
            || values.clone(),
            100,
            SegmentOutcome::Completed,
            4 * n + 2,
        );
    }
}

#[test]
fn a_failed_backfill_is_charged_at_its_exact_cost_and_a_refusal_rolls_back_inserted_entries() {
    let values = || vec![Value::Int(0), Value::Int(1), Value::Map(BTreeMap::new())];
    // Two entries are inserted before the unencodable value, then the failed catalog and job rows.
    exact_cost_boundary(
        "bf-failed",
        Kind::Backfill,
        values,
        100,
        SegmentOutcome::Completed,
        2 * 4 + 2,
    );
    let f = fixture(
        "bf-failed-state",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
    );
    f.db().run_index_job_segment(f.job, 100).unwrap();
    let view = f.db().snapshot_read().unwrap();
    let row = view
        .index_catalog(f.index.get(), f.generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);
    assert_eq!(f.entries(), 2);
}

#[test]
fn cleanup_progress_segments_are_charged_at_their_exact_cost() {
    for (tag, values) in [("cl-prog-int", ints(6)), ("cl-prog-big", big_strings(6))] {
        exact_cost_boundary(
            tag,
            Kind::Cleanup,
            || values.clone(),
            4,
            SegmentOutcome::Progressed,
            18,
        );
    }
}

#[test]
fn cleanup_final_segments_and_terminal_bookkeeping_are_charged_at_their_exact_cost() {
    for (tag, values) in [("cl-final-int", ints(6)), ("cl-final-big", big_strings(3))] {
        let n = values.len() as u64;
        exact_cost_boundary(
            tag,
            Kind::Cleanup,
            || values.clone(),
            100,
            SegmentOutcome::Completed,
            4 * n + 4,
        );
    }
    // Nothing to remove: the catalog removal, two statistic removals and the job row.
    exact_cost_boundary(
        "cl-empty",
        Kind::Cleanup,
        Vec::new,
        10,
        SegmentOutcome::Completed,
        4,
    );
}

#[test]
fn a_zero_size_request_is_refused_typed_for_cleanup_and_backfill_and_changes_nothing() {
    for (tag, kind) in [
        ("zero-cleanup", Kind::Cleanup),
        ("zero-backfill", Kind::Backfill),
    ] {
        let f = fixture(tag, WriteLimits::default(), ints(3), kind);
        let db = f.db();
        let (rows, turns) = (f.rows(), db.write_gate_turns());
        let error = db.run_index_job_segment(f.job, 0).unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidArgument { .. }),
            "{tag}: {error:?}"
        );
        assert_eq!(error.code(), ErrorCode::InvalidArgument);
        assert!(error.to_string().starts_with("invalid argument: "));
        let missing = db.run_index_job_segment(IndexJobId(9_999), 0).unwrap_err();
        assert!(matches!(missing, StorageError::InvalidArgument { .. }));
        assert_eq!(f.rows(), rows);
        assert_eq!(
            db.write_gate_turns(),
            turns,
            "{tag}: validation happens before the lane is taken"
        );

        node(db, OTHER, Value::Int(1));
        assert_eq!(
            db.run_index_job_segment(f.job, 1).unwrap(),
            SegmentOutcome::Progressed
        );
    }
}

#[test]
fn scheduler_configured_with_zero_segment_size_is_refused_and_leaves_no_claim() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("zero-scheduler").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    let in_use = db.governor().in_use();
    let config = SchedulerConfig {
        batch_size: 0,
        poll_interval: Duration::from_millis(20),
        base_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
    };
    let valid = SchedulerConfig {
        batch_size: 1,
        ..config
    };
    let error = IndexScheduler::spawn_with_config(db.clone(), config)
        .err()
        .unwrap();
    assert!(
        matches!(error, StorageError::InvalidArgument { .. }),
        "{error:?}"
    );
    assert_eq!(db.governor().in_use(), in_use);

    let scheduler = IndexScheduler::spawn_with_config(db.clone(), valid).unwrap();
    let reserved = db.governor().in_use();
    let error = IndexScheduler::spawn_with_config(db.clone(), config)
        .err()
        .unwrap();
    assert!(
        matches!(error, StorageError::InvalidArgument { .. }),
        "validation comes before the singleton claim: {error:?}"
    );
    assert_eq!(db.governor().in_use(), reserved);
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
    assert_eq!(db.governor().in_use(), in_use);
}

#[test]
fn existing_outcome_rows_are_unchanged() {
    let db_of = |tag: &str| {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
    };

    // A create step made stale by a drop is a no-op and commits nothing; so is a retry of a
    // finished drop.
    let owned = db_of("rows-stale");
    let db = owned.handle();
    node(db, PROP, Value::Int(1));
    let create = db.create_index(LABEL, PROP).unwrap();
    let drop_job = db.drop_index(LABEL, PROP).unwrap();
    let (seq, rows) = (db.commit_seq().unwrap(), db.store_rows_for_test().unwrap());
    assert_eq!(
        db.run_index_job_segment(create, 10).unwrap(),
        SegmentOutcome::NoOp
    );
    assert_eq!(db.commit_seq().unwrap(), seq);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    finish(db, drop_job);
    let (seq, rows) = (db.commit_seq().unwrap(), db.store_rows_for_test().unwrap());
    assert_eq!(
        db.run_index_job_segment(drop_job, 10).unwrap(),
        SegmentOutcome::NoOp
    );
    assert_eq!(
        (db.commit_seq().unwrap(), db.store_rows_for_test().unwrap()),
        (seq, rows)
    );

    // An active drop job whose catalog row is already gone is a no-op, not an error.
    let w = db.begin_write().unwrap();
    w.set_index_job(
        IndexJobId(77),
        &JobRecord {
            kind: JobKind::Drop,
            index_id: IndexId(40),
            generation: Generation(1),
            label: LABEL,
            prop: PROP,
            status: JobStatus::Dropping,
            error: None,
            progress: None,
        },
    )
    .unwrap();
    w.commit().unwrap();
    let (seq, rows) = (db.commit_seq().unwrap(), db.store_rows_for_test().unwrap());
    assert_eq!(
        db.run_index_job_segment(IndexJobId(77), 10).unwrap(),
        SegmentOutcome::NoOp
    );
    assert_eq!(
        (db.commit_seq().unwrap(), db.store_rows_for_test().unwrap()),
        (seq, rows)
    );

    let missing = db.run_index_job_segment(IndexJobId(9_999), 10).unwrap_err();
    assert!(matches!(missing, StorageError::IndexJobNotFound { .. }));
    assert_eq!(db.commit_seq().unwrap(), seq);

    // Nodes without the property still advance the watermark and write no entry.
    let owned = db_of("rows-no-prop");
    let db = owned.handle();
    for _ in 0..3 {
        node(db, OTHER, Value::Int(0));
    }
    let job = db.create_index(LABEL, PROP).unwrap();
    let (index, generation) = definition(db);
    assert_eq!(
        db.run_index_job_segment(job, 2).unwrap(),
        SegmentOutcome::Progressed
    );
    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Building);
    assert_eq!(row.watermark, Some(1));
    assert_eq!(
        view.index_entry_count(index.get(), generation.get())
            .unwrap(),
        0
    );
    drop(view);
    // The size is an upper bound: asking for more than remains completes in one segment.
    assert_eq!(
        db.run_index_job_segment(job, 1_000).unwrap(),
        SegmentOutcome::Completed
    );
    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(job.get()).unwrap().unwrap().status,
        JobStatus::Online
    );
}

/// Rows of the families both stores must hold identically once the dropped generation is gone.
const SURVIVING_FAMILIES: [&str; 9] = [
    "nodes",
    "label_index",
    "prop_index",
    "stat_label_count",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_catalog",
    "index_by_definition",
    "stat_index_value_count",
];

#[test]
fn a_completed_cleanup_leaves_the_state_of_a_store_that_never_had_the_generation() {
    let history_cap = WriteLimits {
        max_index_job_history: 1,
        ..WriteLimits::default()
    };
    let build = |tag: &str, with_dropped: bool| {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, history_cap)
        })
        .unwrap();
        let db = owned.handle();
        for i in 0..9i64 {
            let mut props = Props::new();
            props.insert(PROP, Value::Int(i % 4));
            props.insert(OTHER, Value::Int(i));
            db.create_node(vec![LABEL], props).unwrap();
        }
        let kept = db.create_index(LABEL, OTHER).unwrap();
        finish(db, kept);
        let mut removed = None;
        if with_dropped {
            let create = db.create_index(LABEL, PROP).unwrap();
            finish(db, create);
            let ids = definition(db);
            let drop_job = db.drop_index(LABEL, PROP).unwrap();
            let mut segments = 0;
            while db.run_index_job_segment(drop_job, 4).unwrap() == SegmentOutcome::Progressed {
                segments += 1;
            }
            assert!(segments >= 1, "cleanup took more than one segment");
            removed = Some((create, drop_job, ids));
        }
        (owned, kept, removed)
    };
    let (with, kept, removed) = build("surviving-with", true);
    let (without, _, _) = build("surviving-without", false);
    let (create, drop_job, (index, generation)) = removed.unwrap();

    let (a, b) = (
        with.handle().store_rows_for_test().unwrap(),
        without.handle().store_rows_for_test().unwrap(),
    );
    for name in SURVIVING_FAMILIES {
        assert_eq!(family(&a, name), family(&b, name), "family {name}");
    }
    assert!(!family(&a, "prop_index").is_empty());

    let removed_prefix = [index.get().to_be_bytes(), generation.get().to_be_bytes()].concat();
    for name in [
        "prop_index",
        "index_catalog",
        "stat_index_entry_count",
        "stat_index_distinct_count",
        "stat_index_value_count",
    ] {
        assert!(
            family(&a, name)
                .iter()
                .all(|(key, _)| !key.starts_with(&removed_prefix)),
            "{name} still holds a row of the removed generation"
        );
    }

    // Job history is separate: every job row, with the cleanup `Removed` and the builds terminal,
    // then bounded by the history cap.
    let jobs = |rows: &StoreRows| family(rows, "index_jobs").len();
    assert_eq!(jobs(&a), 3);
    assert_eq!(jobs(&b), 1);
    let view = with.handle().snapshot_read().unwrap();
    let status = |id: IndexJobId| view.index_job(id.get()).unwrap().unwrap().status;
    assert_eq!(status(kept), JobStatus::Online);
    assert_eq!(status(create), JobStatus::Online);
    assert_eq!(status(drop_job), JobStatus::Removed);
    drop(view);
    assert_eq!(with.handle().prune_index_job_history().unwrap(), 2);
    let after = with.handle().store_rows_for_test().unwrap();
    assert_eq!(jobs(&after), 1);
    let view = with.handle().snapshot_read().unwrap();
    assert!(view.index_job(drop_job.get()).unwrap().is_some());
    for name in SURVIVING_FAMILIES {
        assert_eq!(
            family(&after, name),
            family(&b, name),
            "after pruning: {name}"
        );
    }
}

#[test]
fn maintain_after_cleanup_changes_nothing_and_the_store_reopens_consistent() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("maintain-after").unwrap());
    let mut ids = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for i in 0..7 {
            let mut props = Props::new();
            props.insert(PROP, Value::Int(i));
            props.insert(OTHER, Value::Int(i % 2));
            db.create_node(vec![LABEL], props)?;
        }
        let kept = db.create_index(LABEL, OTHER)?;
        finish(&db, kept);
        let create = db.create_index(LABEL, PROP)?;
        let (index, generation) = definition(&db);
        finish(&db, create);
        let job = db.drop_index(LABEL, PROP)?;
        ids = Some((job, index, generation));
        Ok::<Database, StorageError>(db)
    })
    .unwrap();
    let (job, index, generation) = ids.unwrap();
    let db = owned.handle();
    while db.run_index_job_segment(job, 3).unwrap() == SegmentOutcome::Progressed {}

    let before = db.store_rows_for_test().unwrap();
    db.maintain().unwrap();
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    db.verify_consistency_for_test().unwrap();

    drop(owned);
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(reopened.store_rows_for_test().unwrap(), before);
    reopened.verify_consistency_for_test().unwrap();
    let view = reopened.snapshot_read().unwrap();
    assert_eq!(
        view.index_catalog(index.get(), generation.get()).unwrap(),
        None
    );
    assert_eq!(
        view.index_job(job.get()).unwrap().unwrap().status,
        JobStatus::Removed
    );
    assert!(reopened.due_index_jobs().unwrap().is_empty());
    drop(view);
    reopened_owned.close().unwrap();
}

#[test]
fn the_cleanup_path_has_no_range_delete_call() {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/db.rs")).unwrap();
    let body = |start: &str| -> &str {
        let from = text
            .find(start)
            .unwrap_or_else(|| panic!("{start} not found"));
        let rest = &text[from..];
        let end = rest[1..].find("\nfn ").map_or(rest.len(), |at| at + 1);
        &rest[..end]
    };
    let forbidden = [
        "delete_range",
        "range_delete",
        "delete_file",
        "delete_in_range",
    ];
    for name in [
        "fn run_drop_segment(",
        "fn batch_apply_prop_index_remove(",
        "fn batch_remove_index_catalog(",
        "fn batch_remove_index_stats(",
    ] {
        let text = body(name);
        assert!(
            text.len() > 200,
            "{name}: extracted body is too short to mean anything"
        );
        for word in forbidden {
            assert!(!text.contains(word), "{name} calls {word}");
        }
    }
    assert!(body("fn batch_apply_prop_index_remove(").contains("delete_with_prior"));
    assert!(body("fn batch_remove_index_catalog(").contains("blind_delete"));

    let batch =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/kv/batch.rs")).unwrap();
    assert!(batch.contains("fn blind_delete"));
    for word in forbidden {
        assert!(!batch.contains(word), "the mutation seam exposes {word}");
    }
}
