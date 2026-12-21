//! A generation's catalog row and its driving job must agree after every step, whether a build
//! fails on a later segment, a foreground write fails a build that has already progressed, or an
//! unencodable write is refused against an online index. "Failed" here means data the index cannot
//! encode; each check compares against an expected value, never one field only against the other.
#![cfg(unix)]

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    order_key, tables, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState,
    JobKind, JobStatus, SegmentOutcome, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::{BTreeMap, BTreeSet};

type Props = BTreeMap<PropKeyId, Value>;
type Owned = OwnedTemporaryDatabase<Database>;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

fn open(tag: &str) -> (TemporaryCleanupAuthority, Owned) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (authority, owned)
}

fn reopen(authority: &TemporaryCleanupAuthority, owned: Owned) -> Owned {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap()
}

fn node(db: &Database, value: Value) -> NodeId {
    db.create_node(vec![LABEL], Props::from([(PROP, value)]))
        .unwrap()
}

/// One physical entry: the encoded order key and the node.
type Entry = (Vec<u8>, u64);

/// The entry the product writes for `node` holding `value`, from the same public encoder.
fn entry(value: i64, node: NodeId) -> Entry {
    (order_key::encode(&Value::Int(value)).unwrap(), node.get())
}

fn sorted(mut entries: Vec<Entry>) -> Vec<Entry> {
    entries.sort();
    entries
}

fn unencodable() -> Value {
    Value::Map(BTreeMap::new())
}

#[derive(Clone, Copy)]
struct Registered {
    index_id: IndexId,
    generation: Generation,
    job: IndexJobId,
}

fn register(db: &Database) -> Registered {
    let job = db.create_index(LABEL, PROP).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap();
    Registered {
        index_id,
        generation,
        job,
    }
}

struct Expected {
    state: IndexState,
    job_status: JobStatus,
    /// The watermark and the progress, which must both equal this exact value.
    progress: Option<u64>,
    failing_node: Option<u64>,
}

impl Registered {
    fn assert_agreement(&self, db: &Database, expected: &Expected, step: &str) {
        let view = db.snapshot_read().unwrap();
        let row = view
            .index_catalog(self.index_id.get(), self.generation.get())
            .unwrap()
            .unwrap();
        let job = view.index_job(self.job.get()).unwrap().unwrap();

        assert_eq!(row.state, expected.state, "row state: {step}");
        assert_eq!(job.status, expected.job_status, "job status: {step}");
        assert_eq!(job.kind, JobKind::Create, "job kind: {step}");
        assert_eq!(job.index_id, self.index_id, "job index id: {step}");
        assert_eq!(job.generation, self.generation, "job generation: {step}");
        assert_eq!(job.label, LABEL, "job label: {step}");
        assert_eq!(job.prop, PROP, "job property: {step}");
        assert_eq!(row.job_id, Some(self.job), "row to job link: {step}");
        assert_eq!(row.watermark, expected.progress, "watermark: {step}");
        assert_eq!(job.progress, expected.progress, "progress: {step}");
        assert_eq!(row.error, job.error, "errors differ: {step}");
        match expected.failing_node {
            Some(node) => {
                let error = row.error.as_deref().unwrap_or_default();
                assert!(
                    error.contains(&format!("node {node}")),
                    "the error names node {node}, got {error:?}: {step}"
                );
            }
            None => assert_eq!(row.error, None, "no error: {step}"),
        }
    }

    /// Raw `prop_index` rows of this generation, read without the stored counters.
    fn physical(&self, db: &Database) -> Vec<Entry> {
        let prefix = tables::k_gen(self.index_id.get(), self.generation.get());
        let rows = db.store_rows_for_test().unwrap();
        let (_, rows) = rows
            .iter()
            .find(|(family, _)| *family == "prop_index")
            .expect("the property-index family");
        sorted(
            rows.iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .map(|(key, _)| {
                    (
                        key[prefix.len()..key.len() - 8].to_vec(),
                        tables::split_prop_index_node(key),
                    )
                })
                .collect(),
        )
    }

    fn assert_physical(&self, db: &Database, expected: &[Entry], step: &str) {
        assert_eq!(
            self.physical(db),
            sorted(expected.to_vec()),
            "physical entries: {step}"
        );
    }
}

fn building(progress: Option<u64>) -> Expected {
    Expected {
        state: IndexState::Building,
        job_status: JobStatus::Building,
        progress,
        failing_node: None,
    }
}

fn failed(progress: u64, failing_node: u64) -> Expected {
    Expected {
        state: IndexState::Failed,
        job_status: JobStatus::Failed,
        progress: Some(progress),
        failing_node: Some(failing_node),
    }
}

#[test]
fn a_backfill_failing_on_a_later_segment_keeps_row_and_job_in_agreement_after_every_segment_and_a_reopen(
) {
    let (authority, owned) = open("agreement-backfill");
    let db = owned.handle();
    let nodes = [
        node(db, Value::Int(10)),
        node(db, Value::Int(11)),
        node(db, Value::Int(12)),
        node(db, unencodable()),
        node(db, Value::Int(14)),
    ];
    let first_segment = [entry(10, nodes[0]), entry(11, nodes[1])];
    let reg = register(db);
    reg.assert_agreement(db, &building(None), "just registered");

    assert_eq!(
        db.run_index_job_segment(reg.job, 2).unwrap(),
        SegmentOutcome::Progressed
    );
    reg.assert_agreement(db, &building(Some(1)), "after the first segment");
    reg.assert_physical(db, &first_segment, "after the first segment");

    // The second segment scans node 2 (encodable) and then node 3 (not).
    assert_eq!(
        db.run_index_job_segment(reg.job, 2).unwrap(),
        SegmentOutcome::Completed
    );
    reg.assert_agreement(db, &failed(3, nodes[3].get()), "after the failing segment");
    let kept = [
        first_segment[0].clone(),
        first_segment[1].clone(),
        entry(12, nodes[2]),
    ];
    reg.assert_physical(
        db,
        &kept,
        "entries from the earlier segment and from before the poison in this one survive",
    );

    assert_eq!(
        db.run_index_job_segment(reg.job, 2).unwrap(),
        SegmentOutcome::NoOp,
        "a failed generation is never resumed"
    );
    reg.assert_agreement(db, &failed(3, nodes[3].get()), "after the no-op segment");
    reg.assert_physical(db, &kept, "after the no-op segment");

    let owned = reopen(&authority, owned);
    let db = owned.handle();
    reg.assert_agreement(db, &failed(3, nodes[3].get()), "after a reopen");
    reg.assert_physical(db, &kept, "after a reopen");
    owned.close().unwrap();
}

#[test]
fn a_foreground_create_failing_a_progressed_building_generation_preserves_its_progress() {
    let (authority, owned) = open("agreement-foreground-create");
    let db = owned.handle();
    let nodes: Vec<NodeId> = (0..4).map(|i| node(db, Value::Int(i))).collect();
    let reg = register(db);
    assert_eq!(
        db.run_index_job_segment(reg.job, 2).unwrap(),
        SegmentOutcome::Progressed
    );
    reg.assert_agreement(db, &building(Some(1)), "after one segment");
    let indexed = [entry(0, nodes[0]), entry(1, nodes[1])];

    let bad = node(db, unencodable());
    assert!(
        db.node(bad).unwrap().is_some(),
        "a building generation lets the write through"
    );
    let expected = failed(1, bad.get());
    reg.assert_agreement(db, &expected, "after the foreground failure");
    reg.assert_physical(db, &indexed, "after the foreground failure");

    node(db, Value::Int(99));
    reg.assert_agreement(db, &expected, "after a later write");
    reg.assert_physical(
        db,
        &indexed,
        "a failed generation is not maintained further",
    );

    let owned = reopen(&authority, owned);
    reg.assert_agreement(owned.handle(), &expected, "after a reopen");
    reg.assert_physical(owned.handle(), &indexed, "after a reopen");
    owned.close().unwrap();
}

#[test]
fn a_foreground_set_failing_a_progressed_building_generation_removes_the_stale_entry_and_keeps_statistics_exact(
) {
    let (authority, owned) = open("agreement-foreground-set");
    let db = owned.handle();
    let nodes: Vec<NodeId> = (0..4).map(|i| node(db, Value::Int(i))).collect();
    let reg = register(db);
    assert_eq!(
        db.run_index_job_segment(reg.job, 2).unwrap(),
        SegmentOutcome::Progressed
    );
    reg.assert_agreement(db, &building(Some(1)), "before the failing write");
    reg.assert_physical(
        db,
        &[entry(0, nodes[0]), entry(1, nodes[1])],
        "before the failing write",
    );

    db.set_node_prop(nodes[0], PROP, unencodable()).unwrap();
    assert!(
        matches!(
            db.node(nodes[0]).unwrap().unwrap().props.get(&PROP),
            Some(Value::Map(_))
        ),
        "the unencodable value was committed"
    );

    let expected = failed(1, nodes[0].get());
    let remaining = [entry(1, nodes[1])];
    // The counters are checked against the raw rows, not against the node set.
    let check = |db: &Database, step: &str| {
        reg.assert_agreement(db, &expected, step);
        reg.assert_physical(db, &remaining, step);
        let rows = reg.physical(db);
        let entries = rows.len() as u64;
        let distinct = rows
            .iter()
            .map(|(key, _)| key)
            .collect::<BTreeSet<_>>()
            .len() as u64;
        assert_eq!((entries, distinct), (1, 1), "physical figures: {step}");
        let view = db.snapshot_read().unwrap();
        let counted = (
            view.index_entry_count(reg.index_id.get(), reg.generation.get())
                .unwrap(),
            view.index_distinct_count(reg.index_id.get(), reg.generation.get())
                .unwrap(),
        );
        assert_eq!(counted, (entries, distinct), "stored counters: {step}");
    };
    check(db, "after the foreground failure");
    node(db, Value::Int(99));
    check(db, "after a later write");
    let owned = reopen(&authority, owned);
    check(owned.handle(), "after a reopen");
    owned.close().unwrap();
}

#[test]
fn an_unencodable_write_against_an_online_generation_poisons_the_transaction_and_leaves_row_and_job_unchanged(
) {
    let (authority, owned) = open("agreement-online-poison");
    let db = owned.handle();
    let nodes: Vec<NodeId> = (0..4).map(|i| node(db, Value::Int(i))).collect();
    let indexed: Vec<Entry> = (0..4).map(|i| entry(i as i64, nodes[i])).collect();
    let reg = register(db);
    while db.run_index_job_segment(reg.job, 2).unwrap() == SegmentOutcome::Progressed {}
    let online = Expected {
        state: IndexState::Online,
        job_status: JobStatus::Online,
        progress: Some(3),
        failing_node: None,
    };
    reg.assert_agreement(db, &online, "once online");

    let w = db.begin_write().unwrap();
    let earlier = w.create_node(vec![], Props::new()).unwrap();
    let err = w
        .create_node(vec![LABEL], Props::from([(PROP, unencodable())]))
        .unwrap_err();
    match err {
        StorageError::IndexEncodingError { label, prop, .. } => {
            assert_eq!((label, prop), (LABEL, PROP));
        }
        other => panic!("expected IndexEncodingError, got {other:?}"),
    }
    assert!(matches!(
        w.create_node(vec![], Props::new()),
        Err(StorageError::IndexEncodingError { .. })
    ));
    assert!(matches!(
        w.commit().unwrap_err(),
        StorageError::IndexEncodingError { .. }
    ));
    assert!(
        db.node(earlier).unwrap().is_none(),
        "the whole transaction aborted"
    );

    reg.assert_agreement(db, &online, "after the refused write");
    reg.assert_physical(db, &indexed, "after the refused write");

    let owned = reopen(&authority, owned);
    let db = owned.handle();
    reg.assert_agreement(db, &online, "after a reopen");
    reg.assert_physical(db, &indexed, "after a reopen");
    owned.close().unwrap();
}
