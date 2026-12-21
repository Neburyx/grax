//! A stored property-index key too short to hold its fixed parts makes a cleanup segment refuse
//! with a typed corruption error before it removes anything. The keys here are built through the
//! public setter: 16 bytes (an empty order key) and 17 bytes (a one-byte order key).
#![cfg(unix)]

use grax_core::{ErrorCode, LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    Database, Generation, IndexId, IndexJobId, IndexReadProduct, JobStatus, SegmentOutcome,
    StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

struct Dropping {
    owned: OwnedTemporaryDatabase<Database>,
    job: IndexJobId,
    index: IndexId,
    generation: Generation,
}

/// A generation being cleaned up, holding three well-formed entries.
fn dropping(tag: &str) -> Dropping {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    db.create_index(LABEL, PROP).unwrap();
    let (index, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap();
    let job = db.drop_index(LABEL, PROP).unwrap();
    let w = db.begin_write().unwrap();
    for (node, name) in [(1u64, "alpha"), (2, "beta"), (3, "gamma")] {
        let order_key = grax_storage::order_key::encode(&Value::Str(name.to_owned())).unwrap();
        assert!(order_key[0] != 0x00 && order_key[0] != 0xFF);
        w.prop_index_insert(index, generation, &order_key, NodeId(node))
            .unwrap();
    }
    w.commit().unwrap();
    Dropping {
        owned,
        job,
        index,
        generation,
    }
}

#[test]
fn a_short_stored_key_refuses_the_drop_segment_typed_and_changes_nothing() {
    // A key of 16 or 17 bytes is the 8-byte generation prefix, an order key of 0 or 1 byte, and an
    // 8-byte node. The leading byte after the prefix decides whether it sorts before or after the
    // well-formed entries, whose encoded order keys start with a tag byte strictly between 0x00 and 0xFF.
    let cases: [(&str, Vec<u8>, NodeId); 4] = [
        ("16-before", vec![], NodeId(0)),
        ("16-after", vec![], NodeId(u64::MAX - 7)),
        ("17-before", vec![0x00], NodeId(9)),
        ("17-after", vec![0xFF], NodeId(9)),
    ];
    for (label, order_key, node) in cases {
        {
            let tag = format!("short-key-{label}");
            let f = dropping(&tag);
            let db = f.owned.handle();
            let w = db.begin_write().unwrap();
            w.prop_index_insert(f.index, f.generation, &order_key, node)
                .unwrap();
            w.commit().unwrap();

            // A size of 3 stops at the three well-formed entries, so a key sorting after them is
            // only the scan's lookahead: it still refuses.
            for size in [100u64, 3] {
                let (rows, seq, refused) = (
                    db.store_rows_for_test().unwrap(),
                    db.commit_seq().unwrap(),
                    db.refused_writes_for_test(),
                );
                let error = db.run_index_job_segment(f.job, size).unwrap_err();
                assert!(
                    matches!(error, StorageError::Corrupt(_)),
                    "{tag} size {size}: {error:?}"
                );
                assert_eq!(error.code(), ErrorCode::Corruption);
                assert_eq!(
                    db.store_rows_for_test().unwrap(),
                    rows,
                    "{tag} size {size}: a refused segment changed persisted rows"
                );
                assert_eq!(db.commit_seq().unwrap(), seq);
                assert_eq!(db.refused_writes_for_test(), refused);
                drop(db.begin_write().unwrap());
            }

            // Without the malformed entry the same segment completes, so the key caused the refusal.
            let w = db.begin_write().unwrap();
            w.prop_index_remove(f.index, f.generation, &order_key, node)
                .unwrap();
            w.commit().unwrap();
            assert_eq!(
                db.run_index_job_segment(f.job, 100).unwrap(),
                SegmentOutcome::Completed,
                "{tag}"
            );
            let view = db.snapshot_read().unwrap();
            assert_eq!(
                view.index_catalog(f.index.get(), f.generation.get())
                    .unwrap(),
                None
            );
            assert_eq!(
                view.index_job(f.job.get()).unwrap().unwrap().status,
                JobStatus::Removed
            );
        }
    }
}
