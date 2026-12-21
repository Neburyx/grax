//! An index registration refused by the memory governor changes no durable state and has no side
//! effects: no new name, definition, catalog row, job, cache entry, wake or reservation, and an
//! existing registration is left as it was. The refusal is the typed resource error, and the same
//! call succeeds once the headroom is back.
#![forbid(unsafe_code)]

use grax_core::{
    CancellationToken, Deadline, ErrorCode, LabelId, MemoryOwner, PropKeyId, Reservation,
    ResourceLimit,
};
use grax_storage::{
    Catalog, Database, IndexReadProduct, IndexRegistration, IndexState, JobKind, JobStatus,
    RefCatalog, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::time::Duration;

/// Every durable row of every table, as `Database::store_rows_for_test` returns them.
type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

const LABEL: &str = "Person";
const PROP: &str = "email";

fn open(tag: &str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (authority, owned)
}

fn reopen(
    authority: &TemporaryCleanupAuthority,
    owned: OwnedTemporaryDatabase<Database>,
) -> OwnedTemporaryDatabase<Database> {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap()
}

/// The write-overlay refusal carried by `result`, checked as variant and code, never as text.
fn refusal<T: std::fmt::Debug>(result: Result<T, StorageError>) -> ResourceLimit {
    let error = result.expect_err("the registration must be refused");
    assert_eq!(error.code(), ErrorCode::ResourceLimit);
    match error {
        StorageError::Resource(limit) => {
            assert_eq!(limit.owner, MemoryOwner::WriteOverlay);
            assert_eq!(
                limit.in_use, limit.cap,
                "the refusal found no headroom left"
            );
            assert!(limit.requested > 0);
            limit
        }
        other => panic!("expected a resource refusal, got {other:?}"),
    }
}

/// What a refused call must not change: the durable rows, the commit sequence and the wake count.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
    commit_seq: u64,
    wakes: u64,
    rows: Rows,
}

fn observe(db: &Database) -> Observed {
    Observed {
        commit_seq: db.commit_seq().unwrap(),
        wakes: db.post_commit_wake_count(),
        rows: db.store_rows_for_test().unwrap(),
    }
}

/// A refused call must not leave the lane held; the wait is bounded so a leak fails, not hangs.
fn assert_write_lane_free(db: &Database) {
    db.begin_write_controlled(
        &CancellationToken::new(),
        Some(Deadline::after(Duration::from_secs(5))),
    )
    .expect("the write lane is free")
    .rollback();
}

/// The names a rolled-back interning handed out resolve in neither direction, through the shared
/// cache and through a snapshot alone.
fn assert_names_absent(db: &Database, label: LabelId, prop: PropKeyId) {
    let owning = db.catalog().unwrap();
    let view = db.snapshot_read().unwrap();
    let borrowing = RefCatalog::new(&view);
    for cat in [&owning as &dyn Catalog, &borrowing] {
        assert_eq!(cat.label_id(LABEL).unwrap(), None);
        assert_eq!(cat.label_name(label).unwrap(), None);
        assert_eq!(cat.propkey_id(PROP).unwrap(), None);
        assert_eq!(cat.propkey_name(prop).unwrap(), None);
    }
}

/// Refuses `create_index_named` at the registration itself, not at an interning: the headroom left
/// is exactly what interning both names charges, read from a probe write that is rolled back. The
/// hog is returned still held, after every refusal-time check.
fn refuse_create(db: &Database) -> (Reservation, LabelId, PropKeyId) {
    let gov = db.governor();
    let in_use = gov.in_use();
    let before = observe(db);

    let (label, prop, interning) = {
        let w = db.begin_write().unwrap();
        assert_eq!(
            gov.in_use(),
            in_use,
            "an open write holds nothing until it charges"
        );
        let label = w.intern_label(LABEL).unwrap();
        let prop = w.intern_propkey(PROP).unwrap();
        let charged = w.mutation_progress().1 as usize;
        assert!(charged > 0);
        w.rollback();
        (label, prop, charged)
    };
    assert_eq!(gov.in_use(), in_use);
    assert_eq!(observe(db), before);

    let hog = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - in_use - interning)
        .unwrap();
    let held = gov.in_use();
    {
        // Both internings fit the remaining headroom, so the refusal below can only be the
        // registration's own charge.
        let w = db.begin_write().unwrap();
        w.intern_label(LABEL).unwrap();
        w.intern_propkey(PROP).unwrap();
        assert_eq!(w.mutation_progress().1 as usize, interning);
        w.rollback();
    }
    refusal(db.create_index_named(LABEL, PROP));

    assert_eq!(gov.in_use(), held, "the pending reservation was released");
    assert_eq!(observe(db), before);
    assert_names_absent(db, label, prop);
    assert_write_lane_free(db);
    (hog, label, prop)
}

#[test]
fn refused_create_registration_changes_nothing_and_a_retry_succeeds() {
    let (_authority, owned) = open("create-refused-retry");
    let db = owned.handle();
    let (hog, ..) = refuse_create(db);
    drop(hog);

    let before = db.commit_seq().unwrap();
    let reg = db.create_index_named(LABEL, PROP).unwrap();
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    assert_eq!(reg.record.kind, JobKind::Create);
    assert_eq!(reg.record.status, JobStatus::Building);
    owned.close().unwrap();
}

#[test]
fn refused_create_registration_changes_nothing_after_reopen() {
    let (authority, owned) = open("create-refused-reopen");
    let before = observe(owned.handle());
    let (hog, label, prop) = refuse_create(owned.handle());
    drop(hog);
    let owned = reopen(&authority, owned);
    let db = owned.handle();
    assert_eq!(db.store_rows_for_test().unwrap(), before.rows);
    assert_names_absent(db, label, prop);
    owned.close().unwrap();
}

/// A durable `Building` index, as its create registration returned it.
fn building_index(db: &Database) -> IndexRegistration {
    let reg = db.create_index_named(LABEL, PROP).unwrap();
    assert_eq!(reg.record.kind, JobKind::Create);
    assert_eq!(reg.record.status, JobStatus::Building);
    reg
}

/// The names, definition, catalog row and create job are as the create left them, and no cleanup
/// job exists; the durable side is read through a snapshot alone, which the cache cannot cover for.
fn assert_building_intact(db: &Database, reg: &IndexRegistration) {
    let rec = &reg.record;
    let owning = db.catalog().unwrap();
    let view = db.snapshot_read().unwrap();
    let borrowing = RefCatalog::new(&view);
    for cat in [&owning as &dyn Catalog, &borrowing] {
        assert_eq!(cat.label_id(LABEL).unwrap(), Some(rec.label));
        assert_eq!(cat.label_name(rec.label).unwrap().as_deref(), Some(LABEL));
        assert_eq!(cat.propkey_id(PROP).unwrap(), Some(rec.prop));
        assert_eq!(cat.propkey_name(rec.prop).unwrap().as_deref(), Some(PROP));
    }
    assert_eq!(
        view.index_definition(rec.label.get(), rec.prop.get())
            .unwrap(),
        Some((rec.index_id, rec.generation))
    );
    let row = view
        .index_catalog(rec.index_id.get(), rec.generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Building);
    assert_eq!(row.job_id, Some(reg.job_id));
    assert_eq!(view.index_job(reg.job_id.get()).unwrap().unwrap(), *rec);
    assert!(
        view.index_job(reg.job_id.get() + 1).unwrap().is_none(),
        "the refused drop registered no cleanup job"
    );
}

/// Refuses `drop_index_registered` on a `Building` index with no headroom at all: a drop interns
/// nothing, so its first charge is the one refused. Returns the registration it left in place,
/// the durable rows from before the attempt, and the hog still held.
fn refuse_drop(db: &Database) -> (IndexRegistration, Rows, Reservation) {
    let reg = building_index(db);
    let gov = db.governor();
    let before = observe(db);
    let hog = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use())
        .unwrap();
    let held = gov.in_use();
    refusal(db.drop_index_registered(reg.record.label, reg.record.prop));

    assert_eq!(gov.in_use(), held, "the pending reservation was released");
    assert_eq!(observe(db), before);
    assert_write_lane_free(db);
    assert_building_intact(db, &reg);
    (reg, before.rows, hog)
}

#[test]
fn refused_drop_registration_leaves_the_index_and_a_retry_succeeds() {
    let (_authority, owned) = open("drop-refused-retry");
    let db = owned.handle();
    let (reg, _, hog) = refuse_drop(db);
    drop(hog);

    let before = db.commit_seq().unwrap();
    let dropped = db
        .drop_index_registered(reg.record.label, reg.record.prop)
        .unwrap();
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    assert_eq!(dropped.record.kind, JobKind::Drop);
    owned.close().unwrap();
}

#[test]
fn refused_drop_registration_leaves_the_index_after_reopen() {
    let (authority, owned) = open("drop-refused-reopen");
    let (reg, rows, hog) = refuse_drop(owned.handle());
    drop(hog);
    let owned = reopen(&authority, owned);
    let db = owned.handle();
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_building_intact(db, &reg);
    owned.close().unwrap();
}
