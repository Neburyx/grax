//! Phase 4 slice 16a gate: `execute_ddl` + `CREATE INDEX`/`DROP INDEX` happy path.
//! Runs end-to-end against a real on-disk `Database`, like
//! `phase4_write.rs`, but through [`execute_ddl`] — DDL bypasses the operator tree and the
//! `WriteTxn`-shaped executors entirely.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{LabelId, MemoryGovernor, PropKeyId};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, ddl_job_status, execute, execute_ddl, execute_write, lower_physical,
    lower_statement, parse_statement, push_down_filters, select_seed_and_order, BoundStatement,
    DdlOutcome, ExecError, PhysicalParsedStatement,
};
use grax_storage::{
    Catalog, Database, IndexJobId, IndexReadProduct, IndexState, JobKind, JobStatus,
    SegmentOutcome, StorageError, StoreGraphStats, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

fn plan_ddl(db: &Database, src: &str) -> PhysicalParsedStatement {
    let parsed = parse_statement(src).expect("parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let logical = lower_statement(&bound);
    debug_assert!(matches!(
        bound.statement,
        BoundStatement::CreateIndex(_) | BoundStatement::DropIndex(_)
    ));
    let scopes: Vec<BTreeMap<String, grax_query::Slot>> = Vec::new();
    let carried: Vec<BTreeSet<grax_query::Slot>> = Vec::new();
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
    lower_physical(seeded, &index)
}

fn run_ddl(db: &Database, src: &str) -> Result<DdlOutcome, ExecError> {
    let physical = plan_ddl(db, src);
    execute_ddl(&physical, db)
}

/// Drives `job_id` to a terminal `SegmentOutcome` (bounded — a real bug that never reaches
/// `Completed`/`NoOp` must fail the test loudly rather than hang it).
fn drive_to_terminal(db: &Database, job_id: IndexJobId, batch_size: u64) -> SegmentOutcome {
    for _ in 0..1000 {
        match db
            .run_index_job_segment(job_id, batch_size)
            .expect("segment")
        {
            SegmentOutcome::Progressed => continue,
            terminal @ (SegmentOutcome::Completed | SegmentOutcome::NoOp) => return terminal,
        }
    }
    panic!("job {job_id:?} never reached a terminal SegmentOutcome");
}

/// Unknown-name `CREATE INDEX` now runs through the accepted atomic storage registration (Phase 5
/// Slice 04d): both names + the generation/catalog/job register in ONE durable commit, so
/// `commit_seq` advances exactly once (not twice, as the old `resolve_names` + `create_index`
/// sequence did) and the post-commit scheduler wake fires exactly once. The returned `DdlOutcome` is
/// the transaction-produced record itself, so a durable `index_job` read equals it exactly, and both
/// dictionary directions / definition / catalog / job all agree — before and after reopen.
///
/// This fails against the pre-04d `resolve_names -> create_index -> fetch_job` path: two unknown
/// names committed twice, so the `before + 1` assertion would see `before + 2`.
#[test]
fn create_index_on_a_never_seen_label_and_prop_interns_and_registers_a_building_job() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-fresh").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // Plan first (planning opens only temporary read views, no commit/wake), then snapshot the
    // durable/wake baselines immediately before execution.
    let physical = plan_ddl(db, "CREATE INDEX ON :Person(name)");
    let before_seq = db.commit_seq().unwrap();
    let before_wakes = db.post_commit_wake_count();

    let outcome = execute_ddl(&physical, db).expect("create index");
    assert_eq!(outcome.job.kind, JobKind::Create);
    assert_eq!(outcome.job.status, JobStatus::Building);

    // Exactly one durable commit and exactly one post-commit wake for the two unknown names + job.
    assert_eq!(
        db.commit_seq().unwrap(),
        before_seq + 1,
        "unknown-name CREATE is ONE atomic commit, not two"
    );
    assert_eq!(
        db.post_commit_wake_count(),
        before_wakes + 1,
        "exactly one post-commit scheduler wake"
    );

    // The label/prop were interned atomically with the registration.
    let (label_id, prop_id) = {
        let catalog = db.catalog().unwrap();
        (
            catalog.label_id("Person").unwrap().expect("label interned"),
            catalog.propkey_id("name").unwrap().expect("prop interned"),
        )
    };

    // The durable job row equals the returned record exactly (no post-commit re-read built it), and
    // definition + catalog agree with the returned outcome.
    let assert_durable_agrees = |db: &Database| {
        let catalog = db.catalog().unwrap();
        assert_eq!(catalog.label_id("Person").unwrap(), Some(label_id));
        assert_eq!(catalog.propkey_id("name").unwrap(), Some(prop_id));
        assert_eq!(
            catalog.label_name(label_id).unwrap().as_deref(),
            Some("Person")
        );
        assert_eq!(
            catalog.propkey_name(prop_id).unwrap().as_deref(),
            Some("name")
        );
        drop(catalog);
        let view = db.snapshot_read().unwrap();
        let job = view.index_job(outcome.job_id.get()).unwrap().unwrap();
        assert_eq!(
            job, outcome.job,
            "durable job row equals the returned record"
        );
        assert_eq!((job.label, job.prop), (label_id, prop_id));
        let (idx, gen) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!((idx, gen), (outcome.job.index_id, outcome.job.generation));
        let row = view.index_catalog(idx.get(), gen.get()).unwrap().unwrap();
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(outcome.job_id));
    };
    assert_durable_agrees(db);

    // Drop/reopen preserves the same agreement.
    drop(borrowed);
    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let borrowed = reopened.borrow();
    assert_durable_agrees(borrowed.handle());
    drop(borrowed);
    reopened.close().unwrap();
}

#[test]
fn drop_index_on_an_existing_index_registers_a_dropping_job() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("drop-existing").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    run_ddl(db, "CREATE INDEX ON :Person(name)").expect("create index");
    let outcome = run_ddl(db, "DROP INDEX ON :Person(name)").expect("drop index");
    assert_eq!(outcome.job.kind, JobKind::Drop);
    assert_eq!(outcome.job.status, JobStatus::Dropping);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_index_twice_is_index_already_exists() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-twice").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // 1. First successful CREATE.
    run_ddl(db, "CREATE INDEX ON :Person(name)").expect("first create");

    // 2. Baseline durable/wake state after the successful create, before the duplicate attempt.
    let before_seq = db.commit_seq().unwrap();
    let before_wakes = db.post_commit_wake_count();

    // 3. The duplicate CREATE is rejected with the exact typed error.
    let err = run_ddl(db, "CREATE INDEX ON :Person(name)").unwrap_err();
    assert!(matches!(
        err,
        ExecError::Storage(StorageError::IndexAlreadyExists { .. })
    ));

    // 4/5. The rejected duplicate caused neither a durable commit nor a scheduler wake through the
    // query-level name-aware CREATE path: `apply_create_index` errors before `WriteTxn::commit`, so
    // the transaction aborts with no commit_seq advance and no post-commit wake.
    assert_eq!(
        db.commit_seq().unwrap(),
        before_seq,
        "a rejected duplicate CREATE advances no commit"
    );
    assert_eq!(
        db.post_commit_wake_count(),
        before_wakes,
        "a rejected duplicate CREATE fires no scheduler wake"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn drop_index_on_a_never_created_index_is_index_not_found() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("drop-missing").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let err = run_ddl(db, "DROP INDEX ON :Person(name)").unwrap_err();
    assert!(matches!(
        err,
        ExecError::Storage(StorageError::IndexNotFound { .. })
    ));

    drop(borrowed);
    owned.close().unwrap();
}

/// Review finding (16a): `DROP INDEX` on a never-interned label/prop is *always* doomed to fail —
/// no index can exist over names nothing has interned — so it must not durably intern either name
/// on its way to that failure (a monotonic, never-reclaimed dictionary entry burned for nothing).
#[test]
fn drop_index_on_a_never_interned_label_and_prop_interns_nothing() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("drop-missing-no-garbage").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let err = run_ddl(db, "DROP INDEX ON :TotallyMadeUpLabel(totallyMadeUpProp)").unwrap_err();
    assert!(matches!(
        err,
        ExecError::Storage(StorageError::IndexNotFound { .. })
    ));

    let catalog = db.catalog().unwrap();
    assert!(catalog.label_id("TotallyMadeUpLabel").unwrap().is_none());
    assert!(catalog.propkey_id("totallyMadeUpProp").unwrap().is_none());

    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_index_on_an_already_interned_label_and_prop_does_not_re_intern() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-known").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("name").unwrap();
        w.commit().unwrap();
    }

    let outcome = run_ddl(db, "CREATE INDEX ON :Person(name)").expect("create index");
    assert_eq!(outcome.job.status, JobStatus::Building);

    drop(borrowed);
    owned.close().unwrap();
}

/// `index_ddl_requires_auto_commit`: DDL inside an explicit embedded transaction
/// returns `DdlRequiresAutoCommit` without mutation, and the same statement in
/// auto-commit returns a durable job. Feeds the *same* `CREATE INDEX` physical
/// statement through `execute_write` (the `WriteTxn`-mediated entrypoint every
/// explicit multi-statement transaction shares, ADR-065) — this must be
/// rejected, and rejected *before* any mutation (no interning, no job
/// registration). The identical statement then succeeds normally through
/// [`execute_ddl`]'s dedicated auto-commit path.
#[test]
fn create_index_inside_an_explicit_write_txn_requires_auto_commit_without_mutation() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("requires-auto-commit").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let physical = plan_ddl(db, "CREATE INDEX ON :Person(name)");

    let w = db.begin_write().unwrap();
    let topo = StoreProductTopology::new(w.local_read());
    let write_catalog = w.catalog();
    let gov = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let err = execute_write(
        &physical,
        &[],
        &topo,
        &write_catalog,
        &w,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(err, ExecError::DdlRequiresAutoCommit));
    w.rollback();

    // no mutation: the label/prop were never interned by the rejected attempt
    let catalog = db.catalog().unwrap();
    assert!(catalog.label_id("Person").unwrap().is_none());
    assert!(catalog.propkey_id("name").unwrap().is_none());

    // the identical statement succeeds through the dedicated auto-commit entrypoint
    let outcome = run_ddl(db, "CREATE INDEX ON :Person(name)").expect("create index");
    assert_eq!(outcome.job.status, JobStatus::Building);

    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// A DDL statement fed through the plain read-only `execute()` (no `WriteTxn` at all) is a
/// different caller mistake — there's no explicit transaction to reject, `execute()` structurally
/// has no `Database` handle to run DDL against — so it surfaces the generic `Unsupported`, not the
/// ADR-065 boundary error.
#[test]
fn create_index_through_plain_execute_is_unsupported_not_requires_auto_commit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("plain-execute").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let physical = plan_ddl(db, "CREATE INDEX ON :Person(name)");

    let view = db.snapshot_read().unwrap();
    let topo = StoreProductTopology::new(view);
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let err = execute(
        &physical,
        &[],
        &topo,
        &catalog,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap_err();
    assert!(matches!(err, ExecError::Unsupported(_)));

    drop(topo);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// `index_ddl_job_status`: after `CREATE INDEX` registers a
/// `Building` job, driving its backfill via `Database::run_index_job_segment` to completion must
/// be observable end-to-end through the query layer's own [`ddl_job_status`] accessor — not just
/// `grax-storage`'s own snapshot product.
#[test]
fn index_ddl_job_status_tracks_create_lifecycle_to_online() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("status-create").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // seed enough rows that backfill needs more than one small segment
    let (person, name) = {
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.commit().unwrap();
        (person, name)
    };
    for i in 0..50 {
        db.create_node(
            vec![person],
            [(name, grax_core::Value::Int(i))].into_iter().collect(),
        )
        .unwrap();
    }

    let outcome = run_ddl(db, "CREATE INDEX ON :Person(name)").expect("create index");
    let job_id = outcome.job_id;
    assert_eq!(
        ddl_job_status(db, job_id).unwrap().unwrap().status,
        JobStatus::Building
    );

    let terminal = drive_to_terminal(db, job_id, 8);
    assert_eq!(terminal, SegmentOutcome::Completed);

    let job = ddl_job_status(db, job_id).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Online);
    assert!(job.error.is_none());

    drop(borrowed);
    owned.close().unwrap();
}

/// Symmetric with the create-lifecycle test above, for `DROP INDEX`'s cleanup job
/// (`Dropping -> Removed`).
#[test]
fn index_ddl_job_status_tracks_drop_lifecycle_to_removed() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("status-drop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let (person, name) = {
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.commit().unwrap();
        (person, name)
    };
    for i in 0..50 {
        db.create_node(
            vec![person],
            [(name, grax_core::Value::Int(i))].into_iter().collect(),
        )
        .unwrap();
    }

    let create_outcome = run_ddl(db, "CREATE INDEX ON :Person(name)").expect("create index");
    assert_eq!(
        drive_to_terminal(db, create_outcome.job_id, 8),
        SegmentOutcome::Completed
    );

    let drop_outcome = run_ddl(db, "DROP INDEX ON :Person(name)").expect("drop index");
    let job_id = drop_outcome.job_id;
    assert_eq!(
        ddl_job_status(db, job_id).unwrap().unwrap().status,
        JobStatus::Dropping
    );

    let terminal = drive_to_terminal(db, job_id, 8);
    assert_eq!(terminal, SegmentOutcome::Completed);

    let job = ddl_job_status(db, job_id).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Removed);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn ddl_job_status_on_an_unknown_job_id_is_none() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("status-unknown").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    assert_eq!(ddl_job_status(db, IndexJobId(9_999)).unwrap(), None);

    drop(borrowed);
    owned.close().unwrap();
}

/// The atomic CREATE registration (Phase 5 Slice 04d) opens NO read snapshot — no `resolve_names`,
/// numeric `create_index`, post-commit `fetch_job`, or catalog lookup — so it registers successfully
/// even while every configured `max_open_read_txns` slot is held. A saturated-read-admission seam,
/// not timing, is the mechanism. Two legs, on separate fresh databases:
///
/// - **unknown** — both names bind as `Unknown` (interned atomically by the registration); and
/// - **known** — both names were pre-interned, so they bind as `Known`.
///
/// Both must succeed because the source spellings are retained on the bound statement either way and
/// storage resolves/interns them inside its one write transaction. This fails against the pre-04d
/// path: `fetch_job`'s post-commit read (both legs) would be refused with `Busy` while the slots are
/// saturated. An implementation that reconstructed a `Known` name via a query-time reverse catalog
/// lookup would need a read slot and fail the known leg.
#[test]
fn create_index_uses_atomic_registration_without_follow_up_read() {
    fn run_leg(tag: &str, pre_intern: bool) {
        // At least two slots: the planning helper transiently holds a catalog view *and* a
        // stats/index read view at once, so a one-slot cap would make planning itself awkward. The
        // proof is that every slot is observably held before `execute_ddl`, not that the cap is one.
        const SLOTS: u64 = 2;
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(
                path,
                WriteLimits {
                    max_open_read_txns: SLOTS,
                    ..WriteLimits::default()
                },
            )
        })
        .unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        if pre_intern {
            // Known-binding leg: intern both names first so bind resolves them to `Known(..)`.
            let w = db.begin_write().unwrap();
            w.intern_label("Person").unwrap();
            w.intern_propkey("name").unwrap();
            w.commit().unwrap();
        }

        // (1)/(2) bind + plan the CREATE while read slots are free (planning uses temporary views,
        // released here); nothing is executed yet.
        let physical = plan_ddl(db, "CREATE INDEX ON :Person(name)");
        let before_seq = db.commit_seq().unwrap();

        // (3) occupy EVERY configured read slot with retained counted read views.
        let held: Vec<_> = (0..SLOTS).map(|_| db.snapshot_read().unwrap()).collect();
        assert_eq!(db.open_read_txn_count(), SLOTS, "all read slots are held");
        // A further read snapshot is refused while saturated — exactly what the old CREATE path's
        // post-commit `fetch_job` read would hit.
        assert!(
            matches!(db.snapshot_read(), Err(StorageError::Busy { .. })),
            "an extra read snapshot is refused while all slots are held"
        );

        // (4)/(5) execute the already-planned CREATE while all slots remain occupied; the atomic
        // registration takes no read slot, so it must succeed and return the committed DdlOutcome.
        let outcome =
            execute_ddl(&physical, db).expect("atomic CREATE registers with all read slots held");
        assert_eq!(outcome.job.kind, JobKind::Create);
        assert_eq!(outcome.job.status, JobStatus::Building);

        // Release the retained reads.
        drop(held);
        assert_eq!(db.open_read_txn_count(), 0);

        // The leg advanced commit_seq exactly once and durable state equals the returned outcome.
        assert_eq!(db.commit_seq().unwrap(), before_seq + 1);
        let (label_id, prop_id) = {
            let catalog = db.catalog().unwrap();
            (
                catalog.label_id("Person").unwrap().unwrap(),
                catalog.propkey_id("name").unwrap().unwrap(),
            )
        };
        let view = db.snapshot_read().unwrap();
        let job = view.index_job(outcome.job_id.get()).unwrap().unwrap();
        assert_eq!(job, outcome.job);
        assert_eq!((job.label, job.prop), (label_id, prop_id));
        let (idx, gen) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!((idx, gen), (outcome.job.index_id, outcome.job.generation));
        drop(view);

        drop(borrowed);
        owned.close().unwrap();
    }

    // Leg 1: both names unknown at bind time.
    run_leg("atomic-noread-unknown", false);
    // Leg 2: both names already interned -> bind as Known.
    run_leg("atomic-noread-known", true);
}

/// An index made by id can sit over names nothing has stored, and dropping it by name then stores
/// those names. A drop that fails must store neither, at whatever point the write limit stops it.
#[test]
fn a_drop_index_that_fails_stores_no_name() {
    let mut refused = 0;
    for max_write_bytes in (0..2_000).step_by(4) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("drop-unnamed").unwrap(),
        );
        let limits = WriteLimits {
            max_write_bytes,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            db.create_index(LabelId(0), PropKeyId(0))?;
            drop(db);
            Database::open_with_limits(path, limits)
        })
        .unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let plan = plan_ddl(db, "DROP INDEX ON :L(p)");
        let before = db.commit_seq().unwrap();
        let outcome = execute_ddl(&plan, db);

        let catalog = db.catalog().unwrap();
        let names = (
            catalog.label_id("L").unwrap(),
            catalog.propkey_id("p").unwrap(),
        );
        drop(catalog);
        match outcome {
            Ok(outcome) => {
                assert_eq!(outcome.job.kind, JobKind::Drop);
                assert_eq!(db.commit_seq().unwrap(), before + 1, "one transaction");
                assert_eq!(names, (Some(LabelId(0)), Some(PropKeyId(0))));
                drop(borrowed);
                owned.close().unwrap();
                assert!(refused > 0, "no limit refused the drop");
                return;
            }
            Err(err) => {
                assert!(
                    matches!(err, ExecError::Storage(StorageError::WriteTooLarge { .. })),
                    "{err:?}"
                );
                assert_eq!(names, (None, None), "under {max_write_bytes} bytes");
                refused += 1;
            }
        }
        drop(borrowed);
        owned.close().unwrap();
    }
    panic!("no limit admitted the drop");
}
