//! Phase 3 slice 6b gates: `Database::create_index`/`drop_index`'s atomic registration (ADR-060).
//! Duplicate create against `Building`/`Online` errors; retry from `Failed` registers a brand-new
//! `IndexId`/`Generation` and retires the old one to `Dropping` with its own cleanup job; create
//! against an already-`Dropping` generation registers a fresh one without touching it; drop
//! withdraws the logical mapping, cancels an in-flight `Building` create job, and spawns a cleanup
//! job. No scheduler exists yet — tests that need a generation in a state DDL alone can't reach
//! (`Failed`, `Online`) seed it directly via the same primitives Slice 3/6a already exercise.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId};
use grax_storage::{
    CatalogRow, Database, IndexReadProduct, IndexState, JobKind, JobStatus, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn create_index_registers_building_generation_and_job() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-basic").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let job_id = db.create_index(label, prop).unwrap();

    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Building);
    assert_eq!(row.job_id, Some(job_id));
    assert_eq!(row.watermark, None);
    assert_eq!(row.error, None);

    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(job.kind, JobKind::Create);
    assert_eq!(job.status, JobStatus::Building);
    assert_eq!(job.index_id, index_id);
    assert_eq!(job.generation, generation);
    assert_eq!(job.label, label);
    assert_eq!(job.prop, prop);
    assert_eq!(job.error, None);
    assert_eq!(job.progress, None);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn create_index_against_dangling_definition_is_corrupt_and_registers_nothing() {
    // Phase R Slice 5 sub-slice 5c Story 4's own read path (`apply_create_index`'s
    // `index_definition`/`index_catalog` lookup) must classify a definition row with no
    // corresponding catalog row as `StorageError::Corrupt`, exactly like
    // `list_index_definitions_dangling_mapping_is_corrupt` already proves for the enumeration
    // path -- and must not silently register a second, unrelated definition alongside it.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-dangling-definition").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    {
        let w = db.begin_write().unwrap();
        // A definition with NO corresponding catalog row.
        w.set_index_definition(
            label,
            prop,
            grax_storage::IndexId(7),
            grax_storage::Generation(3),
        )
        .unwrap();
        w.commit().unwrap();
    }

    let err = db.create_index(label, prop).unwrap_err();
    assert!(
        matches!(err, StorageError::Corrupt(_)),
        "a dangling definition must surface as Corrupt from CREATE too, got {err:?}"
    );

    // The dangling mapping is untouched; no partial registration occurred.
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert_eq!(index_id, grax_storage::IndexId(7));
    assert_eq!(generation, grax_storage::Generation(3));
    assert!(view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .is_none());

    drop(view);
    owned.close().unwrap();
}

#[test]
fn create_index_duplicate_against_building_or_online_errors() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-duplicate").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    db.create_index(label, prop).unwrap();
    let err = db.create_index(label, prop).unwrap_err();
    assert!(matches!(
        err,
        StorageError::IndexAlreadyExists { label: l, prop: p } if l == label && p == prop
    ));

    // Flip to Online (no scheduler exists yet) and confirm the same error.
    let w = db.begin_write().unwrap();
    let (index_id, generation) = w
        .local_read()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();

    let err = db.create_index(label, prop).unwrap_err();
    assert!(matches!(err, StorageError::IndexAlreadyExists { .. }));

    owned.close().unwrap();
}

#[test]
fn create_index_retries_from_failed_with_new_id_and_generation_and_spawns_cleanup() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-retry-failed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let first_job = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (old_index_id, old_generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    // Force it to Failed directly (no scheduler/backfill exists yet).
    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        old_index_id,
        old_generation,
        &CatalogRow {
            state: IndexState::Failed,
            error: Some("bad value".to_string()),
            watermark: Some(42),
            job_id: Some(first_job),
        },
    )
    .unwrap();
    w.commit().unwrap();

    let retry_job = db.create_index(label, prop).unwrap();
    assert_ne!(retry_job, first_job);

    let view = db.snapshot_read().unwrap();
    let (new_index_id, new_generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert_ne!(
        new_index_id, old_index_id,
        "retry from Failed must allocate a brand new IndexId, not bump the old one's generation"
    );

    let new_row = view
        .index_catalog(new_index_id.get(), new_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(new_row.state, IndexState::Building);
    assert_eq!(new_row.job_id, Some(retry_job));
    let new_job = view.index_job(retry_job.get()).unwrap().unwrap();
    assert_eq!(new_job.kind, JobKind::Create);
    assert_eq!(new_job.status, JobStatus::Building);

    // Old generation: retired to Dropping, with its own new cleanup job -- distinct from both the
    // original (terminal) create job and the new retry's create job.
    let old_row = view
        .index_catalog(old_index_id.get(), old_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(old_row.state, IndexState::Dropping);
    assert_eq!(
        old_row.error,
        Some("bad value".to_string()),
        "the original failure's error is preserved across the retire, for inspection"
    );
    assert_eq!(
        old_row.watermark, None,
        "Building's NodeId watermark has no meaning to cleanup (which counts removed entries \
         from zero and needs no persisted resume point at all) -- it resets, it isn't carried over"
    );
    let cleanup_job_id = old_row.job_id.unwrap();
    assert_ne!(cleanup_job_id, first_job);
    assert_ne!(cleanup_job_id, retry_job);
    let cleanup_job = view.index_job(cleanup_job_id.get()).unwrap().unwrap();
    assert_eq!(cleanup_job.kind, JobKind::Drop);
    assert_eq!(cleanup_job.status, JobStatus::Dropping);
    assert_eq!(cleanup_job.index_id, old_index_id);
    assert_eq!(cleanup_job.generation, old_generation);
    assert_eq!(cleanup_job.progress, None);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn create_index_against_dropping_generation_registers_a_fresh_one_without_touching_the_old() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-vs-dropping").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let create_job = db.create_index(label, prop).unwrap();
    let drop_job = db.drop_index(label, prop).unwrap();

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_definition(label.get(), prop.get()).unwrap(),
        None
    );
    drop(view);

    let new_create_job = db.create_index(label, prop).unwrap();
    assert_ne!(new_create_job, create_job);
    assert_ne!(new_create_job, drop_job);

    let view = db.snapshot_read().unwrap();
    let (new_index_id, new_generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let new_row = view
        .index_catalog(new_index_id.get(), new_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(new_row.state, IndexState::Building);
    assert_eq!(new_row.job_id, Some(new_create_job));

    // The old Dropping generation's own row/job are untouched by this create.
    let drop_job_record = view.index_job(drop_job.get()).unwrap().unwrap();
    assert_eq!(drop_job_record.status, JobStatus::Dropping);
    let (old_index_id, old_generation) = (drop_job_record.index_id, drop_job_record.generation);
    let old_row = view
        .index_catalog(old_index_id.get(), old_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(old_row.state, IndexState::Dropping);
    assert_eq!(old_row.job_id, Some(drop_job));

    drop(view);
    owned.close().unwrap();
}

#[test]
fn drop_index_on_building_withdraws_mapping_cancels_create_job_and_spawns_cleanup() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("drop-building").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let create_job = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    let cleanup_job = db.drop_index(label, prop).unwrap();
    assert_ne!(cleanup_job, create_job);

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_definition(label.get(), prop.get()).unwrap(),
        None,
        "the logical mapping is withdrawn"
    );

    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Dropping);
    assert_eq!(row.job_id, Some(cleanup_job));

    let create_job_record = view.index_job(create_job.get()).unwrap().unwrap();
    assert_eq!(
        create_job_record.status,
        JobStatus::Cancelled,
        "the in-flight Building create job is cancelled atomically with the drop"
    );

    let cleanup_job_record = view.index_job(cleanup_job.get()).unwrap().unwrap();
    assert_eq!(cleanup_job_record.kind, JobKind::Drop);
    assert_eq!(cleanup_job_record.status, JobStatus::Dropping);
    assert_eq!(cleanup_job_record.index_id, index_id);
    assert_eq!(cleanup_job_record.generation, generation);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn drop_index_missing_definition_errors() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("drop-missing").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let err = db.drop_index(label, prop).unwrap_err();
    assert!(matches!(
        err,
        StorageError::IndexNotFound { label: l, prop: p } if l == label && p == prop
    ));

    owned.close().unwrap();
}

#[test]
fn drop_index_against_dangling_definition_is_corrupt_and_registers_nothing() {
    // Phase R Slice 5 sub-slice 5c Story 6's own read path (`apply_drop_index`'s
    // `index_definition`/`index_catalog` lookup) must classify a definition row with no
    // corresponding catalog row as `StorageError::Corrupt`, exactly like Pass 2's own
    // `create_index_against_dangling_definition_is_corrupt_and_registers_nothing` proves for
    // CREATE -- and must not silently withdraw or otherwise touch the dangling mapping.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("drop-dangling-definition").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    {
        let w = db.begin_write().unwrap();
        // A definition with NO corresponding catalog row.
        w.set_index_definition(
            label,
            prop,
            grax_storage::IndexId(7),
            grax_storage::Generation(3),
        )
        .unwrap();
        w.commit().unwrap();
    }

    let err = db.drop_index(label, prop).unwrap_err();
    assert!(
        matches!(err, StorageError::Corrupt(_)),
        "a dangling definition must surface as Corrupt from DROP too, got {err:?}"
    );

    // The dangling mapping is untouched; DROP did not withdraw it or register a cleanup job.
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert_eq!(index_id, grax_storage::IndexId(7));
    assert_eq!(generation, grax_storage::Generation(3));
    assert!(view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .is_none());
    // A fresh database's index-job-id counter starts at 0, so a successfully-registered cleanup
    // job would be job 0 -- direct proof no cleanup job was registered (written) at all, not just
    // that the (unrelated) dangling mapping itself was left alone. This does not by itself prove
    // the job-id counter was never touched, only that no job row exists at the id it would have
    // used.
    assert!(
        view.index_job(0).unwrap().is_none(),
        "no cleanup job should have been registered when DROP fails as Corrupt"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn drop_index_on_online_generation_does_not_touch_the_now_terminal_create_job() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("drop-online").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let create_job = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    // Manually flip to Online, mirroring a real build's completion (no scheduler exists yet).
    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: Some(create_job),
        },
    )
    .unwrap();
    let mut job = w.local_read().index_job(create_job.get()).unwrap().unwrap();
    job.status = JobStatus::Online;
    w.set_index_job(create_job, &job).unwrap();
    w.commit().unwrap();

    let cleanup_job = db.drop_index(label, prop).unwrap();

    let view = db.snapshot_read().unwrap();
    let create_job_record = view.index_job(create_job.get()).unwrap().unwrap();
    assert_eq!(
        create_job_record.status,
        JobStatus::Online,
        "an already-terminal job is left untouched by drop -- only a Building one is cancelled"
    );

    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Dropping);
    assert_eq!(row.job_id, Some(cleanup_job));

    drop(view);
    owned.close().unwrap();
}
