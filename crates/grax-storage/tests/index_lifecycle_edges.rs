//! Index lifecycle edge cases: dropping an online index through a running scheduler, ingest into
//! indexes whose generation is not accepting entries, ingest into a building generation whose
//! driving job row is missing, and failed-generation reclaim over catalog rows it cannot attribute.
#![cfg(unix)]

use grax_core::{LabelId, MemoryOwner, PropKeyId, Value};
use grax_storage::{
    CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexScheduler,
    IndexState, JobStatus, SchedulerConfig,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

type Props = BTreeMap<PropKeyId, Value>;

fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new)).unwrap()
}

fn fast_config() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 4,
        poll_interval: Duration::from_millis(20),
        base_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(200),
    }
}

fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if cond() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn row(state: IndexState, job_id: Option<IndexJobId>) -> CatalogRow {
    CatalogRow {
        state,
        error: None,
        watermark: None,
        job_id,
    }
}

/// Register a definition for `(label, prop)` and a catalog row in `state`; returns its ids.
fn register(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    state: IndexState,
    job_id: Option<IndexJobId>,
) -> (IndexId, Generation) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(index_id, generation, &row(state, job_id))
        .unwrap();
    w.commit().unwrap();
    (index_id, generation)
}

fn catalog_row(db: &Database, id: (IndexId, Generation)) -> Option<CatalogRow> {
    db.snapshot_read()
        .unwrap()
        .index_catalog(id.0.get(), id.1.get())
        .unwrap()
}

fn entry_count(db: &Database, id: (IndexId, Generation)) -> u64 {
    db.snapshot_read()
        .unwrap()
        .index_entry_count(id.0.get(), id.1.get())
        .unwrap()
}

/// Number of physical `prop_index` keys under the generation's prefix.
fn physical_entries(db: &Database, id: (IndexId, Generation)) -> usize {
    let lo = grax_storage::tables::k_gen(id.0.get(), id.1.get());
    let hi = grax_storage::tables::k_gen(id.0.get(), id.1.get() + 1);
    db.snapshot_read()
        .unwrap()
        .prop_index_cursor(
            std::ops::Bound::Included(lo.as_slice()),
            std::ops::Bound::Excluded(hi.as_slice()),
            None,
        )
        .unwrap()
        .fold(0, |count, entry| {
            entry.unwrap();
            count + 1
        })
}

#[test]
fn scheduler_drop_of_online_index_reclaims_generation_and_keeps_base_data() {
    let owned = owned_db("lifecycle-drop-online");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let mut nodes = Vec::new();
    for i in 0..10i64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i));
        nodes.push(db.create_node(vec![label], props).unwrap());
    }

    db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let id = (index_id, generation);

    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    assert!(
        wait_until(
            || catalog_row(db, id).is_some_and(|r| r.state == IndexState::Online),
            Duration::from_secs(10),
        ),
        "the index must reach Online before it is dropped"
    );
    assert_eq!(entry_count(db, id), 10);
    assert_eq!(physical_entries(db, id), 10);

    let drop_job = scheduler.drop_index(label, prop).unwrap();

    // The drop is committed before the call returns: the mapping is already withdrawn and the
    // generation is either still Dropping or (if the worker already ran) fully reclaimed.
    assert!(db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .is_none());
    assert!(catalog_row(db, id).is_none_or(|r| r.state == IndexState::Dropping));

    assert!(
        wait_until(|| catalog_row(db, id).is_none(), Duration::from_secs(10)),
        "the dropped generation's catalog row must be reclaimed"
    );
    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(drop_job.get()).unwrap().unwrap().status,
        JobStatus::Removed
    );
    let mut res = db
        .governor()
        .clone()
        .try_reserve(MemoryOwner::Query, 0)
        .unwrap();
    assert!(view.list_index_definitions(&mut res).unwrap().is_empty());
    // The stats counter is deleted by reclaim, so also scan the generation's physical key range.
    assert_eq!(
        physical_entries(db, id),
        0,
        "no physical index entries remain"
    );
    drop(view);
    assert_eq!(entry_count(db, id), 0);

    for (i, node) in nodes.iter().enumerate() {
        let snap = db
            .node(*node)
            .unwrap()
            .expect("base node survives the drop");
        assert!(matches!(snap.props.get(&prop), Some(Value::Int(v)) if *v == i as i64));
    }

    scheduler.close();
    owned.close().unwrap();
}

#[test]
fn ingest_skips_failed_and_dropping_generations_but_feeds_online() {
    let owned = owned_db("lifecycle-ingest-skip");
    let db = owned.handle();
    let label = LabelId(1);
    let (p_failed, p_dropping, p_online) = (PropKeyId(1), PropKeyId(2), PropKeyId(3));

    let failed = register(db, label, p_failed, IndexState::Failed, None);
    let dropping = register(db, label, p_dropping, IndexState::Dropping, None);
    let online = register(db, label, p_online, IndexState::Online, None);

    let w = db.begin_write().unwrap();
    w.ingest(|b| {
        let mut props = Props::new();
        props.insert(p_failed, Value::Int(1));
        props.insert(p_dropping, Value::Int(2));
        props.insert(p_online, Value::Int(3));
        b.create_node(vec![label], props)?;
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();

    assert_eq!(entry_count(db, failed), 0);
    assert_eq!(entry_count(db, dropping), 0);
    assert_eq!(entry_count(db, online), 1);
    assert_eq!(catalog_row(db, failed).unwrap().state, IndexState::Failed);
    assert_eq!(
        catalog_row(db, dropping).unwrap().state,
        IndexState::Dropping
    );
    assert_eq!(catalog_row(db, online).unwrap().state, IndexState::Online);

    owned.close().unwrap();
}

#[test]
fn ingest_into_building_generation_with_missing_job_row_still_writes_the_entry() {
    let owned = owned_db("lifecycle-ingest-building-dangling");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let w = db.begin_write().unwrap();
    let dangling = w.next_index_job_id().unwrap();
    w.commit().unwrap();
    let id = register(db, label, prop, IndexState::Building, Some(dangling));
    assert!(db
        .snapshot_read()
        .unwrap()
        .index_job(dangling.get())
        .unwrap()
        .is_none());

    let w = db.begin_write().unwrap();
    w.ingest(|b| {
        let mut props = Props::new();
        props.insert(prop, Value::Int(7));
        b.create_node(vec![label], props)?;
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();

    assert_eq!(entry_count(db, id), 1);
    let after = catalog_row(db, id).unwrap();
    assert_eq!(after.state, IndexState::Building);
    assert_eq!(after.job_id, Some(dangling));
    assert!(db
        .snapshot_read()
        .unwrap()
        .index_job(dangling.get())
        .unwrap()
        .is_none());

    owned.close().unwrap();
}

#[test]
fn ingest_unencodable_value_into_building_generation_with_missing_job_row_fails_only_the_generation(
) {
    let owned = owned_db("lifecycle-ingest-building-dangling-bad");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let w = db.begin_write().unwrap();
    let dangling = w.next_index_job_id().unwrap();
    w.commit().unwrap();
    let id = register(db, label, prop, IndexState::Building, Some(dangling));

    let w = db.begin_write().unwrap();
    let node = w
        .ingest(|b| {
            let mut props = Props::new();
            props.insert(prop, Value::List(vec![]));
            b.create_node(vec![label], props)
        })
        .unwrap();
    w.commit().unwrap();

    let after = catalog_row(db, id).unwrap();
    assert_eq!(after.state, IndexState::Failed);
    assert_eq!(after.job_id, Some(dangling));
    assert!(after
        .error
        .is_some_and(|e| e.contains(&format!("node {}", node.get()))));
    assert_eq!(entry_count(db, id), 0);
    assert!(db
        .snapshot_read()
        .unwrap()
        .index_job(dangling.get())
        .unwrap()
        .is_none());
    assert!(db.node(node).unwrap().is_some());

    owned.close().unwrap();
}

#[test]
fn reclaim_ignores_failed_rows_it_cannot_attribute_and_commits_nothing() {
    let owned = owned_db("lifecycle-reclaim-unattributable");
    let db = owned.handle();
    let label = LabelId(1);

    let no_job = register(db, label, PropKeyId(1), IndexState::Failed, None);

    let w = db.begin_write().unwrap();
    let dangling = w.next_index_job_id().unwrap();
    w.commit().unwrap();
    let dangling_row = register(db, label, PropKeyId(2), IndexState::Failed, Some(dangling));

    let seq_before = db.commit_seq().unwrap();
    let spawned = db.reclaim_failed_generations().unwrap();
    assert!(spawned.is_empty());
    assert_eq!(db.commit_seq().unwrap(), seq_before);

    assert_eq!(catalog_row(db, no_job).unwrap().state, IndexState::Failed);
    let kept = catalog_row(db, dangling_row).unwrap();
    assert_eq!(kept.state, IndexState::Failed);
    assert_eq!(kept.job_id, Some(dangling));
    assert!(db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), 1)
        .unwrap()
        .is_some());

    // Repeating the call is equally inert.
    assert!(db.reclaim_failed_generations().unwrap().is_empty());
    assert_eq!(db.commit_seq().unwrap(), seq_before);

    owned.close().unwrap();
}
