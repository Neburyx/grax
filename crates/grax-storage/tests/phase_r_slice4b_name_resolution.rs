//! Phase R Slice 4, sub-slice 4b, Story 1 (RDB-R-BR05, AC2/AC4): dictionary interning and
//! `StoreCatalog`'s cache-hit path must both refuse with the same typed policy result as
//! `LocalRead` while a bulk-ingest interval is active, whether the lookup would have hit the
//! shared cache or fallen through to the durable tables. Neither branch may be treated as an
//! exception to the uniform policy 4a already established. Exercised for all three dictionary
//! kinds (label, reltype, propkey) -- AC4's "every bypass-capable... class" -- not just one.

use std::collections::BTreeMap;

use grax_storage::{Catalog, Database, StorageError, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// One dictionary kind's operations, normalized to `u32` so the three kinds can share one test
/// body. `intern`/`cat_id`/`cat_name` are capture-less closures, coercible to plain `fn` pointers.
struct Kind {
    name: &'static str,
    intern: fn(&WriteTxn, &str) -> Result<u32, StorageError>,
    cat_id: fn(&dyn Catalog, &str) -> Result<Option<u32>, StorageError>,
    cat_name: fn(&dyn Catalog, u32) -> Result<Option<String>, StorageError>,
}

const KINDS: &[Kind] = &[
    Kind {
        name: "label",
        intern: |w, n| w.intern_label(n).map(|id| id.get()),
        cat_id: |c, n| c.label_id(n).map(|o| o.map(|id| id.get())),
        cat_name: |c, id| c.label_name(grax_core::LabelId(id)),
    },
    Kind {
        name: "reltype",
        intern: |w, n| w.intern_reltype(n).map(|id| id.get()),
        cat_id: |c, n| c.reltype_id(n).map(|o| o.map(|id| id.get())),
        cat_name: |c, id| c.reltype_name(grax_core::RelTypeId(id)),
    },
    Kind {
        name: "propkey",
        intern: |w, n| w.intern_propkey(n).map(|id| id.get()),
        cat_id: |c, n| c.propkey_id(n).map(|o| o.map(|id| id.get())),
        cat_name: |c, id| c.propkey_name(grax_core::PropKeyId(id)),
    },
];

/// For every dictionary kind: a cache-*miss* interning attempt (never interned anywhere) during
/// an active ingest interval is rejected and leaves nothing durable (a later, post-interval
/// catalog lookup still returns `None` right up until it's actually interned); a cache-*hit*
/// attempt (already durably interned by an earlier, committed transaction) is *also* rejected --
/// the specific branch that silently succeeded before this fix, since the shared cache fast path
/// returned before ever consulting any guard. Both succeed normally, with correct answers, before
/// the interval starts and after it ends.
#[test]
fn intern_rejects_cache_hit_and_miss_during_active_ingest_for_every_dictionary_kind() {
    for kind in KINDS {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("intern-{}", kind.name)).unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let seed = db.begin_write().unwrap();
        let hit_name = "AlreadyInterned";
        let miss_name = "NeverInterned";
        let hit_id = (kind.intern)(&seed, hit_name).unwrap();
        seed.commit().unwrap();

        let w = db.begin_write().unwrap();

        // Confirm the miss name really is currently unknown, before touching it at all.
        {
            let catalog = w.catalog();
            assert_eq!(
                (kind.cat_id)(&catalog, miss_name).unwrap(),
                None,
                "[{}] miss_name must be unknown before this test interns it",
                kind.name
            );
        }

        let mut hit_result = None;
        let mut miss_result = None;
        w.ingest(|batch| {
            batch.create_node(vec![], BTreeMap::new())?;
            hit_result = Some((kind.intern)(&w, hit_name));
            miss_result = Some((kind.intern)(&w, miss_name));
            Ok(())
        })
        .unwrap();

        assert!(
            matches!(hit_result, Some(Err(StorageError::BulkIngestActive))),
            "[{}] expected BulkIngestActive on a cache hit, got {hit_result:?}",
            kind.name
        );
        assert!(
            matches!(miss_result, Some(Err(StorageError::BulkIngestActive))),
            "[{}] expected BulkIngestActive on a cache miss, got {miss_result:?}",
            kind.name
        );

        // The rejected miss attempt left nothing durable: still unknown right after the interval.
        {
            let catalog = w.catalog();
            assert_eq!(
                (kind.cat_id)(&catalog, miss_name).unwrap(),
                None,
                "[{}] miss_name must still be unknown -- the rejected attempt must not have \
                 leaked a partial/duplicate allocation",
                kind.name
            );
        }

        // Both succeed normally, with correct answers, once the interval ends.
        assert_eq!(
            (kind.intern)(&w, hit_name).unwrap(),
            hit_id,
            "[{}] post-interval hit must return the same id",
            kind.name
        );
        let miss_id = (kind.intern)(&w, miss_name).unwrap();
        w.commit().unwrap();

        let w2 = db.begin_write().unwrap();
        assert_eq!((kind.intern)(&w2, miss_name).unwrap(), miss_id);
        w2.rollback();

        drop(borrowed);
        owned.close().unwrap();
    }
}

/// The same cache-hit/cache-miss distinction, exercised through `WriteTxn::catalog()`'s `Catalog`
/// trait surface (both the id and reverse name lookups) rather than direct interning, for every
/// dictionary kind -- all rejected during the interval, all correct before/after.
///
/// Covers both directions (id lookup *and* the reverse name lookup) for both the cache-hit case
/// (interned by an earlier, committed transaction, so it's in the shared `DictCache`) and the
/// cache-*miss*/fallback case (interned by `w` itself, in this same still-uncommitted transaction
/// -- durable via read-your-own-writes, but never published to the shared cache, since that only
/// happens after `commit()` returns `Ok`). All four combinations are rejected during the interval
/// and all resolve correctly, unchanged, once it ends.
#[test]
fn write_txn_catalog_rejects_cache_hit_and_miss_during_active_ingest_for_every_dictionary_kind() {
    for kind in KINDS {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("catalog-{}", kind.name)).unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let seed = db.begin_write().unwrap();
        let hit_id = (kind.intern)(&seed, "CatalogHit").unwrap();
        seed.commit().unwrap();

        let w = db.begin_write().unwrap();
        // Interned by `w` itself, before the interval starts: durable within this txn's own view,
        // but never published to the shared cache (that happens only after `commit()` succeeds) --
        // a genuine, same-transaction cache-miss target for both id and reverse-name lookups.
        let miss_id = (kind.intern)(&w, "SameTxnUncached").unwrap();

        let mut id_hit = None;
        let mut id_miss = None;
        let mut name_hit = None;
        let mut name_miss = None;
        w.ingest(|batch| {
            batch.create_node(vec![], BTreeMap::new())?;
            let catalog = w.catalog();
            id_hit = Some((kind.cat_id)(&catalog, "CatalogHit"));
            id_miss = Some((kind.cat_id)(&catalog, "SameTxnUncached"));
            name_hit = Some((kind.cat_name)(&catalog, hit_id));
            name_miss = Some((kind.cat_name)(&catalog, miss_id));
            Ok(())
        })
        .unwrap();

        assert!(
            matches!(id_hit, Some(Err(StorageError::BulkIngestActive))),
            "[{}] catalog id cache-hit path, got {id_hit:?}",
            kind.name
        );
        assert!(
            matches!(id_miss, Some(Err(StorageError::BulkIngestActive))),
            "[{}] catalog id fallback path, got {id_miss:?}",
            kind.name
        );
        assert!(
            matches!(name_hit, Some(Err(StorageError::BulkIngestActive))),
            "[{}] catalog reverse-name cache-hit path, got {name_hit:?}",
            kind.name
        );
        assert!(
            matches!(name_miss, Some(Err(StorageError::BulkIngestActive))),
            "[{}] catalog reverse-name fallback path, got {name_miss:?}",
            kind.name
        );

        // All four resolve correctly, unchanged, once the interval ends.
        let catalog = w.catalog();
        assert_eq!(
            (kind.cat_id)(&catalog, "CatalogHit").unwrap(),
            Some(hit_id),
            "[{}] post-interval id hit",
            kind.name
        );
        assert_eq!(
            (kind.cat_id)(&catalog, "SameTxnUncached").unwrap(),
            Some(miss_id),
            "[{}] post-interval id fallback",
            kind.name
        );
        assert_eq!(
            (kind.cat_name)(&catalog, hit_id).unwrap(),
            Some("CatalogHit".to_string()),
            "[{}] post-interval reverse-name hit",
            kind.name
        );
        assert_eq!(
            (kind.cat_name)(&catalog, miss_id).unwrap(),
            Some("SameTxnUncached".to_string()),
            "[{}] post-interval reverse-name fallback",
            kind.name
        );
        drop(catalog);
        w.commit().unwrap();

        drop(borrowed);
        owned.close().unwrap();
    }
}

/// A `Database`-level, snapshot-backed catalog is unaffected by a concurrent active ingest
/// interval on a different, live write transaction -- confirming the Story 1 fix is correctly
/// scoped to `CatalogSource::Local` only, never `Snapshot`.
#[test]
fn database_snapshot_catalog_is_unaffected_by_concurrent_active_ingest() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("snapshot-catalog-unaffected").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let seed = db.begin_write().unwrap();
    let label_id = seed.intern_label("SnapshotVisible").unwrap();
    seed.commit().unwrap();

    let w = db.begin_write().unwrap();
    let mut snapshot_result = None;
    w.ingest(|batch| {
        batch.create_node(vec![], BTreeMap::new())?;
        let snapshot_catalog = db.catalog().unwrap();
        snapshot_result = Some(snapshot_catalog.label_id("SnapshotVisible"));
        Ok(())
    })
    .unwrap();

    assert_eq!(snapshot_result.unwrap().unwrap(), Some(label_id));
    w.commit().unwrap();

    drop(borrowed);
    owned.close().unwrap();
}
