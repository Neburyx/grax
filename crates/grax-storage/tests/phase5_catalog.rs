mod phase5_catalog {
    //! Phase 5 Slice 05b gate for the borrowing [`RefCatalog`]: it reads dictionary mappings through
    //! exactly the explicit read product it was handed, and — unlike the owning `StoreCatalog` —
    //! never consults the shared `DictCache`, so a held historical snapshot cannot see a mapping
    //! interned/published after it opened.
    //!
    //! All six forward/reverse dictionary methods are exercised through the public `RefCatalog`/`Catalog`
    //! surface (never raw dictionary tables), across a `ReadTxn` snapshot and a `WriteTxn` own-view.

    use grax_storage::{Catalog, Database, RefCatalog};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    #[test]
    fn ref_catalog_write_view_sees_its_own_uncommitted_interning() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-own-view").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let w = db.begin_write().unwrap();
        // Intern one name per dictionary, all uncommitted.
        let lid = w.intern_label("WriteLabel").unwrap();
        let rid = w.intern_reltype("WRITES").unwrap();
        let pid = w.intern_propkey("write_prop").unwrap();

        {
            let view = w.local_read();
            let cat = RefCatalog::new(&view);

            // All six methods observe the write's own uncommitted interning (read-your-own-writes).
            assert_eq!(cat.label_id("WriteLabel").unwrap(), Some(lid));
            assert_eq!(cat.label_name(lid).unwrap().as_deref(), Some("WriteLabel"));
            assert_eq!(cat.reltype_id("WRITES").unwrap(), Some(rid));
            assert_eq!(cat.reltype_name(rid).unwrap().as_deref(), Some("WRITES"));
            assert_eq!(cat.propkey_id("write_prop").unwrap(), Some(pid));
            assert_eq!(
                cat.propkey_name(pid).unwrap().as_deref(),
                Some("write_prop")
            );

            // A name this txn never interned is genuinely absent (Ok(None), not an error).
            assert_eq!(cat.label_id("NeverInterned").unwrap(), None);
        }

        w.rollback();
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn ref_catalog_old_snapshot_ignores_a_later_committed_and_cached_mapping() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("historical-snapshot").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        // Open a snapshot BEFORE any of these names exist, and hold it.
        let old = borrowed.retain(|db| db.begin_read().unwrap());

        // Commit an interning in every dictionary. `WriteTxn::commit` also publishes these into the
        // shared `DictCache`, so the cache now holds them — the exact condition under which a
        // cache-consulting catalog on the old snapshot would wrongly report them.
        let (lid, rid, pid) = {
            let w = db.begin_write().unwrap();
            let lid = w.intern_label("LaterLabel").unwrap();
            let rid = w.intern_reltype("LATER").unwrap();
            let pid = w.intern_propkey("later_prop").unwrap();
            w.commit().unwrap();
            (lid, rid, pid)
        };

        // The held snapshot predates that commit. `RefCatalog` reads the snapshot's durable dictionary
        // tables only (no cache), so all six lookups must still be absent — proving both snapshot
        // faithfulness and that the shared cache never overrides the selected historical view.
        {
            let old_view = old.get().snapshot().unwrap();
            let old_cat = RefCatalog::new(old_view);
            assert_eq!(old_cat.label_id("LaterLabel").unwrap(), None);
            assert_eq!(old_cat.reltype_id("LATER").unwrap(), None);
            assert_eq!(old_cat.propkey_id("later_prop").unwrap(), None);
            assert_eq!(old_cat.label_name(lid).unwrap(), None);
            assert_eq!(old_cat.reltype_name(rid).unwrap(), None);
            assert_eq!(old_cat.propkey_name(pid).unwrap(), None);
        }

        // A fresh snapshot opened AFTER the commit does see all six through the same borrowing catalog,
        // confirming the mapping really is durable and the absence above is about *which* snapshot.
        let fresh = borrowed.retain(|db| db.snapshot_read().unwrap());
        {
            let fresh_cat = RefCatalog::new(fresh.get());
            assert_eq!(fresh_cat.label_id("LaterLabel").unwrap(), Some(lid));
            assert_eq!(
                fresh_cat.label_name(lid).unwrap().as_deref(),
                Some("LaterLabel")
            );
            assert_eq!(fresh_cat.reltype_id("LATER").unwrap(), Some(rid));
            assert_eq!(
                fresh_cat.reltype_name(rid).unwrap().as_deref(),
                Some("LATER")
            );
            assert_eq!(fresh_cat.propkey_id("later_prop").unwrap(), Some(pid));
            assert_eq!(
                fresh_cat.propkey_name(pid).unwrap().as_deref(),
                Some("later_prop")
            );
        }

        drop(fresh);
        drop(old);
        drop(borrowed);
        owned.close().unwrap();
    }
}
