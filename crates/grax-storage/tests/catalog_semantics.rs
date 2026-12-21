//! A held owning catalog and a held borrowing catalog on one database, across later commits.
//!
//! The owning catalog reads the shared dictionary cache first, which can hold names committed after
//! it opened, so it may resolve them. The borrowing catalog reads only its
//! own snapshot. Neither may return an id that no commit wrote.

#![forbid(unsafe_code)]

use grax_storage::{Catalog, Database, RefCatalog, StoreCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn assert_resolves(cat: &dyn Catalog, label: (&str, u32), rel: (&str, u32), prop: (&str, u32)) {
    assert_eq!(
        cat.label_id(label.0).unwrap().map(|i| i.get()),
        Some(label.1)
    );
    assert_eq!(
        cat.label_name(grax_core::LabelId(label.1))
            .unwrap()
            .as_deref(),
        Some(label.0)
    );
    assert_eq!(cat.reltype_id(rel.0).unwrap().map(|i| i.get()), Some(rel.1));
    assert_eq!(
        cat.reltype_name(grax_core::RelTypeId(rel.1))
            .unwrap()
            .as_deref(),
        Some(rel.0)
    );
    assert_eq!(
        cat.propkey_id(prop.0).unwrap().map(|i| i.get()),
        Some(prop.1)
    );
    assert_eq!(
        cat.propkey_name(grax_core::PropKeyId(prop.1))
            .unwrap()
            .as_deref(),
        Some(prop.0)
    );
}

fn assert_absent(cat: &dyn Catalog, label: (&str, u32), rel: (&str, u32), prop: (&str, u32)) {
    assert_eq!(cat.label_id(label.0).unwrap(), None);
    assert_eq!(cat.label_name(grax_core::LabelId(label.1)).unwrap(), None);
    assert_eq!(cat.reltype_id(rel.0).unwrap(), None);
    assert_eq!(cat.reltype_name(grax_core::RelTypeId(rel.1)).unwrap(), None);
    assert_eq!(cat.propkey_id(prop.0).unwrap(), None);
    assert_eq!(
        cat.propkey_name(grax_core::PropKeyId(prop.1)).unwrap(),
        None
    );
}

#[test]
fn held_owning_and_held_borrowing_catalogs_across_later_commits() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("catalog-semantics").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let baseline = db.open_read_txn_count();

    let held_owning: StoreCatalog<'_, 'static> = db.catalog().unwrap();
    let held_snapshot = db.snapshot_read().unwrap();
    let held_ref = RefCatalog::new(&held_snapshot);
    let held = db.open_read_txn_count();
    assert_eq!(held, baseline + 2);

    // A commit after both opened; short names, so the commit publishes them into the shared cache.
    let (l, r, p) = {
        let w = db.begin_write().unwrap();
        let ids = (
            w.intern_label("Later").unwrap().get(),
            w.intern_reltype("LATER").unwrap().get(),
            w.intern_propkey("later").unwrap().get(),
        );
        w.commit().unwrap();
        ids
    };
    let (label, rel, prop) = (("Later", l), ("LATER", r), ("later", p));

    assert_absent(&held_ref, label, rel, prop);
    // Its snapshot predates the commit, so a held-owning hit can only have come from the cache.
    assert_resolves(&held_owning, label, rel, prop);

    let fresh_owning = db.catalog().unwrap();
    assert_resolves(&fresh_owning, label, rel, prop);
    let fresh_snapshot = db.snapshot_read().unwrap();
    assert_resolves(&RefCatalog::new(&fresh_snapshot), label, rel, prop);
    drop(fresh_owning);
    drop(fresh_snapshot);
    assert_eq!(db.open_read_txn_count(), held);

    // Names interned in a transaction that rolls back were never written: no catalog returns them,
    // by name or by the id the transaction handed out.
    let (rl, rr, rp) = {
        let w = db.begin_write().unwrap();
        let ids = (
            w.intern_label("Rolled").unwrap().get(),
            w.intern_reltype("ROLLED").unwrap().get(),
            w.intern_propkey("rolled").unwrap().get(),
        );
        w.rollback();
        ids
    };
    let (rlabel, rrel, rprop) = (("Rolled", rl), ("ROLLED", rr), ("rolled", rp));
    let fresh_owning = db.catalog().unwrap();
    let fresh_snapshot = db.snapshot_read().unwrap();
    assert_absent(&held_owning, rlabel, rrel, rprop);
    assert_absent(&held_ref, rlabel, rrel, rprop);
    assert_absent(&fresh_owning, rlabel, rrel, rprop);
    assert_absent(&RefCatalog::new(&fresh_snapshot), rlabel, rrel, rprop);
    drop(fresh_owning);
    drop(fresh_snapshot);

    // A name larger than the dictionary cache budget commits durably but is never cached, so the
    // held owning catalog falls back to its older snapshot and finds nothing; a fresh one reads the
    // durable tables.
    let big = "B".repeat(2 * 1024 * 1024);
    let big_id = {
        let w = db.begin_write().unwrap();
        let id = w.intern_label(&big).unwrap();
        w.commit().unwrap();
        id
    };
    assert_eq!(held_owning.label_id(&big).unwrap(), None);
    assert_eq!(held_owning.label_name(big_id).unwrap(), None);
    assert_eq!(held_ref.label_id(&big).unwrap(), None);
    assert_eq!(held_ref.label_name(big_id).unwrap(), None);
    let fresh_owning = db.catalog().unwrap();
    assert_eq!(fresh_owning.label_id(&big).unwrap(), Some(big_id));
    assert_eq!(
        fresh_owning.label_name(big_id).unwrap().as_deref(),
        Some(big.as_str())
    );
    drop(fresh_owning);

    // A borrowing catalog owns no lease: the slots go only with the owning catalog and the snapshot
    // the borrowing one reads.
    assert_absent(&held_ref, label, rel, prop);
    assert_eq!(db.open_read_txn_count(), held);
    drop(held_owning);
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    drop(held_snapshot);
    assert_eq!(db.open_read_txn_count(), baseline);

    owned.close().unwrap();
}
