//! UUID lineage + recovery gate (phase-1, ADR-043/045). `create` generates a fresh lineage UUID;
//! `open` preserves it verbatim; a **byte-copy of the file preserves the UUID** (a copy is the same
//! lineage, so entities from it compare *equal* to the original); two independently-created
//! databases get **distinct** UUIDs (so entities with coinciding numeric ids compare unequal and
//! order distinctly). Plus the version-mismatch recovery path (`MigrationRequired`).
#![cfg(unix)]

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
use grax_core::{PropKeyId, Value};
use grax_core::{RelTypeId, ResultCell};
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
use grax_storage::copy_database;
use grax_storage::{Database, LayoutFinding, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::cmp::Ordering;
use std::collections::BTreeMap;

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

/// `Result<Database, _>::unwrap_err` is unavailable (`Database` has no `Debug`); extract the error.
fn open_err(r: Result<Database, StorageError>) -> StorageError {
    match r {
        Ok(_) => panic!("expected open to fail"),
        Err(e) => e,
    }
}

#[test]
fn open_preserves_uuid_verbatim() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("reopen").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let uuid = owned.handle().database_id();
    drop(owned);

    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    assert_eq!(
        reopened.handle().database_id(),
        uuid,
        "reopen is the same lineage"
    );
    reopened.close().unwrap();
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[test]
fn byte_copy_preserves_lineage_and_entities_compare_equal() {
    let orig_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-orig").unwrap());
    let copy_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-dup").unwrap());
    let orig = orig_authority.path().unwrap();
    let copy = copy_authority.path().unwrap();
    let (uuid, n, edge);
    {
        let owned =
            OwnedTemporaryDatabase::create(&orig_authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        n = db
            .create_node(vec![], Props::from([(PropKeyId(1), Value::Int(42))]))
            .unwrap();
        let peer = db.create_node(vec![], Props::new()).unwrap();
        edge = db
            .create_edge(
                n,
                peer,
                RelTypeId(7),
                Props::from([(PropKeyId(2), Value::Str("copied".to_owned()))]),
            )
            .unwrap();
        uuid = db.database_id();
    } // drop → release the file lock so we can copy + open both

    copy_database(&orig, &copy).unwrap();

    let a = OwnedTemporaryDatabase::create(&orig_authority, |path| Database::open(path)).unwrap();
    let b = OwnedTemporaryDatabase::create(&copy_authority, |path| Database::open(path)).unwrap();
    let a_db = a.handle();
    let b_db = b.handle();
    assert_eq!(a_db.database_id(), uuid);
    assert_eq!(
        b_db.database_id(),
        uuid,
        "a byte-copy carries the same UUID → same lineage"
    );

    // Same lineage + same id ⇒ the two snapshots are the *same entity*.
    let sa = a_db.node(n).unwrap().expect("node in original");
    let sb = b_db.node(n).unwrap().expect("node in copy");
    assert!(
        sa.same_entity(&sb),
        "entities from a byte-copy compare equal to the original"
    );
    assert_eq!(format!("{:?}", sa.props), format!("{:?}", sb.props));
    let ea = a_db.edge(edge).unwrap().expect("edge in original");
    let eb = b_db.edge(edge).unwrap().expect("edge in copy");
    assert!(
        ea.same_entity(&eb),
        "representative edge content survives the selected copy"
    );
    assert_eq!(format!("{:?}", ea.props), format!("{:?}", eb.props));

    a.close().unwrap();
    b.close().unwrap();
}

#[test]
fn independent_databases_are_distinct_lineages() {
    let authority1 =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("indep1").unwrap());
    let authority2 =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("indep2").unwrap());
    let a = OwnedTemporaryDatabase::create(&authority1, |path| Database::create(path)).unwrap();
    let b = OwnedTemporaryDatabase::create(&authority2, |path| Database::create(path)).unwrap();
    let a_db = a.handle();
    let b_db = b.handle();

    // Both allocate the first node as NodeId(0): coinciding numeric id, different lineage.
    let na = a_db.create_node(vec![], Props::new()).unwrap();
    let nb = b_db.create_node(vec![], Props::new()).unwrap();
    assert_eq!(na, nb, "both engines allocate the same first numeric id");
    assert_ne!(
        a_db.database_id(),
        b_db.database_id(),
        "independent databases have distinct UUIDs"
    );

    let sa = a_db.node(na).unwrap().unwrap();
    let sb = b_db.node(nb).unwrap().unwrap();
    assert!(
        !sa.same_entity(&sb),
        "coinciding numeric id but distinct lineage ⇒ NOT the same entity"
    );
    // …and they order distinctly (lineage participates in the total order).
    assert_ne!(
        ResultCell::Node(sa).total_cmp(&ResultCell::Node(sb)),
        Ordering::Equal,
        "distinct-lineage entities must order distinctly"
    );

    a.close().unwrap();
    b.close().unwrap();
}

#[test]
fn schema_v1_requires_explicit_migration() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("schema-v1").unwrap());
    let path = authority.path().unwrap();
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // add some real data first so the file is a normal, otherwise-valid database
        let a = db.create_node(vec![], Props::new()).unwrap();
        let b = db.create_node(vec![], Props::new()).unwrap();
        db.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
        db.tamper_schema_version_for_test(1).unwrap();
    }
    let err = open_err(Database::open(&path));
    assert_eq!(err.code(), grax_core::ErrorCode::MigrationRequired);
    match err {
        StorageError::MigrationRequired {
            found,
            expected,
            compatibility,
        } => {
            assert_eq!((found, expected), (1, 3));
            assert_eq!(compatibility.intended.schema, 3);
            assert_eq!(compatibility.detected.schema, Some(1));
            assert_eq!(compatibility.detected.layout, LayoutFinding::NotInspected);
        }
        other => {
            panic!("a version-1 database must fail open with MigrationRequired, got {other:?}")
        }
    }
    authority.checked_cleanup().unwrap();
}
