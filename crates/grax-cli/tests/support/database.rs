//! Shared real-storage fixtures for Phase 6 CLI integration tests: temp-file database lifecycle
//! and the standard Ada--KNOWS(2020)-->Bob graph reused by the table/JSON/NDJSON "every cell
//! family" detailed regression and the `phase6_snap` canonical witnesses.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 2. Pre-`support/mod.rs` (Story 7 adds the facade); each
//! consumer path-includes this file directly. Because every `tests/*.rs` file compiles as its own
//! separate crate, each consumer gets its own private compilation of this module and only some
//! consumers need every helper -- `dead_code` is allowed at the module level for exactly that
//! reason, not because any helper here is actually unreferenced across the crate's test suite.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use grax::{PropMap, Value};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A temp-file-backed `Database` that removes its backing file on drop -- the same lifecycle every
/// integration target in this crate already hand-rolls as a local `tmp()`/`cleanup()` pair.
pub struct TempDb {
    pub db: TemporaryDatabaseFixture,
}

pub struct TemporaryDatabaseFixture {
    owned: Option<OwnedTemporaryDatabase<Database>>,
}

impl TempDb {
    pub fn create(tag: &str) -> Self {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create temp database");
        Self {
            db: TemporaryDatabaseFixture { owned: Some(owned) },
        }
    }
}

impl std::ops::Deref for TemporaryDatabaseFixture {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        self.owned
            .as_ref()
            .expect("temporary database fixture remains live until drop")
            .handle()
    }
}

impl grax_cli::RenderSource for TemporaryDatabaseFixture {
    fn catalog(&self) -> Result<Box<dyn grax_storage::Catalog + '_>, grax_cli::RenderError> {
        grax_cli::RenderSource::catalog(&**self)
    }

    fn node(&self, id: grax::NodeId) -> Result<Option<grax::NodeSnapshot>, grax_cli::RenderError> {
        grax_cli::RenderSource::node(&**self, id)
    }

    fn edge(&self, id: grax::EdgeId) -> Result<Option<grax::EdgeSnapshot>, grax_cli::RenderError> {
        grax_cli::RenderSource::edge(&**self, id)
    }
}

impl Drop for TemporaryDatabaseFixture {
    fn drop(&mut self) {
        self.owned
            .take()
            .expect("temporary database fixture closes exactly once")
            .close()
            .expect("clean up temp database");
    }
}

pub fn tmp_path(tag: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!(
        "grax-cli-phase6-{}-{}-{}.graxdb",
        std::process::id(),
        tag,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&p);
    p
}

/// Node/edge ids of the standard Ada--KNOWS(2020)-->Bob graph, seeded into `db` and committed.
pub struct AdaKnowsBobIds {
    pub ada: grax::NodeId,
    pub bob: grax::NodeId,
    pub ada_knows_bob: grax::EdgeId,
}

pub fn seed_ada_knows_bob(db: &Database) -> AdaKnowsBobIds {
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut ada_props = PropMap::new();
    ada_props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut bob_props = PropMap::new();
    bob_props.insert(name, Value::Str("Bob".to_string()));
    let bob = w.create_node(vec![person], bob_props).unwrap();

    let mut knows_props = PropMap::new();
    knows_props.insert(since, Value::Int(2020));
    let ada_knows_bob = w.create_edge(ada, bob, knows, knows_props).unwrap();

    w.commit().unwrap();

    AdaKnowsBobIds {
        ada,
        bob,
        ada_knows_bob,
    }
}
