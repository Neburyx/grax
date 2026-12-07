//! Std-only temporary database for this crate's integration tests.
//!
//! `grax-testkit` cannot compile until `grax-wire` exists and the workspace has no `tempfile`, so
//! this helper owns one unique sandbox directory and the database inside it.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use grax_storage::Database;

static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct TempDb {
    sandbox: PathBuf,
    db: Option<Database>,
}

impl TempDb {
    pub fn new(tag: &str) -> Self {
        // On macOS `temp_dir()` lies under the `/var` symlink and `destroy_database` refuses any
        // path that traverses a symlink, so resolve it before building the sandbox path.
        let root = std::env::temp_dir()
            .canonicalize()
            .expect("canonicalize temp dir");
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let sandbox = root.join(format!(
            "grax-topology-{tag}-{}-{}-{nanos}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&sandbox).expect("create unique sandbox");
        let db = Database::create(sandbox.join("database.graxdb")).expect("create database");
        TempDb {
            sandbox,
            db: Some(db),
        }
    }

    pub fn db(&self) -> &Database {
        self.db.as_ref().expect("database is open until drop")
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        drop(self.db.take());
        let result = grax_storage::destroy_database(self.sandbox.join("database.graxdb"))
            .map_err(|e| e.to_string())
            .and_then(|()| std::fs::remove_dir(&self.sandbox).map_err(|e| e.to_string()));
        if let Err(e) = result {
            if !std::thread::panicking() {
                panic!("temporary database cleanup failed: {e}");
            }
        }
    }
}
