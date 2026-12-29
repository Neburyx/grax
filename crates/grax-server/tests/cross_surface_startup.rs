//! A start that is refused says which engine and what health with the words the surfaces of a
//! running service use. The whole lines are pinned by the host's own tests.

mod support;

#[path = "cross_surface/surfaces.rs"]
mod surfaces;

use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use grax::StorageHealthState;
use grax_server::{run_host, ExitClass, HostInput};
use grax_storage::Database as StorageDatabase;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use surfaces::health_name;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Starts the host on `path`, which must be refused, and returns the class and the standard error.
fn refused(path: &Path) -> (ExitClass, String) {
    let error = Captured::default();
    let set = format!("database.path={}", path.display());
    grax_storage::raise_open_file_limit();
    let run = run_host(HostInput::new(
        vec!["--set".into(), set.into()],
        Vec::new(),
        path.parent().map(Path::to_path_buf),
        Box::new(io::sink()),
        Box::new(error.clone()),
    ));
    let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
    (run.exit_class(), text)
}

fn says_the_shared_words(path: &Path) {
    let (found, text) = refused(path);
    assert_eq!(found, ExitClass::StorageRefused, "{text}");
    let engine = grax::build_identity().storage_engine.persisted_name();
    let engine = format!("engine_identity={engine} ");
    assert!(text.lines().all(|line| line.starts_with(&engine)), "{text}");
    // As `Health`, `/metrics` and the logged change name a health that could not be read.
    let health = format!(" health={}", health_name(StorageHealthState::Unknown));
    let failed = text.lines().last().expect("a failure line");
    assert!(failed.ends_with(&health), "{text}");
}

#[test]
fn a_refused_start_names_the_engine_and_the_health_as_the_surfaces_do() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-surface-startup").unwrap(),
    );
    let path = authority.path().unwrap().canonicalize().ok();
    let path = path.unwrap_or_else(|| authority.path().unwrap().to_path_buf());

    let redb = path.with_file_name("old.redb");
    std::fs::write(&redb, b"redb\x1a\x0a\xa9\x0d\x0apayload").unwrap();
    says_the_shared_words(&redb);
    std::fs::remove_file(&redb).unwrap();

    let held = StorageDatabase::create(&path).unwrap();
    says_the_shared_words(&path);
    drop(held);
}
