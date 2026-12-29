//! Database targets the host refuses, before the storage open or by it, and what it leaves behind.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput};
use grax_storage::{
    closed_store_fingerprint, fabricate_refused_store, mutate_closed_store, Database as Storage,
    RefusedStore, StoreEdit,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A redb file by its header, written out here independently of the storage constant.
const REDB_FILE: &[u8] = b"redb\x1a\x0a\xa9\x0d\x0apayload-that-must-survive";

const REDB_REFUSED: &str = "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=storage_refused detail=migration_required_rebuild \
error=InvalidExistingTarget detected_kind=file detected_engine=redb detected_schema=unobserved \
guidance=\"rebuild from source data; there is no migration tool\" health=unknown\n";

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new() -> Self {
        grax_storage::raise_open_file_limit();
        static ID: AtomicUsize = AtomicUsize::new(0);
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!(
                "host-refusals-{}",
                ID.fetch_add(1, Ordering::Relaxed)
            ))
            .unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }

    fn file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.cleanup.checked_cleanup();
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Entry {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
    /// Neither of the above: recorded by kind and never opened, as opening a FIFO blocks.
    Special(&'static str),
}

#[cfg(unix)]
fn special_kind(kind: std::fs::FileType) -> &'static str {
    use std::os::unix::fs::FileTypeExt;
    if kind.is_fifo() {
        "fifo"
    } else {
        "other"
    }
}

#[cfg(not(unix))]
fn special_kind(_: std::fs::FileType) -> &'static str {
    "other"
}

/// Every entry under `root` with its content; links are recorded, not followed.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for found in std::fs::read_dir(directory).unwrap() {
            let path = found.unwrap().path();
            let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
            let entry = if kind.is_symlink() {
                Entry::Link(std::fs::read_link(&path).unwrap())
            } else if kind.is_dir() {
                pending.push(path.clone());
                Entry::Directory
            } else if kind.is_file() {
                Entry::File(std::fs::read(&path).unwrap())
            } else {
                Entry::Special(special_kind(kind))
            };
            entries.insert(path.strip_prefix(root).unwrap().to_path_buf(), entry);
        }
    }
    entries
}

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

/// Refuse the redb file at `name` twice and show that nothing under the fixture changed.
fn assert_redb_refused(
    fixture: &Fixture,
    name: &str,
    arguments: &[OsString],
    environment: &[(&str, &Path)],
) {
    let before = snapshot(&fixture.root);
    assert_eq!(
        before.get(Path::new(name)),
        Some(&Entry::File(REDB_FILE.to_vec())),
        "the snapshot holds the file's bytes"
    );
    for attempt in 0..2 {
        let error = Captured::default();
        let run = run_host(HostInput::new(
            arguments.to_vec(),
            environment
                .iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
            Some(fixture.root.clone()),
            Box::new(io::sink()),
            Box::new(error.clone()),
        ));
        let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            run.exit_class(),
            ExitClass::StorageRefused,
            "{attempt}: {text}"
        );
        assert_eq!(text, REDB_REFUSED, "{attempt}");
        assert_eq!(snapshot(&fixture.root), before, "{attempt}");
    }
}

/// Run `command` to its end within a minute; one that does not finish is killed and fails the test.
fn bounded(command: &mut Command) -> Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.wait_with_output().unwrap()
}

/// The `grax-server` binary in `directory`, with no configuration from this process.
fn binary(directory: &Path) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    bounded(command.current_dir(directory))
}

/// The two lines of a configuration refusal whose failure line ends in `fields`.
fn invalid(fields: &str) -> String {
    format!(
        "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=configuration_invalid detail=database_path {fields} health=unknown\n"
    )
}

/// Refuse `database.path=value`, resolved from `base`, twice and show that nothing under the fixture
/// changed.
fn assert_invalid(fixture: &Fixture, base: &str, value: &str, fields: &str) {
    let before = snapshot(&fixture.root);
    for attempt in 0..2 {
        let error = Captured::default();
        let run = run_host(HostInput::new(
            arguments(&["--set", &format!("database.path={value}")]),
            Vec::new(),
            Some(fixture.root.join(base)),
            Box::new(io::sink()),
            Box::new(error.clone()),
        ));
        let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            run.exit_class(),
            ExitClass::ConfigurationInvalid,
            "{attempt}: {text}"
        );
        assert_eq!(text, invalid(fields), "{attempt}");
        assert_eq!(snapshot(&fixture.root), before, "{attempt}");
    }
}

fn arguments(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

#[test]
fn a_redb_file_at_the_default_path_is_refused_and_untouched() {
    let fixture = Fixture::new();
    fixture.file("grax.db", REDB_FILE);
    assert_redb_refused(&fixture, "grax.db", &[], &[]);
}

#[test]
fn a_redb_file_named_by_an_override_is_refused_and_untouched() {
    let fixture = Fixture::new();
    let path = fixture.file("data/secret_marker.redb", REDB_FILE);
    let set = arguments(&["--set", "database.path=data/secret_marker.redb"]);
    assert_redb_refused(&fixture, "data/secret_marker.redb", &set, &[]);
    assert_redb_refused(
        &fixture,
        "data/secret_marker.redb",
        &[],
        &[("GRAX_DATABASE_PATH", &path)],
    );
}

#[test]
fn a_redb_file_relative_to_the_selected_file_is_refused_and_untouched() {
    let fixture = Fixture::new();
    fixture.file("conf/old.redb", REDB_FILE);
    fixture.file(
        "conf/grax.toml",
        b"config_version = 1\n[database]\npath = \"old.redb\"\n",
    );
    let selected = arguments(&["--config", "conf/grax.toml"]);
    assert_redb_refused(&fixture, "conf/old.redb", &selected, &[]);
}

#[cfg(unix)]
#[test]
fn a_redb_file_behind_a_link_is_refused_and_both_are_untouched() {
    let fixture = Fixture::new();
    fixture.file("data/old.redb", REDB_FILE);
    std::os::unix::fs::symlink("data/old.redb", fixture.root.join("link")).unwrap();
    let set = arguments(&["--set", "database.path=link"]);
    assert_redb_refused(&fixture, "data/old.redb", &set, &[]);
    assert_eq!(
        snapshot(&fixture.root).get(Path::new("link")),
        Some(&Entry::Link("data/old.redb".into()))
    );
}

#[test]
fn a_file_that_is_not_a_redb_file_is_not_reported_as_one() {
    let fixture = Fixture::new();
    fixture.file("grax.db", b"not a database");
    let before = snapshot(&fixture.root);
    assert_eq!(
        before.get(Path::new("grax.db")),
        Some(&Entry::File(b"not a database".to_vec()))
    );
    let error = Captured::default();
    let run = run_host(HostInput::new(
        Vec::new(),
        Vec::new(),
        Some(fixture.root.clone()),
        Box::new(io::sink()),
        Box::new(error.clone()),
    ));
    assert_eq!(run.exit_class(), ExitClass::ConfigurationInvalid);
    assert_eq!(
        String::from_utf8(error.0.lock().unwrap().clone()).unwrap(),
        "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=configuration_invalid detail=database_path \
error=InvalidExistingTarget detected_kind=file health=unknown\n"
    );
    assert_eq!(snapshot(&fixture.root), before);
}

#[test]
fn the_binary_refuses_a_redb_file_with_the_storage_class() {
    let fixture = Fixture::new();
    fixture.file("grax.db", REDB_FILE);
    let before = snapshot(&fixture.root);
    assert_eq!(
        before.get(Path::new("grax.db")),
        Some(&Entry::File(REDB_FILE.to_vec()))
    );
    let output = binary(&fixture.root);
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stdout, b"");
    assert_eq!(String::from_utf8(output.stderr).unwrap(), REDB_REFUSED);
    assert_eq!(snapshot(&fixture.root), before);
}

#[test]
fn a_missing_parent_is_refused_and_nothing_is_created() {
    let fixture = Fixture::new();
    fixture.file("old.redb", REDB_FILE);
    assert_invalid(&fixture, "", "secret_absent/db", "error=InvalidParent");
    assert_invalid(&fixture, "", "old.redb/db", "error=InvalidParent");
}

#[test]
fn an_escaping_relative_path_is_refused_without_examining_its_target() {
    let fixture = Fixture::new();
    fixture.file("outside/old.redb", REDB_FILE);
    fixture.file("base/keep", b"kept");
    assert_eq!(
        snapshot(&fixture.root).get(Path::new("outside/old.redb")),
        Some(&Entry::File(REDB_FILE.to_vec()))
    );
    assert_invalid(
        &fixture,
        "base",
        "../outside/old.redb",
        "error=RelativeEscape",
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("../outside/old.redb", fixture.root.join("base/link")).unwrap();
        assert_invalid(&fixture, "base", "link", "error=RelativeEscape");
    }
}

#[cfg(unix)]
#[test]
fn an_unresolved_link_is_refused_and_left_as_it_was() {
    let fixture = Fixture::new();
    std::os::unix::fs::symlink("secret_absent", fixture.root.join("dangling")).unwrap();
    std::os::unix::fs::symlink("loop", fixture.root.join("loop")).unwrap();
    assert_eq!(
        snapshot(&fixture.root),
        BTreeMap::from([
            ("dangling".into(), Entry::Link("secret_absent".into())),
            ("loop".into(), Entry::Link("loop".into())),
        ])
    );
    let fields = "error=InvalidExistingTarget";
    assert_invalid(&fixture, "", "dangling", fields);
    assert_invalid(&fixture, "", "loop", fields);
}

#[cfg(unix)]
#[test]
fn a_target_that_cannot_be_looked_up_is_refused() {
    let fixture = Fixture::new();
    fixture.file("keep", b"kept");
    let name = "n".repeat(300);
    assert_invalid(&fixture, "", &name, "error=InvalidExistingTarget");
}

#[cfg(unix)]
#[test]
fn a_fifo_is_refused_without_being_opened() {
    let fixture = Fixture::new();
    let made = bounded(Command::new("mkfifo").arg(fixture.root.join("grax.db")));
    assert!(made.status.success());
    let before = snapshot(&fixture.root);
    assert_eq!(
        before,
        BTreeMap::from([("grax.db".into(), Entry::Special("fifo"))])
    );
    for attempt in 0..2 {
        let output = binary(&fixture.root);
        assert_eq!(output.status.code(), Some(2), "{attempt}");
        assert_eq!(output.stdout, b"", "{attempt}");
        assert_eq!(
            String::from_utf8(output.stderr).unwrap(),
            invalid("error=InvalidExistingTarget detected_kind=other"),
            "{attempt}"
        );
        assert_eq!(snapshot(&fixture.root), before, "{attempt}");
    }
}

/// The default database of a fixture, which every case below puts something at.
fn store(fixture: &Fixture) -> PathBuf {
    fixture.root.join("grax.db")
}

/// A store holding one node, so that a comparison of its rows covers more than what a create
/// writes.
fn create_written(path: &Path) -> Storage {
    let database = Storage::create(path).unwrap();
    database
        .create_node(Vec::new(), grax_core::PropMap::new())
        .unwrap();
    database
}

fn created(path: &Path) {
    drop(create_written(path));
}

/// Run the host on the default database and require that storage refuses it with `line`.
fn assert_refused(fixture: &Fixture, attempt: usize, line: &str) {
    let error = Captured::default();
    let run = run_host(HostInput::new(
        Vec::new(),
        Vec::new(),
        Some(fixture.root.clone()),
        Box::new(io::sink()),
        Box::new(error.clone()),
    ));
    let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        run.exit_class(),
        ExitClass::StorageRefused,
        "{attempt}: {text}"
    );
    assert_eq!(run.close_status(), None, "{attempt}");
    assert_eq!(
        text,
        format!(
            "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=storage_refused {line} health=unknown\n"
        ),
        "{attempt}"
    );
}

/// Refused before the engine is opened: every byte under the fixture stays as it was.
fn assert_bytes_kept(make: impl FnOnce(&Path), line: &str) {
    let fixture = Fixture::new();
    make(&store(&fixture));
    let before = snapshot(&fixture.root);
    for attempt in 0..2 {
        assert_refused(&fixture, attempt, line);
        assert_eq!(snapshot(&fixture.root), before, "{attempt}: {line}");
    }
}

/// Refused after the engine is opened, which writes its own files: every row stays as it was.
fn assert_rows_kept(make: impl FnOnce(&Path), line: &str) {
    let fixture = Fixture::new();
    let path = store(&fixture);
    make(&path);
    let before = Storage::closed_store_rows_for_test(&path).unwrap();
    for attempt in 0..2 {
        assert_refused(&fixture, attempt, line);
        let after = Storage::closed_store_rows_for_test(&path).unwrap();
        assert_eq!(after, before, "{attempt}: {line}");
    }
}

const REBUILD: &str = "guidance=\"rebuild from source data; there is no migration tool\"";

#[test]
fn a_directory_that_is_not_a_database_keeps_its_bytes() {
    let line = "detail=io error=Io detected_kind=directory detected_engine=unobserved \
                detected_schema=unobserved open_phase=BeforeEngine";
    assert_bytes_kept(
        |path| {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("unrelated"), b"kept").unwrap();
        },
        line,
    );
    assert_bytes_kept(|path| std::fs::create_dir(path).unwrap(), line);
}

#[test]
fn a_wrong_family_set_is_an_invalid_layout_and_keeps_its_bytes() {
    for (shape, layout) in [
        (RefusedStore::MissingFamily("index_jobs"), "missing"),
        (RefusedStore::ExtraFamily("secret_marker"), "extra"),
    ] {
        assert_bytes_kept(
            |path| fabricate_refused_store(path, shape).unwrap(),
            &format!(
                "detail=invalid_layout error=MigrationRequired detected_kind=directory \
                 detected_engine=unobserved detected_schema=unobserved layout={layout} \
                 open_phase=BeforeEngine"
            ),
        );
    }
}

#[test]
fn a_row_in_the_reserved_family_is_an_invalid_layout_and_keeps_every_row() {
    let fixture = Fixture::new();
    let path = store(&fixture);
    created(&path);
    mutate_closed_store(&path, StoreEdit::ReservedRow(b"secret_marker", b"kept")).unwrap();
    let before = closed_store_fingerprint(&path).unwrap();
    for attempt in 0..2 {
        assert_refused(
            &fixture,
            attempt,
            "detail=invalid_layout error=MigrationRequired detected_kind=directory \
             detected_engine=unobserved detected_schema=unobserved layout=reserved_not_empty \
             open_phase=AfterEngine",
        );
        assert_eq!(
            closed_store_fingerprint(&path).unwrap(),
            before,
            "{attempt}"
        );
    }
}

/// The line of a store whose metadata was compared and found short of a readable database.
fn rebuild(engine: &str, schema: &str) -> String {
    format!(
        "detail=migration_required_rebuild error=MigrationRequired detected_kind=directory \
         detected_engine={engine} detected_schema={schema} {REBUILD} open_phase=AfterEngine"
    )
}

#[test]
fn a_store_with_no_engine_value_asks_for_a_rebuild() {
    assert_rows_kept(
        |path| {
            created(path);
            mutate_closed_store(path, StoreEdit::StoredEngine(None)).unwrap();
        },
        &rebuild("not_recorded", "5"),
    );
    // What a create interrupted before its commit leaves.
    assert_rows_kept(
        |path| fabricate_refused_store(path, RefusedStore::Uninitialized).unwrap(),
        &rebuild("not_recorded", "unobserved"),
    );
}

#[test]
fn a_store_of_another_schema_asks_for_a_rebuild() {
    assert_rows_kept(
        |path| {
            created(path);
            mutate_closed_store(path, StoreEdit::RemoveSchemaVersion).unwrap();
        },
        &rebuild("rocksdb", "unobserved"),
    );
    assert_rows_kept(
        |path| {
            let database = create_written(path);
            database.tamper_schema_version_for_test(999).unwrap();
        },
        &rebuild("rocksdb", "999"),
    );
}

#[test]
fn a_store_that_records_another_engine_is_a_wrong_identity() {
    for (value, engine) in [
        (b"redb".as_slice(), "redb"),
        (b"secret_marker".as_slice(), "unrecognised"),
    ] {
        assert_rows_kept(
            |path| {
                created(path);
                mutate_closed_store(path, StoreEdit::StoredEngine(Some(value))).unwrap();
            },
            &format!(
                "detail=wrong_identity error=MigrationRequired detected_kind=directory \
                 detected_engine={engine} detected_schema=5 open_phase=AfterEngine"
            ),
        );
    }
}

#[test]
fn an_unreadable_schema_version_is_corruption() {
    assert_rows_kept(
        |path| {
            created(path);
            Storage::plant_malformed_schema_version_for_test(path).unwrap();
        },
        "detail=corruption error=Corrupt detected_kind=directory detected_engine=rocksdb \
         detected_schema=unobserved open_phase=AfterEngine",
    );
}
