//! How the selected engine refuses a target, a limit, a control signal, or a graph or index
//! operation, compared with the recorded references, one test per row.
//!
//! A reference line holds the operation, the typed error and its public code, plus whatever else
//! tells two refusals apart on any engine. It never holds message text, a path or an id.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use grax_core::{
    CancellationToken, DatabaseId, Deadline, EdgeId, LabelId, MemoryOwner, NodeId, PropKeyId,
    PropMap, RelTypeId, Value,
};
use grax_storage::{
    selected_database_accepts_existing_target_kind, tables::SCHEMA_VERSION, CommitEffects,
    Database, DatabaseTargetKind, EffectsSink, Generation, IndexId, IndexJobId, IndexScheduler,
    MemoryConfig, RecordedEngine, SegmentOutcome, StorageError, WriteLimits, WriteTxn,
};
use grax_testkit::reference::{self, Fixture, Refusal, REFERENCE_DIR};
use grax_testkit::TemporaryDatabaseTarget;

const TARGET: &str = env!("CARGO_CRATE_NAME");
const FOREIGN: &[u8] = b"not a database\n";
const JUNK: [u8; 8192] = [0xa5; 8192];
/// The deadline of a write that is refused at once, so that one that queues instead still ends.
const BOUND: Duration = Duration::from_secs(10);

fn check(row: &str, produced: Vec<String>) {
    reference::check_row("errors", row, TARGET, None, &produced);
}

macro_rules! rows {
    ($($(#[$attr:meta])* $row:ident: $test:ident;)*) => {$(
        $(#[$attr])*
        #[test]
        fn $test() {
            check(stringify!($row), $row());
        }
    )*};
}

rows! {
    create_over_database: create_over_database_matches_reference;
    create_over_foreign_file: create_over_foreign_file_matches_reference;
    #[cfg(unix)]
    #[cfg_attr(feature = "backend-rocksdb", ignore = "accepted difference from the recorded result: this engine refuses a create over an empty directory with InvalidArgument, not UnsupportedFile")]
    create_over_empty_directory: create_over_empty_directory_matches_reference;
    #[cfg(unix)]
    create_through_symlink_to_database: create_through_symlink_to_database_matches_reference;
    #[cfg(unix)]
    #[cfg_attr(feature = "backend-rocksdb", ignore = "accepted difference from the recorded result: this engine refuses a create at a FIFO with InvalidArgument, not IoError")]
    create_at_fifo: create_at_fifo_matches_reference;
    #[cfg(unix)]
    open_fifo: open_fifo_matches_reference;
    open_missing_path: open_missing_path_matches_reference;
    open_while_already_open: open_while_already_open_matches_reference;
    open_older_schema: open_older_schema_matches_reference;
    open_newer_schema: open_newer_schema_matches_reference;
    open_empty_target: open_empty_target_matches_reference;
    #[cfg_attr(feature = "backend-rocksdb", ignore = "known defect: opening a directory with a garbage CURRENT file reports MigrationRequired on this engine, not the recorded IoError")]
    open_garbage_target: open_garbage_target_matches_reference;
    open_non_database_target: open_non_database_target_matches_reference;
    invalid_memory_config: invalid_memory_config_matches_reference;
    memory_governor_refusal: memory_governor_refusal_matches_reference;
    read_transaction_limit: read_transaction_limit_matches_reference;
    write_waiter_limit: write_waiter_limit_matches_reference;
    nested_ingest: nested_ingest_matches_reference;
    cancelled_write: cancelled_write_matches_reference;
    deadline_exceeded: deadline_exceeded_matches_reference;
    write_too_large: write_too_large_matches_reference;
    missing_endpoint: missing_endpoint_matches_reference;
    missing_node: missing_node_matches_reference;
    missing_edge: missing_edge_matches_reference;
    node_has_edges: node_has_edges_matches_reference;
    index_already_exists: index_already_exists_matches_reference;
    index_not_found: index_not_found_matches_reference;
    index_job_not_found: index_job_not_found_matches_reference;
    unencodable_indexed_value: unencodable_indexed_value_matches_reference;
    second_scheduler: second_scheduler_matches_reference;
    referential_corruption: referential_corruption_matches_reference;
}

// ---- what a line says ----

fn outcome<T>(operation: &str, result: Result<T, StorageError>) -> String {
    let Err(error) = result else {
        return format!("{operation} ok");
    };
    let debug = format!("{error:?}");
    let variant = debug.split(|c: char| !c.is_ascii_alphanumeric()).next();
    format!(
        "{operation} {} code={:?}{}",
        variant.unwrap_or_default(),
        error.code(),
        detail(&error)
    )
}

fn detail(error: &StorageError) -> String {
    match error {
        StorageError::MigrationRequired { compatibility, .. }
        | StorageError::TargetExists { compatibility } => {
            let intended = compatibility.intended;
            let engine = match compatibility.detected.engine {
                RecordedEngine::Recorded(found) | RecordedEngine::FromShape(found)
                    if found == intended.engine =>
                {
                    "own"
                }
                RecordedEngine::Recorded(_) | RecordedEngine::FromShape(_) => "other",
                RecordedEngine::NotRecorded => "not-recorded",
                RecordedEngine::NotRead => "not-read",
                RecordedEngine::Unrecognised => "unrecognised",
            };
            let schema = compatibility.detected.schema.map_or_else(
                || "not-read".to_owned(),
                |found| {
                    let from_build = i128::from(found) - i128::from(intended.schema);
                    format!("expected{from_build:+}")
                },
            );
            format!(" engine={engine} schema={schema}")
        }
        StorageError::Resource(limit) => format!(" owner={:?}", limit.owner),
        _ => String::new(),
    }
}

fn reopened(path: &Path, id: DatabaseId) -> String {
    match Database::open(path) {
        Ok(db) if db.database_id() == id => "reopen ok, same database".to_owned(),
        Ok(_) => "reopen ok, another database".to_owned(),
        refused => outcome("reopen", refused),
    }
}

fn counts(db: &Database) -> String {
    format!(
        "commit_seq={} nodes={} edges={}",
        db.commit_seq().expect("commit_seq"),
        db.node_count().expect("node_count"),
        db.edge_count().expect("edge_count")
    )
}

// ---- targets ----

/// A private directory holding the target and whatever a row puts beside it.
struct Sandbox(TemporaryDatabaseTarget);

impl Sandbox {
    fn new() -> Self {
        Self(TemporaryDatabaseTarget::reserve("reference-errors").expect("reserve target"))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn directory(&self) -> &Path {
        self.path()
            .parent()
            .expect("the target lies in its sandbox")
    }
}

impl Drop for Sandbox {
    // The target's own cleanup refuses some of the shapes the rows leave, so they go first.
    fn drop(&mut self) {
        for entry in std::fs::read_dir(self.directory())
            .into_iter()
            .flatten()
            .flatten()
        {
            let _ = match entry.file_type() {
                Ok(kind) if kind.is_dir() => std::fs::remove_dir_all(entry.path()),
                _ => std::fs::remove_file(entry.path()),
            };
        }
    }
}

type Contents = BTreeMap<PathBuf, (&'static str, Vec<u8>)>;

/// Every entry under `directory` with its kind and, for a file, its bytes. Links are not followed,
/// and nothing but a regular file is opened.
fn collect(directory: &Path, found: &mut Contents) {
    for entry in std::fs::read_dir(directory).expect("read a directory") {
        let path = entry.expect("directory entry").path();
        let kind = std::fs::symlink_metadata(&path)
            .expect("metadata")
            .file_type();
        let value = if kind.is_symlink() {
            let to = std::fs::read_link(&path).expect("read a link");
            ("link", to.into_os_string().into_encoded_bytes())
        } else if kind.is_dir() {
            collect(&path, found);
            ("directory", Vec::new())
        } else if kind.is_file() {
            ("file", std::fs::read(&path).expect("read a file"))
        } else {
            ("other", Vec::new())
        };
        found.insert(path, value);
    }
}

/// The outcome of one call, and whether anything at or beside the target changed.
fn untouched<T>(
    sandbox: &Sandbox,
    operation: &str,
    call: impl FnOnce() -> Result<T, StorageError>,
) -> Vec<String> {
    let contents = || {
        let mut found = Contents::new();
        collect(sandbox.directory(), &mut found);
        found
    };
    let before = contents();
    let line = outcome(operation, call());
    let after = if contents() == before {
        "target unchanged"
    } else {
        "target changed"
    };
    vec![line, after.to_owned()]
}

fn create_over_database() -> Vec<String> {
    let sandbox = Sandbox::new();
    let id = Database::create(sandbox.path())
        .expect("create")
        .database_id();
    let mut lines = untouched(&sandbox, "create", || Database::create(sandbox.path()));
    lines.push(reopened(sandbox.path(), id));
    lines
}

fn create_over_foreign_file() -> Vec<String> {
    let sandbox = Sandbox::new();
    std::fs::write(sandbox.path(), FOREIGN).expect("write");
    untouched(&sandbox, "create", || Database::create(sandbox.path()))
}

#[cfg(unix)]
fn create_over_empty_directory() -> Vec<String> {
    let sandbox = Sandbox::new();
    std::fs::create_dir(sandbox.path()).expect("create the directory");
    untouched(&sandbox, "create", || Database::create(sandbox.path()))
}

#[cfg(unix)]
fn create_through_symlink_to_database() -> Vec<String> {
    let sandbox = Sandbox::new();
    let real = sandbox.path().with_file_name("real.graxdb");
    let id = Database::create(&real).expect("create").database_id();
    std::os::unix::fs::symlink(&real, sandbox.path()).expect("link");
    let mut lines = untouched(&sandbox, "create", || Database::create(sandbox.path()));
    lines.push(reopened(&real, id));
    lines
}

/// Make the call on a helper thread, so that one that blocks on the FIFO fails the row instead of
/// hanging it.
#[cfg(unix)]
fn on_fifo(operation: &str, call: fn(PathBuf) -> Result<Database, StorageError>) -> Vec<String> {
    let sandbox = Sandbox::new();
    let made = std::process::Command::new("mkfifo")
        .arg(sandbox.path())
        .status()
        .expect("run mkfifo");
    assert!(made.success(), "mkfifo failed");
    let path = sandbox.path().to_path_buf();
    untouched(&sandbox, operation, move || {
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || send.send(call(path)));
        receive
            .recv_timeout(Duration::from_secs(30))
            .expect("the call on the FIFO returns")
    })
}

#[cfg(unix)]
fn create_at_fifo() -> Vec<String> {
    on_fifo("create", Database::create)
}

#[cfg(unix)]
fn open_fifo() -> Vec<String> {
    on_fifo("open", Database::open)
}

fn open_missing_path() -> Vec<String> {
    let sandbox = Sandbox::new();
    untouched(&sandbox, "open", || Database::open(sandbox.path()))
}

fn open_while_already_open() -> Vec<String> {
    let sandbox = Sandbox::new();
    let db = Database::create(sandbox.path()).expect("create");
    let id = db.database_id();
    let mut lines = vec![
        outcome("open", Database::open(sandbox.path())),
        outcome(
            "write through the first handle",
            db.create_node(vec![], PropMap::new()),
        ),
    ];
    drop(db);
    lines.push(reopened(sandbox.path(), id));
    lines
}

/// The second open shows that the first neither migrated nor repaired the database.
fn open_at_schema(version: u32) -> Vec<String> {
    let sandbox = Sandbox::new();
    let db = Database::create(sandbox.path()).expect("create");
    db.tamper_schema_version_for_test(u64::from(version))
        .expect("set the schema version");
    drop(db);
    vec![
        outcome("open", Database::open(sandbox.path())),
        outcome("second open", Database::open(sandbox.path())),
    ]
}

fn open_older_schema() -> Vec<String> {
    open_at_schema(SCHEMA_VERSION - 1)
}

fn open_newer_schema() -> Vec<String> {
    open_at_schema(SCHEMA_VERSION + 1)
}

/// Open the file form or the directory form of a target, whichever the selected engine's databases
/// are.
fn open_shaped(file: &[u8], directory: &[(&str, &[u8])]) -> Vec<String> {
    let sandbox = Sandbox::new();
    if selected_database_accepts_existing_target_kind(DatabaseTargetKind::Directory) {
        std::fs::create_dir(sandbox.path()).expect("create the directory");
        for (name, bytes) in directory {
            std::fs::write(sandbox.path().join(name), bytes).expect("write");
        }
    } else {
        std::fs::write(sandbox.path(), file).expect("write");
    }
    untouched(&sandbox, "open", || Database::open(sandbox.path()))
}

fn open_empty_target() -> Vec<String> {
    open_shaped(b"", &[])
}

fn open_garbage_target() -> Vec<String> {
    open_shaped(&JUNK, &[("CURRENT", &JUNK)])
}

fn open_non_database_target() -> Vec<String> {
    open_shaped(FOREIGN, &[("notes.txt", FOREIGN), ("data.bin", &JUNK)])
}

// ---- limits and control ----

fn fresh(limits: WriteLimits) -> (Sandbox, Database) {
    let sandbox = Sandbox::new();
    let db = Database::create_with_limits(sandbox.path(), limits).expect("create");
    (sandbox, db)
}

fn controlled(db: &Database, within: Duration) -> Result<WriteTxn<'_>, StorageError> {
    db.begin_write_controlled(&CancellationToken::new(), Some(Deadline::after(within)))
}

fn next_write(db: &Database) -> String {
    outcome("next write", db.create_node(vec![], PropMap::new()))
}

struct NoEffects;

impl EffectsSink for NoEffects {
    fn consume(&self, _: CommitEffects) {}
}

fn invalid_memory_config() -> Vec<String> {
    let sandbox = Sandbox::new();
    untouched(&sandbox, "create", || {
        Database::create_with_config(
            sandbox.path(),
            WriteLimits::default(),
            MemoryConfig::with_ceiling(1),
            Box::new(NoEffects),
        )
    })
}

fn memory_governor_refusal() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let held = db.begin_write().expect("begin");
    let governor = db.governor();
    let rest = governor
        .try_reserve(MemoryOwner::Query, governor.cap() - governor.in_use())
        .expect("take the rest of the budget");
    let refused = outcome("begin write", controlled(&db, BOUND));
    drop(rest);
    drop(held);
    vec![refused, next_write(&db)]
}

fn read_transaction_limit() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits {
        max_open_read_txns: 1,
        ..WriteLimits::default()
    });
    let first = db.begin_read().expect("first read");
    let second = outcome("second read", db.begin_read());
    drop(first);
    vec![second, outcome("read after release", db.begin_read())]
}

fn write_waiter_limit() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits {
        max_write_waiters: 0,
        ..WriteLimits::default()
    });
    let held = db.begin_write().expect("begin");
    let refused = outcome("begin write", controlled(&db, BOUND));
    drop(held);
    vec![refused, next_write(&db)]
}

fn nested_ingest() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let w = db.begin_write().expect("begin");
    let mut nested = String::new();
    let outer = w.ingest(|batch| {
        nested = outcome("nested ingest", w.ingest(|_| Ok(())));
        batch.create_node(vec![], PropMap::new())
    });
    let outer = outcome("outer ingest", outer);
    let commit = outcome("commit", w.commit());
    vec![nested, outer, commit, counts(&db)]
}

fn cancelled_write() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let token = CancellationToken::new();
    token.cancel();
    let begin = outcome("begin write", db.begin_write_controlled(&token, None));
    let token = CancellationToken::new();
    let w = db.begin_write_controlled(&token, None).expect("begin");
    w.create_node(vec![], PropMap::new()).expect("create");
    token.cancel();
    let commit = outcome("commit", w.commit());
    vec![begin, commit, counts(&db)]
}

fn deadline_exceeded() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let held = db.begin_write().expect("begin");
    let queued = outcome("begin write", controlled(&db, Duration::from_millis(10)));
    drop(held);
    vec![queued, next_write(&db)]
}

fn write_too_large() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits {
        max_write_mutations: 0,
        ..WriteLimits::default()
    });
    let w = db.begin_write().expect("begin");
    let create = outcome("create node", w.create_node(vec![], PropMap::new()));
    let commit = outcome("commit", w.commit());
    vec![create, commit, counts(&db)]
}

// ---- graph ----

/// Two nodes joined by one edge; `calls` then runs against them, with the first node's id.
fn on_graph(calls: fn(&Database, NodeId) -> Vec<String>) -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let a = db.create_node(vec![], PropMap::new()).expect("node");
    let b = db.create_node(vec![], PropMap::new()).expect("node");
    db.create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("edge");
    let mut lines = calls(&db, a);
    lines.push(counts(&db));
    lines
}

fn missing_endpoint() -> Vec<String> {
    on_graph(|db, a| {
        let made = db.create_edge(a, NodeId(99), RelTypeId(0), PropMap::new());
        vec![outcome("create edge", made)]
    })
}

/// Deleting a node that does not exist is accepted; writing to it is what is refused.
fn missing_node() -> Vec<String> {
    on_graph(|db, _| {
        let set = db.set_node_prop(NodeId(99), PropKeyId(0), Value::Int(1));
        vec![
            outcome("set property", set),
            outcome("delete node", db.delete_node(NodeId(99))),
        ]
    })
}

fn missing_edge() -> Vec<String> {
    on_graph(|db, _| vec![outcome("delete edge", db.delete_edge(EdgeId(99)))])
}

fn node_has_edges() -> Vec<String> {
    on_graph(|db, a| vec![outcome("delete node", db.delete_node(a))])
}

// ---- indexes ----

const LABEL: LabelId = LabelId(0);
const PROP: PropKeyId = PropKeyId(0);

fn index_already_exists() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    db.create_index(LABEL, PROP).expect("first index");
    let second = outcome("create index", db.create_index(LABEL, PROP));
    vec![second, counts(&db)]
}

fn index_not_found() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let dropped = outcome("drop index", db.drop_index(LABEL, PROP));
    vec![dropped, counts(&db)]
}

fn index_job_not_found() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let ran = db.run_index_job_segment(IndexJobId(99), 1);
    vec![outcome("run job segment", ran), counts(&db)]
}

fn unencodable_indexed_value() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let node = db.create_node(vec![LABEL], PropMap::new()).expect("node");
    let job = db.create_index(LABEL, PROP).expect("index");
    let online = (0..16).any(|_| {
        let segment = db.run_index_job_segment(job, 16).expect("segment");
        matches!(segment, SegmentOutcome::Completed)
    });
    assert!(online, "the index did not come online");
    let set = db.set_node_prop(node, PROP, Value::List(Vec::new()));
    let refused = outcome("set property", set);
    let stored = db.node(node).expect("read").expect("node").props.len();
    vec![refused, format!("node properties={stored}"), counts(&db)]
}

fn second_scheduler() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let db = Arc::new(db);
    let first = IndexScheduler::spawn(Arc::clone(&db)).expect("spawn");
    let second = outcome("second spawn", IndexScheduler::spawn(Arc::clone(&db)));
    first.close();
    let third = outcome("spawn after close", IndexScheduler::spawn(Arc::clone(&db)));
    vec![second, third]
}

// ---- stored data ----

/// An index definition that points to no catalog row, which only a raw definition write leaves.
fn referential_corruption() -> Vec<String> {
    let (_sandbox, db) = fresh(WriteLimits::default());
    let w = db.begin_write().expect("begin");
    w.set_index_definition(LABEL, PROP, IndexId(1), Generation(1))
        .expect("write the definition");
    w.commit().expect("commit");
    let created = outcome("create index", db.create_index(LABEL, PROP));
    vec![created, counts(&db)]
}

// ---- proofs that the comparison is not vacuous ----

/// Replace `from` with `to` in the row's committed reference; the comparison must name that line.
fn assert_alteration_is_reported(row: &str, produced: &[String], from: &str, to: &str) {
    let row = reference::row("errors", row);
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, produced)
        .expect("unaltered reference passes");

    let at = fixture
        .lines
        .iter()
        .position(|l| l.contains(from))
        .expect("the reference holds the value to alter");
    fixture.lines[at] = fixture.lines[at].replace(from, to);
    fixture.reseal();

    match fixture.verify(row, None, produced) {
        Err(Refusal::Differs { line, .. }) => assert_eq!(line, at + 1),
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn an_altered_target_outcome_fails_the_comparison() {
    assert_alteration_is_reported(
        "create_over_database",
        &create_over_database(),
        "target unchanged",
        "target changed",
    );
}

#[test]
fn an_altered_error_code_fails_the_comparison() {
    assert_alteration_is_reported(
        "missing_node",
        &missing_node(),
        "code=NodeNotFound",
        "code=EdgeNotFound",
    );
}

#[test]
fn listing_matches_registry() {
    reference::assert_listing(
        TARGET,
        &[
            "an_altered_target_outcome_fails_the_comparison",
            "an_altered_error_code_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
