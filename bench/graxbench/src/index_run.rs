//! Drives index backfill and cleanup one segment at a time and records every step, through the
//! storage layer's public calls only.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use std::time::Instant;

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    Database, IndexJobId, IndexReadProduct, JobStatus, SegmentOutcome, StorageError,
};

mod engine;
mod limits;
mod mode;
mod observe;
mod readings;
mod settings;
mod space;
mod start;

#[doc(hidden)]
pub use engine::SHAPE_LIST;
pub use limits::Limits;
pub use mode::{Authorised, Mode};
use observe::Probe;
pub use settings::{Settings, Thresholds};

const SEGMENT_SIZE: u64 = 512;
const LOAD_BATCH: u64 = 10_000;
const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

/// How the indexed property's values repeat across the nodes.
#[derive(Clone, Copy, Debug)]
pub enum Values {
    Unique,
    Shared100,
    Shared1,
}

impl Values {
    fn name(self) -> &'static str {
        match self {
            Values::Unique => "unique",
            Values::Shared100 => "shared-100",
            Values::Shared1 => "shared-1",
        }
    }

    fn of(self, node: u64) -> i64 {
        let value = match self {
            Values::Unique => node,
            Values::Shared100 => node % 100,
            Values::Shared1 => 0,
        };
        value as i64
    }

    fn distinct(self, nodes: u64) -> u64 {
        match self {
            Values::Unique => nodes,
            Values::Shared100 => nodes.min(100),
            Values::Shared1 => nodes.min(1),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Fixture {
    pub nodes: u64,
    pub values: Values,
}

#[derive(Debug)]
pub enum RunError {
    Storage(StorageError),
    Record(io::Error),
    /// A segment that was not the last one made no progress, or progress went backwards.
    Stalled {
        step: u64,
    },
    /// The job was no longer in a state its segments act on.
    NoOp {
        step: u64,
    },
    /// The run was stopped at a step boundary, past the named limit.
    Stopped {
        limit: &'static str,
    },
    Check(String),
}

impl From<StorageError> for RunError {
    fn from(error: StorageError) -> Self {
        RunError::Storage(error)
    }
}

impl From<io::Error> for RunError {
    fn from(error: io::Error) -> Self {
        RunError::Record(error)
    }
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::Storage(error) => write!(f, "storage: {error}"),
            RunError::Record(error) => write!(f, "writing a record: {error}"),
            RunError::Stalled { step } => write!(f, "step {step} made no progress"),
            RunError::NoOp { step } => write!(f, "step {step} found nothing to act on"),
            RunError::Stopped { limit } => write!(f, "stopped at the {limit} limit"),
            RunError::Check(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for RunError {}

#[derive(Clone, Copy, Debug)]
pub struct Summary {
    /// Committed segments.
    pub segments: u64,
    /// From the create or drop call to the return of the completing segment call and its progress
    /// read.
    pub elapsed_us: u64,
}

/// Loads the fixture at `path`, which must not exist, then builds an index over it. `mode` says
/// whether the run measures. `prepare` runs
/// between the load and the timed operation. A file beside `path` with the extension `stop`,
/// holding a time in Unix milliseconds no earlier than the operation's start, stops the run.
pub fn backfill(
    path: &Path,
    fixture: Fixture,
    settings: &Settings,
    mode: Mode,
    out: &mut dyn Write,
    prepare: impl FnOnce(Database) -> Result<Database, RunError>,
) -> Result<(Database, Summary), RunError> {
    let mut out = mode.writer(out);
    conclude(&mut *out, Operation::Backfill, fixture, |out| {
        let admitted = mode.admit(Operation::Backfill.name(), fixture)?;
        let limits = admitted.limits;
        start::setup(out, Operation::Backfill.name(), fixture, settings, admitted)?;
        let db = create(path, settings, out)?;
        readings::line(out, &db, "open")?;
        load(&db, fixture)?;
        readings::line(out, &db, "loaded")?;
        let db = start::settle(prepare(db)?, path, settings, out, None)?;
        readings::line(out, &db, "settled")?;

        let (job, driven) = timed(&db, path, Operation::Backfill, limits, out, || {
            Ok(db.create_index(LABEL, PROP)?)
        })?;
        let index = definition(&db)?.ok_or_else(|| check("the new index has no definition"))?;

        expect_state(
            observe(&db, job, index, driven.covered)?,
            State {
                status: JobStatus::Online,
                defined: true,
                cataloged: true,
                entries: fixture.nodes,
                distinct: fixture.values.distinct(fixture.nodes),
                covered: fixture.nodes,
            },
        )?;
        start::close(db, path, "logs-after")?;
        let db = engine::open(path, settings)?;
        readings::line(out, &db, "end")?;
        Ok((db, driven.summary()))
    })
}

/// Builds an index on the empty database at `path`, which must not exist, loads the fixture into
/// it, then drops the index and drives the cleanup. `prepare` runs between the load and the timed
/// operation. The stop marker is as for [`backfill`].
pub fn cleanup(
    path: &Path,
    fixture: Fixture,
    settings: &Settings,
    mode: Mode,
    out: &mut dyn Write,
    prepare: impl FnOnce(Database) -> Result<Database, RunError>,
) -> Result<(Database, Summary), RunError> {
    cleanup_maintaining(
        path,
        fixture,
        settings,
        mode,
        out,
        prepare,
        engine::maintain,
    )
}

/// [`cleanup`] with the maintenance that follows the timed operation given by the caller.
fn cleanup_maintaining(
    path: &Path,
    fixture: Fixture,
    settings: &Settings,
    mode: Mode,
    out: &mut dyn Write,
    prepare: impl FnOnce(Database) -> Result<Database, RunError>,
    maintain: impl FnMut(&mut Database) -> Result<(String, serde_json::Value, bool), RunError>,
) -> Result<(Database, Summary), RunError> {
    let mut out = mode.writer(out);
    conclude(&mut *out, Operation::Cleanup, fixture, |out| {
        let admitted = mode.admit(Operation::Cleanup.name(), fixture)?;
        let limits = admitted.limits;
        start::setup(out, Operation::Cleanup.name(), fixture, settings, admitted)?;
        let db = create(path, settings, out)?;
        readings::line(out, &db, "open")?;
        build_on_empty(&db)?;
        load(&db, fixture)?;
        readings::line(out, &db, "loaded")?;
        let db = prepare(db)?;

        let index = definition(&db)?.ok_or_else(|| check("the loaded index has no definition"))?;
        let entries = db.snapshot_read()?.index_entry_count(index.0, index.1)?;
        if entries != fixture.nodes {
            return Err(check(format!(
                "{entries} index entries before the drop, expected {}",
                fixture.nodes
            )));
        }

        let db = start::settle(db, path, settings, out, Some("before_drop"))?;
        readings::line(out, &db, "settled")?;

        let (job, driven) = timed(&db, path, Operation::Cleanup, limits, out, || {
            Ok(db.drop_index(LABEL, PROP)?)
        })?;

        expect_state(
            observe(&db, job, index, driven.covered)?,
            State {
                status: JobStatus::Removed,
                defined: false,
                cataloged: false,
                entries: 0,
                distinct: 0,
                covered: fixture.nodes,
            },
        )?;
        expect_nodes_as_loaded(&db, fixture)?;
        let db = start::reclaim(db, path, settings, out, maintain)?;
        readings::line(out, &db, "end")?;
        Ok((db, driven.summary()))
    })
}

/// Creates the store and records what it reports of its settings.
fn create(path: &Path, settings: &Settings, out: &mut dyn Write) -> Result<Database, RunError> {
    let (db, observed) = engine::create(path, settings)?;
    write_line(
        out,
        serde_json::json!({"event": "in_force", "observed": observed}),
    )?;
    Ok(db)
}

fn timed(
    db: &Database,
    store: &Path,
    operation: Operation,
    limits: Limits,
    out: &mut dyn Write,
    begin: impl FnOnce() -> Result<IndexJobId, RunError>,
) -> Result<(IndexJobId, Driven), RunError> {
    let memory = Box::new(|| readings::memory(db));
    let mut probe = Probe::of(store, limits, memory);
    probe.start(out)?;
    let started = Instant::now();
    let result = begin().and_then(|job| {
        let boundary = |line| probe.boundary(line);
        let driven = drive_job(db, job, operation, out, started, boundary)?;
        Ok((job, driven))
    });
    // Written however the run ended; the run's own error comes first.
    let ended = write_line(out, probe.end(micros(started)));
    let done = result?;
    ended?;
    Ok(done)
}

#[derive(Clone, Copy)]
enum Operation {
    Backfill,
    Cleanup,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Operation::Backfill => "backfill",
            Operation::Cleanup => "cleanup",
        }
    }

    /// Entries covered so far, from the job's stored progress: backfill stores the last node id it
    /// passed (ids start at 0), cleanup the number of entries removed.
    fn covered(self, progress: Option<u64>) -> u64 {
        match self {
            Operation::Backfill => progress.map_or(0, |node| node + 1),
            Operation::Cleanup => progress.unwrap_or(0),
        }
    }
}

fn build_on_empty(db: &Database) -> Result<(), RunError> {
    let started = Instant::now();
    let job = db.create_index(LABEL, PROP)?;
    let index = definition(db)?.ok_or_else(|| check("the new index has no definition"))?;
    let mut out = io::sink();
    let unchecked = |line| (line, Ok(None));
    let driven = drive_job(db, job, Operation::Backfill, &mut out, started, unchecked)?;
    expect_state(
        observe(db, job, index, driven.covered)?,
        State {
            status: JobStatus::Online,
            defined: true,
            cataloged: true,
            entries: 0,
            distinct: 0,
            covered: 0,
        },
    )
}

fn load(db: &Database, fixture: Fixture) -> Result<(), RunError> {
    let mut next = 0;
    while next < fixture.nodes {
        let end = (next + LOAD_BATCH).min(fixture.nodes);
        let write = db.begin_write()?;
        for node in next..end {
            let props = BTreeMap::from([(PROP, Value::Int(fixture.values.of(node)))]);
            let id = write.create_node(vec![LABEL], props)?;
            if id != NodeId(node) {
                return Err(check(format!("node {node} was given id {}", id.0)));
            }
        }
        write.commit()?;
        next = end;
    }
    Ok(())
}

fn drive_job(
    db: &Database,
    job: IndexJobId,
    operation: Operation,
    out: &mut dyn Write,
    operation_started: Instant,
    boundary: impl FnMut(serde_json::Value) -> Boundary,
) -> Result<Driven, RunError> {
    let elapsed = || micros(operation_started);
    drive(out, elapsed, boundary, || {
        let started = Instant::now();
        let outcome = db.run_index_job_segment(job, SEGMENT_SIZE)?;
        let elapsed_us = micros(started);
        // The snapshot is dropped here, before the next segment is called.
        let covered = || -> Result<u64, RunError> {
            let record = db.snapshot_read()?.index_job(job.get())?;
            let record = record.ok_or_else(|| check("the job has no record"))?;
            Ok(operation.covered(record.progress))
        };
        Ok((outcome, covered(), elapsed_us))
    })
}

struct Driven {
    segments: u64,
    covered: u64,
    elapsed_us: u64,
}

impl Driven {
    fn summary(&self) -> Summary {
        Summary {
            segments: self.segments,
            elapsed_us: self.elapsed_us,
        }
    }
}

fn drive(
    out: &mut dyn Write,
    elapsed: impl Fn() -> u64,
    mut boundary: impl FnMut(serde_json::Value) -> Boundary,
    mut step: impl FnMut() -> Result<Segment, RunError>,
) -> Result<Driven, RunError> {
    let mut segments = 0;
    let mut covered = 0;
    loop {
        let number = segments + 1;
        let (outcome, total, elapsed_us) = step()?;
        // Read before any record is written, so that a slow flush is not counted.
        let operation_us = elapsed();
        let total = match total {
            Ok(total) => total,
            Err(error) => {
                let (line, _) = boundary(serde_json::json!({"event": "unconfirmed_step",
                    "step": number, "elapsed_us": elapsed_us, "operation_us": operation_us}));
                write_line(out, line)?;
                return Err(error);
            }
        };
        let outcome = match outcome {
            SegmentOutcome::Progressed => "progressed",
            SegmentOutcome::Completed => "completed",
            SegmentOutcome::NoOp => return Err(RunError::NoOp { step: number }),
        };
        let size = total
            .checked_sub(covered)
            .filter(|&size| size > 0 || outcome == "completed")
            .ok_or(RunError::Stalled { step: number })?;
        let (line, stop) = boundary(serde_json::json!({
            "event": "step",
            "step": number,
            "size": size,
            "covered": total,
            "outcome": outcome,
            "elapsed_us": elapsed_us,
            "operation_us": operation_us,
        }));
        write_line(out, line)?;
        let stop = stop?;
        segments = number;
        covered = total;
        if outcome == "completed" {
            return Ok(Driven {
                segments,
                covered,
                elapsed_us: operation_us,
            });
        }
        if let Some(limit) = stop {
            return Err(RunError::Stopped { limit });
        }
    }
}

type Index = (u32, u32);
/// A segment's outcome, the entries covered after it if they could be read, and its duration.
type Segment = (SegmentOutcome, Result<u64, RunError>, u64);
/// A step record as it is to be written, and the limit the run stops at, if any.
type Boundary = (serde_json::Value, Result<Option<&'static str>, RunError>);

fn definition(db: &Database) -> Result<Option<Index>, RunError> {
    let found = db
        .snapshot_read()?
        .index_definition(LABEL.get(), PROP.get())?;
    Ok(found.map(|(index, generation)| (index.get(), generation.get())))
}

#[derive(Debug, PartialEq)]
struct State {
    status: JobStatus,
    defined: bool,
    cataloged: bool,
    entries: u64,
    distinct: u64,
    covered: u64,
}

fn observe(db: &Database, job: IndexJobId, index: Index, covered: u64) -> Result<State, RunError> {
    let read = db.snapshot_read()?;
    let record = read
        .index_job(job.get())?
        .ok_or_else(|| check("the job has no record"))?;
    Ok(State {
        status: record.status,
        defined: read.index_definition(LABEL.get(), PROP.get())?.is_some(),
        cataloged: read.index_catalog(index.0, index.1)?.is_some(),
        entries: read.index_entry_count(index.0, index.1)?,
        distinct: read.index_distinct_count(index.0, index.1)?,
        covered,
    })
}

// A completed outcome alone is not success: a failed backfill reports it too.
fn expect_state(found: State, expected: State) -> Result<(), RunError> {
    if found == expected {
        return Ok(());
    }
    Err(check(format!(
        "wrong end state: found {found:?}, expected {expected:?}"
    )))
}

fn expect_nodes_as_loaded(db: &Database, fixture: Fixture) -> Result<(), RunError> {
    let read = db.snapshot_read()?;
    let count = read.node_count()?;
    if count != fixture.nodes {
        return Err(check(format!("{count} nodes, expected {}", fixture.nodes)));
    }
    for node in 0..fixture.nodes {
        let expected = fixture.values.of(node);
        let as_loaded = read
            .node(NodeId(node), db.database_id())?
            .is_some_and(|found| {
                found.labels == [LABEL]
                    && found.props.len() == 1
                    && matches!(found.props.get(&PROP), Some(&Value::Int(v)) if v == expected)
            });
        if !as_loaded {
            return Err(check(format!("node {node} is not as it was loaded")));
        }
    }
    Ok(())
}

/// Writes the record's last line: completed, stopped at a limit, or failed.
fn conclude(
    out: &mut dyn Write,
    operation: Operation,
    fixture: Fixture,
    run: impl FnOnce(&mut dyn Write) -> Result<(Database, Summary), RunError>,
) -> Result<(Database, Summary), RunError> {
    let result = run(out);
    let mut line = serde_json::json!({
        "event": "summary",
        "operation": operation.name(),
        "nodes": fixture.nodes,
        "values": fixture.values.name(),
    });
    match &result {
        Ok((_, summary)) => {
            line["status"] = "completed".into();
            line["segments"] = summary.segments.into();
            line["elapsed_us"] = summary.elapsed_us.into();
        }
        Err(RunError::Stopped { limit }) => {
            line["status"] = "stopped".into();
            line["limit"] = (*limit).into();
        }
        Err(error) => {
            line["status"] = "failed".into();
            line["reason"] = error.to_string().into();
        }
    }
    let written = write_line(out, line);
    let done = result?;
    written?;
    Ok(done)
}

// Flushed line by line so that a run cut off part way keeps what it had recorded.
fn write_line(out: &mut dyn Write, mut line: serde_json::Value) -> Result<(), RunError> {
    line["storage_engine"] = engine::NAME.into();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

fn micros(since: Instant) -> u64 {
    since.elapsed().as_micros() as u64
}

fn check(reason: impl Into<String>) -> RunError {
    RunError::Check(reason.into())
}

#[cfg(test)]
mod tests {
    use super::engine::tests::{observed_settings, supplied_settings};
    use super::settings::tests::SETTINGS;
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use serde_json::json;
    use std::cell::Cell;
    use std::collections::BTreeSet;

    type Driver = fn(
        &Path,
        Fixture,
        &mut dyn Write,
        fn(Database) -> Result<Database, RunError>,
    ) -> Result<(Database, Summary), RunError>;

    const ROOMY: Limits = Limits {
        step_us: u64::MAX,
        operation_us: u64::MAX,
        resident_bytes: u64::MAX,
        folder_bytes: u64::MAX,
    };
    fn measured(operation: &str, fixture: Fixture, limits: Limits) -> Mode {
        Mode::Measure(Authorised::for_test(operation, fixture), limits)
    }

    const BACKFILL: Driver = |path, fixture, out, p| {
        let mode = measured("backfill", fixture, ROOMY);
        backfill(path, fixture, &SETTINGS, mode, out, p)
    };
    const CLEANUP: Driver = |path, fixture, out, p| {
        let mode = measured("cleanup", fixture, ROOMY);
        cleanup(path, fixture, &SETTINGS, mode, out, p)
    };
    const AS_LOADED: fn(Database) -> Result<Database, RunError> = Ok;

    #[derive(Default)]
    struct Lines {
        bytes: Vec<u8>,
        flushes: usize,
        /// Where the timed operation's logs are copied.
        saved: std::path::PathBuf,
    }

    impl Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            // The logs are saved before the store is opened again, so by this line.
            let last = std::str::from_utf8(&self.bytes).unwrap().lines().last();
            if last.is_some_and(|line| line.contains("after_cleanup")) {
                engine::assert_logs_saved(&self.saved);
            }
            Ok(())
        }
    }

    impl Lines {
        fn all(&self) -> Vec<serde_json::Value> {
            std::str::from_utf8(&self.bytes)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        }

        fn records(&self) -> Vec<serde_json::Value> {
            self.all()
                .into_iter()
                .filter(|record| record["event"] == "step" || record["status"] == "completed")
                .map(|mut record| {
                    let fields = record.as_object_mut().unwrap();
                    assert_eq!(fields.remove("storage_engine"), Some(json!(engine::NAME)));
                    for field in [
                        "at_ms",
                        "started_ms",
                        "operation_us",
                        "resident",
                        "folder",
                        "memory",
                    ] {
                        fields.remove(field);
                    }
                    let elapsed = fields.remove("elapsed_us");
                    assert!(elapsed.is_some_and(|value| value.is_u64()), "{record}");
                    record
                })
                .collect()
        }
    }

    fn step(number: u64, size: u64, covered: u64, outcome: &str) -> serde_json::Value {
        json!({"event": "step", "step": number, "size": size, "covered": covered, "outcome": outcome})
    }

    type Ran = Result<(Summary, Option<(u64, u64)>), RunError>;

    fn run(
        driver: Driver,
        nodes: u64,
        values: Values,
        prepare: fn(Database) -> Result<Database, RunError>,
    ) -> (Ran, Lines) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("index-run").unwrap());
        let mut lines = Lines::default();
        let mut summary = None;
        let opened = OwnedTemporaryDatabase::create(&authority, |path| {
            lines.saved = path.with_extension("logs-after");
            let done = driver(path, Fixture { nodes, values }, &mut lines, prepare);
            let [before, after] = ["logs-before", "logs-after"].map(|s| path.with_extension(s));
            if done.is_ok() {
                engine::assert_logs(&before, &after);
            }
            let _ = std::fs::remove_dir_all(before);
            let _ = std::fs::remove_dir_all(after);
            let (db, done) = done?;
            summary = Some(done);
            Ok::<_, RunError>(db)
        });
        let result = match opened {
            Ok(owned) => {
                // The entry and distinct counts of the index, if one is still defined.
                let db = owned.handle();
                let counts = definition(db).unwrap().map(|(index, generation)| {
                    let read = db.snapshot_read().unwrap();
                    (
                        read.index_entry_count(index, generation).unwrap(),
                        read.index_distinct_count(index, generation).unwrap(),
                    )
                });
                owned.close().unwrap();
                Ok((summary.unwrap(), counts))
            }
            Err(error) => match error {
                grax_testkit::TemporaryConstructionError::ConstructorFailed { source, .. } => {
                    Err(source)
                }
                other => panic!("temporary database: {other}"),
            },
        };
        (result, lines)
    }

    fn assert_records(
        driver: Driver,
        operation: &str,
        nodes: u64,
        values: (Values, &str, u64),
        sizes: &[u64],
    ) {
        let (result, lines) = run(driver, nodes, values.0, AS_LOADED);
        let (summary, counts) = result.unwrap();
        let built = (operation == "backfill").then_some((nodes, values.2));
        assert_eq!(counts, built);

        let mut covered = 0;
        let mut expected = Vec::new();
        for (at, &size) in sizes.iter().enumerate() {
            covered += size;
            let last = at + 1 == sizes.len();
            let outcome = if last { "completed" } else { "progressed" };
            expected.push(step(at as u64 + 1, size, covered, outcome));
        }
        assert_eq!(covered, nodes);
        expected.push(json!({
            "event": "summary",
            "operation": operation,
            "nodes": nodes,
            "values": values.1,
            "segments": sizes.len(),
            "status": "completed",
        }));
        assert_eq!(lines.records(), expected);
        let all = lines.all();
        assert_eq!(lines.flushes, all.len());
        assert_eq!(all[0]["event"], "setup");
        assert_eq!(all[0]["settings"], supplied_settings());
        assert_eq!(all[1]["event"], "in_force");
        assert_eq!(all[1]["observed"], observed_settings());
        assert!(all
            .iter()
            .all(|line| line["storage_engine"] == engine::NAME));
        assert_order(&all, operation);
        assert_eq!(all[0]["mode"], "measure");
        assert_eq!(all[0]["repetition"], 2);
        assert_memory(&all, operation);
        let stamped =
            |line: &&serde_json::Value| line["at_ms"].is_u64() && !line["resident"].is_null();
        let timed: Vec<_> = all.iter().filter(stamped).collect();
        assert_eq!(timed.len(), sizes.len() + 2);
        assert!(timed[1..]
            .iter()
            .all(|line| line["started_ms"] == timed[1]["started_ms"]
                && line["started_ms"].as_u64() >= timed[0]["at_ms"].as_u64()));
        for (line, event) in [(0, "operation_start"), (sizes.len() + 1, "operation_end")] {
            assert_eq!(timed[line]["event"], event);
            assert!(timed[line]["folder"].as_u64() > Some(0));
        }
        assert_eq!(summary.segments, sizes.len() as u64);
    }

    /// A cleanup is sized before its drop, after it and after the maintenance that follows.
    fn assert_order(all: &[serde_json::Value], operation: &str) {
        let mut order: Vec<String> = all
            .iter()
            .map(|line| {
                let event = line["event"].as_str().unwrap();
                match line["at"].as_str() {
                    Some(at) => format!("{event} {at}"),
                    None => event.to_owned(),
                }
            })
            .collect();
        // Runs of one kind of line are one entry; their number varies.
        order.dedup();
        let expected: &[&str] = match operation {
            "cleanup" => &[
                "setup",
                "in_force",
                "memory open",
                "memory loaded",
                "maintain",
                "space before_drop",
                "memory settled",
                "operation_start",
                "step",
                "operation_end",
                "space after_cleanup",
                "maintain",
                "memory maintained",
                "space after_maintenance",
                "memory end",
                "summary",
            ],
            _ => &[
                "setup",
                "in_force",
                "memory open",
                "memory loaded",
                "maintain",
                "memory settled",
                "operation_start",
                "step",
                "operation_end",
                "memory end",
                "summary",
            ],
        };
        assert_eq!(order, expected);
        let sized: Vec<_> = all.iter().filter(|line| line["event"] == "space").collect();
        assert_eq!(sized.len(), if operation == "cleanup" { 3 } else { 0 });
        for line in &sized {
            let files = line["files"].as_object().unwrap();
            assert!(
                files.values().any(|bytes| bytes.as_u64() > Some(0)),
                "{line}"
            );
            let last = line["at"] == "after_maintenance";
            assert_eq!(line.get("fixed_point"), last.then_some(&json!(true)));
        }
    }

    #[test]
    fn maintenance_that_never_settles_after_a_cleanup_is_reported_and_fails_nothing() {
        const NEVER: Driver = |path, fixture, out, p| {
            let mode = measured("cleanup", fixture, ROOMY);
            cleanup_maintaining(path, fixture, &SETTINGS, mode, out, p, |_| {
                Ok(("unsettled".into(), json!(0), false))
            })
        };
        let (result, lines) = run(NEVER, 600, Values::Unique, AS_LOADED);
        assert_eq!(result.unwrap().0.segments, 2);
        let all = lines.all();
        assert_eq!(all.last().unwrap()["status"], "completed");
        assert_eq!(
            all.iter().filter(|line| line["end"] == "unsettled").count(),
            4
        );
        let sized = all.iter().rfind(|line| line["event"] == "space").unwrap();
        assert_eq!(
            (&sized["at"], &sized["fixed_point"]),
            (&json!("after_maintenance"), &json!(false))
        );
    }

    /// Every memory line and every reading of the timed interval holds every field.
    fn assert_memory(all: &[serde_json::Value], operation: &str) {
        let lines = all.iter().filter(|line| line["event"] == "memory");
        let kept = if operation == "cleanup" { 5 } else { 4 };
        assert_eq!(lines.clone().count(), kept);
        let timed = all.iter().filter(|line| {
            let event = line["event"].as_str();
            matches!(event, Some("operation_start" | "operation_end"))
        });
        for line in lines.chain(timed) {
            engine::assert_readings(&line["memory"]["engine"]);
            for name in ["resident_anonymous", "resident_file"] {
                let reading = &line["memory"][name];
                assert!(reading.is_u64() || reading == "unread", "{line}");
                assert_eq!(reading.is_u64(), cfg!(target_os = "linux"), "{line}");
            }
            assert_eq!(line["memory"]["governed_ceiling"], 805_306_368, "{line}");
            assert!(
                line["memory"]["governed_in_use"].as_u64() > Some(0),
                "{line}"
            );
        }
    }

    /// The names of the numbers under `value`, leaving out the settings.
    fn numbered(value: &serde_json::Value, name: &str, found: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Number(_) => {
                found.insert(name.to_owned());
            }
            serde_json::Value::Object(fields) => {
                for (name, field) in fields.iter().filter(|(name, _)| *name != "settings") {
                    numbered(field, name, found);
                }
            }
            serde_json::Value::Array(items) => {
                items.iter().for_each(|item| numbered(item, name, found));
            }
            _ => {}
        }
    }

    /// Each line's event and field names, without the readings the pace of a run decides.
    fn fields(all: &[serde_json::Value]) -> Vec<(String, Vec<String>)> {
        all.iter()
            .map(|line| {
                let names = line.as_object().unwrap().keys();
                let names = names.filter(|name| match name.as_str() {
                    "memory" => line["event"] == "memory",
                    "folder" => line["event"] != "step",
                    _ => true,
                });
                (line["event"].to_string(), names.cloned().collect())
            })
            .collect()
    }

    #[test]
    fn a_check_writes_the_same_lines_without_a_figure() {
        const CHECKS: [(Driver, Driver); 2] = [
            (BACKFILL, |path, fixture, out, p| {
                backfill(path, fixture, &SETTINGS, Mode::Check, out, p)
            }),
            (CLEANUP, |path, fixture, out, p| {
                cleanup(path, fixture, &SETTINGS, Mode::Check, out, p)
            }),
        ];
        for (measuring, checking) in CHECKS {
            let (result, measured) = run(measuring, 600, Values::Unique, AS_LOADED);
            result.unwrap();
            let (result, checked) = run(checking, 600, Values::Unique, AS_LOADED);
            assert_eq!(result.unwrap().0.segments, 2);
            let all = checked.all();
            assert_eq!(all[0]["mode"], "check");
            assert!(all[0]["repetition"].is_null());
            assert_eq!(all.last().unwrap()["status"], "completed");
            assert_eq!(fields(&all), fields(&measured.all()));
            let mut found = BTreeSet::new();
            for line in all.iter().filter(|line| line["event"] != "in_force") {
                numbered(line, "", &mut found);
                assert!(line["files"].is_null(), "{line}");
            }
            let counts = [
                "step",
                "size",
                "covered",
                "segments",
                "nodes",
                "segment_size",
                "run",
                "cpus",
            ];
            assert!(found.contains("covered"), "{found:?}");
            assert!(
                found.iter().all(|name| counts.contains(&name.as_str())),
                "{found:?}"
            );
            assert_eq!(all[1]["observed"], observed_settings());
        }
    }

    #[test]
    fn a_run_without_leave_for_it_makes_no_store() {
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-refused").unwrap();
        let path = reserved.path().to_owned();
        let fixture = Fixture {
            nodes: 600,
            values: Values::Unique,
        };
        let other = Fixture {
            nodes: 601,
            ..fixture
        };
        let shared = Fixture {
            values: Values::Shared1,
            ..fixture
        };
        let large = Fixture {
            nodes: 10_001,
            ..fixture
        };
        for (fixture, mode, reason) in [
            (fixture, measured("cleanup", fixture, ROOMY), "another run"),
            (fixture, measured("backfill", other, ROOMY), "another run"),
            (fixture, measured("backfill", shared, ROOMY), "another run"),
            (large, Mode::Check, "at most 10000"),
        ] {
            let mut lines = Lines::default();
            let ran = backfill(&path, fixture, &SETTINGS, mode, &mut lines, Ok);
            let error = ran.map(drop).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
            assert!(!path.exists());
            assert_eq!(lines.all().last().unwrap()["status"], "failed");
        }
        reserved.cleanup().unwrap();
    }

    fn assert_every_kind(driver: Driver, operation: &str) {
        for values in [
            (Values::Unique, "unique", 2_500),
            (Values::Shared100, "shared-100", 100),
            (Values::Shared1, "shared-1", 1),
        ] {
            assert_records(driver, operation, 2_500, values, &[512, 512, 512, 512, 452]);
        }
    }

    #[test]
    fn backfill_records_every_segment_for_each_value_kind() {
        assert_every_kind(BACKFILL, "backfill");
    }

    #[test]
    fn cleanup_records_every_segment_for_each_value_kind() {
        assert_every_kind(CLEANUP, "cleanup");
    }

    #[test]
    fn a_fixture_of_whole_segments_and_an_empty_one() {
        for (driver, operation) in [(BACKFILL, "backfill"), (CLEANUP, "cleanup")] {
            let whole = (Values::Unique, "unique", 1_024);
            assert_records(driver, operation, 1_024, whole, &[512, 512]);
            let empty = (Values::Unique, "unique", 0);
            assert_records(driver, operation, 0, empty, &[0]);
        }
    }

    fn failure(
        driver: Driver,
        prepare: fn(Database) -> Result<Database, RunError>,
    ) -> (String, Lines) {
        let (result, lines) = run(driver, 600, Values::Unique, prepare);
        let error = result.unwrap_err().to_string();
        let last = lines.all().pop().unwrap();
        assert_eq!(last["status"], "failed");
        assert_eq!(last["reason"], error.as_str());
        (error, lines)
    }

    fn assert_steps_but_no_summary(lines: &Lines) {
        let records = lines.records();
        assert!(!records.is_empty());
        assert!(records.iter().all(|record| record["event"] == "step"));
    }

    #[test]
    fn a_backfill_that_completes_as_failed_is_a_failure() {
        let (error, lines) = failure(BACKFILL, |db| {
            let bad = BTreeMap::from([(PROP, Value::Map(BTreeMap::new()))]);
            db.create_node(vec![LABEL], bad)?;
            Ok(db)
        });
        assert!(error.contains("found State { status: Failed"), "{error}");
        assert_steps_but_no_summary(&lines);
    }

    #[test]
    fn a_backfill_over_other_data_than_the_fixture_is_a_failure() {
        let (error, lines) = failure(BACKFILL, |db| {
            db.create_node(vec![LABEL], BTreeMap::from([(PROP, Value::Int(-1))]))?;
            Ok(db)
        });
        assert!(error.contains("found State { status: Online"), "{error}");
        assert!(
            error.contains("entries: 601, distinct: 601, covered: 601"),
            "{error}"
        );
        assert_steps_but_no_summary(&lines);

        let (error, _) = failure(BACKFILL, |db| {
            let write = db.begin_write()?;
            write.set_node_prop(NodeId(1), PROP, Value::Int(0))?;
            write.commit()?;
            Ok(db)
        });
        assert!(
            error.contains("entries: 600, distinct: 599, covered: 600"),
            "{error}"
        );
    }

    #[test]
    fn a_cleanup_without_a_full_index_does_not_start() {
        let (error, lines) = failure(CLEANUP, |db| {
            db.delete_node(NodeId(7))?;
            Ok(db)
        });
        assert_eq!(error, "599 index entries before the drop, expected 600");
        assert!(lines.records().is_empty());
    }

    #[test]
    fn a_cleanup_that_leaves_a_node_changed_is_a_failure() {
        let (error, lines) = failure(CLEANUP, |db| {
            let write = db.begin_write()?;
            write.set_node_prop(NodeId(599), PROP, Value::Int(-1))?;
            write.commit()?;
            Ok(db)
        });
        assert_eq!(error, "node 599 is not as it was loaded");
        assert_steps_but_no_summary(&lines);
    }

    #[test]
    fn a_cleanup_that_leaves_an_extra_node_is_a_failure() {
        let (error, lines) = failure(CLEANUP, |db| {
            db.create_node(Vec::new(), BTreeMap::new())?;
            Ok(db)
        });
        assert_eq!(error, "601 nodes, expected 600");
        assert_steps_but_no_summary(&lines);
    }

    #[test]
    fn a_run_that_does_not_complete_says_why_and_ends_the_timed_interval_if_it_began() {
        let full = Limits {
            folder_bytes: 0,
            ..ROOMY
        };
        let slow = Limits {
            operation_us: 0,
            ..ROOMY
        };
        for (marker, limits, status, timed_lines) in [
            (None, slow, "stopped", 3),
            (Some("soon"), ROOMY, "failed", 3),
            (None, full, "failed", 1),
        ] {
            let mut reserved = TemporaryDatabaseTarget::reserve("index-run-stop").unwrap();
            let path = reserved.path().to_owned();
            if let Some(text) = marker {
                std::fs::write(path.with_extension("stop"), text).unwrap();
            }
            let fixture = Fixture {
                nodes: 600,
                values: Values::Unique,
            };
            let mut lines = Lines::default();
            let mode = measured("backfill", fixture, limits);
            assert!(backfill(&path, fixture, &SETTINGS, mode, &mut lines, Ok).is_err());
            let all = lines.all();
            assert_eq!(all.last().unwrap()["status"], status);
            // The start, the one step taken and the end.
            let stamped = all.iter().filter(|line| !line["resident"].is_null());
            assert_eq!(stamped.count(), timed_lines, "{all:?}");
            let ended = all[all.len() - 2]["event"] == "operation_end";
            assert_eq!(ended, timed_lines == 3);
            let _ = std::fs::remove_file(path.with_extension("stop"));
            let _ = std::fs::remove_dir_all(path.with_extension("logs-before"));
            let _ = std::fs::remove_dir_all(&path);
            reserved.cleanup().unwrap();
        }
    }

    #[test]
    fn loading_refuses_a_database_that_does_not_number_nodes_from_zero() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-run-ids").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.create_node(Vec::new(), BTreeMap::new()).unwrap();
        let fixture = Fixture {
            nodes: 3,
            values: Values::Unique,
        };
        let error = load(db, fixture).unwrap_err().to_string();
        assert_eq!(error, "node 0 was given id 1");
        owned.close().unwrap();
    }

    #[test]
    fn an_index_that_does_not_come_online_stops_the_cleanup_before_loading() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-run-online").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let (db, store) = (owned.handle(), authority.path().unwrap());
        let bad = BTreeMap::from([(PROP, Value::Map(BTreeMap::new()))]);
        db.create_node(vec![LABEL], bad).unwrap();
        let mut out = Vec::new();
        let operation = Operation::Cleanup;
        let begun = timed(db, &store, operation, ROOMY, &mut out, || Err(check("")));
        assert!(begun.is_err() && String::from_utf8(out).unwrap().contains("operation_start"));
        let error = build_on_empty(db).unwrap_err().to_string();
        assert!(error.contains("found State { status: Failed"), "{error}");
        owned.close().unwrap();
    }

    pub(super) struct SlowFlush<'a>(pub(super) &'a Cell<u64>, pub(super) Vec<u8>);

    impl Write for SlowFlush<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.1.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.set(self.0.get() + 200);
            Ok(())
        }
    }

    #[test]
    fn elapsed_time_ends_before_the_completing_record_is_written() {
        let clock = Cell::new(0);
        let mut answers = [SegmentOutcome::Progressed, SegmentOutcome::Completed].into_iter();
        let mut total = 0;
        let driven = drive(
            &mut SlowFlush(&clock, Vec::new()),
            || clock.get(),
            |line| {
                clock.set(clock.get() + 100);
                (line, Ok(None))
            },
            || {
                clock.set(clock.get() + 10);
                total += 512;
                Ok((answers.next().ok_or_else(|| check("ran on"))?, Ok(total), 0))
            },
        )
        .unwrap();
        // Two segments of 10 and the first boundary and record; nothing of the second's.
        assert_eq!(driven.elapsed_us, 320);
    }

    fn driven(answers: &[(SegmentOutcome, u64)]) -> Result<(u64, u64), RunError> {
        let mut answers = answers.iter();
        // Running out of answers ends the loop, so a missed stop cannot hang.
        let step = || {
            let &(outcome, total) = answers.next().ok_or_else(|| check("ran on"))?;
            Ok((outcome, Ok(total), 0))
        };
        drive(&mut io::sink(), || 0, |line| (line, Ok(None)), step)
            .map(|done| (done.segments, done.covered))
    }

    #[test]
    fn a_step_without_progress_before_the_last_is_an_error() {
        use SegmentOutcome::{Completed, NoOp, Progressed};
        assert!(matches!(
            driven(&[(Progressed, 512), (Progressed, 512), (Completed, 600)]),
            Err(RunError::Stalled { step: 2 })
        ));
        assert!(matches!(
            driven(&[(Progressed, 0), (Completed, 600)]),
            Err(RunError::Stalled { step: 1 })
        ));
        assert!(matches!(
            driven(&[(Progressed, 512), (Completed, 511)]),
            Err(RunError::Stalled { step: 2 })
        ));
        assert!(matches!(
            driven(&[(Progressed, 512), (NoOp, 512)]),
            Err(RunError::NoOp { step: 2 })
        ));
        assert_eq!(
            driven(&[(Progressed, 512), (Completed, 512)]).unwrap(),
            (2, 512)
        );
    }
}
