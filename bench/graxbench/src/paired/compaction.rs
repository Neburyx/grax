//! The compaction step that follows a measured run, in a process of its own: the closed store is
//! opened, maintained, waited on until quiet and closed, and the bytes of that are recorded in a
//! second record, tied to the run's by its hash. The run's own record is not touched.

use std::{fs, io, os::unix::fs::MetadataExt, path::Path};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    disk,
    drive::Source,
    engine_log,
    gate::{Mode, Run},
    identity::{is_sha256, sha256_hex, Host},
    observe::{cgroup, field, Sources},
    quiesce::{self, RULE},
    record::{
        named, publish, publishable, require_figures, require_quiescence, Build, Figure, Figures,
        Record, RunMode,
    },
    settings::SettingRecord,
    Outcome,
};
use crate::arm;

/// The RocksDB tables that the run's last open made, which lie outside both byte windows. A lower
/// bound: where the close of that open cancelled a compaction, what it wrote of an output it did
/// not finish has no size in the log.
const UNSAMPLED: &str = "unsampled_reopen_table_bytes";
const BYTE_WINDOW: &str = "from before the store is opened to after it is closed, with a full \
     maintenance and a wait for a quiet engine between; writeback is not waited for, so the \
     device's counters can lack the last writes and hold some of the run's; \
     unsampled_reopen_table_bytes is a lower bound, which can omit the bytes of an output that a \
     compaction left unfinished when that open was closed";

/// Every file under the store by name, inode, length and modification time. No content is read.
/// A link is refused, at the root and below it: what it leads to could change under one mark.
pub fn store_mark(store: &Path) -> io::Result<String> {
    fn walk(root: &Path, path: &Path, lines: &mut Vec<String>) -> io::Result<()> {
        let held = fs::symlink_metadata(path)?;
        if held.is_symlink() {
            let link = format!("{}: a link, which no mark can be made of", path.display());
            return Err(io::Error::other(link));
        }
        if held.is_dir() {
            for entry in fs::read_dir(path)? {
                walk(root, &entry?.path(), lines)?;
            }
        } else {
            lines.push(format!(
                "{:?} {} {} {}.{:09}\n",
                path.strip_prefix(root).unwrap_or(path),
                held.ino(),
                held.len(),
                held.mtime(),
                held.mtime_nsec(),
            ));
        }
        Ok(())
    }
    let mut lines = Vec::new();
    walk(store, store, &mut lines)?;
    lines.sort_unstable();
    Ok(sha256_hex(lines.concat().as_bytes()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    DiskFull,
    OutOfMemory,
    Other,
}

/// How the step ended. A step that did not complete has no figure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum End {
    Completed,
    Failed {
        stage: String,
        cause: Cause,
        error: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionRecord {
    pub version: u32,
    pub mode: RunMode,
    /// The hash of the run's published record.
    pub run_record_sha256: String,
    /// The mark the store was found with, which is the run's.
    pub store_mark: String,
    pub scope: String,
    pub repetition: u32,
    pub session: String,
    pub cell: Value,
    pub build: Build,
    pub binary_sha256: String,
    pub driver_source_sha256: Option<String>,
    pub host: Option<Host>,
    pub settings: Vec<SettingRecord>,
    pub end: End,
    pub quiescence: Option<String>,
    pub byte_window: Option<String>,
    pub engine_log_sha256: Option<String>,
    pub figures: Figures,
}

/// The names a completed measured step holds.
fn names() -> impl Iterator<Item = &'static str> {
    let bytes =
        disk::names().filter(|name| !name.starts_with("close_") && !name.ends_with("thousandths"));
    bytes
        .filter(|name| *name != "applied_edges")
        .chain([UNSAMPLED])
        .chain(quiesce::FIGURES)
}

impl CompactionRecord {
    pub fn check(&self) -> Result<(), String> {
        let rules = |holds: bool, reason: &str| match holds {
            true => Ok(()),
            false => Err(format!("not a compaction record: {reason}")),
        };
        rules(self.version == 1, "another schema version")?;
        rules(
            self.cell["input"].get("fixture").is_none(),
            "a fixture run has no compaction step",
        )?;
        rules(
            is_sha256(&self.run_record_sha256) && is_sha256(&self.store_mark),
            "not tied to a run",
        )?;
        rules(self.cell["disk_waits"] == true, "a run without disk waits")?;
        named(&self.build.engine)?;
        let measured = self.mode == RunMode::Measure && self.end == End::Completed;
        if let End::Failed { stage, error, .. } = &self.end {
            rules(!stage.is_empty() && !error.is_empty(), "no error")?;
        }
        if !measured {
            return rules(self.figures.is_empty(), "figures of no measured step");
        }
        let rocksdb = self.build.engine == "rocksdb";
        require_figures(&self.figures, &names().collect::<Vec<_>>())?;
        require_quiescence(&self.figures, &self.build.engine)?;
        rules(self.host.is_some(), "no host identity")?;
        rules(
            self.quiescence.is_some() && self.byte_window.is_some(),
            "no statement of quiescence or of the byte window",
        )?;
        rules(
            rocksdb == self.engine_log_sha256.as_deref().is_some_and(is_sha256),
            "the engine's log is not kept, or one is named for an engine with none",
        )?;
        rules(
            !rocksdb
                || disk::adds_up(&self.figures)
                    && matches!(self.figures.get(UNSAMPLED), Some(Figure::Measured { .. })),
            "the engine's bytes are not all there or do not add up",
        )
    }

    pub fn write(&self) -> Outcome<String> {
        self.check()?;
        Ok(serde_json::to_string(self)? + "\n")
    }
}

/// What the process knows of itself.
pub struct Process<'a> {
    /// The commit the program was built from.
    pub commit: Option<&'a str>,
    pub host: Option<Host>,
}

/// Refuses, before the store is opened, whatever is not the step of the run that `record` tells of.
fn refusals(
    store: &Path,
    run: &Run,
    record: &Record,
    mode: &Mode,
    process: &Process<'_>,
) -> Outcome<String> {
    let measuring = matches!(mode, Mode::Measure(_));
    let refused = |reason: &str| Err(format!("no compaction step: {reason}").into());
    let input = &run.cell.input;
    if matches!(input, Source::Fixture(_)) || record.fixture_end.is_some() {
        return refused("a fixture run has none, and this is a fixture run's record");
    }
    if (record.mode == RunMode::Measure) != measuring {
        return refused("the run's record is of the other mode");
    }
    if !run.cell.disk_waits {
        return refused("the run is without disk waits");
    }
    let build = &record.build;
    if build.engine != arm::ARM
        || build.commit.as_deref() != process.commit
        || build.debug != cfg!(debug_assertions)
        || record.binary_sha256 != run.binary_sha256
        || record.driver_source_sha256 != run.supplied.driver_source_sha256
    {
        return refused("the run was made by another program");
    }
    let session = record.base_check.as_ref().map(|check| &check.session);
    if record.cell != serde_json::to_value(&run.cell)?
        || record.scope != run.scope
        || record.repetition != run.repetition
        || session != Some(&run.session)
    {
        return refused("the record is of another run");
    }
    if measuring && record.host != process.host {
        return refused("the run was on another machine or boot");
    }
    let mark = store_mark(store)?;
    if record.store_mark.as_ref() != Some(&mark) {
        return refused("the store is not as the run left it");
    }
    Ok(mark)
}

/// What the cause of a failure is, by what the error says and by what the engine's log and the
/// cgroup's counts say beside it.
fn cause(error: &str, log: &str, killed: bool) -> Cause {
    let said = [error, log].join("\n").to_lowercase();
    let says = |words: &[&str]| words.iter().any(|word| said.contains(word));
    if says(&["no space left", "os error 28"]) {
        Cause::DiskFull
    } else if killed || says(&["out of memory", "cannot allocate memory", "os error 12"]) {
        Cause::OutOfMemory
    } else {
        Cause::Other
    }
}

/// How often the cgroup has run out of memory, where it says.
fn exhausted(read: &dyn Fn(&str) -> io::Result<String>) -> Option<u64> {
    let events = read(&format!("{}/memory.events", cgroup(read).ok()?)).ok()?;
    Some(field(&events, "oom")? + field(&events, "oom_kill")?)
}

/// What a step found, for the record to hold.
#[derive(Default)]
struct Found {
    settings: Vec<SettingRecord>,
    figures: Figures,
    engine_log: Option<String>,
    /// Why the copy of the engine's log could not be made.
    not_kept: Option<String>,
}

/// How the step ended. The cause is that of the step's own error. The copy of the engine's log may
/// lie on another device than the store, so what stops the copy says nothing of the store.
fn ended(
    step: Result<(), (&str, String)>,
    not_kept: Option<String>,
    log: &str,
    killed: bool,
) -> End {
    let not_kept = not_kept.map(|error| format!("the engine's log was not kept: {error}"));
    let (stage, cause, error) = match (step, not_kept) {
        (Ok(()), None) => return End::Completed,
        (Ok(()), Some(not_kept)) => ("engine log", Cause::Other, not_kept),
        (Err((stage, error)), not_kept) => {
            let cause = cause(&error, log, killed);
            let both = [Some(error), not_kept].into_iter().flatten();
            (stage, cause, both.collect::<Vec<_>>().join("; "))
        }
    };
    End::Failed {
        stage: stage.into(),
        cause,
        error,
    }
}

/// The step, with the engine's log kept however it ends. An error names the stage it happened at.
fn maintained(
    store: &Path,
    run: &Run,
    record: &Record,
    measuring: bool,
    sources: &mut Sources<'_>,
    found: &mut Found,
) -> Result<(), (&'static str, String)> {
    let kept = match &run.supplied.compaction_engine_log {
        Some(to) if arm::HAS_ENGINE_LOG => match engine_log::target(store, Path::new(to)) {
            Ok(file) => Some(file),
            Err(error) => {
                found.not_kept = Some(error);
                return Ok(());
            }
        },
        _ => None,
    };
    let logs_before = match &kept {
        Some(_) => {
            Some(engine_log::files(store).map_err(|error| ("engine log", error.to_string()))?)
        }
        None => None,
    };
    let done = worked(store, run, record, measuring, sources, found);
    let Some(kept) = kept else {
        return done;
    };
    match engine_log::keep(store, kept) {
        Ok(sha256) => found.engine_log = Some(sha256),
        Err(error) => {
            found.not_kept = Some(error.to_string());
            return done;
        }
    }
    done?;
    let before = logs_before.ok_or(("engine log", "not listed".into()))?;
    engine_log::one_open(store, &before).map_err(|error| ("engine log", error))
}

/// From the open to the figures.
fn worked(
    store: &Path,
    run: &Run,
    record: &Record,
    measuring: bool,
    sources: &mut Sources<'_>,
    found: &mut Found,
) -> Result<(), (&'static str, String)> {
    fn at<E: std::fmt::Display>(stage: &'static str) -> impl Fn(E) -> (&'static str, String) {
        move |error| (stage, error.to_string())
    }
    let unsampled = match measuring && arm::HAS_ENGINE_LOG {
        true => Some(engine_log::last_open_table_bytes(store).map_err(at("engine log"))?),
        false => None,
    };
    let started = match measuring {
        true => Some(disk::sample(store, sources.read).map_err(at("sample"))?),
        false => None,
    };
    quiesce::step("compact open");
    let mut database = arm::open(store, &run.cell.settings).map_err(at("open"))?;
    let settings = arm::effective(&database, store, &run.cell.settings).map_err(at("open"))?;
    found.settings = settings.iter().map(SettingRecord::from).collect();
    if found.settings != record.settings {
        return Err(("open", "the store's settings are not the run's".into()));
    }
    let commits = database.commit_seq().map_err(at("open"))?;
    let end = record
        .end
        .ok_or(("open", "the record has no end of a stream".into()))?;
    if commits != end.commits + run.cell.input.own_commits() {
        return Err(("open", "the store holds another number of commits".into()));
    }
    quiesce::step("compact maintain");
    arm::maintain(&mut database).map_err(at("maintain"))?;
    quiesce::step("compact quiesce");
    let quiet = quiesce::await_quiescence(&database, &RULE, sources.clock, sources.pause)
        .map_err(at("quiesce"))?;
    quiesce::step("compact close");
    arm::close(database, arm::CLOSE_LIMIT).map_err(at("close"))?;
    if let Some(started) = started {
        quiesce::step("compact sample");
        let end = disk::sample(store, sources.read).map_err(at("sample"))?;
        let bytes = disk::figures(store, &started, &end, 0).map_err(at("figures"))?;
        let mut figures = bytes;
        figures.extend(quiet.figures());
        figures.insert(
            UNSAMPLED.into(),
            match unsampled {
                Some(value) => Figure::Measured { value },
                None => Figure::Inapplicable {
                    reason: "the engine keeps no log of what it writes".into(),
                },
            },
        );
        figures.retain(|name, _| names().any(|wanted| wanted == name));
        found.figures = figures;
    }
    Ok(())
}

/// The step after the run whose published record is `published`. A refusal is an error and opens
/// nothing. From the open on, the step returns a record of how it ended, and it has left a file
/// beside the record's place, so that a process that was killed shows.
pub fn compact(
    store: &Path,
    run: &Run,
    published: &str,
    mode: &Mode,
    process: Process<'_>,
    mut sources: Sources<'_>,
) -> Outcome<CompactionRecord> {
    let record = Record::read(published)?;
    let mark = refusals(store, run, &record, mode, &process)?;
    let to = run.supplied.compaction_record.as_deref();
    let to = Path::new(to.ok_or("nowhere to publish the compaction record")?);
    publishable(store, to)?;
    let measuring = matches!(mode, Mode::Measure(_));
    if let Some(log) = &run.supplied.compaction_engine_log {
        engine_log::outside(store, Path::new(log), "the file for the engine's log")?;
        if Path::new(log).exists() {
            return Err(format!("{log}: exists").into());
        }
    } else if measuring && arm::HAS_ENGINE_LOG {
        return Err("nowhere to keep the engine's log".into());
    }
    let run_record_sha256 = sha256_hex(published.as_bytes());
    let mut started = to.as_os_str().to_owned();
    started.push(".started");
    publish(&run_record_sha256, Path::new(&started), &mut |_| {})?;
    let before = measuring.then(|| exhausted(sources.read)).flatten();
    let mut found = Found::default();
    let step = maintained(store, run, &record, measuring, &mut sources, &mut found);
    let log = match arm::HAS_ENGINE_LOG {
        true => fs::read(store.join("LOG")).unwrap_or_default(),
        false => Vec::new(),
    };
    let killed = before.zip(exhausted(sources.read));
    let killed = killed.is_some_and(|(before, after)| after > before);
    let end = ended(
        step,
        found.not_kept.take(),
        &String::from_utf8_lossy(&log),
        killed,
    );
    if end != End::Completed {
        found.figures.clear();
    }
    Ok(CompactionRecord {
        version: 1,
        mode: record.mode,
        run_record_sha256,
        store_mark: mark,
        scope: run.scope.clone(),
        repetition: run.repetition,
        session: run.session.clone(),
        cell: record.cell.clone(),
        build: record.build.clone(),
        binary_sha256: record.binary_sha256.clone(),
        driver_source_sha256: record.driver_source_sha256.clone(),
        host: record.host.clone(),
        settings: found.settings,
        quiescence: measuring.then(|| arm::quiescence(run.cell.disk_waits)),
        byte_window: measuring.then(|| BYTE_WINDOW.into()),
        engine_log_sha256: found.engine_log,
        figures: found.figures,
        end,
    })
}

/// Says how a failed step ended, and then publishes the record at `to`. It is said first: the
/// record may lie on the device that the step filled.
pub fn conclude(made: &CompactionRecord, to: &Path, say: &mut dyn FnMut(&str)) -> Outcome<()> {
    let failed = match &made.end {
        End::Completed => None,
        End::Failed {
            stage,
            cause,
            error,
        } => Some(format!(
            "the compaction step failed at {stage}, cause {}: {error}",
            serde_json::to_string(cause)?
        )),
    };
    if let Some(failed) = &failed {
        say(failed);
    }
    let published = made
        .write()
        .and_then(|text| Ok(publish(&text, to, &mut |_| {})?));
    match (failed, published) {
        (None, published) => published,
        (Some(failed), Ok(())) => Err(failed.into()),
        (Some(failed), Err(error)) => {
            Err(format!("{failed}; and its record was not published: {error}").into())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, time::Duration};

    use super::{
        super::{
            drive::{
                tests::{
                    apply, asked_at, cell, check, expected, loaded, measure, measuring, ours,
                    steady,
                },
                WritePath,
            },
            gate::Cell,
            memory::tests::host_answers,
            tests::{pause, Scratch},
        },
        *,
    };

    #[test]
    fn the_mark_holds_each_files_name_number_length_and_time() {
        let scratch = Scratch::new("mark");
        let store = scratch.0.join("store");
        let deep = store.join("a").join("b");
        fs::create_dir_all(&deep).unwrap();
        let file = deep.join("file");
        fs::write(&file, b"four").unwrap();
        let time = fs::metadata(&file).unwrap().modified().unwrap();
        let mark = || store_mark(&store).unwrap();
        let set = |path: &std::path::Path, time| {
            let held = fs::File::options().write(true).open(path).unwrap();
            held.set_modified(time).unwrap();
        };
        let first = mark();

        // The length alone: the same file under its name, with its time put back.
        fs::write(&file, b"four and more").unwrap();
        set(&file, time);
        assert_ne!(mark(), first);
        fs::write(&file, b"four").unwrap();
        set(&file, time);
        assert_eq!(mark(), first);

        set(&file, time + Duration::from_nanos(1_000));
        assert_ne!(mark(), first);
        set(&file, time);

        fs::rename(&file, deep.join("named")).unwrap();
        assert_ne!(mark(), first);
        fs::rename(deep.join("named"), &file).unwrap();

        // The number alone: another file of the same name, length and time.
        let kept = scratch.0.join("kept");
        fs::rename(&file, &kept).unwrap();
        fs::write(&file, b"four").unwrap();
        set(&file, time);
        assert_ne!(mark(), first);

        // A link far below the root.
        std::os::unix::fs::symlink(&kept, deep.join("link")).unwrap();
        assert!(store_mark(&store).is_err());
    }

    struct Ran {
        _scratch: Scratch,
        path: PathBuf,
        cell: Cell,
        run: Run,
        published: String,
    }

    /// A run, its record as published and the run file of the step.
    fn ran(name: &str, measured: bool) -> Ran {
        let scratch = Scratch::new(name);
        let mut cell = cell(false);
        // No `maintain` of its own, so that the step's is the first.
        cell.phases = vec![apply(WritePath::Ordinary, 4, 23)];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let record = match measured {
            true => {
                let mut now = Duration::ZERO;
                let mut clock = || {
                    now += Duration::from_nanos(1);
                    now
                };
                measure(&path, &cell, &expected, &mut clock)
            }
            false => check(&path, &cell, &expected),
        };
        let mut run = asked_at(&path, &cell);
        let beside = |name: &str| path.with_extension(name).to_str().unwrap().to_owned();
        run.supplied.compaction_record = Some(beside("compaction"));
        run.supplied.compaction_engine_log = Some(beside("compaction-log"));
        Ran {
            _scratch: scratch,
            path,
            cell,
            run,
            published: record.unwrap().write().unwrap(),
        }
    }

    /// What the process of the step knows of itself where it is the run's program and host.
    fn own(commit: &str, measured: bool) -> Process<'_> {
        Process {
            commit: measured.then_some(commit),
            host: measured.then(|| Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
        }
    }

    fn step(ran: &Ran, run: &Run, published: &str, measured: bool) -> Outcome<CompactionRecord> {
        step_by(ran, run, published, measured, own(&ours(), measured))
    }

    fn step_by(
        ran: &Ran,
        run: &Run,
        published: &str,
        measured: bool,
        process: Process<'_>,
    ) -> Outcome<CompactionRecord> {
        let mode = match measured {
            true => measuring(&ran.cell),
            false => Mode::Check,
        };
        let mut now = Duration::ZERO;
        let sources = Sources {
            clock: &mut || {
                now += Duration::from_nanos(1);
                now
            },
            wall: &mut steady(),
            read: &host_answers,
            pause: &mut pause,
        };
        compact(&ran.path, run, published, &mode, process, sources)
    }

    fn read(text: &str) -> CompactionRecord {
        let record: CompactionRecord = serde_json::from_str(text).unwrap();
        record.check().unwrap();
        record
    }

    #[test]
    fn a_step_is_recorded_apart_and_tied_to_its_run() {
        let ran = ran("compact-check", false);
        let made = step(&ran, &ran.run, &ran.published, false).unwrap();
        assert_eq!(made.end, End::Completed);
        assert_eq!(made.run_record_sha256, sha256_hex(ran.published.as_bytes()));
        let record = Record::read(&ran.published).unwrap();
        assert_eq!(Some(&made.store_mark), record.store_mark.as_ref());
        assert!(made.figures.is_empty() && !made.settings.is_empty());
        assert_eq!(read(&made.write().unwrap()), made);
        let mut unnamed = made.clone();
        unnamed.build.engine = "other".into();
        assert_eq!(unnamed.check().unwrap_err(), "no engine of that name");
        let mut started = ran.run.supplied.compaction_record.clone().unwrap();
        started.push_str(".started");
        assert_eq!(fs::read_to_string(started).unwrap(), made.run_record_sha256);
        // The rows are the run's still.
        let database = arm::open(&ran.path, &ran.cell.settings).unwrap();
        assert_eq!(database.edge_count().unwrap(), 23);
    }

    #[test]
    fn a_measured_step_holds_every_figure_and_does_its_work_between_the_samples() {
        let ran = ran("compact-measure", true);
        quiesce::steps();
        let made = step(&ran, &ran.run, &ran.published, true).unwrap();
        assert_eq!(made.end, End::Completed);
        assert_eq!(
            quiesce::steps(),
            [
                "compact open",
                "compact maintain",
                "compact quiesce",
                "compact close",
                "compact sample"
            ]
        );
        let mut wanted: Vec<_> = names().collect();
        wanted.sort_unstable();
        assert_eq!(made.figures.keys().collect::<Vec<_>>(), wanted);
        for name in [
            "process_written_bytes",
            "process_wchar_bytes",
            "device_written_bytes",
        ] {
            assert!(
                matches!(made.figures[name], Figure::Measured { .. }),
                "{name}"
            );
        }
        // The maintenance is the step's one source of compaction.
        if arm::ARM == "rocksdb" {
            let compacted = &made.figures["engine_compacted_bytes"];
            assert!(
                matches!(compacted, Figure::Measured { value } if *value > 0),
                "{compacted:?}"
            );
        }
        let logged = matches!(made.figures[UNSAMPLED], Figure::Measured { .. });
        assert_eq!(logged, arm::ARM == "rocksdb");
        assert_eq!(made.engine_log_sha256.is_some(), arm::ARM == "rocksdb");
        assert_eq!(read(&made.write().unwrap()), made);

        type Break = fn(&mut CompactionRecord);
        let breaks: [Break; 10] = [
            |r| r.version = 2,
            |r| r.run_record_sha256.clear(),
            |r| r.store_mark.clear(),
            |r| r.cell["disk_waits"] = false.into(),
            |r| drop(r.figures.remove("device_written_bytes")),
            |r| drop(r.figures.remove("quiescence_wait_nanos")),
            |r| r.host = None,
            |r| r.byte_window = None,
            |r| r.mode = RunMode::Check,
            |r| {
                r.end = End::Failed {
                    stage: "maintain".into(),
                    cause: Cause::Other,
                    error: "refused".into(),
                }
            },
        ];
        for (at, change) in breaks.iter().enumerate() {
            let mut broken = made.clone();
            change(&mut broken);
            assert!(broken.write().is_err(), "{at}");
        }
        let mut of_a_fixture = made.clone();
        of_a_fixture.cell["input"] = serde_json::json!({"fixture": "tiny"});
        let refused = of_a_fixture.write().unwrap_err().to_string();
        assert!(
            refused.ends_with("a fixture run has no compaction step"),
            "{refused}"
        );
    }

    #[test]
    fn a_step_that_is_not_of_this_run_or_this_store_is_refused_before_the_open() {
        let ran = ran("compact-refused", false);
        let mark = store_mark(&ran.path).unwrap();
        type Break = fn(&mut Run);
        let breaks: [(Break, &str); 7] = [
            (|r| r.scope.push('x'), "another run"),
            (|r| r.repetition += 1, "another run"),
            (|r| r.session.push('x'), "another run"),
            (|r| r.binary_sha256 = "2".repeat(64), "another program"),
            (
                |r| r.supplied.driver_source_sha256 = Some("2".repeat(64)),
                "another program",
            ),
            (|r| r.cell.disk_waits = false, "without disk waits"),
            (|r| r.supplied.compaction_record = None, "nowhere"),
        ];
        for (change, told) in breaks {
            let mut run = ran.run.clone();
            change(&mut run);
            let refused = step(&ran, &run, &ran.published, false).unwrap_err();
            assert!(refused.to_string().contains(told), "{refused}");
        }
        let refused = step(&ran, &ran.run, &ran.published, true).unwrap_err();
        assert!(refused.to_string().contains("other mode"), "{refused}");
        let other = Process {
            commit: Some("c"),
            host: None,
        };
        let refused = step_by(&ran, &ran.run, &ran.published, false, other).unwrap_err();
        assert!(refused.to_string().contains("another program"), "{refused}");
        let mut record = Record::read(&ran.published).unwrap();
        record.build.debug = !record.build.debug;
        let refused = step(&ran, &ran.run, &record.write().unwrap(), false).unwrap_err();
        assert!(refused.to_string().contains("another program"), "{refused}");
        assert_eq!(store_mark(&ran.path).unwrap(), mark);
        // A second step finds the store as the first left it, not as the run did.
        step(&ran, &ran.run, &ran.published, false).unwrap();
        let refused = step(&ran, &ran.run, &ran.published, false).unwrap_err();
        assert!(refused.to_string().contains("as the run left"), "{refused}");
    }

    #[test]
    fn a_measured_step_is_refused_on_another_machine_or_boot_or_of_another_build() {
        let ran = ran("compact-elsewhere", true);
        let mark = store_mark(&ran.path).unwrap();
        let commit = ours();
        type Break = fn(&mut Process<'_>);
        let breaks: [(Break, &str); 3] = [
            (
                |p| p.host.as_mut().unwrap().machine.push('x'),
                "machine or boot",
            ),
            (
                |p| p.host.as_mut().unwrap().boot.push('x'),
                "machine or boot",
            ),
            (|p| p.commit = Some("c"), "another program"),
        ];
        for (change, told) in breaks {
            let mut process = own(&commit, true);
            change(&mut process);
            let refused = step_by(&ran, &ran.run, &ran.published, true, process).unwrap_err();
            assert!(refused.to_string().contains(told), "{refused}");
        }
        assert_eq!(store_mark(&ran.path).unwrap(), mark);
    }

    #[test]
    fn the_step_s_start_is_on_record_before_the_store_is_opened() {
        let ran = ran("compact-started", false);
        let mark = store_mark(&ran.path).unwrap();
        let to = ran.run.supplied.compaction_record.clone().unwrap();
        // Its place is taken, so the step cannot say that it starts.
        fs::write(format!("{to}.started"), "").unwrap();
        step(&ran, &ran.run, &ran.published, false).unwrap_err();
        assert_eq!(store_mark(&ran.path).unwrap(), mark);
    }

    #[test]
    fn a_copy_of_the_store_is_not_the_store() {
        fn copy(from: &Path, to: &Path) {
            if from.is_dir() {
                fs::create_dir(to).unwrap();
                for entry in fs::read_dir(from).unwrap() {
                    let entry = entry.unwrap();
                    copy(&entry.path(), &to.join(entry.file_name()));
                }
            } else {
                let held = fs::metadata(from).unwrap();
                fs::copy(from, to).unwrap();
                let file = fs::File::options().write(true).open(to).unwrap();
                file.set_modified(held.modified().unwrap()).unwrap();
            }
        }
        let ran = ran("compact-copy", false);
        let other = ran.path.with_extension("copy");
        copy(&ran.path, &other);
        assert_ne!(store_mark(&other).unwrap(), store_mark(&ran.path).unwrap());
    }

    #[test]
    fn a_step_that_fails_is_recorded_with_its_cause() {
        let ran = ran("compact-failed", false);
        let run = ran.run.clone();
        // The step's settings are the cell's, so the failure is made by the record.
        let mut record = Record::read(&ran.published).unwrap();
        record.end.as_mut().unwrap().commits += 1;
        record.base_check.as_mut().unwrap().session = run.session.clone();
        let made = step(&ran, &run, &record.write().unwrap(), false).unwrap();
        let End::Failed {
            stage,
            cause,
            error,
        } = &made.end
        else {
            panic!("{made:?}");
        };
        assert_eq!((stage.as_str(), *cause), ("open", Cause::Other));
        assert!(error.contains("number of commits"), "{error}");
        assert_eq!(read(&made.write().unwrap()), made);
        // The engine's log of the step is kept all the same.
        let kept = run.supplied.compaction_engine_log.as_deref().unwrap();
        let kept = fs::read(kept).ok().map(|log| sha256_hex(&log));
        assert_eq!(kept, made.engine_log_sha256);
        assert_eq!(kept.is_some(), arm::ARM == "rocksdb");

        // Its end is said even where the record has nowhere to go.
        let to = ran.path.with_extension("taken");
        fs::write(&to, "").unwrap();
        let mut said = Vec::new();
        let refused = conclude(&made, &to, &mut |line| said.push(line.to_owned()));
        let refused = refused.unwrap_err().to_string();
        assert_eq!(said.len(), 1);
        for part in ["failed at open", "\"other\"", "number of commits"] {
            assert!(said[0].contains(part), "{part}: {said:?}");
        }
        assert!(refused.contains(&said[0]), "{refused}");
        assert!(refused.contains("not published"), "{refused}");
    }

    #[test]
    fn a_step_on_other_settings_than_the_run_s_fails() {
        let ran = ran("compact-settings", false);
        let mut record = Record::read(&ran.published).unwrap();
        record.settings.pop();
        let made = step(&ran, &ran.run, &record.write().unwrap(), false).unwrap();
        assert!(
            matches!(&made.end, End::Failed { error, .. } if error.contains("settings")),
            "{:?}",
            made.end
        );
    }

    #[test]
    fn a_copy_of_the_log_that_cannot_be_made_is_no_full_store() {
        let full = || Some("No space left on device (os error 28)".to_owned());
        for (step, stage) in [
            (Err(("maintain", "a flush failed".into())), "maintain"),
            (Ok(()), "engine log"),
        ] {
            let End::Failed {
                stage: at,
                cause,
                error,
            } = ended(step, full(), "", false)
            else {
                panic!("{stage}");
            };
            assert_eq!((at.as_str(), cause), (stage, Cause::Other));
            assert!(error.contains("was not kept: No space left"), "{error}");
        }
        assert_eq!(ended(Ok(()), None, "", false), End::Completed);
    }

    #[test]
    fn a_full_disk_and_an_exhausted_memory_are_told_apart() {
        for (error, log, killed, found) in [
            (
                "the storage device has no space left",
                "",
                false,
                Cause::DiskFull,
            ),
            (
                "io error: No space left on device (os error 28)",
                "",
                true,
                Cause::DiskFull,
            ),
            (
                "a storage background compaction failed",
                "IO error: No space left",
                false,
                Cause::DiskFull,
            ),
            (
                "io error: Cannot allocate memory (os error 12)",
                "",
                false,
                Cause::OutOfMemory,
            ),
            (
                "the close did not end",
                "Out of memory",
                false,
                Cause::OutOfMemory,
            ),
            (
                "a storage background flush failed",
                "",
                true,
                Cause::OutOfMemory,
            ),
            ("a storage background flush failed", "", false, Cause::Other),
        ] {
            assert_eq!(cause(error, log, killed), found, "{error} {log}");
        }
        let events = |path: &str| match path {
            "/proc/self/cgroup" => Ok("0::/a\n".into()),
            "/sys/fs/cgroup/a/memory.events" => Ok("low 0\noom 2\noom_kill 1\n".into()),
            _ => Err(io::ErrorKind::NotFound.into()),
        };
        assert_eq!(exhausted(&events), Some(3));
        assert_eq!(exhausted(&|_| Err(io::ErrorKind::NotFound.into())), None);
    }
}
