//! What the engine's own log says it wrote to table files, read after the store is closed.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
};

use serde_json::Value;

use super::identity::sha256_hex;

/// The job that wrote a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Flush,
    /// A flush of what the write-ahead log held when the store was opened.
    Recovery,
    Compaction,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Table {
    pub origin: Origin,
    pub family: String,
    pub bytes: u64,
    /// When the table was finished, in microseconds since 1970.
    pub at: u64,
}

/// A job as the log tells of it. An atomic flush is one job that starts and finishes once for
/// each family.
struct Job {
    origin: Origin,
    started: u64,
    finished: u64,
    tables: u64,
}

/// The tables one whole log names. Refuses a log that does not begin and end as a closed
/// engine's does, one with a job that did not finish as often as it started, a compaction that
/// does not name as many tables as it says it made, and a table of no job. A flush says no number
/// of tables, so a lost line of one is not noticed.
pub fn tables(log: &str) -> Result<Vec<Table>, String> {
    let begins = log
        .lines()
        .next()
        .is_some_and(|l| l.contains("RocksDB version:"));
    let ends = log
        .lines()
        .next_back()
        .is_some_and(|l| l.ends_with("Shutdown complete"));
    if !(begins && ends && log.ends_with('\n')) {
        return Err("the engine's log is not whole, from its first line to its shutdown".into());
    }
    let mut jobs: BTreeMap<u64, Job> = BTreeMap::new();
    let mut tables = Vec::new();
    for line in log.lines() {
        let Some((_, event)) = line.split_once("EVENT_LOG_v1 ") else {
            continue;
        };
        let unread = || format!("an unreadable event in the engine's log: {event}");
        let event: Value = serde_json::from_str(event).map_err(|_| unread())?;
        let job = || event["job"].as_u64().ok_or_else(unread);
        let origin = match event["event"].as_str() {
            Some("flush_started") => Origin::Flush,
            Some("recovery_started") => Origin::Recovery,
            Some("compaction_started") => Origin::Compaction,
            Some(name @ ("flush_finished" | "recovery_finished" | "compaction_finished")) => {
                let job = jobs
                    .get_mut(&job()?)
                    .ok_or("a job finished that never started")?;
                job.finished += 1;
                if name == "compaction_finished"
                    && event["num_output_files"].as_u64() != Some(job.tables)
                {
                    return Err("a compaction does not name as many tables as it made".into());
                }
                continue;
            }
            Some("table_file_creation") => {
                let job = jobs.get_mut(&job()?).ok_or("a table of no known job")?;
                job.tables += 1;
                let origin = job.origin;
                let family = event["cf_name"].as_str().ok_or_else(unread)?.into();
                let bytes = event["file_size"].as_u64().ok_or_else(unread)?;
                let at = event["time_micros"].as_u64().ok_or_else(unread)?;
                tables.push(Table {
                    origin,
                    family,
                    bytes,
                    at,
                });
                continue;
            }
            _ => continue,
        };
        let job = jobs.entry(job()?).or_insert(Job {
            origin,
            started: 0,
            finished: 0,
            tables: 0,
        });
        job.started += 1;
    }
    if jobs.values().any(|job| job.started != job.finished) {
        return Err("the engine's log has a job that did not finish as often as it started".into());
    }
    Ok(tables)
}

/// The log files a store holds. The engine begins a new one at each open, and whenever one is
/// full, and renames the last; past a count it removes the oldest.
#[derive(Debug, PartialEq, Eq)]
pub struct Files {
    current: bool,
    old: BTreeSet<PathBuf>,
}

pub fn files(store: &Path) -> io::Result<Files> {
    let mut files = Files {
        current: false,
        old: BTreeSet::new(),
    };
    for entry in fs::read_dir(store)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        files.current |= name == "LOG";
        if name.starts_with("LOG.old.") {
            files.old.insert(store.join(&*name));
        }
    }
    Ok(files)
}

/// Bytes of tables flushed, flushed at the open from the write-ahead log, and compacted.
pub type Written = [u64; 3];

/// Refuses a store whose log is not that of the one open since `before`.
pub fn one_open(store: &Path, before: &Files) -> Result<(), String> {
    let now = files(store).map_err(|error| error.to_string())?;
    // By name, as the oldest may have been removed to make room.
    if !now.current || now.old.difference(&before.old).count() != usize::from(before.current) {
        return Err("the engine's log was rotated in the run, or there is none".into());
    }
    Ok(())
}

/// The id the engine gives one open. It is among the header lines, which the engine writes again
/// at the start of every file it begins within that open.
fn session(log: &str) -> Option<&str> {
    let (_, id) = log
        .lines()
        .find_map(|line| line.split_once("DB Session ID:"))?;
    Some(id.trim()).filter(|id| !id.is_empty())
}

/// The session of an earlier log, read no further than the line that names it: reading all of the
/// old logs would disturb the page cache a run measures.
fn session_of(file: &Path) -> io::Result<Option<String>> {
    let mut head = io::BufReader::new(fs::File::open(file)?).take(1 << 20);
    let mut line = Vec::new();
    while head.read_until(b'\n', &mut line)? > 0 {
        if let Some(id) = session(&String::from_utf8_lossy(&line)) {
            return Ok(Some(id.to_owned()));
        }
        line.clear();
    }
    Ok(None)
}

/// The log of the store's last open, refused if it is only the latter part of it. A roll whose
/// rename the engine could not make leaves no old log to tell by; that takes a failing disk or
/// folder. A step that fails after a roll stays a failed step, its cause read from `LOG` alone.
pub(super) fn whole_open(store: &Path) -> Result<String, String> {
    let failed = |error: io::Error| format!("the engine's log: {error}");
    let log = fs::read(store.join("LOG")).map_err(failed)?;
    let log = String::from_utf8_lossy(&log).into_owned();
    let id = session(&log).ok_or("the engine's log names no session")?;
    for old in files(store).map_err(failed)?.old {
        if session_of(&old).map_err(failed)?.as_deref() == Some(id) {
            return Err("the engine's log was rotated in the run".into());
        }
    }
    Ok(log)
}

/// What the tables the one open of the store since `before` wrote, and of those the tables
/// finished from `mark` on.
pub fn written(store: &Path, before: &Files, mark: u64) -> Result<(Written, Written), String> {
    one_open(store, before)?;
    let log = whole_open(store)?;
    let (mut whole, mut later) = (Written::default(), Written::default());
    for table in tables(&log)? {
        let kind = match table.origin {
            Origin::Flush => 0,
            Origin::Recovery => 1,
            Origin::Compaction => 2,
        };
        let add = |sum: &mut u64| {
            *sum = sum.checked_add(table.bytes).ok_or("more than 64 bits")?;
            Ok::<_, &str>(())
        };
        add(&mut whole[kind])?;
        if table.at >= mark {
            add(&mut later[kind])?;
        }
    }
    Ok((whole, later))
}

/// The bytes of the tables that the store's last open made, by its log.
pub fn last_open_table_bytes(store: &Path) -> Result<u64, String> {
    let tables = tables(&whole_open(store)?)?;
    let bytes = tables.iter().map(|table| table.bytes);
    bytes
        .into_iter()
        .try_fold(0u64, |sum, bytes| sum.checked_add(bytes))
        .ok_or_else(|| "more than 64 bits".into())
}

/// Refuses a store whose last open made a table from its write-ahead log: what the log held was
/// not flushed when the store was closed before it. It reads that open's log and opens nothing.
/// `old_logs` is how many logs of earlier opens the store must keep by now, so that a log read
/// before the open in question is refused.
pub fn reopened_clean(store: &Path, old_logs: usize) -> Result<(), String> {
    let now = files(store).map_err(|error| format!("the engine's log: {error}"))?;
    let found = now.old.len();
    if !now.current || found != old_logs {
        return Err(format!(
            "the store was not opened again: it keeps {found} old logs, not {old_logs}"
        ));
    }
    let tables = tables(&whole_open(store)?)?;
    if tables.iter().any(|table| table.origin == Origin::Recovery) {
        return Err("the store was not closed: its last open flushed its write-ahead log".into());
    }
    Ok(())
}

/// Refuses the open whose log the store now holds if it made a table from the write-ahead log:
/// what that log held was not flushed when the store was closed before. It is asked right after
/// the open, whose recovery is then over; the log need not have ended.
pub fn recovered_nothing(store: &Path) -> Result<(), String> {
    let log = whole_open(store)?;
    // The engine writes this line, and all before it to the file, when an open is done.
    let opening = log.split_once("DB pointer").filter(|(before, _)| {
        before
            .lines()
            .next()
            .is_some_and(|l| l.contains("RocksDB version:"))
    });
    let Some((opening, _)) = opening else {
        return Err("the engine's log does not tell of the whole open".into());
    };
    let mut recovery = BTreeSet::new();
    for line in opening.lines() {
        let Some((_, event)) = line.split_once("EVENT_LOG_v1 ") else {
            continue;
        };
        let unread = || format!("an unreadable event in the engine's log: {event}");
        let event: Value = serde_json::from_str(event).map_err(|_| unread())?;
        let job = || event["job"].as_u64().ok_or_else(unread);
        match event["event"].as_str() {
            Some("recovery_started") => {
                recovery.insert(job()?);
            }
            Some("table_file_creation") if recovery.contains(&job()?) => {
                return Err("the last flush left writes behind: this open recovered them".into());
            }
            _ => {}
        }
    }
    Ok(())
}

/// The folder a file is named in.
pub(super) fn folder(file: &Path) -> &Path {
    let parent = file
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    parent.unwrap_or(Path::new("."))
}

/// Refuses a file named inside the store, or in a folder that is not there.
pub(super) fn outside(store: &Path, file: &Path, what: &str) -> Result<(), String> {
    let failed = |error: io::Error| format!("{what}: {error}");
    let parent = fs::canonicalize(folder(file)).map_err(failed)?;
    if parent.starts_with(fs::canonicalize(store).map_err(failed)?) {
        return Err(format!("{what} is inside the store"));
    }
    Ok(())
}

/// The file a copy of the store's log will be kept in: new, and outside the store.
pub fn target(store: &Path, to: &Path) -> Result<fs::File, String> {
    let failed = |error: io::Error| format!("the file for the engine's log: {error}");
    outside(store, to, "the file for the engine's log")?;
    fs::File::create_new(to).map_err(failed)
}

/// Copies the store's log into `kept` and returns its hash.
pub fn keep(store: &Path, mut kept: fs::File) -> io::Result<String> {
    let log = fs::read(store.join("LOG"))?;
    kept.write_all(&log)?;
    kept.sync_all()?;
    Ok(sha256_hex(&log))
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use super::{
        super::{settings::Requested, tests::Scratch},
        *,
    };
    use crate::arm;
    use grax_core::PropMap;

    /// The lines of a real log, cut to the fields that are read.
    pub(in crate::paired) const LOG: &str = concat!(
        "2026/12/24-13:20:35.638716 1 RocksDB version: 11.8.1\n",
        "t 1 DB Session ID:  SAMPLE1\n",
        r#"t 1 EVENT_LOG_v1 {"job": 1, "event": "recovery_started"}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"cf_name": "meta", "job": 1, "event": "table_file_creation", "file_size": 1500, "time_micros": 1}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"job": 1, "event": "recovery_finished"}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"job": 5, "event": "flush_started"}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"cf_name": "nodes", "job": 5, "event": "table_file_creation", "file_size": 14877, "time_micros": 2}"#,
        "\n",
        r#"t 1 (Original Log Time t) EVENT_LOG_v1 {"job": 5, "event": "flush_finished"}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"job": 6, "event": "compaction_started"}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"cf_name": "meta", "job": 6, "event": "table_file_creation", "file_size": 1493, "time_micros": 3}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"job": 6, "event": "compaction_finished", "num_output_files": 1}"#,
        "\n",
        r#"t 1 EVENT_LOG_v1 {"job": 7, "event": "trivial_move"}"#,
        "\n",
        "t 1 [db/db_impl/db_impl.cc:1026] Shutdown complete\n",
    );

    #[test]
    fn each_table_is_of_the_job_that_made_it() {
        let read = tables(LOG).unwrap();
        let read: Vec<_> = read
            .iter()
            .map(|t| (t.origin, t.family.as_str(), t.bytes))
            .collect();
        assert_eq!(
            read,
            [
                (Origin::Recovery, "meta", 1500),
                (Origin::Flush, "nodes", 14877),
                (Origin::Compaction, "meta", 1493)
            ]
        );
    }

    #[test]
    fn a_job_finishes_as_often_as_it_starts_and_names_the_tables_it_made() {
        let start = r#"t 1 EVENT_LOG_v1 {"job": 5, "event": "flush_started"}"#;
        let finish =
            r#"t 1 (Original Log Time t) EVENT_LOG_v1 {"job": 5, "event": "flush_finished"}"#;
        // Two families in one job.
        let both = LOG
            .replace(start, &format!("{start}\n{start}"))
            .replace(finish, &format!("{finish}\n{finish}"));
        assert!(tables(&both).is_ok());
        for one in [start, finish] {
            let extra = LOG.replace(one, &format!("{one}\n{one}"));
            assert!(tables(&extra).is_err(), "{one}");
        }
        for wrong in ["0", "2"] {
            let said = format!("\"num_output_files\": {wrong}");
            let other = LOG.replace("\"num_output_files\": 1", &said);
            assert!(tables(&other).is_err(), "{wrong}");
        }
    }

    /// The engine's own log of a flush of many families at once, which the small trigger brings.
    #[test]
    fn a_real_atomic_flush_is_read() {
        // redb has no log to read.
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("atomic-flush");
        let path = scratch.0.join("store");
        let mut settings = Requested::defaults(32 << 20);
        settings.log_flush_trigger_bytes = 1 << 20;
        let database = arm::create(&path, &settings).unwrap();
        for _ in 0..40 {
            let write = database.begin_write().unwrap();
            for _ in 0..1000 {
                write.create_node(Vec::new(), PropMap::new()).unwrap();
            }
            write.commit().unwrap();
        }
        drop(database);
        let log = fs::read(path.join("LOG")).unwrap();
        let read = tables(&String::from_utf8_lossy(&log)).unwrap();
        let flushed = read.iter().filter(|table| table.origin == Origin::Flush);
        let families: std::collections::BTreeSet<_> = flushed.map(|table| &table.family).collect();
        assert!(families.len() > 1, "{families:?}");
    }

    #[test]
    fn a_log_that_is_cut_is_refused() {
        let lines: Vec<_> = LOG.split_inclusive('\n').collect();
        let without = |at: usize| {
            let mut lines = lines.clone();
            lines.remove(at);
            lines.concat()
        };
        // The first line, a finish, a start and the last line.
        for at in [0, 7, 8, lines.len() - 1] {
            assert!(tables(&without(at)).is_err(), "{at}");
        }
        assert!(tables(LOG.trim_end()).is_err());
        // A table whose job the log never names.
        let mut orphan = lines.clone();
        orphan.drain(7..8);
        orphan.remove(5);
        assert!(tables(&orphan.concat())
            .unwrap_err()
            .contains("no known job"));
        // A flush's table: no count of tables would tell that it was skipped.
        let broken = LOG.replace("\"file_size\": 14877, ", "\"file_si");
        assert!(tables(&broken).is_err());
    }

    #[test]
    fn a_log_that_was_rotated_is_refused() {
        let scratch = Scratch::new("engine-log");
        let store = &scratch.0;
        fs::write(store.join("LOG"), "of the open before").unwrap();
        let before = files(store).unwrap();
        fs::rename(store.join("LOG"), store.join("LOG.old.1")).unwrap();
        assert!(written(store, &before, 0).is_err(), "no log");
        fs::write(store.join("LOG"), LOG).unwrap();
        assert_eq!(
            written(store, &before, 2),
            Ok(([14877, 1500, 1493], [14877, 0, 1493]))
        );
        fs::write(store.join("LOG.old.2"), "").unwrap();
        assert!(written(store, &before, 0).unwrap_err().contains("rotated"));
    }

    /// An old log of the same session as `LOG` is the first part of this open's log, which every
    /// reader of `LOG` alone would miss.
    #[test]
    fn every_reader_refuses_a_log_that_was_begun_anew_within_the_open() {
        let scratch = Scratch::new("engine-log-rolled");
        let store = &scratch.0;
        let before = files(store).unwrap();
        fs::write(store.join("LOG"), LOG).unwrap();
        // The log of an earlier open.
        let other = LOG.replace("SAMPLE1", "SAMPLE0");
        fs::write(store.join("LOG.old.1"), other).unwrap();
        assert!(last_open_table_bytes(store).is_ok());
        assert!(whole_open(store).is_ok());

        fs::write(store.join("LOG.old.1"), LOG).unwrap();
        let refusals = [
            whole_open(store).map(drop),
            last_open_table_bytes(store).map(drop),
            reopened_clean(store, 1),
            recovered_nothing(store),
        ];
        for refused in refusals {
            assert!(refused.unwrap_err().contains("rotated"));
        }
        // With the old log there before the run, only the session tells.
        let before_too = Files {
            current: false,
            ..files(store).unwrap()
        };
        assert!(written(store, &before_too, 0)
            .unwrap_err()
            .contains("rotated"));
        assert!(written(store, &before, 0).unwrap_err().contains("rotated"));

        fs::remove_file(store.join("LOG.old.1")).unwrap();
        fs::write(store.join("LOG"), LOG.replace("DB Session ID:", "")).unwrap();
        assert!(whole_open(store).unwrap_err().contains("no session"));
    }

    /// The oldest log goes when the engine keeps no more, so a count of them says nothing.
    #[test]
    fn an_open_is_told_by_the_names_of_the_old_logs() {
        let scratch = Scratch::new("engine-log-trimmed");
        let store = &scratch.0;
        fs::write(store.join("LOG"), LOG).unwrap();
        fs::write(store.join("LOG.old.1"), "").unwrap();
        let before = files(store).unwrap();
        fs::remove_file(store.join("LOG.old.1")).unwrap();
        fs::write(store.join("LOG.old.2"), "").unwrap();
        assert!(one_open(store, &before).is_ok());
        fs::write(store.join("LOG.old.3"), "").unwrap();
        assert!(one_open(store, &before).is_err());
    }
}
