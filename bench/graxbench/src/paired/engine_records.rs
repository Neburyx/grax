//! What the engine's own files say of a run: each flush's entries and raw sizes, by family and by
//! what asked for the flush, and the settings every family ran with. Read after the store is
//! closed, from the log of the run's one open and the newest options file. It names no engine type.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::engine_log;

/// What asked for a flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// The engine itself: a full write buffer or a full write-ahead log.
    Engine,
    /// The close's flush of every family.
    Close,
    /// Any other flush that was asked for: the open's of its own record and `maintain`'s. The
    /// engine logs `maintain`'s flush of one family as it logs the open's, so they are one cause.
    Requested,
}

/// The finished flushes of one family for one reason. The sizes are as the engine states them: a
/// raw key holds the engine's own 8 bytes beside the key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Flushed {
    pub family: String,
    pub cause: Cause,
    /// The engine's own word for why.
    pub reason: String,
    pub tables: u64,
    pub entries: u64,
    pub raw_key_bytes: u64,
    pub raw_value_bytes: u64,
}

/// One family's settings, and what the run's tables of it were compressed with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Family {
    pub name: String,
    pub compression: String,
    pub bottommost_compression: String,
    pub compaction_style: String,
    pub prefix_extractor: String,
    /// The engine's code of each compression seen in the tables the run wrote of this family, by
    /// flush or compaction. Empty for a family it wrote no table of.
    pub table_compressions: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineRecords {
    pub max_background_jobs: i64,
    pub max_background_flushes: i64,
    pub max_background_compactions: i64,
    pub families: Vec<Family>,
    pub flushed: Vec<Flushed>,
    /// How many flush jobs there were of each cause. One job can flush many families, so the
    /// families' table counts do not add up to these.
    pub flush_jobs: BTreeMap<Cause, u64>,
}

/// A table of a flush as the log tells of it in three places.
#[derive(Default)]
struct Told {
    event: Option<(Flushed, u64)>,
    started: u64,
    finished: Vec<u64>,
}

struct Tables {
    flushed: Vec<Flushed>,
    jobs: BTreeMap<Cause, u64>,
    compressions: BTreeMap<String, BTreeSet<String>>,
}

/// The family, job and file number of a flush's text line about one table, and what follows.
fn flush_line(line: &str) -> Option<(&str, u64, u64, &str)> {
    let (before, after) = line.split_once("] Level-0 flush table #")?;
    let (before, job) = before.rsplit_once("] [JOB ")?;
    let family = before.rsplit_once('[')?.1;
    let (file, rest) = after.split_once(": ")?;
    Some((family, job.parse().ok()?, file.parse().ok()?, rest))
}

/// Every flush table of a whole log, each told of once by its event and once by each of its two
/// lines; and the compression of every table the log names.
fn read_log(log: &str) -> Result<Tables, String> {
    // That the log begins and ends whole and that every job finished.
    engine_log::tables(log)?;
    // Each flush job's reason, and how many of its starts have no table yet.
    let mut jobs: BTreeMap<u64, (String, Cause, i64)> = BTreeMap::new();
    let mut told: BTreeMap<(u64, String, u64), Told> = BTreeMap::new();
    let mut files = BTreeSet::new();
    let mut compressions: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // A close asks for one flush of every family and does not wait in that call, so only the
    // line of the request tells its flush from another that was asked for.
    let asks = |line: &str| line.ends_with("Manual atomic flush start.");
    let asked = log.lines().filter(|line| asks(line)).count();
    if asked != 1 {
        return Err(format!(
            "the engine's log asks {asked} times for a close's flush, not once"
        ));
    }
    let mut closing = false;
    for line in log.lines() {
        closing |= asks(line);
        if let Some((family, job, file, rest)) = flush_line(line) {
            let table = told.entry((job, family.into(), file)).or_default();
            if rest == "started" {
                table.started += 1;
            } else {
                let bytes = rest
                    .split_once(" bytes OK")
                    .and_then(|(n, _)| n.parse().ok());
                table
                    .finished
                    .push(bytes.ok_or_else(|| format!("a flush table did not end well: {line}"))?);
            }
            continue;
        }
        let Some((_, event)) = line.split_once("EVENT_LOG_v1 ") else {
            continue;
        };
        let unread = || format!("an unreadable event in the engine's log: {event}");
        let event: Value = serde_json::from_str(event).map_err(|_| unread())?;
        match event["event"].as_str() {
            Some("flush_started") => {
                let job = event["job"].as_u64().ok_or_else(unread)?;
                let reason = event["flush_reason"].as_str().ok_or_else(unread)?;
                let cause = match reason {
                    "Write Buffer Full" | "Write Buffer Manager" | "WAL Full" => Cause::Engine,
                    "Manual Flush" if closing => Cause::Close,
                    "Manual Flush" | "Manual Compaction" => Cause::Requested,
                    other => return Err(format!("a flush for a reason not known: {other}")),
                };
                jobs.entry(job).or_insert((reason.into(), cause, 0)).2 += 1;
            }
            Some("table_file_creation") => {
                let number = |value: &Value| value.as_u64().ok_or_else(unread);
                let text = |value: &Value| value.as_str().map(String::from).ok_or_else(unread);
                let (job, file) = (number(&event["job"])?, number(&event["file_number"])?);
                let family = text(&event["cf_name"])?;
                let properties = &event["table_properties"];
                if !files.insert(file) {
                    return Err(format!("table {file} is there twice"));
                }
                compressions
                    .entry(family.clone())
                    .or_default()
                    .insert(text(&properties["compression"])?);
                // A compaction's or a recovery's table is no flush record.
                let Some((reason, cause, waiting)) = jobs.get_mut(&job) else {
                    continue;
                };
                *waiting -= 1;
                let flushed = Flushed {
                    family: family.clone(),
                    cause: *cause,
                    reason: reason.clone(),
                    tables: 1,
                    entries: number(&properties["num_entries"])?,
                    raw_key_bytes: number(&properties["raw_key_size"])?,
                    raw_value_bytes: number(&properties["raw_value_size"])?,
                };
                let size = number(&event["file_size"])?;
                told.entry((job, family, file)).or_default().event = Some((flushed, size));
            }
            _ => {}
        }
    }
    if let Some((job, _)) = jobs.iter().find(|(_, job)| job.2 != 0) {
        return Err(format!(
            "flush job {job} has not one table for each of its starts"
        ));
    }
    let mut sums: BTreeMap<(String, Cause, String), Flushed> = BTreeMap::new();
    for ((job, family, file), table) in told {
        let whole = match (&table.event, table.started, &table.finished[..]) {
            (Some((_, size)), 1, [bytes]) => size == bytes,
            _ => false,
        };
        let (Some((one, _)), true) = (table.event, whole) else {
            return Err(format!(
                "flush table {file} of {family}, job {job}, is not told of whole and once"
            ));
        };
        let key = (family, one.cause, one.reason.clone());
        match sums.get_mut(&key) {
            None => drop(sums.insert(key, one)),
            Some(sum) => {
                let add = |sum: &mut u64, more| {
                    *sum = sum.checked_add(more).ok_or("more than 64 bits")?;
                    Ok::<_, &str>(())
                };
                add(&mut sum.tables, one.tables)?;
                add(&mut sum.entries, one.entries)?;
                add(&mut sum.raw_key_bytes, one.raw_key_bytes)?;
                add(&mut sum.raw_value_bytes, one.raw_value_bytes)?;
            }
        }
    }
    let mut counted = BTreeMap::new();
    for (_, cause, _) in jobs.values() {
        *counted.entry(*cause).or_default() += 1;
    }
    Ok(Tables {
        flushed: sums.into_values().collect(),
        jobs: counted,
        compressions,
    })
}

/// The settings an options file states, and the flushes and compressions of `log`, which is the
/// whole log of one open. Refuses a time at which the engine begins a new log; one begun because
/// the last was full is refused where the log is read.
pub fn records(log: &str, options: &str) -> Result<EngineRecords, String> {
    let mut database: BTreeMap<&str, &str> = BTreeMap::new();
    let mut families: Vec<(&str, BTreeMap<&str, &str>)> = Vec::new();
    let mut section = "";
    for line in options.lines().map(str::trim) {
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            section = name;
            let family = name.strip_prefix("CFOptions \"");
            if let Some(family) = family.and_then(|f| f.strip_suffix('"')) {
                families.push((family, BTreeMap::new()));
            }
        } else if let Some((key, value)) = line.split_once('=') {
            if section == "DBOptions" {
                database.insert(key, value);
            } else if section.starts_with("CFOptions ") {
                let family = families.last_mut().ok_or("settings of no family")?;
                family.1.insert(key, value);
            }
        }
    }
    let number = |key: &str| {
        let value = database.get(key).and_then(|value| value.parse().ok());
        value.ok_or_else(|| format!("the options state no {key}"))
    };
    if number("log_file_time_to_roll")? != 0 {
        return Err("the engine may begin a new log within a run".into());
    }
    let mut tables = read_log(log)?;
    let families = families
        .into_iter()
        .map(|(name, stated)| {
            let get = |key: &str| {
                let value = stated.get(key).map(|value| (*value).to_owned());
                value.ok_or_else(|| format!("the options state no {key} of {name}"))
            };
            Ok(Family {
                name: name.into(),
                compression: get("compression")?,
                bottommost_compression: get("bottommost_compression")?,
                compaction_style: get("compaction_style")?,
                prefix_extractor: get("prefix_extractor")?,
                table_compressions: tables.compressions.remove(name).unwrap_or_default(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    if families.is_empty() {
        return Err("the options name no family".into());
    }
    if let Some(name) = tables.compressions.keys().next() {
        return Err(format!("a table of {name}, which the options do not name"));
    }
    Ok(EngineRecords {
        max_background_jobs: number("max_background_jobs")?,
        max_background_flushes: number("max_background_flushes")?,
        max_background_compactions: number("max_background_compactions")?,
        families,
        flushed: tables.flushed,
        flush_jobs: tables.jobs,
    })
}

/// The records of the store's last open, by its log and its newest options file.
pub fn read(store: &Path) -> Result<EngineRecords, String> {
    let failed = |error: std::io::Error| format!("the engine's files: {error}");
    let mut newest: Option<(u64, std::path::PathBuf)> = None;
    for entry in fs::read_dir(store).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name();
        let number = name.to_str().and_then(|name| name.strip_prefix("OPTIONS-"));
        if let Some(number) = number.and_then(|number| number.parse().ok()) {
            if newest.as_ref().is_none_or(|(held, _)| number > *held) {
                newest = Some((number, entry.path()));
            }
        }
    }
    let (_, options) = newest.ok_or("the store has no options file")?;
    let log = engine_log::whole_open(store)?;
    let options = fs::read_to_string(options).map_err(failed)?;
    records(&log, &options)
}

#[cfg(test)]
mod tests {
    use grax_core::PropMap;

    use super::{
        super::{settings::Requested, tests::Scratch},
        *,
    };
    use crate::arm;

    /// One flush of two families in one job, one compaction, and a close's flush.
    const LOG: &str = concat!(
        "t RocksDB version: 11.8.1\n",
        r#"t EVENT_LOG_v1 {"job": 3, "event": "flush_started", "flush_reason": "Write Buffer Full"}"#,
        "\nt [db/flush_job.cc:1] [edges] [JOB 3] Level-0 flush table #10: started\n",
        r#"t EVENT_LOG_v1 {"cf_name": "edges", "job": 3, "event": "table_file_creation", "time_micros": 1, "file_number": 10, "file_size": 100, "table_properties": {"num_entries": 4, "raw_key_size": 64, "raw_value_size": 40, "compression": "a"}}"#,
        "\nt (Original Log Time t) [db/flush_job.cc:2] [edges] [JOB 3] Level-0 flush table #10: 100 bytes OK\n",
        r#"t EVENT_LOG_v1 {"job": 3, "event": "flush_finished"}"#,
        "\n",
        r#"t EVENT_LOG_v1 {"job": 4, "event": "compaction_started"}"#,
        "\n",
        r#"t EVENT_LOG_v1 {"cf_name": "edges", "job": 4, "event": "table_file_creation", "time_micros": 1, "file_number": 11, "file_size": 90, "table_properties": {"num_entries": 4, "raw_key_size": 64, "raw_value_size": 40, "compression": "b"}}"#,
        "\n",
        r#"t EVENT_LOG_v1 {"job": 4, "event": "compaction_finished", "num_output_files": 1}"#,
        "\nt [db/db_impl.cc:3] Manual atomic flush start.\n",
        r#"t EVENT_LOG_v1 {"job": 5, "event": "flush_started", "flush_reason": "Manual Flush"}"#,
        "\nt [db/flush_job.cc:1] [edges] [JOB 5] Level-0 flush table #12: started\n",
        r#"t EVENT_LOG_v1 {"cf_name": "edges", "job": 5, "event": "table_file_creation", "time_micros": 1, "file_number": 12, "file_size": 80, "table_properties": {"num_entries": 1, "raw_key_size": 16, "raw_value_size": 9, "compression": "a"}}"#,
        "\nt [db/flush_job.cc:2] [edges] [JOB 5] Level-0 flush table #12: 80 bytes OK\n",
        r#"t EVENT_LOG_v1 {"job": 5, "event": "flush_finished"}"#,
        "\nt [db/db_impl.cc:4] Shutdown complete\n",
    );

    const OPTIONS: &str = "\
[DBOptions]
  max_background_jobs=2
  max_background_flushes=-1
  max_background_compactions=-1
  max_log_file_size=16777216
  log_file_time_to_roll=0
[CFOptions \"edges\"]
  compression=kLZ4Compression
  bottommost_compression=kZSTD
  compaction_style=kCompactionStyleLevel
  prefix_extractor=nullptr
[TableOptions/BlockBasedTable \"edges\"]
  compression=another
[CFOptions \"meta\"]
  compression=kLZ4Compression
  bottommost_compression=kLZ4Compression
  compaction_style=kCompactionStyleLevel
  prefix_extractor=nullptr
";

    fn flushed(cause: Cause, reason: &str, sizes: [u64; 3]) -> Flushed {
        Flushed {
            family: "edges".into(),
            cause,
            reason: reason.into(),
            tables: 1,
            entries: sizes[0],
            raw_key_bytes: sizes[1],
            raw_value_bytes: sizes[2],
        }
    }

    #[test]
    fn flushes_are_told_apart_by_cause_and_compactions_left_out() {
        let records = records(LOG, OPTIONS).unwrap();
        assert_eq!(
            records.flushed,
            [
                flushed(Cause::Engine, "Write Buffer Full", [4, 64, 40]),
                flushed(Cause::Close, "Manual Flush", [1, 16, 9]),
            ]
        );
        let [edges, meta] = &records.families[..] else {
            panic!("{:?}", records.families);
        };
        // The compaction's table counts for compression, and a table's section is not a family's.
        assert_eq!(edges.table_compressions, ["a".into(), "b".into()].into());
        assert_eq!(edges.compression, "kLZ4Compression");
        assert_eq!(edges.bottommost_compression, "kZSTD");
        assert_eq!(edges.compaction_style, "kCompactionStyleLevel");
        assert_eq!(edges.prefix_extractor, "nullptr");
        assert!(meta.table_compressions.is_empty());
        assert_eq!(records.max_background_jobs, 2);
        assert_eq!(
            records.flush_jobs,
            [(Cause::Engine, 1), (Cause::Close, 1)].into()
        );
    }

    #[test]
    fn each_reason_has_its_cause_and_an_unknown_one_is_refused() {
        for (reason, cause) in [
            ("Write Buffer Full", Cause::Engine),
            ("Write Buffer Manager", Cause::Engine),
            ("WAL Full", Cause::Engine),
            ("Manual Flush", Cause::Requested),
            ("Manual Compaction", Cause::Requested),
        ] {
            let log = LOG.replace("Write Buffer Full", reason);
            let held = records(&log, OPTIONS).unwrap().flushed;
            // The close's flush also has the reason of a flush asked for, under its own cause.
            let found =
                (held.iter()).any(|flushed| flushed.reason == reason && flushed.cause == cause);
            assert!(found, "{reason}");
        }
        for reason in [
            "Shut down",
            "Error Recovery",
            "Auto Compaction",
            "Other Reasons",
        ] {
            let log = LOG.replace("Write Buffer Full", reason);
            let why = records(&log, OPTIONS).unwrap_err();
            assert!(why.ends_with(reason), "{why}");
        }
    }

    #[test]
    fn a_log_that_asks_for_no_close_flush_or_for_two_is_refused() {
        records(LOG, OPTIONS).unwrap();
        let marker = "Manual atomic flush start.";
        for (log, times) in [(without(marker), "0 times"), (twice(marker), "2 times")] {
            let why = records(&log, OPTIONS).unwrap_err();
            assert!(why.contains(times), "{why}");
        }
    }

    #[test]
    fn flushes_of_one_cause_are_summed() {
        // Both flushes before the close asks for its own.
        let marker = "t [db/db_impl.cc:3] Manual atomic flush start.\n";
        let log = LOG.replace(marker, "");
        let log = log.replace(
            "Shutdown complete",
            &format!("Shutdown\n{marker}t Shutdown complete"),
        );
        let log = log.replace("Write Buffer Full", "Manual Flush");
        let records = records(&log, OPTIONS).unwrap();
        let [sum] = &records.flushed[..] else {
            panic!("one cause");
        };
        assert_eq!(
            (
                sum.tables,
                sum.entries,
                sum.raw_key_bytes,
                sum.raw_value_bytes
            ),
            (2, 5, 80, 49)
        );
        assert_eq!(records.flush_jobs, [(Cause::Requested, 2)].into());
    }

    /// Flushes the engine starts by itself, on a store whose write-ahead log is let grow very
    /// little: they are told apart from the close's, and between them they hold every row.
    #[test]
    fn a_flush_the_engine_starts_is_recorded_apart_from_the_close_s() {
        // redb keeps no log.
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("engine-flush");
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
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let records = read(&path).unwrap();
        let nodes: Vec<_> = (records.flushed.iter())
            .filter(|flushed| flushed.family == "nodes")
            .collect();
        let engine = nodes.iter().find(|flushed| flushed.cause == Cause::Engine);
        let reason = &engine.expect("a flush of the engine's own").reason;
        assert!(["WAL Full", "Write Buffer Full", "Write Buffer Manager"].contains(&&reason[..]));
        assert!(nodes.iter().any(|flushed| flushed.cause == Cause::Close));
        assert_eq!(
            nodes.iter().map(|flushed| flushed.entries).sum::<u64>(),
            40_000
        );
        assert!(records.flush_jobs[&Cause::Engine] >= 1);
        assert_eq!(records.flush_jobs[&Cause::Close], 1);
    }

    /// One open with a flush and a close, by the arm's own calls.
    fn open_and_close(database: grax_storage::Database) {
        let write = database.begin_write().unwrap();
        write.create_node(Vec::new(), PropMap::new()).unwrap();
        write.commit().unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn old_logs_of_earlier_opens_are_accepted_and_a_roll_within_the_run_is_refused() {
        // redb keeps no log.
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("engine-records-old-logs");
        let path = scratch.0.join("store");
        let settings = Requested::defaults(32 << 20);
        open_and_close(arm::create(&path, &settings).unwrap());
        for _ in 0..2 {
            open_and_close(arm::open(&path, &settings).unwrap());
        }
        let old = fs::read_dir(&path).unwrap().filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with("LOG.old.")
        });
        assert!(old.count() >= 2);
        read(&path).unwrap();

        // What a roll leaves: an earlier part with the header lines of this same open.
        fs::copy(path.join("LOG"), path.join("LOG.old.1")).unwrap();
        let why = read(&path).unwrap_err();
        assert!(why.contains("rotated"), "{why}");
    }

    fn without(line_holding: &str) -> String {
        let lines: Vec<_> = LOG.lines().filter(|l| !l.contains(line_holding)).collect();
        assert!(lines.len() < LOG.lines().count());
        lines.join("\n") + "\n"
    }

    fn twice(line_holding: &str) -> String {
        let line = LOG.lines().find(|l| l.contains(line_holding)).unwrap();
        LOG.replacen(line, &format!("{line}\n{line}"), 1)
    }

    #[test]
    fn a_missing_duplicate_or_cut_record_is_refused() {
        // What the changes are made from is itself accepted.
        records(LOG, OPTIONS).unwrap();
        let event = r#""file_number": 10"#;
        let (started, ended) = ("#10: started", "#10: 100 bytes OK");
        for log in [
            without(event),
            without(started),
            without(ended),
            without(r#""job": 3, "event": "flush_finished""#),
            twice(event),
            twice(started),
            twice(ended),
            // A second start of the job with no table of its own.
            twice(r#""job": 3, "event": "flush_started""#).replacen(
                r#"t EVENT_LOG_v1 {"job": 3, "event": "flush_finished"}"#,
                concat!(
                    r#"t EVENT_LOG_v1 {"job": 3, "event": "flush_finished"}"#,
                    "\n",
                    r#"t EVENT_LOG_v1 {"job": 3, "event": "flush_finished"}"#
                ),
                1,
            ),
            LOG.replace("#10: 100 bytes OK", "#10: 101 bytes OK"),
            LOG.replace("#10: 100 bytes OK", "#10: 100 bytes IO error"),
            LOG.replace("Shutdown complete\n", ""),
            without("RocksDB version"),
        ] {
            assert!(records(&log, OPTIONS).is_err(), "{log}");
        }
    }

    /// A job's start, table and end all listed a second time leaves its counts in step: only the
    /// table's number tells.
    #[test]
    fn a_table_listed_again_with_its_start_and_end_is_refused() {
        records(LOG, OPTIONS).unwrap();
        let mut log = LOG.to_owned();
        for event in [
            r#""job": 3, "event": "flush_started""#,
            r#""file_number": 10"#,
            r#""job": 3, "event": "flush_finished""#,
        ] {
            let line = log
                .lines()
                .find(|line| line.contains(event))
                .unwrap()
                .to_owned();
            log = log.replacen(&line, &format!("{line}\n{line}"), 1);
        }
        let why = records(&log, OPTIONS).unwrap_err();
        assert!(why.contains("there twice"), "{why}");
    }

    #[test]
    fn options_that_do_not_state_it_all_or_allow_a_new_log_are_refused() {
        // What the changes are made from is itself accepted.
        records(LOG, OPTIONS).unwrap();
        for options in [
            OPTIONS.replace("log_file_time_to_roll=0", "log_file_time_to_roll=60"),
            OPTIONS.replace("max_background_jobs=2", ""),
            OPTIONS.replace("[CFOptions \"edges\"]", "[CFOptions \"nodes\"]"),
            OPTIONS.replacen("prefix_extractor=nullptr", "", 1),
            OPTIONS.split("[CFOptions").next().unwrap().to_owned(),
        ] {
            assert!(records(LOG, &options).is_err(), "{options}");
        }
    }
}
