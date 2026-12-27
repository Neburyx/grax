//! The three memory scenarios, as calls on an open store: a burst with snapshots held, a full
//! compaction once they are released and repeated reads of the largest degree. Each is refused
//! without a witness that its work happened, and its side file without the readings it needs, both
//! when it is run and when its record is read. The same source in both builds.

use std::{
    fs,
    ops::Range,
    path::Path,
    slice,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use grax_storage::{Database, MaintenanceOutcome, SnapshotRead};
use serde::{Deserialize, Serialize};

use super::{
    drive::runs,
    identity::{is_sha256, sha256_hex},
    memory::{self, Pressure, ENGINE_FIGURES},
    memory_series::{entries, sample_while, Entry, Read, Series},
    quiesce::{await_quiescence, EngineWork, Rule},
    read_phase::{self, Planned},
    reads,
    record::named,
    record::{Figure, PhaseRecord, Record, RunMode},
    Outcome,
};
use crate::arm;

/// The engine's accounting rows that RocksDB states it cannot give.
const GAPS: [&str; 2] = [
    "accounting_governed_read_reservations_bytes",
    "accounting_compaction_work_bytes",
];
/// How much longer than an interval a further sample is waited for.
const SAMPLE_LIMIT: Duration = Duration::from_secs(60);

/// How often a run's scenario is sampled.
pub const INTERVAL: Duration = Duration::from_secs(1);
/// How many further samples a run waits for, its snapshots still held, once the burst is written.
pub const HOLD: u64 = 10;

/// The scenario a run is asked for. A burst is the whole of the fixture's, written by ingest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scenario", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scenario {
    HeldBurst { edges_per_commit: u64 },
    ReleaseCompaction { edges_per_commit: u64 },
    LargestReads { seed: u64, count: u64 },
}

impl Scenario {
    /// The edges to a commit of a scenario that writes a burst.
    pub fn burst(self) -> Option<u64> {
        match self {
            Scenario::HeldBurst { edges_per_commit }
            | Scenario::ReleaseCompaction { edges_per_commit } => Some(edges_per_commit),
            Scenario::LargestReads { .. } => None,
        }
    }
}

/// A scenario's phase in a record: what was asked and what it left.
#[derive(Debug, Serialize, Deserialize)]
pub struct Details {
    #[serde(flatten)]
    pub asked: Scenario,
    pub report: Report,
}

/// What a held snapshot shows, which must not change while it is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seen {
    pub commit_seq: u64,
    pub edges: u64,
}

/// What the engine said of its background work before and after.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Background {
    Observed {
        before: EngineWork,
        after: EngineWork,
    },
    NotObservable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Held {
    /// Since the first snapshot.
    pub commits: u64,
    pub snapshots: Vec<Seen>,
    /// The samples waited for after the work.
    pub hold: u64,
    /// From the `held-start` line to the return of the work. A time, so a run that only checks
    /// leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returned_after_ms: Option<u64>,
    pub background: Background,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Compaction {
    pub work_performed: bool,
    pub background: Background,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reads {
    pub cell: String,
    pub reads: u64,
    pub rows: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "scenario", deny_unknown_fields)]
pub enum Witness {
    HeldBurst {
        held: Held,
    },
    ReleaseCompaction {
        held: Held,
        compaction: Box<Compaction>,
    },
    LargestReads {
        reads: Reads,
    },
}

/// What a scenario leaves once its side file has been accepted.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub witness: Witness,
    pub side_sha256: String,
    pub baseline: Entry,
}

/// Starts a series in a side file, which may not lie in the store: the file would be measured as
/// part of what it describes.
pub fn start(store: &Path, side: &Path, database: &Database, read: &Read) -> Outcome<Series> {
    let folder = side
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if fs::canonicalize(folder)?.starts_with(fs::canonicalize(store)?) {
        return Err("the side file would be inside the store".into());
    }
    Series::start(side, database, read)
}

fn snapshot(database: &Database) -> Outcome<(SnapshotRead, Seen)> {
    let held = database.snapshot_read()?;
    let seen = Seen {
        commit_seq: held.commit_seq()?,
        edges: held.edge_count()?,
    };
    Ok((held, seen))
}

/// Reads each held snapshot again, and refuses one that no longer shows what it did.
fn reread(snapshots: &[(SnapshotRead, Seen)]) -> Outcome<Vec<Seen>> {
    snapshots
        .iter()
        .map(|(held, seen)| {
            let now = Seen {
                commit_seq: held.commit_seq()?,
                edges: held.edge_count()?,
            };
            if now != *seen {
                return Err(format!("a held snapshot showed {seen:?} and now {now:?}").into());
            }
            Ok(now)
        })
        .collect()
}

/// Whether the second reading shows a compaction since the first. A flush only adds files at level
/// 0, so it changes no other level and lowers no count. A compaction whose changes to the levels
/// offset each other is not shown.
fn compaction_shown(before: &EngineWork, after: &EngineWork) -> bool {
    let (was, is) = (&before.level_files, &after.level_files);
    was[1..] != is[1..]
        || is[0] < was[0]
        || (was == is && before.live_table_bytes != after.live_table_bytes)
}

fn background(work: Option<(EngineWork, EngineWork)>) -> Background {
    work.map_or(Background::NotObservable, |(before, after)| {
        Background::Observed { before, after }
    })
}

/// A burst happened, its commits were waited for, and an engine that reports its background work
/// flushed or compacted.
fn held_witness(
    commits: u64,
    disk_waits: bool,
    work: Option<(EngineWork, EngineWork)>,
) -> Result<Background, &'static str> {
    if commits == 0 {
        return Err("no commit was made while the snapshots were held");
    }
    if !disk_waits {
        return Err("commits that do not wait for the disk witness nothing");
    }
    let idle = work.is_some_and(|(before, after)| {
        after.keyspace_flushes <= before.keyspace_flushes && !compaction_shown(&before, &after)
    });
    if idle {
        return Err("no flush and no compaction while the snapshots were held");
    }
    Ok(background(work))
}

/// `maintain` flushes before it compacts, and may report work for the flush alone.
fn compaction_witness(
    work_performed: bool,
    work: Option<(EngineWork, EngineWork)>,
) -> Result<Compaction, &'static str> {
    if let Some((before, after)) = work {
        if !work_performed || !compaction_shown(&before, &after) {
            return Err("no compaction is shown after the snapshots were released");
        }
    }
    Ok(Compaction {
        work_performed,
        background: background(work),
    })
}

/// Holds a snapshot across `work`, the caller's burst and wait, which may take more of them through
/// the call it is given. Sampling goes on for `hold` further samples once `work` has returned.
pub fn held(
    series: &mut Series,
    database: &Database,
    interval: Duration,
    hold: u64,
    read: &Read,
    disk_waits: bool,
    work: impl FnOnce(&Database, &mut dyn FnMut() -> Outcome<()>) -> Outcome<()>,
) -> Outcome<Held> {
    let started = Instant::now();
    series.boundary("held-start", database, read)?;
    let mut snapshots = vec![snapshot(database)?];
    let before = arm::engine_work(database)?;
    let (sampled, samples) = mpsc::channel();
    let mut sample = Series::sampler(database, read);
    let take = move || {
        let taken = sample();
        let _ = sampled.send(());
        taken
    };
    let inside = || -> Outcome<Duration> {
        let mut hold_one = || -> Outcome<()> {
            snapshots.push(snapshot(database)?);
            Ok(())
        };
        work(database, &mut hold_one)?;
        let returned = started.elapsed();
        while samples.try_recv().is_ok() {}
        // The first to come may have begun before `work` returned, so one more is waited for. A
        // sampler that has ended closes the channel, and its error is what is returned.
        for _ in 0..=hold {
            samples
                .recv_timeout(interval.saturating_add(SAMPLE_LIMIT))
                .map_err(|_| "no further sample was taken while the snapshots were held")?;
        }
        Ok(returned)
    };
    let returned = sample_while(series, "held", interval, take, inside)??;
    series.boundary("held-end", database, read)?;
    let after = arm::engine_work(database)?;
    let commits = database
        .commit_seq()?
        .saturating_sub(snapshots[0].1.commit_seq);
    let seen = reread(&snapshots)?;
    drop(snapshots);
    series.boundary("released", database, read)?;
    Ok(Held {
        commits,
        snapshots: seen,
        hold,
        returned_after_ms: Some(u64::try_from(returned.as_millis())?),
        background: held_witness(commits, disk_waits, before.zip(after))?,
    })
}

/// Samples a full `maintain` and requires that a compaction is shown, where the engine can show
/// one. The caller has dropped its snapshots. The wait for a quiet store before it is sampled too.
pub fn compacted(
    series: &mut Series,
    database: &mut Database,
    interval: Duration,
    quiet: &Rule,
    read: &Read,
) -> Outcome<Compaction> {
    // The figures of a reading are read one after another, so the first is taken on a quiet store:
    // background work under way could otherwise mix two states into it.
    let store: &Database = database;
    let take = Series::sampler(store, read);
    let began = Instant::now();
    let wait = || await_quiescence(store, quiet, &mut || began.elapsed(), &mut thread::sleep);
    sample_while(series, "settle", interval, take, wait)??;
    let before = arm::engine_work(database)?;
    let outcome = series.maintain(database, interval, read)?;
    let after = arm::engine_work(database)?;
    series.boundary("compacted", database, read)?;
    let performed = matches!(outcome, MaintenanceOutcome::WorkPerformed);
    Ok(compaction_witness(performed, before.zip(after))?)
}

/// Samples the planned reads of a cell, which must find what was planned.
pub fn repeated(
    series: &mut Series,
    database: &Database,
    interval: Duration,
    read: &Read,
    cell_read: reads::Read,
    planned: &Planned,
) -> Outcome<Reads> {
    if planned.starts.is_empty() {
        return Err("no reads are planned".into());
    }
    let take = Series::sampler(database, read);
    let work = || read_phase::run(database, cell_read, planned, None);
    sample_while(series, "reads", interval, take, work)??;
    Ok(Reads {
        cell: planned.cell.clone(),
        reads: planned.starts.len() as u64,
        rows: planned.expected.rows,
    })
}

/// Every line holds every reading the engine can give: RocksDB all but its stated gaps, redb none
/// of the engine's.
fn required(lines: &[Entry], rocksdb: bool) -> Result<(), String> {
    let first = lines.first().ok_or("the side file is empty")?;
    if first.point != "baseline" || first.wall_ms.is_none() {
        return Err("the first line is not a baseline with its time of day".into());
    }
    for (at, line) in lines.iter().enumerate() {
        let refused = |what: String| Err(format!("line {at} at {}: {what}", line.point));
        if let Some((name, _)) = line
            .figures
            .iter()
            .find(|(_, figure)| matches!(figure, Figure::Failed { .. }))
        {
            return refused(format!("{name} failed"));
        }
        for name in memory::names().filter(|name| !name.starts_with("start_")) {
            let Some(figure) = line.figures.get(name) else {
                return refused(format!("{name} is absent"));
            };
            let engine = ENGINE_FIGURES.contains(&name);
            let inapplicable = matches!(figure, Figure::Inapplicable { .. });
            let expected = match rocksdb {
                true => GAPS.contains(&name),
                false => engine,
            };
            // RocksDB may come to give a gap, which is then a reading like any other.
            if inapplicable != expected && (inapplicable || !rocksdb) {
                return refused(format!("{name} is {figure:?}"));
            }
        }
        let pressure = match &line.pressure {
            Some(Ok(Pressure::Read { unverified, .. })) => rocksdb && unverified.is_empty(),
            Some(Ok(Pressure::Inapplicable(_))) => !rocksdb,
            _ => false,
        };
        if !pressure {
            return refused(format!("pressure is {:?}", line.pressure));
        }
    }
    Ok(())
}

/// The points a scenario's side file must hold. A sampled one may show at its edges only.
fn marks(witness: &Witness) -> &'static [&'static str] {
    const HELD: [&str; 7] = [
        "held-start",
        "held",
        "held-end",
        "released",
        "settle",
        "maintain",
        "compacted",
    ];
    match witness {
        Witness::HeldBurst { .. } => &HELD[..4],
        Witness::ReleaseCompaction { .. } => &HELD,
        Witness::LargestReads { .. } => &["reads"],
    }
}

/// Whether the commit of `ids` completes one or more of the first three quarters of `burst`: a
/// further snapshot is taken after it.
pub fn completes_quarter(burst: &Range<u64>, ids: &Range<u64>) -> bool {
    let total = burst.end - burst.start;
    let quarters = |edge: u64| (edge - burst.start) * 4 / total;
    quarters(ids.start) < 3 && quarters(ids.end) > quarters(ids.start)
}

/// The commits of a burst from `base` to `end` edges, and what the snapshots of it show: the
/// base and then the quarters.
fn of_burst(base: Seen, end: u64, per_commit: u64) -> (u64, Vec<Seen>) {
    let burst = base.edges..end;
    let (mut commits, mut seen) = (0, vec![base]);
    for ids in runs(burst.clone(), per_commit) {
        commits += 1;
        if completes_quarter(&burst, &ids) {
            seen.push(Seen {
                commit_seq: base.commit_seq + commits,
                edges: ids.end,
            });
        }
    }
    (commits, seen)
}

/// What a record says of the run a scenario was in.
pub struct Ran<'a> {
    pub engine: &'a str,
    pub measuring: bool,
    /// What the base held.
    pub base: Seen,
    /// The edges once a burst is written.
    pub end: u64,
    /// The cell of the largest degree, and that degree.
    pub largest: (&'a str, u64),
}

/// Refuses a record's scenario whose witness is not of what was asked, of its burst or of the
/// engine's kind, or whose baseline or hash is not one.
pub fn check(details: &Details, ran: &Ran<'_>) -> Result<(), String> {
    let engine = ran.engine;
    named(engine)?;
    let rocksdb = engine == "rocksdb";
    let report = &details.report;
    if !is_sha256(&report.side_sha256) {
        return Err("the side file has no hash".into());
    }
    required(slice::from_ref(&report.baseline), rocksdb)?;
    let work = |background: &Background| {
        let work = match background {
            Background::Observed { before, after } => Some((*before, *after)),
            Background::NotObservable => None,
        };
        // A scenario starts from a quiet store, so that its witness is of its own work.
        let busy = work.is_some_and(|(before, _)| {
            before.running_flushes > 0 || before.running_compactions > 0
        });
        match (work.is_some() == rocksdb, busy) {
            (false, _) => Err("a witness of the other engine's kind"),
            (_, true) => Err("the engine was at work before the scenario"),
            _ => Ok(work),
        }
    };
    let held = |held: &Held| -> Result<(), &'static str> {
        if held.hold != HOLD {
            return Err("not the hold of a run");
        }
        if held.returned_after_ms.is_some() != ran.measuring {
            return Err("a time goes with a measuring run, and no other");
        }
        let per_commit = details.asked.burst().filter(|edges| *edges > 0);
        let per_commit = per_commit.ok_or("a burst of no commits")?;
        let (commits, snapshots) = of_burst(ran.base, ran.end, per_commit);
        if held.commits != commits {
            return Err("not the commits of the burst");
        }
        if held.snapshots != snapshots {
            return Err("not the snapshots of the burst");
        }
        held_witness(held.commits, true, work(&held.background)?).map(drop)
    };
    match (&details.asked, &report.witness) {
        (Scenario::HeldBurst { .. }, Witness::HeldBurst { held: was }) => held(was)?,
        (
            Scenario::ReleaseCompaction { .. },
            Witness::ReleaseCompaction {
                held: was,
                compaction,
            },
        ) => {
            held(was)?;
            let found = work(&compaction.background)?;
            compaction_witness(compaction.work_performed, found)?;
        }
        (Scenario::LargestReads { count, .. }, Witness::LargestReads { reads }) => {
            let (cell, degree) = ran.largest;
            if reads.cell != cell || reads.reads != *count || reads.rows != degree * count {
                return Err("not the reads of the largest degree that were asked for".into());
            }
        }
        _ => return Err("a witness of another scenario".into()),
    }
    Ok(())
}

/// No two successive lines of such a run's side file, from the burst's start to the end of the
/// reads, lie further apart. A span shorter than a sampling interval may hold no timed sample.
pub const LONGEST_GAP: Duration = Duration::from_secs(5);
const LOST: &str = "the samples beside the burst and its reads stopped for too long";

/// The side file of a run whose reads after a burst were timed: its hash, first line, and how it
/// was sampled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sampled {
    pub side_sha256: String,
    pub baseline: Entry,
    /// The lines the sampler took beside the burst and the reads, the boundaries not counted.
    pub samples: u64,
    pub longest_gap_ms: u64,
}

/// The timed samples of the lines, and the longest time between two successive ones, from the
/// burst's start to the reads' end.
fn spread(lines: &[Entry]) -> Outcome<(u64, u64)> {
    let at = |point: &str| {
        let found = lines.iter().position(|line| line.point == point);
        found.ok_or_else(|| format!("the side file has no {point} line"))
    };
    let span = lines.get(at("burst-start")?..=at("reads-end")?);
    let span = span.ok_or("the reads ended before the burst began")?;
    let timed = span
        .iter()
        .filter(|l| l.point == "burst" || l.point == "reads");
    let gaps = span
        .windows(2)
        .map(|two| two[1].at_ms.saturating_sub(two[0].at_ms));
    Ok((timed.count() as u64, gaps.max().unwrap_or(0)))
}

/// Applies the required readings to the whole side file of such a run.
pub fn sampled(side: &Path) -> Outcome<Sampled> {
    let bytes = fs::read(side)?;
    let lines = entries(side)?;
    required(&lines, arm::ARM == "rocksdb")?;
    let (samples, longest_gap_ms) = spread(&lines)?;
    if u128::from(longest_gap_ms) > LONGEST_GAP.as_millis() {
        return Err(LOST.into());
    }
    Ok(Sampled {
        samples,
        longest_gap_ms,
        side_sha256: sha256_hex(&bytes),
        baseline: lines.into_iter().next().ok_or("the side file is empty")?,
    })
}

/// A measuring run with a read after a burst was sampled, and no other run says it was.
pub fn check_sampled(record: &Record) -> Result<(), String> {
    let after =
        |phase: &PhaseRecord| phase.kind == "read" && phase.details["observation"] == "post_burst";
    let wanted = record.mode == RunMode::Measure && record.phases.iter().any(after);
    let Some(sampled) = &record.series else {
        return match wanted {
            true => Err("a measured read after a burst, and no samples".into()),
            false => Ok(()),
        };
    };
    if !wanted || !is_sha256(&sampled.side_sha256) {
        return Err("samples that are not of a measured read after a burst".into());
    }
    if u128::from(sampled.longest_gap_ms) > LONGEST_GAP.as_millis() {
        return Err(LOST.into());
    }
    required(
        slice::from_ref(&sampled.baseline),
        record.build.engine == "rocksdb",
    )
}

/// Applies the required readings and points to the whole side file, and gives its hash and first
/// line.
pub fn finish(side: &Path, witness: Witness) -> Outcome<Report> {
    let bytes = fs::read(side)?;
    let lines = entries(side)?;
    required(&lines, arm::ARM == "rocksdb")?;
    for mark in marks(&witness) {
        let is = |line: &Entry| line.point.strip_suffix("-edge").unwrap_or(&line.point) == *mark;
        if !lines.iter().any(is) {
            return Err(format!("the side file has no {mark} line").into());
        }
    }
    Ok(Report {
        witness,
        side_sha256: sha256_hex(&bytes),
        baseline: lines.into_iter().next().ok_or("the side file is empty")?,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        process::Command,
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc,
        },
    };

    use grax_core::PropMap;

    use super::{
        super::{
            drive::WritePath,
            fixture::{tests::made, Order, Shape},
            fixture_store::{append, load},
            memory::tests::host_answers,
            record::Figures,
            settings::Requested,
            tests::Scratch,
        },
        *,
    };

    const SHORT: Duration = Duration::from_millis(5);
    const QUIET: Rule = Rule {
        interval: Duration::from_millis(20),
        window: Duration::from_millis(200),
        limit: Duration::from_secs(120),
    };

    fn opened(name: &str, requested: &Requested) -> (Scratch, Database, Series) {
        let scratch = Scratch::new(name);
        let path = scratch.0.join("store");
        let database = arm::create(&path, requested).unwrap();
        let side = scratch.0.join("side");
        let series = start(&path, &side, &database, &host_answers).unwrap();
        (scratch, database, series)
    }

    fn small(name: &str) -> (Scratch, Database, Series) {
        opened(name, &Requested::defaults(32 << 20))
    }

    fn points(scratch: &Scratch) -> Vec<String> {
        let read = entries(&scratch.0.join("side")).unwrap();
        read.into_iter().map(|entry| entry.point).collect()
    }

    fn wait_quiet(database: &Database) {
        let began = Instant::now();
        let mut clock = || began.elapsed();
        await_quiescence(database, &QUIET, &mut clock, &mut thread::sleep).unwrap();
    }

    fn work(levels: [u64; 7], flushes: u64, bytes: u64) -> EngineWork {
        EngineWork {
            keyspace_flushes: flushes,
            live_table_bytes: bytes,
            level_files: levels,
            ..EngineWork::default()
        }
    }

    #[test]
    fn a_side_file_whose_samples_stopped_is_refused_and_a_short_one_says_it_has_none() {
        let (scratch, database, mut series) = small("scenario-spread");
        for point in ["burst-start", "reads", "reads-end"] {
            series.boundary(point, &database, &host_answers).unwrap();
        }
        let side = scratch.0.join("side");
        let lines = entries(&side).unwrap();
        // The lines with these times after the baseline's, in another file.
        let at = |times: [u64; 3], kept: &[usize]| {
            let mut text = String::new();
            for &line in kept {
                let mut entry: serde_json::Value = serde_json::to_value(&lines[line]).unwrap();
                entry["at_ms"] = [0, times[0], times[1], times[2]][line].into();
                text += &format!("{entry}\n");
            }
            let other = scratch.0.join("other");
            fs::write(&other, text).unwrap();
            sampled(&other)
        };
        let all = [0, 1, 2, 3];
        let held = at([10, 1_010, 6_010], &all).unwrap();
        assert_eq!((held.samples, held.longest_gap_ms), (1, 5_000));
        // The sample left out: the two boundaries alone, a short and then a long time apart.
        let short = at([10, 0, 900], &[0, 1, 3]).unwrap();
        assert_eq!((short.samples, short.longest_gap_ms), (0, 890));
        for refused in [at([10, 1_010, 6_011], &all), at([10, 0, 5_011], &[0, 1, 3])] {
            assert_eq!(refused.unwrap_err().to_string(), LOST);
        }
        assert!(at([10, 1_010, 2_000], &[0, 2, 3]).is_err());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_compaction_is_shown_by_the_levels_and_never_by_a_flush() {
        let before = work([2, 0, 0, 0, 0, 0, 1], 1, 100);
        let shown = |levels, bytes| compaction_shown(&before, &work(levels, 2, bytes));
        // A flush, and no change at all.
        assert!(!shown([3, 0, 0, 0, 0, 0, 1], 150));
        assert!(!shown([2, 0, 0, 0, 0, 0, 1], 100));
        assert!(shown([1, 0, 0, 0, 0, 0, 1], 100));
        assert!(shown([3, 0, 0, 0, 0, 0, 2], 100));
        assert!(shown([2, 1, 0, 0, 0, 0, 1], 100));
        assert!(shown([2, 0, 0, 0, 0, 0, 1], 99));

        let after = work([0, 0, 0, 0, 0, 0, 1], 2, 90);
        let flush = work([3, 0, 0, 0, 0, 0, 1], 2, 150);
        assert!(compaction_witness(true, Some((before, after))).is_ok());
        assert!(compaction_witness(false, Some((before, after))).is_err());
        assert!(compaction_witness(true, Some((before, flush))).is_err());
        // An engine that shows nothing records whatever `maintain` said.
        for performed in [true, false] {
            let recorded = compaction_witness(performed, None).unwrap();
            assert_eq!(recorded.work_performed, performed);
            assert_eq!(recorded.background, Background::NotObservable);
        }
    }

    #[test]
    fn the_held_witness_needs_commits_that_wait_and_work_of_the_engine() {
        let before = work([2, 0, 0, 0, 0, 0, 1], 1, 100);
        let flushed = work([3, 0, 0, 0, 0, 0, 1], 2, 150);
        let compacted = work([0, 0, 0, 0, 0, 0, 1], 1, 90);
        for after in [flushed, compacted] {
            assert!(held_witness(1, true, Some((before, after))).is_ok());
            assert!(held_witness(0, true, Some((before, after))).is_err());
            assert!(held_witness(1, false, Some((before, after))).is_err());
        }
        assert!(held_witness(1, true, Some((before, before))).is_err());
        assert_eq!(held_witness(1, true, None), Ok(Background::NotObservable));
        assert!(held_witness(0, true, None).is_err());
        assert!(held_witness(1, false, None).is_err());
    }

    #[test]
    fn work_that_writes_nothing_is_refused_after_the_further_samples() {
        let (scratch, database, mut series) = small("scenario-idle");
        let idle = |_: &Database, _: &mut dyn FnMut() -> Outcome<()>| Ok(());
        let said = held(&mut series, &database, SHORT, 5, &host_answers, true, idle);
        assert_eq!(
            said.unwrap_err().to_string(),
            "no commit was made while the snapshots were held"
        );
        let read = points(&scratch);
        let at = |point: &str| read.iter().position(|read| read == point).unwrap();
        let sampled = &read[at("held-start") + 1..at("held-end")];
        assert!(sampled.len() >= 5);
        assert!(sampled
            .iter()
            .all(|point| point == "held" || point == "held-edge"));
        assert_eq!(read.last().unwrap(), "released");
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn the_samples_waited_for_began_after_the_work_returned() {
        let (scratch, database, mut series) = small("scenario-late");
        let returned = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicUsize::new(0));
        let (after, taken) = (Arc::clone(&returned), Arc::clone(&reads));
        // The first figure a sample reads says whether it began after the work returned.
        let marked = move |path: &str| -> io::Result<String> {
            if path == "/proc/self/status" {
                taken.fetch_add(1, Ordering::SeqCst);
                if after.load(Ordering::SeqCst) {
                    return Ok("VmHWM: 99 kB\nVmRSS: 3 kB\nRssAnon: 1 kB\nRssFile: 2 kB\n".into());
                }
            }
            host_answers(path)
        };
        let hold = 5;
        // Lasts until far more samples than are waited for have been taken: each reads the status
        // four times.
        let slow = |_: &Database, _: &mut dyn FnMut() -> Outcome<()>| {
            let began = Instant::now();
            while reads.load(Ordering::SeqCst) < 4 * 20 {
                if began.elapsed() > SAMPLE_LIMIT {
                    return Err("too few samples".into());
                }
                thread::sleep(SHORT);
            }
            returned.store(true, Ordering::SeqCst);
            Ok(())
        };
        let said = held(&mut series, &database, SHORT, hold, &marked, true, slow);
        assert_eq!(
            said.unwrap_err().to_string(),
            "no commit was made while the snapshots were held"
        );
        let read = entries(&scratch.0.join("side")).unwrap();
        let later = read
            .iter()
            .take_while(|line| line.point != "held-end")
            .filter(|line| line.point == "held" || line.point == "held-edge")
            .filter(|line| {
                line.figures["peak_resident_bytes"] == Figure::Measured { value: 99 << 10 }
            })
            .count();
        assert!(later as u64 >= hold, "{later}");
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_sampler_that_dies_ends_the_wait() {
        let (_scratch, database, mut series) = small("scenario-dead");
        let caller = thread::current().id();
        let reads = AtomicUsize::new(0);
        let dies = move |path: &str| -> io::Result<String> {
            // The sampling thread reads until it has taken a few samples.
            if thread::current().id() != caller && reads.fetch_add(1, Ordering::SeqCst) > 30 {
                panic!("planted");
            }
            host_answers(path)
        };
        let idle = |_: &Database, _: &mut dyn FnMut() -> Outcome<()>| Ok(());
        let began = Instant::now();
        let said = held(&mut series, &database, SHORT, 100_000, &dies, true, idle);
        assert_eq!(
            said.unwrap_err().to_string(),
            "the sampling thread panicked"
        );
        assert!(began.elapsed() < SAMPLE_LIMIT);
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_held_snapshot_that_shows_another_figure_is_refused() {
        let (_scratch, database, _) = small("scenario-reread");
        let mut snapshots = vec![snapshot(&database).unwrap()];
        let write = database.begin_write().unwrap();
        write.create_node(Vec::new(), PropMap::new()).unwrap();
        write.commit().unwrap();
        snapshots.push(snapshot(&database).unwrap());
        let seen = reread(&snapshots).unwrap();
        assert_eq!(seen[1].commit_seq, seen[0].commit_seq + 1);
        for change in [
            |seen: &mut Seen| seen.commit_seq += 1,
            |seen: &mut Seen| seen.edges += 1,
        ] {
            let held = snapshots[1].1;
            change(&mut snapshots[1].1);
            assert!(reread(&snapshots).is_err());
            snapshots[1].1 = held;
        }
        drop(snapshots);
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    /// The burst of 20,000 edges flushes with a log trigger at its floor, which the tiny shape's
    /// own burst does not.
    #[test]
    fn a_burst_that_flushes_is_held_and_its_release_compacted() {
        let shape = Shape {
            nodes: 1_000,
            burst: 20_000,
            ..Shape::tiny()
        };
        let fixture = made(shape);
        let requested = Requested {
            log_flush_trigger_bytes: 1 << 20,
            ..Requested::defaults(32 << 20)
        };
        let (scratch, mut database, mut series) = opened("scenario-flush", &requested);
        load(&database, &fixture, Order::Burst, 500).unwrap();
        wait_quiet(&database);

        let flushes = |database: &Database| {
            let work = arm::engine_work(database).unwrap();
            work.map(|work| work.keyspace_flushes)
        };
        let burst = |database: &Database, hold_one: &mut dyn FnMut() -> Outcome<()>| {
            let flushed = flushes(database);
            let base = fixture.base_edges(Order::Burst);
            for commit in 0..20 {
                let from = base + commit * 1_000;
                let ids = from..from + 1_000;
                append(
                    database,
                    &fixture,
                    Order::Burst,
                    ids,
                    1_000,
                    WritePath::Ingest,
                )?;
                if [4, 9, 14].contains(&commit) {
                    hold_one()?;
                }
            }
            // A commit after the burst, so that a log past its trigger is seen to be.
            let write = database.begin_write()?;
            write.create_node(Vec::new(), PropMap::new())?;
            write.commit()?;
            let began = Instant::now();
            while flushed.is_some() && flushes(database) <= flushed {
                if began.elapsed() > Duration::from_secs(60) {
                    return Err("the burst forced no flush".into());
                }
                thread::sleep(SHORT);
            }
            wait_quiet(database);
            Ok(())
        };
        let held = held(&mut series, &database, SHORT, 3, &host_answers, true, burst).unwrap();
        assert_eq!((held.commits, held.hold), (21, 3));
        assert!(held.returned_after_ms > Some(0));
        let edges: Vec<_> = held.snapshots.iter().map(|seen| seen.edges).collect();
        assert_eq!(edges, [63, 5_063, 10_063, 15_063]);
        let first = held.snapshots[0].commit_seq;
        let commits: Vec<_> = held
            .snapshots
            .iter()
            .map(|seen| seen.commit_seq - first)
            .collect();
        assert_eq!(commits, [0, 5, 10, 15]);
        match held.background {
            Background::Observed { before, after } => {
                assert_eq!(arm::ARM, "rocksdb");
                assert!(after.keyspace_flushes > before.keyspace_flushes);
            }
            Background::NotObservable => assert_eq!(arm::ARM, "redb"),
        }

        let compaction =
            compacted(&mut series, &mut database, SHORT, &QUIET, &host_answers).unwrap();
        let observed = matches!(compaction.background, Background::Observed { .. });
        assert_eq!(observed, arm::ARM == "rocksdb");

        let compaction = Box::new(compaction);
        let witness = Witness::ReleaseCompaction { held, compaction };
        let report = finish(&scratch.0.join("side"), witness.clone()).unwrap();
        assert_eq!(report.witness, witness);
        let text = serde_json::to_string(&report).unwrap();
        assert_eq!(serde_json::from_str::<Report>(&text).unwrap(), report);
        let read = points(&scratch);
        let marks = ["held-start", "held", "held-end", "released", "compacted"];
        let places = marks.map(|mark| read.iter().position(|point| point == mark).unwrap());
        assert!(places.windows(2).all(|pair| pair[0] < pair[1]), "{read:?}");
        let at = |wanted: &str| read.iter().position(|point| point.starts_with(wanted));
        // The quiet wait is sampled between the release and `maintain`; an engine that reports
        // no background work is quiet at once.
        let settle = match arm::ARM {
            "rocksdb" => read.iter().position(|point| point == "settle"),
            _ => at("settle"),
        };
        assert!(
            at("released") < settle && settle < at("maintain"),
            "{read:?}"
        );
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn the_largest_degree_s_reads_are_counted_and_a_wrong_expectation_refused() {
        let fixture = made(Shape::tiny());
        let (scratch, database, mut series) = small("scenario-reads");
        load(&database, &fixture, Order::Complete, 25).unwrap();
        let mut cells = reads::cells(&fixture);
        cells.retain(|cell| cell.name == "out-8");
        let mut cell = cells.remove(0);
        cell.count = 12;
        let held = fixture.edges(Order::Complete);
        let mut planned = read_phase::plan(&fixture, Order::Complete, held, &cell, 7).unwrap();
        let mut run = |planned: &Planned| {
            repeated(
                &mut series,
                &database,
                SHORT,
                &host_answers,
                cell.read,
                planned,
            )
        };
        let wanted = Reads {
            cell: "out-8".into(),
            reads: 12,
            rows: 96,
        };
        assert_eq!(run(&planned).unwrap(), wanted);
        let starts = std::mem::take(&mut planned.starts);
        assert_eq!(
            run(&planned).unwrap_err().to_string(),
            "no reads are planned"
        );
        planned.starts = starts;
        planned.expected.rows += 1;
        assert_eq!(
            run(&planned).unwrap_err().to_string(),
            "out-8: other answers than expected"
        );
        assert!(points(&scratch)
            .iter()
            .any(|point| point.starts_with("reads")));
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_side_file_in_the_store_or_already_there_is_refused() {
        let (scratch, database, _) = small("scenario-side");
        let store = scratch.0.join("store");
        // A redb store is one file, which holds nothing: only the file itself can be named.
        assert_eq!(store.is_dir(), arm::ARM == "rocksdb");
        if store.is_dir() {
            for side in [store.join("side"), store.join("..").join("store/other")] {
                let said = start(&store, &side, &database, &host_answers).unwrap_err();
                assert_eq!(said.to_string(), "the side file would be inside the store");
                assert!(!side.exists());
            }
        }
        assert!(start(&store, &store, &database, &host_answers).is_err());
        let side = scratch.0.join("side");
        assert!(start(&store, &side, &database, &host_answers).is_err());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    fn reads_witness() -> Witness {
        Witness::LargestReads {
            reads: Reads {
                cell: "out-8".into(),
                reads: 1,
                rows: 8,
            },
        }
    }

    #[test]
    fn the_hash_and_the_baseline_are_the_file_s() {
        let (scratch, database, mut series) = small("scenario-hash");
        series.boundary("reads", &database, &host_answers).unwrap();
        let side = scratch.0.join("side");
        let report = finish(&side, reads_witness()).unwrap();
        let details = Details {
            asked: Scenario::LargestReads { seed: 1, count: 1 },
            report: finish(&side, reads_witness()).unwrap(),
        };
        let ran = Ran {
            engine: "other",
            measuring: false,
            base: Seen {
                commit_seq: 0,
                edges: 0,
            },
            end: 0,
            largest: ("out-8", 8),
        };
        assert_eq!(check(&details, &ran).unwrap_err(), "no engine of that name");
        let other = Command::new("sha256sum").arg(&side).output().unwrap();
        assert!(other.status.success());
        let other = String::from_utf8(other.stdout).unwrap();
        assert_eq!(other.split_whitespace().next(), Some(&*report.side_sha256));
        assert_eq!(
            Some(report.baseline),
            entries(&side).unwrap().into_iter().next()
        );
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    /// A line as each engine gives it.
    fn line(point: &str, wall_ms: Option<u64>, rocksdb: bool) -> Entry {
        let reason = || "why".to_owned();
        let figures: Figures = memory::names()
            .filter(|name| !name.starts_with("start_"))
            .map(|name| {
                let gone = match rocksdb {
                    true => GAPS.contains(&name),
                    false => ENGINE_FIGURES.contains(&name),
                };
                let figure = match gone {
                    true => Figure::Inapplicable { reason: reason() },
                    false => Figure::Measured { value: 1 },
                };
                (name.to_owned(), figure)
            })
            .collect();
        let pressure = match rocksdb {
            true => Pressure::Read {
                state: "normal".into(),
                signals: Vec::new(),
                unverified: Vec::new(),
            },
            false => Pressure::Inapplicable(reason()),
        };
        Entry {
            at_ms: 0,
            wall_ms,
            point: point.into(),
            figures,
            pressure: Some(Ok(pressure)),
        }
    }

    #[test]
    fn a_side_file_without_a_required_reading_is_refused() {
        for rocksdb in [true, false] {
            let good = || {
                vec![
                    line("baseline", Some(1), rocksdb),
                    line("held", None, rocksdb),
                ]
            };
            assert_eq!(required(&good(), rocksdb), Ok(()));
            assert!(required(&[], rocksdb).is_err());
            let refused = |change: &dyn Fn(&mut Vec<Entry>)| {
                let mut lines = good();
                change(&mut lines);
                assert!(required(&lines, rocksdb).is_err(), "{rocksdb}: {lines:?}");
            };
            let set = |lines: &mut Vec<Entry>, name: &str, figure: Figure| {
                lines[1].figures.insert(name.into(), figure);
            };
            let reason = || "why".to_owned();
            refused(&|lines| lines[0].wall_ms = None);
            refused(&|lines| lines[0].point = "held".into());
            for name in memory::names().filter(|name| !name.starts_with("start_")) {
                refused(&|lines| {
                    lines[1].figures.remove(name);
                });
                refused(&|lines| set(lines, name, Figure::Failed { reason: reason() }));
            }
            // A figure that no name asks for may not have failed either.
            refused(&|lines| set(lines, "more", Figure::Failed { reason: reason() }));
            for name in ["end_resident_bytes", "governor_cap_bytes"] {
                refused(&|lines| set(lines, name, Figure::Inapplicable { reason: reason() }));
            }
            refused(&|lines| lines[1].pressure = None);
            refused(&|lines| lines[1].pressure = Some(Err(reason())));
            refused(&|lines| lines[1].pressure = line("x", None, !rocksdb).pressure);
            if rocksdb {
                let figure = || Figure::Inapplicable { reason: reason() };
                refused(&|lines| set(lines, "engine_cache_bytes", figure()));
                refused(&|lines| {
                    if let Some(Ok(Pressure::Read { unverified, .. })) = &mut lines[1].pressure {
                        unverified.push(reason());
                    }
                });
            } else {
                for name in ENGINE_FIGURES {
                    refused(&|lines| set(lines, name, Figure::Measured { value: 1 }));
                }
            }
        }
    }

    #[test]
    fn a_planted_side_file_is_judged_by_this_build_s_rule() {
        let scratch = Scratch::new("scenario-planted");
        let side = scratch.0.join("side");
        let rocksdb = arm::ARM == "rocksdb";
        let write = |lines: &[Entry]| {
            let text: String = lines
                .iter()
                .map(|line| serde_json::to_string(line).unwrap() + "\n")
                .collect();
            fs::write(&side, text).unwrap();
        };
        let mut lines = vec![
            line("baseline", Some(1), rocksdb),
            line("reads-edge", None, rocksdb),
        ];
        write(&lines);
        finish(&side, reads_witness()).unwrap();
        lines[1].point = "held".into();
        write(&lines);
        let said = finish(&side, reads_witness()).unwrap_err();
        assert_eq!(said.to_string(), "the side file has no reads line");
        lines[1].point = "reads".into();
        lines[1].figures.remove("cgroup_peak_bytes");
        write(&lines);
        assert!(finish(&side, reads_witness()).is_err());
    }
}
