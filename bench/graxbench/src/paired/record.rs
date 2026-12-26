//! The record of one run: what ran, where, with what, and what it found. Writing and reading apply
//! the same rules, so a record that could not be written cannot be read either.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;

use super::{
    chain, disk,
    drive::{Input, WritePath},
    engine_log,
    engine_records::EngineRecords,
    fixture_run::{self, FixtureEnd, NotExpressible, ReadDetails, Restore},
    gate::{terms_lack, Cell},
    identity::{is_sha256, sha256_hex, Host},
    latency::COMMIT_FIGURES,
    lookup::{Observation, Since},
    memory::{self, Pressure, ENGINE_FIGURES},
    parity,
    prepared::{Listed, Maintained, Proof, CALLS},
    quiesce::{self, EngineWork},
    scenario::{self, Sampled},
    second::Base,
    settings::{Requested, SettingRecord},
    space, Outcome,
};

const VERSION: u32 = 1;
/// The phase kinds this reader knows, each with its one version.
const KINDS: [(&str, u32); 6] = [
    ("apply", 1),
    ("maintain", 1),
    ("lookup", 1),
    ("quiesce", 1),
    ("read", 1),
    ("memory", 1),
];
/// The figures a measuring run must have. What else a run acquires is added here with it.
pub const RUN_FIGURES: [&str; 5] = [
    "open_nanos",
    "cgroup_file_bytes_before_open",
    "resident_bytes",
    "resident_file_bytes",
    "cgroup_file_bytes",
];
/// A measuring run's two clocks, both from before the first commit, and two spans inside the longer
/// one: `foreground` to the last commit's return, `end_to_end` unbroken to the close's return, the
/// close itself, and the sampling between the last phase and the close.
pub const CLOCK_FIGURES: [&str; 4] = [
    "foreground_nanos",
    "end_to_end_nanos",
    "close_nanos",
    "end_sampling_nanos",
];
/// Said by both statements of a run without disk waits, and by neither of a run with them.
pub const UNWAITED: &str = "the sync filter answers the engine's sync calls without running them";
/// What each lookup that was taken must have in a measuring run.
pub const LOOKUP_FIGURE: &str = "p99_nanos";
/// And what one taken right after a write must have too, and no other: from the return of the last
/// commit to just before the sample's first lookup.
pub const GAP_FIGURE: &str = "gap_nanos";
/// The engine's background work and backpressure as an `apply` phase's last commit returns, which
/// each such phase of a measuring run must have.
pub const BACKLOG_FIGURES: [&str; 6] = [
    "backlog_running_flushes",
    "backlog_running_compactions",
    "backlog_pending_compaction_bytes",
    "backlog_level0_files",
    "backlog_write_stopped",
    "backlog_delayed_write_rate",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    /// A record that holds no figure.
    Check,
    Measure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum Figure {
    Measured {
        value: u64,
    },
    /// A figure that covers only part of what its name says, with what is missing. Only an
    /// engine's accounting row may be one.
    Partial {
        value: u64,
        reason: String,
    },
    Inapplicable {
        reason: String,
    },
    Failed {
        reason: String,
    },
}

impl From<Result<u64, String>> for Figure {
    fn from(read: Result<u64, String>) -> Self {
        match read {
            Ok(value) => Figure::Measured { value },
            Err(reason) => Figure::Failed { reason },
        }
    }
}

pub type Figures = BTreeMap<String, Figure>;

/// What the program says of its own build.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub engine: String,
    /// The commit it was built from, when the build was told.
    pub commit: Option<String>,
    pub debug: bool,
}

/// The two commits of the comparison.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Commits {
    pub redb: String,
    pub rocksdb: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    pub os: String,
    pub arch: String,
    pub kernel: Option<String>,
}

/// Whether the sync filter binds the run, as its launcher reported.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub installed: bool,
    pub launcher_sha256: Option<String>,
}

/// The terms of the go-ahead, which the program reports and does not enforce.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Agreed {
    pub repetitions: u32,
    pub expected_minutes: u64,
    pub disk_bytes: u64,
    pub stop_conditions: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WarmUp {
    pub seed: u64,
    pub count: u64,
    pub distribution: String,
}

/// One phase. A kind or version a reader does not know is kept as it stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseRecord {
    pub kind: String,
    pub version: u32,
    pub details: Value,
    pub figures: Figures,
    /// Read after an `apply` of a measuring run.
    pub pressure: Option<Pressure>,
}

impl PhaseRecord {
    pub fn new(
        kind: &str,
        details: &impl Serialize,
        figures: Figures,
    ) -> Result<Self, serde_json::Error> {
        Ok(PhaseRecord {
            kind: kind.into(),
            version: 1,
            details: serde_json::to_value(details)?,
            figures,
            pressure: None,
        })
    }

    fn known(&self) -> bool {
        KINDS.contains(&(self.kind.as_str(), self.version))
    }

    fn details<T: DeserializeOwned>(&self) -> Result<T, String> {
        T::deserialize(&self.details).map_err(|error| format!("a {} phase: {error}", self.kind))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplyDetails {
    pub write_path: WritePath,
    pub edges_per_commit: u64,
    pub end: u64,
    /// The commits once the phase ended: the stream's, or all of a fixture's store, its base's
    /// included.
    pub commits: u64,
    pub grouping: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintainDetails {}

/// How a wait for a quiet engine ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Settled {
    Quiet,
    NoBackgroundWork,
}

/// The rule a wait went by and how it ended.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuiesceDetails {
    pub interval_ms: u64,
    pub window_ms: u64,
    pub limit_ms: u64,
    pub outcome: Settled,
}

impl QuiesceDetails {
    pub fn new(rule: &quiesce::Rule, verdict: quiesce::Verdict) -> Outcome<Self> {
        let millis = |span: std::time::Duration| u64::try_from(span.as_millis());
        Ok(QuiesceDetails {
            interval_ms: millis(rule.interval)?,
            window_ms: millis(rule.window)?,
            limit_ms: millis(rule.limit)?,
            outcome: match verdict {
                quiesce::Verdict::Quiet { .. } => Settled::Quiet,
                quiesce::Verdict::NoBackgroundWork => Settled::NoBackgroundWork,
            },
        })
    }
}

/// A lookup phase that ran.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TakenLookup {
    pub observation: Observation,
    pub seed: u64,
    pub count: u64,
    pub distinct: u64,
    pub distribution: String,
    pub edges: u64,
    pub digest: String,
    /// What the reading cannot show.
    pub limit: Option<String>,
}

/// A lookup phase that was not run.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkippedLookup {
    pub observation: Observation,
    pub seed: u64,
    pub count: u64,
    pub skipped: String,
}

/// What `load` built a base store with: the settings and the input it was given. The rows of a
/// store say neither how it was written nor what the engine was set to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadedWith {
    pub settings: Requested,
    pub input: Input,
}

impl LoadedWith {
    /// Whether these are the settings and the input a record's cell states.
    fn is_as_asked_by(&self, cell: &Value) -> bool {
        serde_json::to_value(self.settings).is_ok_and(|held| held == cell["settings"])
            && serde_json::to_value(&self.input).is_ok_and(|held| held == cell["input"])
    }
}

/// That a base store held what its input leaves, as `verify` read it. That opens the store and so
/// changes its files, and reads it whole: it is done once, before the process of the run. It says
/// nothing of what any cache holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaseCheck {
    pub arm: String,
    /// The session and repetition of the run it was made for.
    pub session: String,
    pub repetition: u32,
    /// The hash of the expectations the base was held to.
    pub expected_sha256: String,
    /// What a stream's store was read to hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Base>,
    /// What `load` kept beside a stream's store of how it built it, which is what the run asks
    /// for. A fixture's is told by the record's proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loaded_with: Option<LoadedWith>,
    /// And what was found of a fixture's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fixture: Option<CheckedCopy>,
    /// A stream's store itself, as `verify` left it closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<StoreSeen>,
    /// When it was checked, and what that does not claim.
    pub when: String,
    /// How a chain's base was written. The check of a loaded store does not tell it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_path: Option<WritePath>,
    /// Of a chain's check: the hash of the scope and the whole cell it was made for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_sha256: Option<String>,
}

/// What tells one store from every other and from itself once used: the file system's number for
/// its root, and the mark of its files' names, numbers, lengths and times. A copy has another root.
/// It reads no content and is no proof against a deliberate change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreSeen {
    pub root: u64,
    pub mark: String,
}

/// A copy of a prepared store, which `verify` compared with its proof before it opened it and held
/// to every row. The check changes the store's files, so the run compares its store with the list
/// made after it. The record holds the proof too: proof, check and run are a chain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckedCopy {
    pub proof_sha256: String,
    pub commits: u64,
    pub edges: u64,
    /// The files that prove the store, as the check left them. Of a redb store that is the size of
    /// its one file and no more.
    pub files: Vec<Listed>,
}

impl CheckedCopy {
    /// What the check of a copy of the store `proof` is of states, where it left `files`.
    pub fn of(proof: &Proof, files: Vec<Listed>) -> Outcome<Self> {
        Ok(CheckedCopy {
            proof_sha256: sha256_hex(serde_json::to_string(proof)?.as_bytes()),
            commits: proof.commits,
            edges: proof.edges,
            files,
        })
    }
}

/// The only time a base is checked at.
pub const BASE_CHECKED: &str =
    "by verify, before the process of this run; no eviction of any cache is claimed";

/// The edges and the time of each tenth of an `apply` phase's commits.
pub const TENTHS: [&str; 20] = [
    "tenth_01_edges",
    "tenth_01_nanos",
    "tenth_02_edges",
    "tenth_02_nanos",
    "tenth_03_edges",
    "tenth_03_nanos",
    "tenth_04_edges",
    "tenth_04_nanos",
    "tenth_05_edges",
    "tenth_05_nanos",
    "tenth_06_edges",
    "tenth_06_nanos",
    "tenth_07_edges",
    "tenth_07_nanos",
    "tenth_08_edges",
    "tenth_08_nanos",
    "tenth_09_edges",
    "tenth_09_nanos",
    "tenth_10_edges",
    "tenth_10_nanos",
];

/// Ten commits or more have every tenth, whose edges are the phase's; fewer have none.
fn require_tenths(figures: &Figures, commits: u64, edges: u64) -> Result<(), String> {
    require_figures(figures, &TENTHS)?;
    let value = |name: &str| match figures.get(name) {
        Some(Figure::Measured { value }) => Some(*value),
        _ => None,
    };
    let holds = if commits < 10 {
        TENTHS.iter().all(|name| value(name).is_none())
    } else {
        let tenths = TENTHS.iter().step_by(2).map(|name| value(name));
        TENTHS.iter().all(|name| value(name).is_some())
            && tenths.map(|edges| edges.unwrap_or(0)).sum::<u64>() == edges
    };
    rules(&[(
        holds,
        "the tenths are not those of the phase's commits and edges",
    )])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub version: u32,
    pub mode: RunMode,
    /// How many finished runs stand behind the result this run belongs to, as the run file said.
    pub runs: u32,
    pub build: Build,
    pub commits: Option<Commits>,
    pub driver_source_sha256: Option<String>,
    pub build_flags: Option<String>,
    pub binary_sha256: String,
    pub scope: String,
    pub repetition: u32,
    /// The workload, as the run stated it. Kept as written, so that what a later driver adds to a
    /// cell does not make a stored record unreadable.
    pub cell: Value,
    pub host: Option<Host>,
    pub environment: Environment,
    pub filter: Option<Filter>,
    pub agreed: Option<Agreed>,
    pub settings: Vec<SettingRecord>,
    pub warm_up: Option<WarmUp>,
    /// The stream's commits in the base store.
    pub base_commits: u64,
    /// The check of the base store that the run was started on.
    #[serde(default)]
    pub base_check: Option<BaseCheck>,
    /// What a reopen found of a stream's store.
    pub end: Option<Base>,
    /// And of a fixture's, with the proof of its base and what copying that took.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fixture_end: Option<FixtureEnd>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_proof: Option<Proof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<Restore>,
    /// The memory cap was lifted once the run had ended: no memory figure is of a later time.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cap_lifted: bool,
    /// The store's files as the run left them, from their names, inodes, lengths and times.
    #[serde(default)]
    pub store_mark: Option<String>,
    /// The samples taken beside a measuring run's burst and the reads after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series: Option<Sampled>,
    pub figures: Figures,
    /// What a commit's time spans, when measuring.
    pub commit_interval: Option<String>,
    /// When the run's own memory figures and pressure were read.
    pub end_memory_at: Option<String>,
    /// Read with the memory figures, when measuring.
    pub pressure: Option<Pressure>,
    /// Between which points the bytes were counted, when measuring.
    pub byte_window: Option<String>,
    /// What the byte figures count and which of them compares two runs, when measuring.
    pub byte_notes: Option<String>,
    /// What the claim that nothing was left running at the end rests on, when measuring.
    pub quiescence: Option<String>,
    /// What makes a commit durable, and so when what the run wrote was, when measuring.
    #[serde(default)]
    pub persist: Option<String>,
    /// The hash of the kept copy of the engine's log, of an engine that has one.
    pub engine_log_sha256: Option<String>,
    /// Read from the engine's own files of a run whose log is kept.
    #[serde(default)]
    pub engine_records: Option<EngineRecords>,
    pub phases: Vec<PhaseRecord>,
}

fn is_commit(text: &str) -> bool {
    text.len() == 40
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// What a measuring run must know of the programs it runs. All of it is known before the run starts,
/// so it is refused then, and again in the record.
pub fn measured_identity(
    build: &Build,
    binary_sha256: &str,
    driver_source_sha256: Option<&str>,
    build_flags: Option<&str>,
    commits: Option<&Commits>,
) -> Result<(), String> {
    named(&build.engine)?;
    let commit = commits.map(|commits| {
        if build.engine == "redb" {
            &commits.redb
        } else {
            &commits.rocksdb
        }
    });
    rules(&[
        (is_sha256(binary_sha256), "no binary hash"),
        (
            driver_source_sha256.is_some_and(is_sha256),
            "no driver source hash",
        ),
        (build_flags.is_some(), "no build flags"),
        (
            commits.is_some_and(|commits| is_commit(&commits.redb) && is_commit(&commits.rocksdb)),
            "not both commits",
        ),
        (
            build.commit.is_some() && build.commit.as_ref() == commit,
            "the program was not built from its arm's commit",
        ),
    ])
}

fn read_whole(pressure: &Option<Pressure>) -> bool {
    match pressure {
        Some(Pressure::Read { unverified, .. }) => unverified.is_empty(),
        Some(Pressure::Inapplicable(reason)) => !reason.is_empty(),
        None => false,
    }
}

/// The figures of a wait for a quiet engine. An engine with background work has every one, and
/// those of its accepted window: nothing running, and the rule's readings.
pub(super) fn require_quiescence(figures: &Figures, engine: &str) -> Result<(), String> {
    named(engine)?;
    require_figures(figures, &quiesce::FIGURES)?;
    let measured = |name| matches!(figures.get(name), Some(Figure::Measured { .. }));
    rules(&[(
        engine != "rocksdb" || quiesce::FIGURES.into_iter().all(measured),
        "a figure of the wait for a quiet engine is left out",
    )])?;
    let is = |name, value| figures.get(name) == Some(&Figure::Measured { value });
    rules(&[(
        engine != "rocksdb"
            || (is("quiescence_running_flushes", 0)
                && is("quiescence_running_compactions", 0)
                && is("quiescence_samples", quiesce::RULE.samples())),
        "the readings of a quiet engine are not the rule's",
    )])
}

pub(super) fn require_backlog(figures: &Figures, engine: &str) -> Result<(), String> {
    named(engine)?;
    require_figures(figures, &BACKLOG_FIGURES)?;
    let measured = |name| matches!(figures.get(name), Some(Figure::Measured { .. }));
    rules(&[(
        engine != "rocksdb" || BACKLOG_FIGURES.into_iter().all(measured),
        "a figure of the engine's backlog is left out",
    )])
}

/// Refuses a named figure that is missing or failed, or partial where the whole is needed.
pub fn require_figures(figures: &Figures, names: &[&str]) -> Result<(), String> {
    for name in names {
        match figures.get(*name) {
            Some(Figure::Measured { .. }) => {}
            Some(Figure::Inapplicable { reason }) if !reason.is_empty() => {}
            Some(Figure::Partial { reason, .. })
                if name.starts_with("accounting_") && !reason.is_empty() => {}
            found => return Err(format!("the figure {name} is required: {found:?}")),
        }
    }
    Ok(())
}

/// Refuses an engine's name that is neither arm's, which no reader may take for one of them.
pub(super) fn named(engine: &str) -> Result<(), String> {
    match parity::ARMS.contains(&engine) {
        true => Ok(()),
        false => Err("no engine of that name".into()),
    }
}

fn rules(rules: &[(bool, &str)]) -> Result<(), String> {
    match rules.iter().find(|(holds, _)| !holds) {
        Some((_, reason)) => Err(format!("not a record: {reason}")),
        None => Ok(()),
    }
}

/// How far a publication has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reached {
    HalfWritten,
    Written,
    Named,
}

/// The name a record is written under before it has its own.
pub(super) fn part(to: &Path) -> PathBuf {
    let mut name = to.as_os_str().to_owned();
    name.push(".part");
    name.into()
}

/// Refuses, before a run, a place its record could not be published at.
pub fn publishable(store: &Path, to: &Path) -> Result<(), String> {
    engine_log::outside(store, to, "the file for the record")?;
    let usable = to.file_name().is_some_and(|name| {
        let asked = to.as_os_str().as_encoded_bytes();
        asked.ends_with(name.as_encoded_bytes())
    });
    if !usable {
        return Err(format!("{}: no name for a file", to.display()));
    }
    for name in [to, &part(to)] {
        match name.symlink_metadata() {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("the file for the record: {error}")),
            Ok(_) => return Err(format!("{}: exists", name.display())),
        }
    }
    // A file can be made there, as publishing will.
    let part = part(to);
    File::create_new(&part)
        .and_then(|_| fs::remove_file(&part))
        .map_err(|error| format!("the file for the record: {error}"))
}

/// Puts `text` at `to`, whole or not at all, and never over what is there: it is written under
/// another name and then linked, which fails if `to` exists. Where flushes to disk are answered
/// without running, this holds against a stopped process and not against a lost machine.
pub fn publish(text: &str, to: &Path, reached: &mut dyn FnMut(Reached)) -> io::Result<()> {
    let part = part(to);
    let mut file = File::create_new(&part)?;
    let (first, rest) = text.as_bytes().split_at(text.len() / 2);
    file.write_all(first)?;
    reached(Reached::HalfWritten);
    file.write_all(rest)?;
    file.sync_all()?;
    reached(Reached::Written);
    fs::hard_link(&part, to)?;
    reached(Reached::Named);
    fs::remove_file(&part)?;
    File::open(engine_log::folder(to))?.sync_all()
}

/// What the one open of a step's store wrote to table files, by the engine's log and by the
/// names of the files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rewritten {
    pub flushed_bytes: u64,
    pub recovered_bytes: u64,
    pub compacted_bytes: u64,
    /// Table files there before the open and after the close, which nothing rewrote.
    pub tables_kept: Vec<String>,
    pub tables_new: Vec<String>,
}

/// One step of a chain. A run that is only a check keeps no size of it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainStep {
    pub name: String,
    /// Of the store that was sized, read before it was closed.
    pub uuid: String,
    pub maintained: Vec<Maintained>,
    /// None of an engine that reports no background work.
    pub quiescence: Option<Waited>,
    pub sizes: Figures,
    pub files: Vec<Listed>,
    /// Of an engine with a log of what it writes.
    pub rewritten: Option<Rewritten>,
    /// What the step's own loop wrote.
    pub wrote: Wrote,
    /// What a full copy of the sized store read back as.
    pub read_back: Base,
}

/// The commits a step made and the edges it made, or deleted if it is the delete.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Wrote {
    pub commits: u64,
    pub edges: u64,
}

/// The accepted window of a step's wait for a quiet engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Waited {
    pub samples: u64,
    pub window: Duration,
    /// The last reading, which holds sizes: only a measuring run keeps it.
    pub last: Option<EngineWork>,
}

/// The record of a chain's run. Its sizes are of stores whose copies read back as the stream
/// says; nothing here says two stores hold the same rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainRecord {
    pub version: u32,
    pub mode: RunMode,
    pub scope: String,
    pub repetition: u32,
    pub session: String,
    pub cell: Value,
    pub build: Build,
    pub binary_sha256: String,
    pub driver_source_sha256: Option<String>,
    pub tag_patch_sha256: Option<String>,
    pub commits: Option<Commits>,
    pub build_flags: Option<String>,
    pub host: Option<Host>,
    pub agreed: Option<Agreed>,
    /// How the first step's store was made from the prepared base.
    pub restore: String,
    pub base_check: BaseCheck,
    pub steps: Vec<ChainStep>,
}

/// The steps of a chain in order, the last of which needs the call that skips edge ids.
pub const CHAIN_STEPS: [&str; 4] = ["base", "interval", "delete", "control"];
/// The one way a chain's first store is made from its prepared base.
pub const CHAIN_RESTORE: &str = "a full copy of the prepared base, with no link";
/// When a chain's restored base is checked.
pub const CHAIN_CHECKED: &str =
    "when the restored copy of the base was read back, before the first step";

/// What binds the check of a chain's restored base to all that was asked of the run.
pub fn chain_sha256(scope: &str, cell: &Value) -> String {
    sha256_hex(serde_json::json!([scope, cell]).to_string().as_bytes())
}

impl ChainRecord {
    pub fn check(&self) -> Result<(), String> {
        let rules = |holds: bool, reason: &str| match holds {
            true => Ok(()),
            false => Err(format!("not a chain record: {reason}")),
        };
        let measured = self.mode == RunMode::Measure;
        let rocksdb = self.build.engine == "rocksdb";
        rules(self.version == 1, "another schema version")?;
        named(&self.build.engine)?;
        let per_commit = |key: &str| self.cell["input"][key] == chain::PER_COMMIT;
        rules(
            !measured || per_commit("nodes_per_commit") && per_commit("edges_per_commit"),
            "a measured chain of another commit size",
        )?;
        let names: Vec<_> = self.steps.iter().map(|step| step.name.as_str()).collect();
        rules(
            names == CHAIN_STEPS || !measured && names == CHAIN_STEPS[..3],
            "steps are missing or out of order",
        )?;
        rules(self.restore == CHAIN_RESTORE, "another way of restoring")?;
        rules(
            self.checked_base(),
            "the check of the restored base is not of this run",
        )?;
        let cell = serde_json::from_value::<Cell>(self.cell.clone()).ok();
        let shown = cell.and_then(|cell| chain::steps_of(&cell).ok());
        rules(
            shown.is_some_and(|shown| {
                let mut steps = self.steps.iter().zip(shown);
                steps.all(|(step, (wrote, read))| step.wrote == wrote && step.read_back == read)
            }),
            "a step does not show what it wrote and read back",
        )?;
        let mut before: Vec<&Listed> = Vec::new();
        for (at, step) in self.steps.iter().enumerate() {
            let calls = step.maintained.split_last();
            rules(
                step.maintained.len() <= CALLS
                    && calls.is_some_and(|(last, before)| {
                        *last == Maintained::AlreadyAtFixedPoint
                            && before.iter().all(|call| *call == Maintained::WorkPerformed)
                    }),
                "a step's calls are not those to the first fixed point",
            )?;
            let quiet = |waited: &Waited| {
                waited.samples == quiesce::RULE.samples()
                    && waited.window >= quiesce::RULE.window
                    && waited.last.is_some() == measured
                    && waited.last.is_none_or(|last| {
                        last.running_flushes == 0 && last.running_compactions == 0
                    })
            };
            rules(
                match &step.quiescence {
                    Some(waited) => rocksdb && quiet(waited),
                    None => !rocksdb,
                },
                "a step's wait is not this engine's and this mode's",
            )?;
            // The control is a store of its own, and the others are one store.
            let hex = step
                .uuid
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
            rules(
                hex && step.uuid.len() == 32 && (step.uuid == self.steps[0].uuid) == (at < 3),
                "the steps are not of one store and its control",
            )?;
            rules(
                match measured {
                    true => space::accounted(&step.sizes, &step.files, &self.build.engine),
                    false => step.sizes.is_empty() && step.files.is_empty(),
                },
                "the sizes and files are not all of the run's mode",
            )?;
            rules(
                step.rewritten.is_some() == (measured && rocksdb),
                "no evidence of what was rewritten",
            )?;
            let tables: Vec<_> = step
                .files
                .iter()
                .filter(|file| space::is_table(&file.name))
                .collect();
            if let Some(told) = &step.rewritten {
                let mut both: Vec<_> = told.tables_kept.iter().chain(&told.tables_new).collect();
                both.sort();
                // The interval and the delete open the store the step before them sized.
                // A table is never written again, so a kept one is as it was listed.
                let had = |name: &String| before.iter().find(|file| file.name == *name);
                let as_before = !(1..3).contains(&at)
                    || tables.iter().all(|file| {
                        had(&file.name).map_or_else(
                            || !told.tables_kept.contains(&file.name),
                            |was| was.bytes == file.bytes && !told.tables_new.contains(&file.name),
                        )
                    });
                rules(
                    both.iter()
                        .copied()
                        .eq(tables.iter().map(|file| &file.name))
                        && as_before,
                    "the kept and new tables are not those listed",
                )?;
                let written = u128::from(told.flushed_bytes)
                    + u128::from(told.recovered_bytes)
                    + u128::from(told.compacted_bytes);
                let new: u128 = tables
                    .iter()
                    .filter(|file| told.tables_new.contains(&file.name))
                    .map(|file| u128::from(file.bytes))
                    .sum();
                rules(new <= written, "new tables that were not all written")?;
                // The interval and the delete change edges, which no earlier table holds.
                rules(
                    !(1..3).contains(&at) || new > 0,
                    "a change with no new table",
                )?;
            }
            before = tables;
        }
        rules(
            match &self.host {
                Some(host) => measured && host.session == self.session.trim(),
                None => !measured,
            } && self.agreed.is_some() == measured,
            "the machine and agreement are not those of the run's mode",
        )?;
        if measured {
            measured_identity(
                &self.build,
                &self.binary_sha256,
                self.driver_source_sha256.as_deref(),
                self.build_flags.as_deref(),
                self.commits.as_ref(),
            )?;
        }
        if let Some(agreed) = &self.agreed {
            let lacking = terms_lack(
                self.repetition,
                agreed.repetitions,
                agreed.expected_minutes,
                agreed.disk_bytes,
                &agreed.stop_conditions,
            );
            let named = |held: &Value| held.as_str().is_some_and(|name| !name.is_empty());
            rules(
                lacking.is_none() && !self.scope.is_empty() && named(&self.cell["name"]),
                "no agreement would cover this run",
            )?;
        }
        rules(
            !measured || rocksdb || self.tag_patch_sha256.as_deref().is_some_and(is_sha256),
            "no hash of the change to the tag's sources",
        )
    }

    /// Whether the check of the restored base is what restoring this record's cell writes.
    fn checked_base(&self) -> bool {
        let check = &self.base_check;
        let Ok(cell) = serde_json::from_value::<Cell>(self.cell.clone()) else {
            return false;
        };
        let Some(store) = check.store.clone().filter(|seen| is_sha256(&seen.mark)) else {
            return false;
        };
        let written = chain::check_for(&self.scope, &self.session, self.repetition, &cell, store);
        // The check names the arm of the build that made it, which may not be this one.
        written.is_ok_and(|mut written| {
            written.arm = self.build.engine.clone();
            written == *check
        })
    }

    pub fn write(&self) -> Outcome<String> {
        self.check()?;
        Ok(serde_json::to_string(self)? + "\n")
    }
}

impl Record {
    pub fn write(&self) -> Outcome<String> {
        self.check()?;
        Ok(serde_json::to_string(self)? + "\n")
    }

    pub fn read(text: &str) -> Outcome<Record> {
        let record: Record = serde_json::from_str(text)?;
        record.check()?;
        Ok(record)
    }

    pub fn check(&self) -> Result<(), String> {
        if self.runs == 0 {
            return Err("no run stands behind the result".into());
        }
        let warm = self.cell["warm"].as_bool().ok_or("a cell with no warmth")?;
        let disk_waits = self.cell["disk_waits"]
            .as_bool()
            .ok_or("a cell that does not say whether it has disk waits")?;
        rules(&[
            (self.version == VERSION, "another schema version"),
            (
                self.engine_records.is_some() == self.engine_log_sha256.is_some(),
                "what the engine recorded goes with its log, and only with it",
            ),
            (
                ["redb", "rocksdb"].contains(&self.build.engine.as_str()),
                "no engine identity",
            ),
            (
                self.filter.as_ref().is_none_or(|filter| {
                    filter.installed != disk_waits
                        && filter.installed
                            == filter.launcher_sha256.as_deref().is_some_and(is_sha256)
                        && (filter.installed || filter.launcher_sha256.is_none())
                }),
                "the filter state is not the cell's, or has no launcher hash",
            ),
            (!self.settings.is_empty(), "no settings"),
            (
                self.store_mark.as_deref().is_some_and(is_sha256),
                "no mark of the store as the run left it",
            ),
            (
                self.base_check.as_ref().is_some_and(|check| {
                    check.arm == self.build.engine
                        && is_sha256(&check.expected_sha256)
                        && match &check.base {
                            Some(base) => {
                                check.fixture.is_none()
                                    && check.store.as_ref().is_some_and(|s| is_sha256(&s.mark))
                                    && self.cell["input"].get("fixture").is_none()
                                    && base.commits == self.base_commits
                            }
                            // Held to the proof with the rest of a fixture's record.
                            None => {
                                check.fixture.is_some()
                                    && check.store.is_none()
                                    && self.cell["input"].get("fixture").is_some()
                            }
                        }
                        && check.repetition == self.repetition
                        // A record holds its run's session only with the host's identity.
                        && self
                            .host
                            .as_ref()
                            .is_none_or(|host| host.session == check.session.trim())
                        && check.when == BASE_CHECKED
                }),
                "no check of this arm's base, for this run, at the point a base is checked",
            ),
            (
                self.base_check.as_ref().is_some_and(|check| {
                    let fixture = self.cell["input"].get("fixture").is_some();
                    match &check.loaded_with {
                        Some(loaded) => !fixture && loaded.is_as_asked_by(&self.cell),
                        // Never on its absence alone: the proof then says it, and is held to the
                        // cell.
                        None => fixture && self.base_proof.is_some(),
                    }
                }),
                "the base was not loaded with the cell's settings from its input",
            ),
            (
                self.warm_up.is_some() == warm,
                "the warm-up is not the cell's",
            ),
        ])?;
        if self.mode == RunMode::Measure {
            rules(&[
                (self.host.is_some(), "no host identity"),
                (self.filter.is_some(), "no filter state"),
                (self.agreed.is_some(), "no agreed terms"),
                (self.environment.kernel.is_some(), "no kernel release"),
            ])?;
            measured_identity(
                &self.build,
                &self.binary_sha256,
                self.driver_source_sha256.as_deref(),
                self.build_flags.as_deref(),
                self.commits.as_ref(),
            )?;
            require_figures(&self.figures, &RUN_FIGURES)?;
            require_figures(&self.figures, &memory::names().collect::<Vec<_>>())?;
            require_figures(&self.figures, &disk::names().collect::<Vec<_>>())?;
            require_figures(&self.figures, &CLOCK_FIGURES)?;
            require_quiescence(&self.figures, &self.build.engine)?;
            let left = |name| matches!(self.figures.get(name), Some(Figure::Inapplicable { .. }));
            rules(&[
                (
                    disk_waits || disk::DEVICE.into_iter().all(left),
                    "a device figure of a run without disk waits, which is its runner's to read",
                ),
                (self.quiescence.is_some(), "no statement of quiescence"),
                (self.persist.is_some(), "no statement of persistence"),
                (
                    [&self.quiescence, &self.persist]
                        .into_iter()
                        .flatten()
                        .all(|said| said.contains(UNWAITED) != disk_waits),
                    "a statement of what is durable that is not the filter state's",
                ),
                (
                    match self.build.engine.as_str() {
                        "rocksdb" => self.engine_log_sha256.as_deref().is_some_and(is_sha256),
                        _ => self.engine_log_sha256.is_none(),
                    },
                    "the engine's log is not kept, or one is named for an engine with none",
                ),
            ])?;
            rules(&[
                (
                    self.build.engine != "rocksdb" || disk::adds_up(&self.figures),
                    "the engine's bytes and the rest are not the bytes passed to write calls",
                ),
                (self.byte_window.is_some(), "no byte window"),
                (self.byte_notes.is_some(), "no byte notes"),
                (
                    read_whole(&self.pressure),
                    "the memory pressure was not read whole",
                ),
                (self.commit_interval.is_some(), "no commit interval"),
                (self.end_memory_at.is_some(), "no memory reading point"),
            ])?;
        }
        fixture_run::check_record(self)?;
        scenario::check_sampled(self)?;
        self.check_phases(warm)
    }

    fn check_phases(&self, warm: bool) -> Result<(), String> {
        let listed = self.cell["phases"]
            .as_array()
            .ok_or("a cell with no phase list")?;
        let same_kinds = listed
            .iter()
            .map(|phase| phase["kind"].as_str())
            .eq(self.phases.iter().map(|phase| Some(phase.kind.as_str())));
        rules(&[(same_kinds, "the phases are not the cell's")])?;
        let measuring = self.mode == RunMode::Measure;
        let figures = self
            .phases
            .iter()
            .flat_map(|phase| phase.figures.values())
            .chain(self.figures.values());
        let pressures = self.pressure.is_some() || self.phases.iter().any(|p| p.pressure.is_some());
        // A memory phase's baseline is the one exception: it is evidence that the scenario was
        // sampled, held in the phase's details and in neither run's figures.
        rules(&[(
            measuring || (figures.count() == 0 && !pressures),
            "a check record with a figure",
        )])?;
        self.check_order()?;
        fixture_run::check_reads(self)?;
        // The stream's commits and edges before the phase at hand.
        let mut commits = self.base_commits;
        let mut held = self.cell["input"]["loaded"].as_u64().unwrap_or(0);
        for (phase, asked) in self.phases.iter().zip(listed).filter(|(p, _)| p.known()) {
            // What the cell asked of the phase is what the phase says it did.
            let asked = asked.as_object().ok_or("a phase that is no object")?;
            if asked
                .iter()
                .any(|(key, value)| key != "kind" && phase.details.get(key) != Some(value))
            {
                return Err(format!("a {} phase other than the cell's", phase.kind));
            }
            match phase.kind.as_str() {
                "apply" => {
                    phase.details::<ApplyDetails>()?;
                    if measuring {
                        require_figures(&phase.figures, &COMMIT_FIGURES)?;
                        require_figures(&phase.figures, &ENGINE_FIGURES)?;
                        require_backlog(&phase.figures, &self.build.engine)?;
                        let details: ApplyDetails = phase.details()?;
                        let count = details.commits.checked_sub(commits);
                        let edges = details.end.checked_sub(held);
                        let (count, edges) = count.zip(edges).ok_or("a phase that goes back")?;
                        require_tenths(&phase.figures, count, edges)?;
                        rules(&[(
                            read_whole(&phase.pressure),
                            "the memory pressure after an apply was not read whole",
                        )])?;
                    }
                    let details: ApplyDetails = phase.details()?;
                    (commits, held) = (details.commits, details.end);
                }
                "maintain" => phase.details::<MaintainDetails>().map(|_| ())?,
                "read" if phase.details.get("not_expressible").is_some() => {
                    phase.details::<NotExpressible>().map(|_| ())?
                }
                "read" => phase.details::<ReadDetails>().map(|_| ())?,
                "memory" => phase.details::<scenario::Details>().map(|_| ())?,
                "quiesce" => {
                    let details: QuiesceDetails = phase.details()?;
                    let rule = quiesce::RULE;
                    let asked =
                        [rule.interval, rule.window, rule.limit].map(|span| span.as_millis());
                    let went = [details.interval_ms, details.window_ms, details.limit_ms];
                    rules(&[(went.map(u128::from) == asked, "a wait by another rule")])?;
                    let idle = details.outcome == Settled::NoBackgroundWork;
                    rules(&[(
                        idle == (self.build.engine == "redb"),
                        "a wait that ended as the other engine's does",
                    )])?;
                    if measuring {
                        require_quiescence(&phase.figures, &self.build.engine)?;
                    }
                }
                "lookup" => {
                    // Only a lookup that was taken right after a write has a gap.
                    let mut after_write = false;
                    if phase.details.get("skipped").is_some() {
                        let skipped: SkippedLookup = phase.details()?;
                        rules(&[(
                            warm && skipped.observation == Observation::PostBurst,
                            "a lookup skipped without reason",
                        )])?;
                    } else {
                        let taken: TakenLookup = phase.details()?;
                        let limited = warm && taken.observation != Observation::PostBurst;
                        rules(&[(
                            taken.limit.is_some() == limited,
                            "a warmed lookup of a quiet engine states its limit, and no other",
                        )])?;
                        after_write = taken.observation == Observation::PostBurst;
                        if measuring {
                            require_figures(&phase.figures, &[LOOKUP_FIGURE])?;
                        }
                    }
                    let gap = phase.figures.get(GAP_FIGURE);
                    rules(&[(
                        match gap {
                            Some(figure) => {
                                after_write && matches!(figure, Figure::Measured { .. })
                            }
                            None => !(after_write && measuring),
                        },
                        "a measured gap goes with a lookup taken right after a write, and no other",
                    )])?;
                }
                kind => return Err(format!("no rules for a {kind} phase")),
            }
        }
        Ok(())
    }

    /// Refuses a lookup that says it was taken of a quiet engine when the phases before it do not
    /// make that so. A phase counts by its kind, whatever its version.
    fn check_order(&self) -> Result<(), String> {
        let mut since = Since::default();
        let mut held = self.cell["input"]["loaded"].as_u64().unwrap_or(0);
        for phase in &self.phases {
            match phase.kind.as_str() {
                "apply" => {
                    let end = phase.details["end"].as_u64().unwrap_or(held);
                    since.apply(end > held);
                    held = end;
                }
                "maintain" => since.maintain(),
                "quiesce" => since.quiesce(),
                "lookup" => {
                    let observed = Observation::deserialize(&phase.details["observation"]);
                    let Ok(observed) = observed else { continue };
                    let made = since.lookup(observed);
                    rules(&[(
                        made || !phase.known(),
                        "a lookup of an observation that the phases before it do not make",
                    )])?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The kinds and versions of the phases this reader does not know.
    pub fn unknown(&self) -> Vec<(&str, u32)> {
        self.phases
            .iter()
            .filter(|phase| !phase.known())
            .map(|phase| (phase.kind.as_str(), phase.version))
            .collect()
    }

    /// Refuses the record as complete for a reader that needs these kinds: each must be there, and
    /// in a version the reader knows. A lookup phase that was skipped as warmed satisfies it: a
    /// reader that needs its readings looks at the phase.
    pub fn require(&self, kinds: &[&str]) -> Result<(), String> {
        let unknown = self.unknown();
        for kind in kinds {
            if unknown.iter().any(|(other, _)| other == kind) {
                return Err(format!(
                    "a {kind} phase of a version this reader does not know"
                ));
            }
            if !self.phases.iter().any(|phase| phase.kind == *kind) {
                return Err(format!("no {kind} phase"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use serde_json::json;

    use super::{
        super::{
            drive::{
                tests::{apply, cell, expected, loaded, measure, recorded},
                WritePath,
            },
            tests::Scratch,
        },
        TENTHS, *,
    };
    use crate::arm;

    pub(in crate::paired) fn measured() -> Record {
        recorded(false, true)
    }

    pub(in crate::paired) fn checked() -> Record {
        recorded(false, false)
    }

    /// Makes of `record` one that reads as `engine`'s: how a wait for a quiet engine ends is the
    /// engine's own.
    pub(in crate::paired) fn as_engine(record: &mut Record, engine: &str) {
        record.build.engine = engine.into();
        record.base_check.as_mut().unwrap().arm = engine.into();
        let ended = match engine {
            "redb" => "no_background_work",
            _ => "quiet",
        };
        for phase in &mut record.phases {
            if phase.kind == "quiesce" {
                phase.details["outcome"] = json!(ended);
            }
        }
    }

    type Break = fn(&mut Record);

    #[test]
    fn a_phase_of_ten_commits_or_more_holds_its_own_tenths_and_no_other() {
        let scratch = Scratch::new("tenths");
        let mut cell = cell(false);
        // 3 commits, then 17 of one edge each.
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            apply(WritePath::Ordinary, 1, 40),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let mut now = std::time::Duration::ZERO;
        let mut clock = || {
            now += std::time::Duration::from_nanos(1);
            now
        };
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        record.check().unwrap();
        let edges: u64 = TENTHS
            .iter()
            .step_by(2)
            .map(|name| match record.phases[1].figures[*name] {
                Figure::Measured { value } => value,
                _ => panic!("{name} is not measured"),
            })
            .sum();
        assert_eq!(edges, 17);
        let mut wrong = record.clone();
        let one_more = Figure::Measured { value: 3 };
        wrong.phases[1].figures.insert(TENTHS[4].into(), one_more);
        assert!(wrong.check().unwrap_err().contains("tenths"));
        let mut missing = record.clone();
        missing.phases[1].figures.remove(TENTHS[9]);
        assert!(missing.check().unwrap_err().contains(TENTHS[9]));
        let mut left_out = record;
        let none = Figure::Inapplicable {
            reason: "left out".into(),
        };
        left_out.phases[1].figures.insert(TENTHS[9].into(), none);
        assert!(left_out.check().unwrap_err().contains("tenths"));
    }

    #[test]
    fn a_record_round_trips() {
        for record in [measured(), checked(), recorded(true, true)] {
            let text = record.write().unwrap();
            assert_eq!(Record::read(&text).unwrap(), record);
            assert!(record
                .require(&["apply", "maintain", "quiesce", "lookup"])
                .is_ok());
        }
    }

    #[test]
    fn a_run_under_our_filter_without_disk_waits_round_trips() {
        let mut record = measured();
        record.cell["disk_waits"] = json!(false);
        record.filter = Some(Filter {
            installed: true,
            launcher_sha256: Some("1".repeat(64)),
        });
        // The device's figures are not this run's to take.
        assert!(record.check().is_err());
        disk::leave_device_to_runner(&mut record.figures);
        // Neither statement of a run with disk waits holds for this one: each is refused alone.
        let waited = (record.quiescence.clone(), record.persist.clone());
        assert!(waited.0.is_some() && waited.1.is_some());
        record.persist = Some(arm::persist(false));
        assert!(
            record.check().is_err(),
            "the quiescence of a run with disk waits"
        );
        record.quiescence = Some(arm::quiescence(false));
        record.persist = waited.1;
        assert!(
            record.check().is_err(),
            "the persisting of a run with disk waits"
        );
        record.persist = Some(arm::persist(false));
        let text = record.write().unwrap();
        assert_eq!(Record::read(&text).unwrap(), record);
    }

    #[test]
    fn a_record_is_not_published_over_what_is_there() {
        let scratch = Scratch::new("publish");
        let to = scratch.0.join("record");
        publish("first\n", &to, &mut |_| {}).unwrap();
        assert!(!part(&to).exists());
        let refused = publish("second\n", &to, &mut |_| {}).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read_to_string(&to).unwrap(), "first\n");
    }

    #[test]
    fn a_record_that_breaks_a_rule_is_neither_written_nor_read() {
        let breaks: [Break; 66] = [
            |r| r.version = 2,
            |r| r.build.engine = "other".into(),
            |r| r.host = None,
            |r| r.filter = None,
            |r| r.filter.as_mut().unwrap().installed = true,
            |r| r.filter.as_mut().unwrap().launcher_sha256 = Some("1".repeat(64)),
            |r| r.cell["disk_waits"] = json!(false),
            |r| {
                // The cell and the filter agree, and no launcher is named.
                r.cell["disk_waits"] = json!(false);
                r.filter.as_mut().unwrap().installed = true;
            },
            |r| r.agreed = None,
            |r| r.environment.kernel = None,
            |r| r.binary_sha256.clear(),
            |r| r.driver_source_sha256 = None,
            |r| r.build_flags = None,
            |r| r.commits = None,
            |r| r.commits.as_mut().unwrap().redb.pop().map_or((), drop),
            |r| r.commits.as_mut().unwrap().rocksdb.pop().map_or((), drop),
            |r| r.build.commit = None,
            |r| r.build.commit = Some("c".repeat(40)),
            |r| {
                let commits = r.commits.as_mut().unwrap();
                std::mem::swap(&mut commits.redb, &mut commits.rocksdb);
            },
            |r| r.settings.clear(),
            |r| r.pressure = None,
            |r| r.phases[0].pressure = None,
            |r| r.commit_interval = None,
            |r| r.end_memory_at = None,
            |r| r.byte_window = None,
            |r| {
                r.engine_records = match r.engine_records {
                    Some(_) => None,
                    None => Some(EngineRecords::default()),
                }
            },
            |r| r.byte_notes = None,
            |r| r.quiescence = None,
            |r| r.persist = None,
            // Each statement of a run without disk waits, on a run with them.
            |r| r.quiescence = Some(arm::quiescence(false)),
            |r| r.persist = Some(arm::persist(false)),
            |r| {
                // A gap on a lookup that did not come right after a write.
                let gap = r.phases[1].figures[GAP_FIGURE].clone();
                r.phases[6].figures.insert(GAP_FIGURE.into(), gap);
            },
            |r| {
                let failed = Figure::Failed {
                    reason: "unread".into(),
                };
                r.phases[2]
                    .figures
                    .insert(BACKLOG_FIGURES[0].into(), failed);
            },
            |r| r.base_check = None,
            |r| {
                r.base_check.as_mut().unwrap().arm = match arm::ARM {
                    "redb" => "rocksdb".into(),
                    _ => "redb".into(),
                };
            },
            |r| r.base_check.as_mut().unwrap().expected_sha256.clear(),
            |r| {
                r.base_check
                    .as_mut()
                    .unwrap()
                    .base
                    .as_mut()
                    .unwrap()
                    .commits += 1
            },
            |r| r.base_check.as_mut().unwrap().when = "after eviction".into(),
            |r| r.base_check.as_mut().unwrap().repetition += 1,
            |r| r.base_check.as_mut().unwrap().session = "another".into(),
            |r| r.base_check.as_mut().unwrap().loaded_with = None,
            |r| r.base_check.as_mut().unwrap().store = None,
            |r| {
                let check = r.base_check.as_mut().unwrap();
                check.store.as_mut().unwrap().mark.clear();
            },
            |r| {
                let check = r.base_check.as_mut().unwrap();
                check.store.as_mut().unwrap().mark = "g".repeat(64);
            },
            |r| {
                let check = r.base_check.as_mut().unwrap();
                let loaded = check.loaded_with.as_mut().unwrap();
                loaded.settings.write_buffer_percent += 1;
            },
            |r| {
                let check = r.base_check.as_mut().unwrap();
                check.loaded_with.as_mut().unwrap().input.edges_per_commit += 1;
            },
            |r| r.store_mark = None,
            |r| drop(r.phases[0].figures.remove(TENTHS[19])),
            |r| {
                // A tenth of a phase with too few commits for one.
                let measured = Figure::Measured { value: 1 };
                r.phases[0].figures.insert(TENTHS[0].into(), measured);
            },
            |r| r.runs = 0,
            |r| r.engine_log_sha256 = (arm::ARM == "redb").then(|| "1".repeat(64)),
            |r| r.pressure = Some(Pressure::Inapplicable(String::new())),
            |r| {
                r.pressure = Some(Pressure::Read {
                    state: "normal".into(),
                    signals: Vec::new(),
                    unverified: vec!["cache: unread".into()],
                });
            },
            |r| r.warm_up = recorded(true, false).warm_up,
            |r| drop(r.phases.pop()),
            |r| r.phases[0].details["end"] = json!(24),
            |r| {
                drop(
                    r.phases[0]
                        .details
                        .as_object_mut()
                        .unwrap()
                        .remove("grouping"),
                )
            },
            |r| r.phases[1].details["limit"] = json!("none"),
            |r| {
                let details = json!({"observation": "post_burst", "seed": 7, "count": 12,
                    "skipped": "warmed"});
                r.phases[1].details = details;
            },
            |r| {
                drop(
                    r.phases[5]
                        .details
                        .as_object_mut()
                        .unwrap()
                        .remove("outcome"),
                )
            },
            |r| {
                r.phases[5].details["outcome"] = json!(match arm::ARM {
                    "redb" => "quiet",
                    _ => "no_background_work",
                });
            },
            |r| {
                // No wait between `maintain` and the lookups that say there was one.
                r.cell["phases"].as_array_mut().unwrap().remove(5);
                r.phases.remove(5);
            },
            |r| r.phases[5].details["window_ms"] = json!(0),
            |r| r.phases[5].details["interval_ms"] = json!(1),
            |r| r.phases[5].details["limit_ms"] = json!(1),
            |r| {
                // A lookup after `maintain` that says nothing came between it and a write.
                r.cell["phases"][6]["observation"] = json!("post_burst");
                r.phases[6].details["observation"] = json!("post_burst");
            },
        ];
        let record = measured();
        for (at, change) in breaks.iter().enumerate() {
            let mut broken = record.clone();
            change(&mut broken);
            assert!(broken.write().is_err(), "{at}: {broken:?}");
            let text = serde_json::to_string(&broken).unwrap();
            assert!(Record::read(&text).is_err(), "{at}");
        }
    }

    #[test]
    fn a_required_figure_that_is_missing_or_failed_is_refused() {
        let record = measured();
        let failed = Figure::Failed {
            reason: "unreadable".into(),
        };
        let inapplicable = |reason: &str| Figure::Inapplicable {
            reason: reason.into(),
        };
        let run = RUN_FIGURES.into_iter().chain(memory::names());
        let run = run.chain(disk::names()).chain(CLOCK_FIGURES);
        let places = run.map(|name| (None, name));
        let applied = COMMIT_FIGURES.into_iter().chain(ENGINE_FIGURES);
        let applied = applied.map(|name| (Some(0), name));
        let waits = [None, Some(5)].into_iter();
        let waits = waits.flat_map(|at| quiesce::FIGURES.map(|name| (at, name)));
        let backlog = BACKLOG_FIGURES.map(|name| (Some(0), name));
        let phases = applied
            .chain(backlog)
            .chain([(Some(1), LOOKUP_FIGURE), (Some(1), GAP_FIGURE)])
            .chain(waits);
        for (phase, name) in places.chain(phases) {
            let with = |figure: Option<Figure>| {
                let mut changed = record.clone();
                let figures = match phase {
                    Some(at) => &mut changed.phases[at].figures,
                    None => &mut changed.figures,
                };
                match figure {
                    Some(figure) => figures.insert(name.into(), figure),
                    None => figures.remove(name),
                };
                changed.check()
            };
            assert!(with(None).is_err(), "{name}");
            assert!(with(Some(failed.clone())).is_err(), "{name}");
            assert!(with(Some(inapplicable(""))).is_err(), "{name}");
            // A part of the split cannot go missing from it, whatever the reason given.
            let adds_up = disk::ENGINE.contains(&name) || name == "process_wchar_bytes";
            // The gap is measured on both arms, and these on the arm that has them.
            let whole = name == GAP_FIGURE
                || arm::ARM == "rocksdb"
                    && (adds_up
                        || quiesce::FIGURES.contains(&name)
                        || BACKLOG_FIGURES.contains(&name));
            assert_eq!(
                with(Some(inapplicable("the engine has none"))).is_ok(),
                !whole,
                "{name}"
            );
            if arm::ARM == "rocksdb" && adds_up {
                let one_more = with(Some(Figure::Measured { value: u64::MAX }));
                assert!(one_more.is_err(), "{name}");
            }
            // Only an accounting row may cover a part, and it says which.
            let partial = |reason: &str| Figure::Partial {
                value: 1,
                reason: reason.into(),
            };
            let accounting = name.starts_with("accounting_");
            assert_eq!(
                with(Some(partial("table readers only"))).is_ok(),
                accounting
            );
            assert!(with(Some(partial(""))).is_err(), "{name}");
        }
    }

    #[test]
    fn readings_of_a_quiet_engine_that_are_not_the_rule_s_are_refused() {
        // redb has no readings.
        if arm::ARM == "redb" {
            return;
        }
        let record = measured();
        for (name, value) in [
            ("quiescence_samples", 1),
            ("quiescence_samples", 12),
            ("quiescence_running_flushes", 5),
            ("quiescence_running_compactions", 5),
        ] {
            for phase in [None, Some(5)] {
                let mut broken = record.clone();
                let figures = match phase {
                    Some(at) => &mut broken.phases[at].figures,
                    None => &mut broken.figures,
                };
                figures.insert(name.into(), Figure::Measured { value });
                let refused = broken.check().unwrap_err();
                assert!(refused.contains("not the rule's"), "{name}: {refused}");
            }
        }
    }

    #[test]
    fn a_check_record_holds_no_figure() {
        let figure = Figure::Measured { value: 1 };
        let mut record = checked();
        record.figures.insert("open_nanos".into(), figure.clone());
        assert!(record.check().is_err());
        let mut record = checked();
        record.phases[1].figures.insert("any".into(), figure);
        assert!(record.check().is_err());
        let mut record = checked();
        record.pressure = measured().pressure;
        assert!(record.check().is_err());
        let mut record = checked();
        record.phases[0].pressure = measured().pressure;
        assert!(record.check().is_err());
    }

    #[test]
    fn a_new_phase_kind_leaves_a_stored_record_readable_and_is_never_taken_as_known() {
        let mut record = measured();
        // A later driver's cell and record: a new kind, and a known kind in a new version.
        let added = json!({"kind": "scan", "depth": 2});
        record.cell["phases"].as_array_mut().unwrap().push(added);
        record.phases.push(PhaseRecord {
            kind: "scan".into(),
            version: 1,
            details: json!({"rows": 3}),
            figures: Figures::new(),
            pressure: None,
        });
        // The phases that the lookups after it rest on count by kind.
        record.phases[4].version = 2;
        record.phases[4].details = json!({"other": true});
        let read = Record::read(&record.write().unwrap()).unwrap();
        assert_eq!(read, record);
        assert_eq!(read.unknown(), [("maintain", 2), ("scan", 1)]);
        assert!(read.require(&["apply", "quiesce", "lookup"]).is_ok());
        for needed in ["scan", "maintain", "absent"] {
            assert!(read.require(&[needed]).is_err(), "{needed}");
        }
    }
}
