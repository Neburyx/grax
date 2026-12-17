//! Committed reference outputs recorded from the redb engine, and the check that compares the
//! selected engine with them.
//!
//! A row is one named test and one fixture under `testkit/reference/`, which rows may share. A row
//! test compares what the selected engine produces with that fixture. With
//! `GRAX_RECORD_REFERENCE=1` and `GRAX_REFERENCE_COMMIT=$(git rev-parse HEAD)` it writes the
//! fixture and then fails.
//!
//! A condition that redb cannot raise through the public surface has a row too, with no test: its
//! fixture states why there is no reference.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use grax_core::{PropMap, Value};
use grax_storage::{EngineIdentity, StorageError};
use serde_json::Value as Json;

pub mod state;

/// Pinned directory of the committed reference outputs (repo-root `testkit/reference/`).
pub const REFERENCE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testkit/reference");

const LOCKFILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock");
const RECORD_VAR: &str = "GRAX_RECORD_REFERENCE";
const COMMIT_VAR: &str = "GRAX_REFERENCE_COMMIT";
/// Starts the line that heads one outcome's section in a two-outcome fixture.
const OUTCOME: &str = "outcome ";

/// One reference output: the fixture `<family>/<fixture>.json`, checked by the test `test` of the
/// test binary `target`. Without a `test` there is no reference to check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Row {
    pub family: &'static str,
    pub row: &'static str,
    /// The file stem. Rows that record the same value share it.
    pub fixture: &'static str,
    /// Whether the value is also committed as bytes, in `<fixture>.bin`.
    pub binary: bool,
    pub target: &'static str,
    pub test: Option<&'static str>,
    /// The test is compiled on unix only.
    pub unix_only: bool,
}

impl Row {
    pub fn path(&self, dir: &Path) -> PathBuf {
        dir.join(self.family).join(format!("{}.json", self.fixture))
    }

    pub fn binary_path(&self, dir: &Path) -> Option<PathBuf> {
        self.binary.then(|| self.path(dir).with_extension("bin"))
    }

    /// Every file the row reads.
    pub fn files(&self, dir: &Path) -> impl Iterator<Item = PathBuf> {
        std::iter::once(self.path(dir)).chain(self.binary_path(dir))
    }
}

const fn state_row(row: &'static str, test: &'static str) -> Row {
    Row {
        family: "state",
        row,
        fixture: row,
        binary: false,
        target: "reference_state",
        test: Some(test),
        unix_only: false,
    }
}

const fn header_row(row: &'static str, test: &'static str) -> Row {
    Row {
        family: "header",
        row,
        fixture: "redb-magic",
        binary: true,
        target: "reference_header",
        test: Some(test),
        unix_only: false,
    }
}

const fn no_reference_row(row: &'static str) -> Row {
    Row {
        family: "errors",
        row,
        fixture: row,
        binary: false,
        target: "reference_errors",
        test: None,
        unix_only: false,
    }
}

/// A compared row of the `errors` family, checked by the test `<row>_matches_reference`.
macro_rules! error_row {
    ($row:literal) => {
        Row {
            test: Some(concat!($row, "_matches_reference")),
            ..no_reference_row($row)
        }
    };
}

/// A row of the `queries` family, checked by the test `<row>_matches_reference`.
macro_rules! query_row {
    ($row:literal) => {
        Row {
            family: "queries",
            row: $row,
            fixture: $row,
            binary: false,
            target: "reference_queries",
            test: Some(concat!($row, "_matches_reference")),
            unix_only: false,
        }
    };
}

/// A row of the `recovery` family, checked by the test `<row>_matches_reference`.
macro_rules! recovery_row {
    ($row:literal) => {
        Row {
            family: "recovery",
            row: $row,
            fixture: $row,
            binary: false,
            target: "reference_recovery",
            test: Some(concat!($row, "_matches_reference")),
            unix_only: false,
        }
    };
}

const fn unix(row: Row) -> Row {
    Row {
        unix_only: true,
        ..row
    }
}

/// Every reference output. It does not depend on the engine, so a row whose test is compiled out or
/// deleted is still listed here.
pub const ROWS: &[Row] = &[
    state_row("empty", "empty_matches_reference"),
    state_row("chain", "chain_matches_reference"),
    state_row("wide_properties", "wide_properties_matches_reference"),
    state_row("supernode", "supernode_matches_reference"),
    state_row("tree", "tree_matches_reference"),
    state_row("complete_graph", "complete_graph_matches_reference"),
    state_row(
        "parallel_edges_and_self_loops",
        "parallel_edges_and_self_loops_matches_reference",
    ),
    state_row("all_value_types", "all_value_types_matches_reference"),
    state_row(
        "mutations_and_deletes",
        "mutations_and_deletes_matches_reference",
    ),
    state_row("dictionary_names", "dictionary_names_matches_reference"),
    state_row("index_online", "index_online_matches_reference"),
    state_row(
        "index_dropped_and_rebuilt",
        "index_dropped_and_rebuilt_matches_reference",
    ),
    state_row(
        "index_build_failed_and_reclaimed",
        "index_build_failed_and_reclaimed_matches_reference",
    ),
    state_row(
        "seeded_mixed_operations",
        "seeded_mixed_operations_matches_reference",
    ),
    header_row("open", "open_matches_reference"),
    header_row("create", "create_matches_reference"),
    error_row!("create_over_database"),
    error_row!("create_over_foreign_file"),
    unix(error_row!("create_over_empty_directory")),
    unix(error_row!("create_through_symlink_to_database")),
    unix(error_row!("create_at_fifo")),
    unix(error_row!("open_fifo")),
    error_row!("open_missing_path"),
    error_row!("open_while_already_open"),
    error_row!("open_older_schema"),
    error_row!("open_newer_schema"),
    error_row!("open_empty_target"),
    error_row!("open_garbage_target"),
    error_row!("open_non_database_target"),
    error_row!("invalid_memory_config"),
    error_row!("memory_governor_refusal"),
    error_row!("read_transaction_limit"),
    error_row!("write_waiter_limit"),
    error_row!("nested_ingest"),
    error_row!("cancelled_write"),
    error_row!("deadline_exceeded"),
    error_row!("write_too_large"),
    error_row!("missing_endpoint"),
    error_row!("missing_node"),
    error_row!("missing_edge"),
    error_row!("node_has_edges"),
    error_row!("index_already_exists"),
    error_row!("index_not_found"),
    error_row!("index_job_not_found"),
    error_row!("unencodable_indexed_value"),
    error_row!("second_scheduler"),
    error_row!("referential_corruption"),
    no_reference_row("capacity_error"),
    no_reference_row("codec_error"),
    no_reference_row("corrupt_content"),
    no_reference_row("write_stop"),
    query_row!("label_scan"),
    query_row!("property_filter"),
    query_row!("index_equality"),
    query_row!("index_range"),
    query_row!("starts_with"),
    query_row!("outgoing_expand"),
    query_row!("incoming_expand"),
    query_row!("undirected_expand"),
    query_row!("variable_length"),
    query_row!("grouped_count"),
    query_row!("sum_avg"),
    query_row!("min_max_collect"),
    query_row!("order_skip_limit"),
    query_row!("distinct"),
    query_row!("with_pipeline"),
    query_row!("unwind"),
    query_row!("parameters"),
    query_row!("create_then_read"),
    query_row!("set_remove_then_read"),
    query_row!("delete_detach_then_read"),
    recovery_row!("one_shot_single_commit"),
    recovery_row!("one_shot_index_registration"),
    recovery_row!("one_shot_ingest_batch"),
    recovery_row!("intermittent_foreground_write"),
    recovery_row!("intermittent_index_backfill"),
    recovery_row!("no_space_write_rejected"),
    recovery_row!("blocked_commit_released"),
    recovery_row!("blocked_commit_cancelled"),
    recovery_row!("named_thread_commit_panic"),
    recovery_row!("durability_stage_panic"),
];

pub fn row(family: &str, row: &str) -> &'static Row {
    ROWS.iter()
        .find(|r| r.family == family && r.row == row)
        .unwrap_or_else(|| panic!("reference row {family}/{row} is not registered"))
}

/// Rows of the `errors` family whose first line differs on RocksDB by an accepted decision: the row,
/// the recorded line, and the line produced there instead. Every other line of these rows, and every
/// other row, must match the recording.
const ROCKSDB_DIFFERENCES: [(&str, &str, &str); 2] = [
    (
        "create_at_fifo",
        "create Io code=IoError",
        "create TargetExists code=InvalidArgument engine=not-read schema=not-read",
    ),
    (
        "create_over_empty_directory",
        "create UnsupportedFile code=UnsupportedFile",
        "create TargetExists code=InvalidArgument engine=not-read schema=not-read",
    ),
];

/// The first line `engine` produces for `row` where it is accepted to differ from `recorded`.
fn accepted_first_line(engine: EngineIdentity, row: &Row, recorded: &str) -> Option<String> {
    ROCKSDB_DIFFERENCES
        .iter()
        .find(|(name, from, _)| {
            engine == EngineIdentity::RocksDb
                && row.family == "errors"
                && row.row == *name
                && recorded == *from
        })
        .map(|(_, _, to)| (*to).to_owned())
}

/// The engine this build selects.
pub fn selected_engine() -> EngineIdentity {
    match StorageError::target_exists_for_test() {
        StorageError::TargetExists { compatibility } => compatibility.intended.engine,
        other => panic!("unexpected error {other:?}"),
    }
}

/// One line per value. Floats are written as their bits, so `-0.0` and NaN payloads stay distinct.
pub fn render_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => format!("bool:{b}"),
        Value::Int(i) => format!("int:{i}"),
        Value::Float(f) => format!("float:{:016x}", f.to_bits()),
        Value::Str(s) => format!("str:{}", quote(s)),
        Value::Bytes(bytes) => format!("bytes:{}", hex(bytes)),
        Value::List(items) => {
            let items: Vec<String> = items.iter().map(render_value).collect();
            format!("list:[{}]", items.join(","))
        }
        Value::Map(map) => {
            let entries: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{}={}", quote(k), render_value(v)))
                .collect();
            format!("map:{{{}}}", entries.join(","))
        }
    }
}

pub fn render_props(props: &PropMap) -> String {
    let entries: Vec<String> = props
        .iter()
        .map(|(k, v)| format!("{}={}", k.get(), render_value(v)))
        .collect();
    format!("{{{}}}", entries.join(","))
}

fn quote(text: &str) -> String {
    Json::String(text.to_owned()).to_string()
}

/// FNV-1a 64 over every line and its newline.
pub fn digest(lines: &[String]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in lines.iter().flat_map(|l| l.bytes().chain(*b"\n")) {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("fnv1a64:{hash:016x}")
}

/// Why a row did not pass.
#[derive(Debug)]
pub enum Refusal {
    Missing(PathBuf),
    Malformed(String),
    Provenance(String),
    EmptyBody,
    Digest {
        stored: String,
        computed: String,
    },
    /// The first differing line, numbered from 1. `None` is a line one side does not have.
    Differs {
        line: usize,
        expected: Option<String>,
        actual: Option<String>,
        expected_lines: usize,
        actual_lines: usize,
    },
    /// The row's `.bin` file does not hold the produced bytes.
    Bytes {
        path: PathBuf,
        expected: Vec<u8>,
        actual: Vec<u8>,
    },
    NotRedb(EngineIdentity),
    Write(String),
    /// The file was written. A recording run never passes.
    Recorded(PathBuf),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(path) => write!(f, "no reference file at {}", path.display()),
            Self::Malformed(why) => write!(f, "unreadable reference file: {why}"),
            Self::Provenance(why) => write!(f, "bad provenance: {why}"),
            Self::EmptyBody => write!(f, "the reference body is empty"),
            Self::Digest { stored, computed } => {
                write!(f, "digest {stored} does not match the lines ({computed})")
            }
            Self::Differs {
                line,
                expected,
                actual,
                expected_lines,
                actual_lines,
            } => write!(
                f,
                "differs from the reference at line {line}\n  expected: {expected:?}\n  actual:   \
                 {actual:?}\n  ({expected_lines} expected lines, {actual_lines} produced)"
            ),
            Self::Bytes {
                path,
                expected,
                actual,
            } => write!(
                f,
                "differs from {}\n  expected: {expected:02x?}\n  actual:   {actual:02x?}",
                path.display()
            ),
            Self::NotRedb(engine) => write!(f, "only redb records references, not {engine:?}"),
            Self::Write(why) => write!(f, "could not write the reference file: {why}"),
            Self::Recorded(path) => write!(
                f,
                "recorded {}; unset {RECORD_VAR} to compare",
                path.display()
            ),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Provenance {
    pub target: String,
    pub family: String,
    pub row: String,
    pub redb: String,
    pub grax_commit: String,
    /// `none` or the decimal seed of the operations that built the state.
    pub seed: String,
}

#[derive(Clone, Debug)]
pub struct Fixture {
    pub provenance: Provenance,
    /// The outcome redb reached when it recorded a two-outcome row. It is never compared.
    pub redb_outcome: Option<String>,
    pub digest: String,
    pub lines: Vec<String>,
}

impl Fixture {
    pub fn read(dir: &Path, row: &Row) -> Result<Self, Refusal> {
        let path = row.path(dir);
        let text = std::fs::read_to_string(&path).map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => Refusal::Missing(path.clone()),
            _ => Refusal::Malformed(error.to_string()),
        })?;
        Self::parse(&text)
    }

    fn parse(text: &str) -> Result<Self, Refusal> {
        let json: Json =
            serde_json::from_str(text).map_err(|error| Refusal::Malformed(error.to_string()))?;
        let field = |name: &str| {
            json["provenance"][name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| Refusal::Provenance(format!("no {name}")))
        };
        let provenance = Provenance {
            target: field("target")?,
            family: field("family")?,
            row: field("row")?,
            redb: field("redb")?,
            grax_commit: field("grax_commit")?,
            seed: field("seed")?,
        };
        let digest = json["digest"]
            .as_str()
            .ok_or_else(|| Refusal::Malformed("no digest".to_owned()))?
            .to_owned();
        let lines = json["lines"]
            .as_array()
            .and_then(|a| a.iter().map(|l| l.as_str().map(str::to_owned)).collect())
            .ok_or_else(|| Refusal::Malformed("lines is not a list of strings".to_owned()))?;
        let redb_outcome = json["redb_outcome"].as_str().map(str::to_owned);
        Ok(Self {
            provenance,
            redb_outcome,
            digest,
            lines,
        })
    }

    /// Written by hand so the field order, and so the file's bytes, do not depend on how
    /// `serde_json` was built.
    fn to_text(&self) -> String {
        let p = &self.provenance;
        let provenance: Vec<String> = [
            ("target", &p.target),
            ("family", &p.family),
            ("row", &p.row),
            ("redb", &p.redb),
            ("grax_commit", &p.grax_commit),
            ("seed", &p.seed),
        ]
        .iter()
        .map(|(name, value)| format!("    \"{name}\": {}", quote(value)))
        .collect();
        let lines: Vec<String> = self
            .lines
            .iter()
            .map(|l| format!("    {}", quote(l)))
            .collect();
        let redb_outcome = self.redb_outcome.as_ref().map_or_else(String::new, |name| {
            format!("  \"redb_outcome\": {},\n", quote(name))
        });
        format!(
            "{{\n  \"provenance\": {{\n{}\n  }},\n{redb_outcome}  \"digest\": {},\n  \"lines\": [\n{}\n  ]\n}}\n",
            provenance.join(",\n"),
            quote(&self.digest),
            lines.join(",\n")
        )
    }

    /// Make the digest match the lines again, so that an altered fixture fails on its values.
    pub fn reseal(&mut self) {
        self.digest = digest(&self.lines);
    }

    /// Compare every line, allowing the selected engine its accepted differences. A two-outcome
    /// fixture is refused: [`Self::verify_outcome`] reads it.
    pub fn verify(&self, row: &Row, seed: Option<u64>, produced: &[String]) -> Result<(), Refusal> {
        self.verify_on(selected_engine(), row, seed, produced)
    }

    /// [`Self::verify`] as a build that selects `engine` compares.
    fn verify_on(
        &self,
        engine: EngineIdentity,
        row: &Row,
        seed: Option<u64>,
        produced: &[String],
    ) -> Result<(), Refusal> {
        self.verify_seal(row, seed)?;
        if self.redb_outcome.is_some() {
            return Err(Refusal::Malformed(
                "redb_outcome on a single-outcome row".to_owned(),
            ));
        }
        // The seal above covers the recorded lines; an accepted line replaces one only here.
        let accepted = accepted_first_line(engine, row, &self.lines[0]);
        let mut expected: Vec<_> = self.lines.iter().enumerate().collect();
        if let Some(line) = &accepted {
            expected[0].1 = line;
        }
        self.compare(expected, self.lines.len() + 1, produced)
    }

    /// [`Self::verify`] for a two-outcome fixture: `produced` is compared with the lines before the
    /// first section and with the section of the outcome `taken`, and with no other section.
    pub fn verify_outcome(
        &self,
        row: &Row,
        taken: &str,
        produced: &[String],
    ) -> Result<(), Refusal> {
        self.verify_seal(row, None)?;
        if self.redb_outcome.is_none() {
            return Err(Refusal::Malformed("no redb_outcome".to_owned()));
        }
        let mut selected = true;
        let expected: Vec<_> = self
            .lines
            .iter()
            .enumerate()
            .filter(|(_, line)| {
                if let Some(name) = line.strip_prefix(OUTCOME) {
                    selected = name == taken;
                }
                selected
            })
            .collect();
        // Lines produced beyond the section are reported at its last line, not in the next one.
        let past_end = expected.last().map_or(1, |&(at, _)| at + 1);
        self.compare(expected, past_end, produced)
    }

    fn verify_seal(&self, row: &Row, seed: Option<u64>) -> Result<(), Refusal> {
        self.verify_provenance(row, seed)?;
        if self.lines.is_empty() {
            return Err(Refusal::EmptyBody);
        }
        let computed = digest(&self.lines);
        if computed != self.digest {
            return Err(Refusal::Digest {
                stored: self.digest.clone(),
                computed,
            });
        }
        Ok(())
    }

    /// `expected` holds the compared lines, each with its index in the fixture. `past_end` is the
    /// line number reported when `produced` goes on after them.
    fn compare(
        &self,
        expected: Vec<(usize, &String)>,
        past_end: usize,
        produced: &[String],
    ) -> Result<(), Refusal> {
        let line = |i: usize| expected.get(i).map(|&(_, line)| line);
        let longest = expected.len().max(produced.len());
        match (0..longest).find(|&i| line(i) != produced.get(i)) {
            None => Ok(()),
            Some(i) => Err(Refusal::Differs {
                line: expected.get(i).map_or(past_end, |&(at, _)| at + 1),
                expected: line(i).cloned(),
                actual: produced.get(i).cloned(),
                expected_lines: expected.len(),
                actual_lines: produced.len(),
            }),
        }
    }

    fn verify_provenance(&self, row: &Row, seed: Option<u64>) -> Result<(), Refusal> {
        let p = &self.provenance;
        let seed = seed.map_or_else(|| "none".to_owned(), |s| s.to_string());
        for (name, found, wanted) in [
            ("target", &p.target, row.target),
            ("family", &p.family, row.family),
            ("row", &p.row, row.fixture),
            ("seed", &p.seed, seed.as_str()),
        ] {
            if found != wanted {
                return Err(Refusal::Provenance(format!(
                    "{name} is {found:?}, expected {wanted:?}"
                )));
            }
        }
        let numeric = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if p.redb.split('.').count() != 3 || !p.redb.split('.').all(numeric) {
            return Err(Refusal::Provenance(format!(
                "redb version {:?} is not x.y.z",
                p.redb
            )));
        }
        let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
        if p.grax_commit.len() != 40 || !p.grax_commit.bytes().all(hex) {
            return Err(Refusal::Provenance(format!(
                "grax_commit {:?} is not a full commit hash",
                p.grax_commit
            )));
        }
        Ok(())
    }
}

/// What one run of a two-outcome row reached.
struct Taken<'a> {
    name: &'a str,
    /// The lines the outcome does not change, then the outcome's section.
    lines: Vec<String>,
}

fn verify_run(
    fixture: &Fixture,
    row: &Row,
    seed: Option<u64>,
    produced: &[String],
    taken: Option<&Taken>,
) -> Result<(), Refusal> {
    match taken {
        None => fixture.verify(row, seed, produced),
        Some(taken) => fixture.verify_outcome(row, taken.name, &taken.lines),
    }
}

enum Mode {
    Compare,
    Record {
        engine: EngineIdentity,
        commit: String,
        redb: String,
    },
}

fn run_row(
    dir: &Path,
    row: &Row,
    seed: Option<u64>,
    produced: &[String],
    bytes: Option<&[u8]>,
    taken: Option<&Taken>,
    mode: Mode,
) -> Result<(), Refusal> {
    assert_eq!(
        row.binary,
        bytes.is_some(),
        "{}/{}: bytes are checked exactly for a binary row",
        row.family,
        row.row
    );
    let binary = row.binary_path(dir).zip(bytes);
    let (engine, commit, redb) = match mode {
        Mode::Compare => {
            verify_run(&Fixture::read(dir, row)?, row, seed, produced, taken)?;
            return binary.map_or(Ok(()), |(path, bytes)| verify_binary(path, bytes));
        }
        Mode::Record {
            engine,
            commit,
            redb,
        } => (engine, commit, redb),
    };
    if engine != EngineIdentity::Redb {
        return Err(Refusal::NotRedb(engine));
    }
    let fixture = Fixture {
        provenance: Provenance {
            target: row.target.to_owned(),
            family: row.family.to_owned(),
            row: row.fixture.to_owned(),
            redb,
            grax_commit: commit,
            seed: seed.map_or_else(|| "none".to_owned(), |s| s.to_string()),
        },
        redb_outcome: taken.map(|taken| taken.name.to_owned()),
        digest: digest(produced),
        lines: produced.to_vec(),
    };
    // Nothing is written that compare mode would refuse.
    verify_run(&fixture, row, seed, produced, taken)?;
    let path = row.path(dir);
    let write = || {
        std::fs::create_dir_all(path.parent().expect("a row path has a parent"))?;
        if let Some((path, bytes)) = &binary {
            std::fs::write(path, bytes)?;
        }
        std::fs::write(&path, fixture.to_text())
    };
    write().map_err(|error: std::io::Error| Refusal::Write(error.to_string()))?;
    Err(Refusal::Recorded(path))
}

fn read_binary(path: &Path) -> Result<Vec<u8>, Refusal> {
    std::fs::read(path).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound => Refusal::Missing(path.to_owned()),
        _ => Refusal::Malformed(error.to_string()),
    })
}

fn verify_binary(path: PathBuf, produced: &[u8]) -> Result<(), Refusal> {
    let expected = read_binary(&path)?;
    if expected == produced {
        return Ok(());
    }
    Err(Refusal::Bytes {
        path,
        expected,
        actual: produced.to_vec(),
    })
}

/// The one line a binary row's sidecar holds for these bytes.
pub fn byte_lines(bytes: &[u8]) -> Vec<String> {
    vec![format!("prefix {}", hex(bytes))]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The committed bytes of a binary row.
pub fn reference_bytes(family: &str, name: &str) -> Vec<u8> {
    row(family, name)
        .binary_path(Path::new(REFERENCE_DIR))
        .ok_or_else(|| "not a binary row".to_owned())
        .and_then(|path| read_binary(&path).map_err(|refusal| refusal.to_string()))
        .unwrap_or_else(|why| panic!("reference {family}/{name}: {why}"))
}

fn redb_version(lockfile: &str) -> Option<String> {
    let mut versions = lockfile
        .split("[[package]]")
        .filter(|package| package.lines().any(|l| l == "name = \"redb\""))
        .filter_map(|package| {
            package
                .lines()
                .find_map(|l| l.strip_prefix("version = \"")?.strip_suffix('"'))
        });
    let version = versions.next()?;
    versions.next().is_none().then(|| version.to_owned())
}

fn mode_from_environment() -> Mode {
    if std::env::var(RECORD_VAR).as_deref() != Ok("1") {
        return Mode::Compare;
    }
    let commit = std::env::var(COMMIT_VAR)
        .unwrap_or_else(|_| panic!("{RECORD_VAR}=1 also needs {COMMIT_VAR}"));
    let engine = selected_engine();
    // The lock file is read for redb only; `run_row` refuses every other engine.
    let redb = if engine == EngineIdentity::Redb {
        let lockfile = std::fs::read_to_string(LOCKFILE).expect("read Cargo.lock");
        redb_version(&lockfile).expect("exactly one redb package in Cargo.lock")
    } else {
        String::new()
    };
    Mode::Record {
        engine,
        commit,
        redb,
    }
}

fn check(
    family: &str,
    name: &str,
    target: &str,
    seed: Option<u64>,
    produced: &[String],
    bytes: Option<&[u8]>,
    taken: Option<&Taken>,
) {
    let row = row(family, name);
    assert_eq!(target, row.target, "{family}/{name}: wrong test binary");
    let test = row
        .test
        .unwrap_or_else(|| panic!("{family}/{name} has no reference to check"));
    // The test harness names each test's thread after the test.
    assert_eq!(
        std::thread::current().name(),
        Some(test),
        "{family}/{name}: wrong test"
    );
    let dir = Path::new(REFERENCE_DIR);
    let mode = mode_from_environment();
    if let Err(refusal) = run_row(dir, row, seed, produced, bytes, taken, mode) {
        panic!("reference {family}/{name}: {refusal}");
    }
}

/// The body of a row test: compare `produced` with the row's reference, or record it. It panics on
/// an unregistered row, on a caller that is not the registered test, and on any [`Refusal`].
pub fn check_row(family: &str, name: &str, target: &str, seed: Option<u64>, produced: &[String]) {
    check(family, name, target, seed, produced, None, None);
}

/// [`check_row`] for a binary row: the sidecar's lines and the `.bin` file must both hold `produced`.
pub fn check_bytes(family: &str, name: &str, target: &str, produced: &[u8]) {
    let lines = byte_lines(produced);
    check(family, name, target, None, &lines, Some(produced), None);
}

/// A row whose fault may legally leave either of two states.
pub struct Outcomes {
    /// The lines that hold whichever state is left.
    pub common: Vec<String>,
    /// Each legal outcome's name and lines. Only a recording run reads them.
    pub states: [(&'static str, Vec<String>); 2],
    /// The outcome this run reached, and the lines read there.
    pub taken: &'static str,
    pub produced: Vec<String>,
}

impl Outcomes {
    fn section(&self, name: &str, lines: &[String]) -> Vec<String> {
        let mut section = vec![format!("{OUTCOME}{name}")];
        section.extend_from_slice(lines);
        section
    }

    /// What a recording run writes: the shared lines and both sections.
    pub fn recorded_lines(&self) -> Vec<String> {
        let mut lines = self.common.clone();
        for (name, state) in &self.states {
            lines.extend(self.section(name, state));
        }
        lines
    }

    /// What this run is compared as: the shared lines and the section it reached.
    pub fn produced_lines(&self) -> Vec<String> {
        let mut lines = self.common.clone();
        lines.extend(self.section(self.taken, &self.produced));
        lines
    }
}

/// [`check_row`] for a two-outcome row. It prints the outcome this run reached next to the one redb
/// recorded, whether or not the row passes.
pub fn check_outcomes(family: &str, name: &str, target: &str, outcomes: &Outcomes) {
    let stored = Fixture::read(Path::new(REFERENCE_DIR), row(family, name))
        .ok()
        .and_then(|fixture| fixture.redb_outcome);
    println!(
        "reference {family}/{name}: this run reached outcome {:?}, redb recorded {stored:?}",
        outcomes.taken
    );
    let taken = Taken {
        name: outcomes.taken,
        lines: outcomes.produced_lines(),
    };
    let recorded = outcomes.recorded_lines();
    check(family, name, target, None, &recorded, None, Some(&taken));
}

fn listing_difference(listed: &BTreeSet<&str>, expected: &BTreeSet<&str>) -> Option<String> {
    if listed == expected {
        return None;
    }
    let missing: Vec<_> = expected.difference(listed).collect();
    let unregistered: Vec<_> = listed.difference(expected).collect();
    Some(format!(
        "missing tests {missing:?}, unregistered tests {unregistered:?}"
    ))
}

/// The reason a no-reference row's fixture, `{"row": ..., "no_reference": ...}`, gives. Such a file
/// is written by hand and holds nothing recorded.
pub fn no_reference_reason(dir: &Path, row: &Row) -> Result<String, Refusal> {
    let json: Json = serde_json::from_slice(&read_binary(&row.path(dir))?)
        .map_err(|error| Refusal::Malformed(error.to_string()))?;
    if json["row"].as_str() != Some(row.fixture) {
        return Err(Refusal::Malformed(format!("row is not {:?}", row.fixture)));
    }
    json["no_reference"]
        .as_str()
        .filter(|reason| !reason.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Refusal::Malformed("no reason for having no reference".to_owned()))
}

/// The tests that `rows` gives the binary `target` on a unix or other platform.
fn row_tests<'a>(
    rows: &'a [Row],
    target: &'a str,
    unix: bool,
) -> impl Iterator<Item = &'static str> + 'a {
    rows.iter()
        .filter(move |r| r.target == target && (unix || !r.unix_only))
        .filter_map(|r| r.test)
}

/// Require the running test binary to list exactly the registered row tests of `target` plus
/// `others`, its tests that are not rows.
pub fn assert_listing(target: &str, others: &[&str]) {
    let binary = std::env::current_exe().expect("path of the test binary");
    let output = Command::new(binary)
        .args(["--list", "--format", "terse"])
        .output()
        .expect("list the test binary");
    assert!(output.status.success(), "listing failed: {output:?}");
    let text = String::from_utf8(output.stdout).expect("test names are UTF-8");
    let listed = text
        .lines()
        .filter_map(|l| l.strip_suffix(": test"))
        .collect();
    let expected = row_tests(ROWS, target, cfg!(unix))
        .map(|test| -> &str { test })
        .chain(others.iter().copied())
        .collect();
    if let Some(difference) = listing_difference(&listed, &expected) {
        panic!("{target}: {difference}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_core::PropKeyId;
    use std::collections::BTreeMap;

    const ROW: Row = state_row("sample", "sample_matches_reference");
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let name = format!("grax-reference-{}-{tag}", std::process::id());
            let path = std::env::temp_dir().join(name);
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn body() -> Vec<String> {
        vec!["commit_seq 1".to_owned(), "node_count 2".to_owned()]
    }

    fn record_as(dir: &Path, engine: EngineIdentity) -> Result<(), Refusal> {
        let mode = Mode::Record {
            engine,
            commit: COMMIT.to_owned(),
            redb: "4.2.0".to_owned(),
        };
        run_row(dir, &ROW, None, &body(), None, None, mode)
    }

    fn recorded(dir: &Path) -> Fixture {
        assert!(matches!(
            record_as(dir, EngineIdentity::Redb),
            Err(Refusal::Recorded(_))
        ));
        Fixture::read(dir, &ROW).unwrap()
    }

    #[test]
    fn recording_writes_a_file_that_then_compares() {
        let dir = Scratch::new("record");
        let fixture = recorded(&dir.0);
        assert_eq!(fixture.lines, body());
        run_row(&dir.0, &ROW, None, &body(), None, None, Mode::Compare).unwrap();
    }

    #[test]
    fn recording_is_refused_on_another_engine() {
        let dir = Scratch::new("engine");
        assert!(matches!(
            record_as(&dir.0, EngineIdentity::RocksDb),
            Err(Refusal::NotRedb(EngineIdentity::RocksDb))
        ));
        assert!(!ROW.path(&dir.0).exists());
    }

    #[test]
    fn an_altered_value_is_reported_after_the_digest_is_recomputed() {
        let dir = Scratch::new("altered");
        let mut fixture = recorded(&dir.0);
        fixture.lines[1] = "node_count 3".to_owned();
        assert!(matches!(
            fixture.verify(&ROW, None, &body()),
            Err(Refusal::Digest { .. })
        ));
        fixture.reseal();
        assert!(matches!(
            fixture.verify(&ROW, None, &body()),
            Err(Refusal::Differs { line: 2, .. })
        ));
    }

    #[test]
    fn a_shorter_or_longer_body_is_a_difference() {
        let dir = Scratch::new("length");
        let fixture = recorded(&dir.0);
        let mut longer = body();
        longer.push("edge_count 0".to_owned());
        for produced in [&body()[..1], &longer[..]] {
            assert!(matches!(
                fixture.verify(&ROW, None, produced),
                Err(Refusal::Differs { .. })
            ));
        }
    }

    #[test]
    fn accepted_differences_replace_the_first_line_of_two_rows_only() {
        let rows: Vec<_> = ROCKSDB_DIFFERENCES.iter().map(|(name, ..)| *name).collect();
        assert_eq!(rows, ["create_at_fifo", "create_over_empty_directory"]);
        let lines = |first: &str, second: &str| vec![first.to_owned(), second.to_owned()];
        let unchanged = "target unchanged";

        for (name, recorded, accepted) in ROCKSDB_DIFFERENCES {
            let row = super::row("errors", name);
            let fixture = Fixture::read(Path::new(REFERENCE_DIR), row).unwrap();
            let verify = |engine, fixture: &Fixture, produced: &[String]| {
                fixture.verify_on(engine, row, None, produced)
            };
            let first_difference = |result| match result {
                Err(Refusal::Differs { line, .. }) => line,
                other => panic!("{name}: a changed line was not reported: {other:?}"),
            };
            let rocksdb = EngineIdentity::RocksDb;
            let redb = EngineIdentity::Redb;

            verify(rocksdb, &fixture, &lines(accepted, unchanged)).unwrap();
            verify(redb, &fixture, &lines(recorded, unchanged)).unwrap();
            for (engine, produced, line) in [
                (rocksdb, lines(recorded, unchanged), 1),
                (rocksdb, lines("create ok", unchanged), 1),
                (rocksdb, lines(accepted, "target changed"), 2),
                (redb, lines(accepted, unchanged), 1),
            ] {
                assert_eq!(first_difference(verify(engine, &fixture, &produced)), line);
            }

            // A recording whose first line is no longer the one the difference was accepted
            // against gets no replacement.
            let mut altered = fixture.clone();
            altered.lines[0] = "create ok".to_owned();
            altered.reseal();
            let produced = lines(accepted, unchanged);
            assert_eq!(first_difference(verify(rocksdb, &altered, &produced)), 1);
        }
    }

    #[test]
    fn an_altered_binary_value_fails_the_comparison() {
        let dir = Scratch::new("binary");
        let row = header_row("sample", "sample_matches_reference");
        let bytes = [0x72, 0x0d, 0x0a];
        let lines = byte_lines(&bytes);
        let run = |mode| run_row(&dir.0, &row, None, &lines, Some(&bytes), None, mode);
        let record = Mode::Record {
            engine: EngineIdentity::Redb,
            commit: COMMIT.to_owned(),
            redb: "4.2.0".to_owned(),
        };
        assert!(matches!(run(record), Err(Refusal::Recorded(_))));
        run(Mode::Compare).unwrap();

        let binary = row.binary_path(&dir.0).unwrap();
        std::fs::write(&binary, [0x72, 0x0d, 0x0b]).unwrap();
        assert!(matches!(run(Mode::Compare), Err(Refusal::Bytes { .. })));
        std::fs::remove_file(&binary).unwrap();
        assert!(matches!(run(Mode::Compare), Err(Refusal::Missing(_))));
    }

    #[test]
    fn a_two_outcome_fixture_compares_only_the_section_reached() {
        let dir = Scratch::new("outcomes");
        let outcomes = |taken, produced: &str| Outcomes {
            common: vec!["lane released".to_owned()],
            states: [
                ("first", vec!["node_count 1".to_owned()]),
                ("second", vec!["node_count 2".to_owned()]),
            ],
            taken,
            produced: vec![produced.to_owned()],
        };
        let run = |outcomes: &Outcomes, mode| {
            let taken = Taken {
                name: outcomes.taken,
                lines: outcomes.produced_lines(),
            };
            let lines = outcomes.recorded_lines();
            run_row(&dir.0, &ROW, None, &lines, None, Some(&taken), mode)
        };
        let record = || Mode::Record {
            engine: EngineIdentity::Redb,
            commit: COMMIT.to_owned(),
            redb: "4.2.0".to_owned(),
        };
        // A state that is neither of the two is not recorded.
        assert!(matches!(
            run(&outcomes("second", "node_count 3"), record()),
            Err(Refusal::Differs { .. })
        ));
        assert!(!ROW.path(&dir.0).exists());

        let second = outcomes("second", "node_count 2");
        assert!(matches!(run(&second, record()), Err(Refusal::Recorded(_))));
        run(&second, Mode::Compare).unwrap();
        run(&outcomes("first", "node_count 1"), Mode::Compare).unwrap();
        assert!(matches!(
            run(&outcomes("first", "node_count 2"), Mode::Compare),
            Err(Refusal::Differs { line: 3, .. })
        ));

        let mut fixture = Fixture::read(&dir.0, &ROW).unwrap();
        assert_eq!(fixture.redb_outcome.as_deref(), Some("second"));
        // More lines than the first section holds are reported inside it.
        let mut longer = outcomes("first", "node_count 1").produced_lines();
        longer.push("edge_count 0".to_owned());
        assert!(matches!(
            fixture.verify_outcome(&ROW, "first", &longer),
            Err(Refusal::Differs {
                line: 3,
                expected: None,
                ..
            })
        ));
        let produced = second.produced_lines();
        fixture.redb_outcome = Some("first".to_owned());
        fixture.verify_outcome(&ROW, "second", &produced).unwrap();
        fixture.redb_outcome = None;
        assert!(matches!(
            fixture.verify_outcome(&ROW, "second", &produced),
            Err(Refusal::Malformed(_))
        ));
    }

    #[test]
    fn a_single_outcome_comparison_refuses_an_outcome_field() {
        let dir = Scratch::new("outcome-field");
        let mut fixture = recorded(&dir.0);
        fixture.verify(&ROW, None, &body()).unwrap();
        fixture.redb_outcome = Some("first".to_owned());
        assert!(matches!(
            fixture.verify(&ROW, None, &body()),
            Err(Refusal::Malformed(_))
        ));
    }

    #[test]
    fn a_missing_file_is_refused() {
        let dir = Scratch::new("missing");
        assert!(matches!(
            run_row(&dir.0, &ROW, None, &body(), None, None, Mode::Compare),
            Err(Refusal::Missing(_))
        ));
    }

    #[test]
    fn missing_or_wrong_provenance_is_refused() {
        let dir = Scratch::new("provenance");
        let fixture = recorded(&dir.0);
        let without_commit = fixture.to_text().replace("\"grax_commit\"", "\"other\"");
        assert!(matches!(
            Fixture::parse(&without_commit),
            Err(Refusal::Provenance(_))
        ));
        let alterations: [fn(&mut Provenance); 6] = [
            |p| p.target = "another_target".to_owned(),
            |p| p.family = "another_family".to_owned(),
            |p| p.row = "another_row".to_owned(),
            |p| p.seed = "7".to_owned(),
            |p| p.redb = "4".to_owned(),
            |p| p.grax_commit = "HEAD".to_owned(),
        ];
        for alter in alterations {
            let mut altered = fixture.clone();
            alter(&mut altered.provenance);
            assert!(matches!(
                altered.verify(&ROW, None, &body()),
                Err(Refusal::Provenance(_))
            ));
        }
    }

    #[test]
    fn an_empty_body_is_refused() {
        let dir = Scratch::new("empty");
        let mut fixture = recorded(&dir.0);
        fixture.lines.clear();
        fixture.reseal();
        assert!(matches!(
            fixture.verify(&ROW, None, &[]),
            Err(Refusal::EmptyBody)
        ));
    }

    #[test]
    fn values_render_to_distinct_text() {
        let map = BTreeMap::from([(
            "k".to_owned(),
            Value::List(vec![Value::Null, Value::Bool(true)]),
        )]);
        let props = PropMap::from([
            (PropKeyId(0), Value::Float(-0.0)),
            (PropKeyId(1), Value::Float(0.0)),
            (PropKeyId(2), Value::Int(i64::MIN)),
            (PropKeyId(3), Value::Str("a\n\"é".to_owned())),
            (PropKeyId(4), Value::Bytes(vec![0, 255])),
            (PropKeyId(5), Value::Map(map)),
        ]);
        assert_eq!(
            render_props(&props),
            "{0=float:8000000000000000,1=float:0000000000000000,2=int:-9223372036854775808,\
             3=str:\"a\\n\\\"é\",4=bytes:00ff,5=map:{\"k\"=list:[null,bool:true]}}"
        );
    }

    #[test]
    fn a_listing_difference_names_both_sides() {
        let listed = BTreeSet::from(["a", "b"]);
        assert_eq!(listing_difference(&listed, &listed), None);
        let difference = listing_difference(&listed, &BTreeSet::from(["a", "c"])).unwrap();
        assert_eq!(
            difference,
            "missing tests [\"c\"], unregistered tests [\"b\"]"
        );
    }

    #[test]
    fn a_no_reference_file_needs_its_row_and_a_reason() {
        let dir = Scratch::new("no-reference");
        let row = no_reference_row("sample");
        let read = || no_reference_reason(&dir.0, &row);
        assert!(matches!(read(), Err(Refusal::Missing(_))));
        std::fs::create_dir(dir.0.join("errors")).unwrap();
        let write = |text: &str| std::fs::write(row.path(&dir.0), text).unwrap();
        write(r#"{"row": "sample", "no_reference": "nothing raises it"}"#);
        assert_eq!(read().unwrap(), "nothing raises it");
        for text in [
            r#"{"row": "another", "no_reference": "nothing raises it"}"#,
            r#"{"row": "sample", "no_reference": " "}"#,
            r#"{"row": "sample"}"#,
            "not json",
        ] {
            write(text);
            assert!(matches!(read(), Err(Refusal::Malformed(_))), "{text}");
        }
    }

    #[test]
    fn listed_tests_skip_no_reference_and_other_platform_rows() {
        let rows = [
            error_row!("everywhere"),
            unix(error_row!("unix_only")),
            no_reference_row("never"),
        ];
        let listed = |unix| row_tests(&rows, "reference_errors", unix).collect::<Vec<_>>();
        assert_eq!(
            listed(true),
            [
                "everywhere_matches_reference",
                "unix_only_matches_reference"
            ]
        );
        assert_eq!(listed(false), ["everywhere_matches_reference"]);
    }

    #[test]
    fn the_redb_version_needs_exactly_one_package() {
        let package = "[[package]]\nname = \"redb\"\nversion = \"4.2.0\"\n";
        assert_eq!(redb_version(package).as_deref(), Some("4.2.0"));
        assert_eq!(redb_version(""), None);
        assert_eq!(redb_version(&package.repeat(2)), None);
    }
}
