//! The documents of the operator operations, compaction and backup (spec `wire-format.md`). JSON
//! only.
//!
//! Every encoder stamps the current version and every decoder is strict: the version first, then
//! no member but the document's own. A 64-bit member is a JSON integer, read exactly.

use std::collections::BTreeMap;

use grax_core::DatabaseId;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::cell::{decode_uuid, uuid_string};
use crate::codec::{
    enum_member, member, object_level, only_members, string_member, u32_member, u64_member, utf8,
};
use crate::{WireError, WireErrorCode, WireVersion};

type Members<'a> = BTreeMap<String, &'a RawValue>;

const VERSION: &str = "format_version";
/// Every member of a refusal document; which of them one takes depends on its word.
pub(crate) const REFUSAL_MEMBERS: [&str; 5] =
    [VERSION, "refusal", "writer_age", "oldest_read_age", "code"];
pub(crate) const AGE_MEMBERS: [&str; 2] = ["status", "age_ms"];
pub(crate) const FIGURE_MEMBERS: [&str; 2] = ["status", "bytes"];

/// The members of a document which has no member outside `known`. Each decoder checks the version
/// itself first.
fn members<'a>(text: &'a str, known: &[&str]) -> Result<Members<'a>, WireError> {
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, known, "unknown operator document member")?;
    Ok(members)
}

fn invalid(message: &str) -> WireError {
    WireError::Codec(message.to_owned())
}

// ---- refusal ------------------------------------------------------------------------------------

/// How long something had been held or open when an operation was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WireObservedAge {
    Absent,
    Present { age_ms: u64 },
    NotExamined,
}

/// The two ages a `busy_*` or `write_queue_full` refusal saw, each read when its own resource was
/// examined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireBusyAges {
    pub writer_age: WireObservedAge,
    pub oldest_read_age: WireObservedAge,
}

/// Why an operation gave no report. The one document of both operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireOperationRefusal {
    AlreadyRunning,
    BusyScheduler(WireBusyAges),
    BusyWriter(WireBusyAges),
    BusyReads(WireBusyAges),
    WriteQueueFull(WireBusyAges),
    LimitReached,
    Cancelled,
    ShuttingDown,
    NotConfigured,
    InvalidLabel,
    DestinationExists,
    Failed { code: WireErrorCode },
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Word {
    AlreadyRunning,
    BusyScheduler,
    BusyWriter,
    BusyReads,
    WriteQueueFull,
    LimitReached,
    Cancelled,
    ShuttingDown,
    NotConfigured,
    InvalidLabel,
    DestinationExists,
    Failed,
}

impl Serialize for WireOperationRefusal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (word, ages, code) = match *self {
            Self::AlreadyRunning => (Word::AlreadyRunning, None, None),
            Self::BusyScheduler(ages) => (Word::BusyScheduler, Some(ages), None),
            Self::BusyWriter(ages) => (Word::BusyWriter, Some(ages), None),
            Self::BusyReads(ages) => (Word::BusyReads, Some(ages), None),
            Self::WriteQueueFull(ages) => (Word::WriteQueueFull, Some(ages), None),
            Self::LimitReached => (Word::LimitReached, None, None),
            Self::Cancelled => (Word::Cancelled, None, None),
            Self::ShuttingDown => (Word::ShuttingDown, None, None),
            Self::NotConfigured => (Word::NotConfigured, None, None),
            Self::InvalidLabel => (Word::InvalidLabel, None, None),
            Self::DestinationExists => (Word::DestinationExists, None, None),
            Self::Failed { code } => (Word::Failed, None, Some(code)),
        };
        let len = 2 + ages.map_or(0, |_| 2) + usize::from(code.is_some());
        let mut document = serializer.serialize_struct("WireOperationRefusal", len)?;
        document.serialize_field(VERSION, &WireVersion::CURRENT)?;
        document.serialize_field("refusal", &word)?;
        if let Some(ages) = ages {
            document.serialize_field("writer_age", &ages.writer_age)?;
            document.serialize_field("oldest_read_age", &ages.oldest_read_age)?;
        }
        if let Some(code) = code {
            document.serialize_field("code", &code)?;
        }
        document.end()
    }
}

fn observed_age(members: &Members<'_>, name: &str) -> Result<WireObservedAge, WireError> {
    let age = object_level(member(members, name)?.get(), "an age must be an object")?;
    let (age_value, known): (_, &[&str]) = match string_member(&age, "status")?.as_str() {
        "absent" => (WireObservedAge::Absent, &AGE_MEMBERS[..1]),
        "not_examined" => (WireObservedAge::NotExamined, &AGE_MEMBERS[..1]),
        "present" => {
            let age_ms = u64_member(&age, "age_ms")?;
            (WireObservedAge::Present { age_ms }, &AGE_MEMBERS[..])
        }
        _ => return Err(invalid("unknown age status")),
    };
    only_members(&age, known, "unknown age member")?;
    Ok(age_value)
}

/// Decodes a refusal strictly. The two ages are there exactly for the `busy_*` words and
/// `write_queue_full`, `code` exactly for `failed`.
pub fn decode_operation_refusal(bytes: &[u8]) -> Result<WireOperationRefusal, WireError> {
    use WireOperationRefusal as Refusal;
    let text = utf8(bytes)?;
    crate::codec::check_version(text)?;
    let members = members(text, &REFUSAL_MEMBERS)?;
    let ages = || {
        Ok::<_, WireError>(WireBusyAges {
            writer_age: observed_age(&members, "writer_age")?,
            oldest_read_age: observed_age(&members, "oldest_read_age")?,
        })
    };
    let refusal = match enum_member(&members, "refusal")? {
        Word::AlreadyRunning => Refusal::AlreadyRunning,
        Word::BusyScheduler => Refusal::BusyScheduler(ages()?),
        Word::BusyWriter => Refusal::BusyWriter(ages()?),
        Word::BusyReads => Refusal::BusyReads(ages()?),
        Word::WriteQueueFull => Refusal::WriteQueueFull(ages()?),
        Word::LimitReached => Refusal::LimitReached,
        Word::Cancelled => Refusal::Cancelled,
        Word::ShuttingDown => Refusal::ShuttingDown,
        Word::NotConfigured => Refusal::NotConfigured,
        Word::InvalidLabel => Refusal::InvalidLabel,
        Word::DestinationExists => Refusal::DestinationExists,
        Word::Failed => Refusal::Failed {
            code: enum_member(&members, "code")?,
        },
    };
    let takes: &[&str] = match refusal {
        Refusal::BusyScheduler(_)
        | Refusal::BusyWriter(_)
        | Refusal::BusyReads(_)
        | Refusal::WriteQueueFull(_) => &[VERSION, "refusal", "writer_age", "oldest_read_age"],
        Refusal::Failed { .. } => &[VERSION, "refusal", "code"],
        _ => &[VERSION, "refusal"],
    };
    only_members(&members, takes, "a member the refusal does not take")?;
    Ok(refusal)
}

// ---- compaction ---------------------------------------------------------------------------------

/// Asks for a compaction: the version alone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WireCompactionRequest;

impl Serialize for WireCompactionRequest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut document = serializer.serialize_struct("WireCompactionRequest", 1)?;
        document.serialize_field(VERSION, &WireVersion::CURRENT)?;
        document.end()
    }
}

pub(crate) const COMPACTION_REQUEST_MEMBERS: [&str; 1] = [VERSION];

pub fn decode_compaction_request(bytes: &[u8]) -> Result<WireCompactionRequest, WireError> {
    let text = utf8(bytes)?;
    crate::codec::check_version(text)?;
    members(text, &COMPACTION_REQUEST_MEMBERS)?;
    Ok(WireCompactionRequest)
}

/// What a completed compaction did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireCompactionWork {
    Performed,
    /// The first pass left the table files as it found them. It does not prove that nothing was left
    /// to compact.
    AlreadyCompact,
}

/// Whether a stopped compaction had changed any file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireFilesChanged {
    Yes,
    No,
    Unknown,
}

/// How a compaction ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireCompactionEnd {
    Completed { work: WireCompactionWork },
    Stopped { files_changed: WireFilesChanged },
}

/// One byte figure of a compaction report. A failed reading carries no cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WireFigure {
    Available { bytes: u64 },
    Unavailable,
    Failed,
}

/// A compaction which ran. It can be stopped only between steps, which `cancellation` says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireCompactionReport {
    pub run_end: WireCompactionEnd,
    pub waited_ms: u64,
    pub duration_ms: u64,
    pub reclaimable_figure: WireFigure,
    pub pending_figure: WireFigure,
    pub headroom_figure: WireFigure,
}

const BEFORE_EACH_STEP: &str = "before_each_step";

impl Serialize for WireCompactionReport {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut document = serializer.serialize_struct("WireCompactionReport", 9)?;
        document.serialize_field(VERSION, &WireVersion::CURRENT)?;
        match self.run_end {
            WireCompactionEnd::Completed { work } => {
                document.serialize_field("end", "completed")?;
                document.serialize_field("work", &work)?;
            }
            WireCompactionEnd::Stopped { files_changed } => {
                document.serialize_field("end", "stopped")?;
                document.serialize_field("files_changed", &files_changed)?;
            }
        }
        document.serialize_field("waited_ms", &self.waited_ms)?;
        document.serialize_field("duration_ms", &self.duration_ms)?;
        document.serialize_field("reclaimable_estimate_bytes", &self.reclaimable_figure)?;
        document.serialize_field("pending_compaction_bytes", &self.pending_figure)?;
        document.serialize_field("disk_headroom_bytes", &self.headroom_figure)?;
        document.serialize_field("cancellation", BEFORE_EACH_STEP)?;
        document.end()
    }
}

fn figure(members: &Members<'_>, name: &str) -> Result<WireFigure, WireError> {
    let figure = object_level(member(members, name)?.get(), "a figure must be an object")?;
    let (value, known): (_, &[&str]) = match string_member(&figure, "status")?.as_str() {
        "unavailable" => (WireFigure::Unavailable, &FIGURE_MEMBERS[..1]),
        "failed" => (WireFigure::Failed, &FIGURE_MEMBERS[..1]),
        "available" => {
            let bytes = u64_member(&figure, "bytes")?;
            (WireFigure::Available { bytes }, &FIGURE_MEMBERS[..])
        }
        _ => return Err(invalid("unknown figure status")),
    };
    only_members(&figure, known, "unknown figure member")?;
    Ok(value)
}

pub(crate) const COMPACTION_REPORT_MEMBERS: [&str; 10] = [
    VERSION,
    "end",
    "work",
    "files_changed",
    "waited_ms",
    "duration_ms",
    "reclaimable_estimate_bytes",
    "pending_compaction_bytes",
    "disk_headroom_bytes",
    "cancellation",
];

/// Decodes a compaction report strictly. `work` is there exactly when it completed,
/// `files_changed` exactly when it was stopped.
pub fn decode_compaction_report(bytes: &[u8]) -> Result<WireCompactionReport, WireError> {
    let text = utf8(bytes)?;
    crate::codec::check_version(text)?;
    let members = members(text, &COMPACTION_REPORT_MEMBERS)?;
    let (run_end, other) = match string_member(&members, "end")?.as_str() {
        "completed" => {
            let work = enum_member(&members, "work")?;
            (WireCompactionEnd::Completed { work }, "files_changed")
        }
        "stopped" => {
            let files_changed = enum_member(&members, "files_changed")?;
            (WireCompactionEnd::Stopped { files_changed }, "work")
        }
        _ => return Err(invalid("unknown compaction end")),
    };
    if members.contains_key(other) {
        return Err(invalid("a member the compaction end does not take"));
    }
    if string_member(&members, "cancellation")? != BEFORE_EACH_STEP {
        return Err(invalid("unknown cancellation boundary"));
    }
    Ok(WireCompactionReport {
        run_end,
        waited_ms: u64_member(&members, "waited_ms")?,
        duration_ms: u64_member(&members, "duration_ms")?,
        reclaimable_figure: figure(&members, "reclaimable_estimate_bytes")?,
        pending_figure: figure(&members, "pending_compaction_bytes")?,
        headroom_figure: figure(&members, "disk_headroom_bytes")?,
    })
}

// ---- backup -------------------------------------------------------------------------------------

/// Asks for a backup under `label`. Which labels are taken is the server's rule, not the wire's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireBackupRequest {
    pub label: String,
}

impl Serialize for WireBackupRequest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut document = serializer.serialize_struct("WireBackupRequest", 2)?;
        document.serialize_field(VERSION, &WireVersion::CURRENT)?;
        document.serialize_field("label", &self.label)?;
        document.end()
    }
}

pub(crate) const BACKUP_REQUEST_MEMBERS: [&str; 2] = [VERSION, "label"];

pub fn decode_backup_request(bytes: &[u8]) -> Result<WireBackupRequest, WireError> {
    let text = utf8(bytes)?;
    crate::codec::check_version(text)?;
    let members = members(text, &BACKUP_REQUEST_MEMBERS)?;
    Ok(WireBackupRequest {
        label: string_member(&members, "label")?,
    })
}

/// A backup which was made, online. It names neither the label nor any path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireBackupReport {
    pub database_id: DatabaseId,
    pub commit_seq: u64,
    pub store_schema: u32,
    pub size_bytes: u64,
    pub files_linked: u64,
    pub files_copied: u64,
    pub new_table_file_observed: bool,
    pub elapsed_ms: u64,
    pub lane_held_ms: u64,
}

impl WireBackupReport {
    /// Whether, when the backup was made, it shared files with the live store or another backup, so
    /// is no independent copy.
    pub const fn shares_files(&self) -> bool {
        self.files_linked > 0
    }
}

const ONLINE: &str = "online";

impl Serialize for WireBackupReport {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut document = serializer.serialize_struct("WireBackupReport", 12)?;
        document.serialize_field(VERSION, &WireVersion::CURRENT)?;
        document.serialize_field("database_id", &uuid_string(self.database_id))?;
        document.serialize_field("commit_seq", &self.commit_seq)?;
        document.serialize_field("schema_version", &self.store_schema)?;
        document.serialize_field("size_bytes", &self.size_bytes)?;
        document.serialize_field("method", ONLINE)?;
        document.serialize_field("shares_files", &self.shares_files())?;
        document.serialize_field("files_linked", &self.files_linked)?;
        document.serialize_field("files_copied", &self.files_copied)?;
        document.serialize_field("new_table_file_observed", &self.new_table_file_observed)?;
        document.serialize_field("elapsed_ms", &self.elapsed_ms)?;
        document.serialize_field("lane_held_ms", &self.lane_held_ms)?;
        document.end()
    }
}

fn bool_member(members: &Members<'_>, name: &str) -> Result<bool, WireError> {
    serde_json::from_str(member(members, name)?.get())
        .map_err(|_| WireError::Codec(format!("member `{name}` must be a boolean")))
}

pub(crate) const BACKUP_REPORT_MEMBERS: [&str; 12] = [
    VERSION,
    "database_id",
    "commit_seq",
    "schema_version",
    "size_bytes",
    "method",
    "shares_files",
    "files_linked",
    "files_copied",
    "new_table_file_observed",
    "elapsed_ms",
    "lane_held_ms",
];

/// Decodes a backup report strictly. `shares_files` must say what `files_linked` does.
pub fn decode_backup_report(bytes: &[u8]) -> Result<WireBackupReport, WireError> {
    let text = utf8(bytes)?;
    crate::codec::check_version(text)?;
    let members = members(text, &BACKUP_REPORT_MEMBERS)?;
    if string_member(&members, "method")? != ONLINE {
        return Err(invalid("unknown backup method"));
    }
    let report = WireBackupReport {
        database_id: decode_uuid(member(&members, "database_id")?)?,
        commit_seq: u64_member(&members, "commit_seq")?,
        store_schema: u32_member(&members, "schema_version")?,
        size_bytes: u64_member(&members, "size_bytes")?,
        files_linked: u64_member(&members, "files_linked")?,
        files_copied: u64_member(&members, "files_copied")?,
        new_table_file_observed: bool_member(&members, "new_table_file_observed")?,
        elapsed_ms: u64_member(&members, "elapsed_ms")?,
        lane_held_ms: u64_member(&members, "lane_held_ms")?,
    };
    if bool_member(&members, "shares_files")? != report.shares_files() {
        return Err(invalid("`shares_files` disagrees with `files_linked`"));
    }
    Ok(report)
}
