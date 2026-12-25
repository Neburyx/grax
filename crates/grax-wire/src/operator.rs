//! The documents of the operator operations, compaction and backup (spec `wire-format.md`). JSON
//! only.
//!
//! Every encoder stamps the current version and every decoder is strict: the version first, then
//! no member but the document's own. A 64-bit member is a JSON integer, read exactly.

use std::collections::BTreeMap;

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::codec::{
    enum_member, member, object_level, only_members, string_member, u64_member, utf8,
};
use crate::{WireError, WireErrorCode, WireVersion};

type Members<'a> = BTreeMap<String, &'a RawValue>;

const VERSION: &str = "format_version";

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
        "absent" => (WireObservedAge::Absent, &["status"]),
        "not_examined" => (WireObservedAge::NotExamined, &["status"]),
        "present" => {
            let age_ms = u64_member(&age, "age_ms")?;
            (WireObservedAge::Present { age_ms }, &["status", "age_ms"])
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
    let members = members(
        text,
        &[VERSION, "refusal", "writer_age", "oldest_read_age", "code"],
    )?;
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
