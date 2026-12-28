//! Query-path DTOs: the request, its handle and control fields, cancellation, the success and error
//! responses, the terminal envelope and the NDJSON records; the admin and enumeration documents;
//! and the health response with its capability advertisement.

use std::collections::BTreeMap;
use std::fmt;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::cell::{parse_level, RawJson};
use crate::codec::{
    decode_capability_advertisement, decode_ndjson_record, decode_response_body, serde_message,
    wire_error,
};
use crate::{
    WireCell, WireError, WireErrorCode, WirePlanDocument, WireVersion, MAX_CAPABILITY_ENTRIES,
    MAX_CAPABILITY_METADATA_ENTRIES, MAX_CAPABILITY_METADATA_KEY_BYTES,
    MAX_CAPABILITY_METADATA_VALUE_BYTES,
};

const HANDLE_CHARS: usize = 22;

/// A query handle: the unpadded base64url encoding of 16 bytes (spec :221-228).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct WireQueryHandle(String);

impl WireQueryHandle {
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Accepts only the canonical form. The engine's canonical decoding is what rejects the rest:
    /// `URL_SAFE_NO_PAD` refuses padding (`RequireNone`), characters outside base64url and non-zero
    /// trailing bits (`decode_allow_trailing_bits` is false), so 22 accepted characters always
    /// re-encode to themselves (pinned by the `query_handle_is_canonical_base64url_only` test).
    pub(crate) fn parse(text: &str) -> Result<Self, WireError> {
        if text.len() != HANDLE_CHARS {
            return Err(WireError::InvalidQueryHandle);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(text)
            .map_err(|_| WireError::InvalidQueryHandle)?;
        let bytes = <[u8; 16]>::try_from(bytes).map_err(|_| WireError::InvalidQueryHandle)?;
        Ok(Self::from_bytes(bytes))
    }
}

/// Entered through `deserialize_option`, so `null` and a missing member of a derived struct (serde's
/// missing-field path) both reach `visit_none` and fail as `InvalidQueryHandle`.
impl<'de> Deserialize<'de> for WireQueryHandle {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_option(HandleVisitor)
    }
}

struct HandleVisitor;

fn rejected<E: de::Error>() -> E {
    E::custom(serde_message(WireError::InvalidQueryHandle))
}

impl<'de> Visitor<'de> for HandleVisitor {
    type Value = WireQueryHandle;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a canonical query handle")
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(HandleVisitor)
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        WireQueryHandle::parse(v).map_err(|_| rejected())
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Err(rejected())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, _: A) -> Result<Self::Value, A::Error> {
        Err(rejected())
    }

    fn visit_map<A: MapAccess<'de>>(self, _: A) -> Result<Self::Value, A::Error> {
        Err(rejected())
    }
}

/// A query request. Encodes its held `format_version`; `requested_deadline` encodes as `null` when
/// absent. [`crate::decode_request`] is the strict decoder; the derived decode is lax.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireRequest {
    pub query_handle: WireQueryHandle,
    pub requested_deadline: Option<WireRequestedDeadline>,
    pub statement: String,
    /// Encoded under the request's size limits (see [`crate::MAX_PARAMETER_BYTES`]). The derived
    /// decode still holds each to [`crate::MAX_VALUE_BYTES`].
    #[serde(serialize_with = "crate::cell::serialize_parameters")]
    pub params: BTreeMap<String, WireCell>,
    pub mode: WireExecutionMode,
    pub framing: WireFramingPreference,
    pub format_version: WireVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireExecutionMode {
    Auto,
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireFramingPreference {
    Json,
    Ndjson,
}

/// A caller-requested duration; zero is structurally valid (server policy rejects it).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireRequestedDeadline {
    pub timeout_ms: u64,
}

/// Stamped encoders emit `CURRENT` whatever the field holds.
fn stamp_current<S: Serializer>(_: &WireVersion, serializer: S) -> Result<S::Ok, S::Error> {
    WireVersion::CURRENT.serialize(serializer)
}

/// Bounded control metadata, `{"reserved":{..}}`; it carries no authority (spec :244-246).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WireControlMetadata {
    reserved: BTreeMap<String, String>,
}

impl WireControlMetadata {
    /// Checks the `MAX_CAPABILITY_METADATA_*` bounds, counting bytes of the decoded UTF-8 strings.
    pub fn new(reserved: BTreeMap<String, String>) -> Result<Self, WireError> {
        check_reserved(&reserved)?;
        Ok(Self { reserved })
    }

    /// The bounded entries, read by the protobuf cancel encoder (U-27).
    pub(crate) fn reserved(&self) -> &BTreeMap<String, String> {
        &self.reserved
    }
}

/// Decoded level by level so a repeated key is `DuplicateKey` and serde's array form is refused;
/// unknown siblings of `reserved` are accepted (U-19).
impl<'de> Deserialize<'de> for WireControlMetadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_reserved(span.get(), "control must be a JSON object")
            .and_then(WireControlMetadata::new)
            .map_err(|e| de::Error::custom(serde_message(e)))
    }
}

/// The bound check shared by both metadata carriers (U-38); empty keys are allowed.
fn check_reserved(reserved: &BTreeMap<String, String>) -> Result<(), WireError> {
    let within = reserved.len() <= MAX_CAPABILITY_METADATA_ENTRIES
        && reserved.iter().all(|(key, value)| {
            key.len() <= MAX_CAPABILITY_METADATA_KEY_BYTES
                && value.len() <= MAX_CAPABILITY_METADATA_VALUE_BYTES
        });
    if within {
        Ok(())
    } else {
        Err(WireError::InvalidMetadata)
    }
}

pub(crate) const RESERVED_KEY: &str = "reserved";

/// The `{"reserved":{..}}` decode shared by both metadata carriers; the caller applies the bounds.
fn decode_reserved(text: &str, not_object: &str) -> Result<BTreeMap<String, String>, WireError> {
    let RawJson::Object(members) = parse_level(text)? else {
        return Err(WireError::Codec(not_object.to_owned()));
    };
    let reserved = members
        .get(RESERVED_KEY)
        .ok_or_else(|| WireError::Codec("missing member `reserved`".to_owned()))?;
    let RawJson::Object(entries) = parse_level(reserved.get())? else {
        return Err(WireError::Codec(
            "reserved must be a JSON object".to_owned(),
        ));
    };
    entries
        .into_iter()
        .map(|(key, value)| {
            // A raw span starts at its first byte, so this refuses every non-string without
            // parsing it.
            if !value.get().starts_with('"') {
                return Err(WireError::InvalidMetadata);
            }
            let value = serde_json::from_str::<String>(value.get()).map_err(wire_error)?;
            Ok((key, value))
        })
        .collect()
}

/// An owner cancellation. Encodes its held `format_version`; [`crate::decode_cancel_request`] is
/// the strict decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCancelRequest {
    pub format_version: WireVersion,
    pub handle: WireQueryHandle,
    #[serde(default)]
    pub control: WireControlMetadata,
}

/// The payload-free cancel acknowledgement; always encodes `CURRENT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCancelResponse {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
}

/// A pre-admission failure. Encodes its held `format_version` (consumers build unsupported ones
/// on purpose); [`crate::decode_error_response`] is the strict decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireErrorResponse {
    pub format_version: WireVersion,
    pub code: WireErrorCode,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_plan: Option<WirePlanDocument>,
}

/// The admitted terminal of a query: the buffered failure body and the last NDJSON record. Always
/// encodes `CURRENT`; [`crate::decode_terminal_envelope`] is the strict decoder.
// No `deny_unknown_fields`: the NDJSON terminal record carries a leading `kind` that the strict
// decoder admits and this derived decode must skip.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireTerminalEnvelope {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub handle: Option<WireQueryHandle>,
    pub effective_deadline: Option<WireEffectiveDeadline>,
    pub body: WireTerminalBody,
}

/// The `tag` derive is safe here only because no variant holds a cell or plan; the strict decoder
/// checks every object level and the `kind` before this derive sees the text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WireTerminalBody {
    Clean {
        stats: WireTerminalStats,
    },
    Error {
        code: WireErrorCode,
        message: String,
    },
    Reason {
        reason: WireTerminalReason,
        stats: WireTerminalStats,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireTerminalReason {
    Deadline,
    Cancelled,
    Disconnect,
    AdministrativeTermination,
    CommitCritical,
}

/// Rows delivered before the terminal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireTerminalStats {
    pub rows_returned: u64,
}

/// The deadline policy snapshotted at admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireEffectiveDeadline {
    pub timeout_ms: u64,
    pub clamped: bool,
}

/// One NDJSON line: a header, zero or more rows, then a terminal. Encodes with `kind` first.
#[derive(Clone, Debug, PartialEq)]
pub enum WireNdjsonRecord {
    Header(WireNdjsonHeader),
    Row(WireNdjsonRow),
    Terminal(WireTerminalEnvelope),
}

/// Always encodes `CURRENT`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireNdjsonHeader {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub columns: Vec<String>,
}

/// Unversioned: only the header and terminal carry `format_version`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireNdjsonRow {
    pub values: Vec<WireCell>,
}

/// Written by hand because a row holds cells, which must never sit under a buffering `tag`.
impl Serialize for WireNdjsonRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        match self {
            Self::Header(header) => {
                map.serialize_entry("kind", "header")?;
                map.serialize_entry("format_version", &WireVersion::CURRENT)?;
                map.serialize_entry("columns", &header.columns)?;
            }
            Self::Row(row) => {
                map.serialize_entry("kind", "row")?;
                map.serialize_entry("values", &row.values)?;
            }
            Self::Terminal(terminal) => {
                map.serialize_entry("kind", "terminal")?;
                map.serialize_entry("format_version", &WireVersion::CURRENT)?;
                map.serialize_entry("handle", &terminal.handle)?;
                map.serialize_entry("effective_deadline", &terminal.effective_deadline)?;
                map.serialize_entry("body", &terminal.body)?;
            }
        }
        map.end()
    }
}

/// The record span is the one copy ahead of the cell size preflight; row cells decode from
/// borrowed sub-spans of it.
impl<'de> Deserialize<'de> for WireNdjsonRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_ndjson_record(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

/// An admitted, completed query. Always encodes `CURRENT`; [`crate::decode_response`] is the strict
/// decoder, and the derived decode is lax except for its body.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireResponse {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub handle: Option<WireQueryHandle>,
    pub effective_deadline: Option<WireEffectiveDeadline>,
    pub body: WireResponseBody,
}

#[derive(Clone, Debug, PartialEq)]
pub enum WireResponseBody {
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<WireCell>>,
        stats: WireStats,
    },
    Write {
        columns: Vec<String>,
        rows: Vec<Vec<WireCell>>,
        stats: WireStats,
    },
    Ddl {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: WireIndexJobState,
    },
    Plan {
        plan: WirePlanDocument,
    },
    Committed,
}

/// Rows in a `rows` or `write` body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireStats {
    pub rows_returned: u64,
}

/// An index job's lifecycle state (spec :437).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireIndexJobState {
    Building,
    Online,
    Failed,
    Cancelled,
    Dropping,
    Removed,
}

impl From<grax_core::IndexJobState> for WireIndexJobState {
    fn from(state: grax_core::IndexJobState) -> Self {
        match state {
            grax_core::IndexJobState::Building => Self::Building,
            grax_core::IndexJobState::Online => Self::Online,
            grax_core::IndexJobState::Failed => Self::Failed,
            grax_core::IndexJobState::Cancelled => Self::Cancelled,
            grax_core::IndexJobState::Dropping => Self::Dropping,
            grax_core::IndexJobState::Removed => Self::Removed,
        }
    }
}

/// Written by hand because `rows` hold cells and `plan` a plan document, which must never sit
/// under a buffering `tag`. A plan goes through its checked encode.
impl Serialize for WireResponseBody {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        match self {
            Self::Rows {
                columns,
                rows,
                stats,
            }
            | Self::Write {
                columns,
                rows,
                stats,
            } => {
                let kind = if matches!(self, Self::Rows { .. }) {
                    "rows"
                } else {
                    "write"
                };
                map.serialize_entry("kind", kind)?;
                map.serialize_entry("columns", columns)?;
                map.serialize_entry("rows", rows)?;
                map.serialize_entry("stats", stats)?;
            }
            Self::Ddl {
                job_id,
                index_id,
                generation,
                state,
            } => {
                map.serialize_entry("kind", "ddl")?;
                map.serialize_entry("job_id", job_id)?;
                map.serialize_entry("index_id", index_id)?;
                map.serialize_entry("generation", generation)?;
                map.serialize_entry("state", state)?;
            }
            Self::Plan { plan } => {
                map.serialize_entry("kind", "plan")?;
                map.serialize_entry("plan", plan)?;
            }
            Self::Committed => map.serialize_entry("kind", "committed")?,
        }
        map.end()
    }
}

/// The body span is the one copy ahead of the cell size preflight; cells and the plan decode from
/// borrowed sub-spans of it.
impl<'de> Deserialize<'de> for WireResponseBody {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_response_body(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

/// The `POST`/`DELETE /indexes` request (spec :384-392). A request document, so it encodes its
/// held `format_version`; [`crate::decode_index_ddl_request`] is the strict decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireIndexDdlRequest {
    pub label: String,
    pub property: String,
    pub format_version: WireVersion,
}

/// Whether an index job creates or drops its index (spec :432).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireJobKind {
    Create,
    Drop,
}

/// One index job's durable status (spec :425-446). Always encodes `CURRENT`; `error` and
/// `progress` are omitted when absent, never `null`. [`crate::decode_index_job`] is the strict
/// decoder, which also requires `progress` to be a canonical `u64` decimal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireIndexJob {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub job_id: u32,
    pub kind: WireJobKind,
    pub index_id: u32,
    pub generation: u32,
    pub label: String,
    pub property: String,
    pub state: WireIndexJobState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<String>,
}

/// An index generation's lifecycle state (spec :500), distinct from [`WireIndexJobState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireIndexState {
    Building,
    Online,
    Failed,
    Dropping,
}

/// Every current index mapping (spec :486-501). Always encodes `CURRENT`;
/// [`crate::decode_index_list`] is the strict decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireIndexList {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub indexes: Vec<WireIndexDescriptor>,
}

/// One entry of a [`WireIndexList`]; nested, so it carries no `format_version`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireIndexDescriptor {
    pub label: String,
    pub property: String,
    pub index_id: u32,
    pub generation: u32,
    pub state: WireIndexState,
}

/// Every interned name, each list in ascending dictionary-id order (spec :517-526). Always
/// encodes `CURRENT`; [`crate::decode_schema_response`] is the strict decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireSchemaResponse {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub labels: Vec<String>,
    pub relationship_types: Vec<String>,
    pub property_keys: Vec<String>,
}

/// A stable capability identifier: non-empty, at most `MAX_CAPABILITY_ID_BYTES` bytes, ASCII
/// alphanumerics and `._-` (grax-core's grammar, U-37). Orders bytewise.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct WireCapabilityId(String);

impl WireCapabilityId {
    pub fn parse(text: &str) -> Result<Self, WireError> {
        grax_core::CapabilityId::parse(text)
            .map(|_| Self(text.to_owned()))
            .map_err(|_| WireError::InvalidMetadata)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for WireCapabilityId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_capability_id(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

pub(crate) fn decode_capability_id(text: &str) -> Result<WireCapabilityId, WireError> {
    match parse_level(text)? {
        RawJson::Str(id) => WireCapabilityId::parse(&id),
        _ => Err(WireError::InvalidMetadata),
    }
}

/// Bounded capability metadata, `{"reserved":{..}}`, with the same rules as
/// [`WireControlMetadata`] (U-38).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireCapabilityMetadata {
    reserved: BTreeMap<String, String>,
}

impl WireCapabilityMetadata {
    /// Checks the `MAX_CAPABILITY_METADATA_*` bounds, counting bytes of the decoded UTF-8 strings.
    pub fn new(reserved: BTreeMap<String, String>) -> Result<Self, WireError> {
        check_reserved(&reserved)?;
        Ok(Self { reserved })
    }

    pub fn reserved(&self) -> &BTreeMap<String, String> {
        &self.reserved
    }
}

impl<'de> Deserialize<'de> for WireCapabilityMetadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_capability_metadata(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

pub(crate) fn decode_capability_metadata(text: &str) -> Result<WireCapabilityMetadata, WireError> {
    decode_reserved(text, "capability metadata must be a JSON object")
        .and_then(WireCapabilityMetadata::new)
}

/// One advertised capability.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireCapabilityEntry {
    pub id: WireCapabilityId,
    pub metadata: WireCapabilityMetadata,
}

/// The bounded capability advertisement carried by health, entries in ascending id order. Every
/// constructor stores `CURRENT` and the encoder stamps it; the decoder checks the version and
/// rejects unsorted or repeated ids rather than sorting them (U-39).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireCapabilityAdvertisement {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    entries: Vec<WireCapabilityEntry>,
}

impl WireCapabilityAdvertisement {
    /// Sorts by id; more than `MAX_CAPABILITY_ENTRIES` entries or a repeated id (with equal or
    /// different metadata) is `InvalidMetadata`.
    pub fn new(mut entries: Vec<WireCapabilityEntry>) -> Result<Self, WireError> {
        if entries.len() > MAX_CAPABILITY_ENTRIES {
            return Err(WireError::InvalidMetadata);
        }
        entries.sort_by(|left, right| left.id.cmp(&right.id));
        if entries.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(WireError::InvalidMetadata);
        }
        Ok(Self {
            format_version: WireVersion::CURRENT,
            entries,
        })
    }

    pub fn entries(&self) -> &[WireCapabilityEntry] {
        &self.entries
    }
}

/// Written by hand because `WireVersion` has no `Default`.
impl Default for WireCapabilityAdvertisement {
    fn default() -> Self {
        Self {
            format_version: WireVersion::CURRENT,
            entries: Vec::new(),
        }
    }
}

/// Strict even when reached from a lax derived decode, so the embedded version is always checked.
impl<'de> Deserialize<'de> for WireCapabilityAdvertisement {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_capability_advertisement(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

/// The service lifecycle state (`grax.proto` `ServiceState`, lowercased).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireServiceState {
    Running,
    Draining,
    Stopping,
    Stopped,
    Failed,
}

/// A store's health, from the best state to the worst.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireStorageHealthState {
    Healthy,
    Stalled,
    Unknown,
    WriteUnavailable,
    Failed,
}

/// Whether memory is under pressure; `Unknown` claims neither.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireMemoryPressure {
    Clear,
    Pressured,
    Unknown,
}

/// The `storage_health` member of a health response. `state` is what the server acts on; the other
/// members are what its last poll read, and are absent before one ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireStorageHealth {
    pub state: WireStorageHealthState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_state: Option<WireStorageHealthState>,
    /// How long before this answer that poll began. Present with `observed_state`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_age_ms: Option<u64>,
    /// Absent also when the poll could not read it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub background_errors: Option<u64>,
}

/// Whether the server should be given work; `Degraded` still should.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireReadiness {
    Ready,
    Degraded,
    NotReady,
}

/// A condition that holds against readiness. A lesser value is more severe, and a list of them is
/// in that order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireReadinessReason {
    LifecycleFailed,
    Stopped,
    Stopping,
    Draining,
    StorageFailed,
    WriteUnavailable,
    WriteCheckFailing,
    ReadCheckFailing,
    StorageUnknown,
    Maintenance,
    WriterStopped,
    SchedulerStopped,
    Stalled,
    MemoryPressure,
    SchedulerFailing,
}

/// What the latest observation says about a condition that is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireConditionObserved {
    /// The observation is current and shows the condition gone.
    Absent,
    /// The condition could not be read, or the observation is too old to show that it has gone.
    Unknown,
}

/// A condition that still counts although it was last not seen: how much longer it must be seen to
/// be clear.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireReadinessHold {
    pub reason: WireReadinessReason,
    pub condition_observed: WireConditionObserved,
    /// Rounded up.
    pub remaining_ms: u64,
}

/// The `GET /health` response; field order is the wire key order. Always encodes `CURRENT`;
/// [`crate::decode_health_response`] is the strict decoder. The derived decode is lax except for
/// the advertisement, so `"capabilities":null` is refused on both paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireHealthResponse {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub state: WireServiceState,
    pub active_reads: u64,
    pub active_writes: u64,
    pub read_queue_depth: u64,
    pub reserved_bytes: u64,
    pub scheduler_id: u64,
    pub config_fingerprint: u64,
    #[serde(default)]
    pub capabilities: WireCapabilityAdvertisement,
    /// The engine of the server's build.
    pub storage_engine: String,
    /// The storage schema version of the server's build.
    pub schema_version: u32,
    pub build_version: String,
    pub storage_health: WireStorageHealth,
    pub memory_pressure: WireMemoryPressure,
    pub readiness: WireReadiness,
    /// Every condition that holds, most severe first.
    pub reasons: Vec<WireReadinessReason>,
    /// Within one run of the server, answers of one generation say the same. It starts again after
    /// a restart.
    pub generation: u64,
    /// The reasons that are held, in the order of `reasons`. A listed reason without an entry is
    /// active or could not be read.
    pub holds: Vec<WireReadinessHold>,
}

/// The `GET /ready` response; field order is the wire key order. Its members mean what they mean on
/// [`WireHealthResponse`]. Always encodes `CURRENT`; [`crate::decode_readiness_response`] is the
/// decoder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireReadinessResponse {
    #[serde(serialize_with = "stamp_current")]
    pub format_version: WireVersion,
    pub readiness: WireReadiness,
    pub reasons: Vec<WireReadinessReason>,
    pub holds: Vec<WireReadinessHold>,
    pub generation: u64,
}
