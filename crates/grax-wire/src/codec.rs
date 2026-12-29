//! JSON entry points and the typed-error channel through serde.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, Visitor,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::cell::{decode_parameter, decode_root, parse_level, RawJson};
use crate::dto::{decode_capability_id, decode_capability_metadata};
use crate::plan::decode_document;
use crate::{
    WireCancelRequest, WireCapabilityAdvertisement, WireCapabilityEntry, WireControlMetadata,
    WireEffectiveDeadline, WireError, WireErrorResponse, WireExecutionMode, WireFramingPreference,
    WireHealthResponse, WireIndexDdlRequest, WireIndexDescriptor, WireIndexJob, WireIndexList,
    WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireQueryHandle, WireReadiness,
    WireReadinessHold, WireReadinessReason, WireReadinessResponse, WireRequest,
    WireRequestedDeadline, WireResponse, WireResponseBody, WireSchemaResponse, WireStats,
    WireStorageHealth, WireTerminalEnvelope, WireVersion, MAX_CAPABILITY_ENTRIES,
    MAX_PARAMETER_BYTES,
};

/// The marker for a value outside the native value model.
const NATIVE_VIOLATION_MSG: &str = "grax-wire: native value violation";

/// serde errors carry only a message, so each typed error crosses serde as a fixed marker.
/// Markers may share a prefix (`"grax-wire: invalid "`): [`wire_error`] matches a whole marker
/// followed by nothing or serde_json's position suffix, so none can be mistaken for another.
const MARKERS: [(&str, WireError); 13] = [
    ("grax-wire: duplicate key", WireError::DuplicateKey),
    ("grax-wire: invalid envelope", WireError::InvalidEnvelope),
    ("grax-wire: unknown tag", WireError::UnknownTag),
    ("grax-wire: invalid tagged int", WireError::InvalidTaggedInt),
    (
        "grax-wire: non-canonical base64",
        WireError::NonCanonicalBase64,
    ),
    (
        "grax-wire: map escape required",
        WireError::MapEscapeRequired,
    ),
    ("grax-wire: invalid entity", WireError::InvalidEntity),
    ("grax-wire: nesting too deep", WireError::NestingTooDeep),
    ("grax-wire: value too large", WireError::ValueTooLarge),
    (NATIVE_VIOLATION_MSG, WireError::UnsupportedValue),
    (
        "grax-wire: unsupported version",
        WireError::UnsupportedVersion,
    ),
    (
        "grax-wire: invalid query handle",
        WireError::InvalidQueryHandle,
    ),
    ("grax-wire: invalid metadata", WireError::InvalidMetadata),
];

const REQUEST_MEMBERS: [&str; 7] = [
    "query_handle",
    "requested_deadline",
    "statement",
    "params",
    "mode",
    "framing",
    "format_version",
];

const CANCEL_MEMBERS: [&str; 3] = ["format_version", "handle", "control"];

const ERROR_MEMBERS: [&str; 4] = ["format_version", "code", "message", "partial_plan"];

/// Shared by the success and terminal envelopes; they are told apart only by their disjoint body
/// `kind` sets.
const ENVELOPE_MEMBERS: [&str; 4] = ["format_version", "handle", "effective_deadline", "body"];

const TERMINAL_RECORD_MEMBERS: [&str; 5] = [
    "kind",
    "format_version",
    "handle",
    "effective_deadline",
    "body",
];

const TERMINAL_KINDS: [&str; 3] = ["clean", "error", "reason"];

const HEADER_MEMBERS: [&str; 3] = ["kind", "format_version", "columns"];

const ROW_MEMBERS: [&str; 2] = ["kind", "values"];

const ROWS_MEMBERS: [&str; 4] = ["kind", "columns", "rows", "stats"];

const DDL_MEMBERS: [&str; 5] = ["kind", "job_id", "index_id", "generation", "state"];

const PLAN_MEMBERS: [&str; 2] = ["kind", "plan"];

const COMMITTED_MEMBERS: [&str; 1] = ["kind"];

const INDEX_DDL_MEMBERS: [&str; 3] = ["label", "property", "format_version"];

const INDEX_JOB_MEMBERS: [&str; 10] = [
    "format_version",
    "job_id",
    "kind",
    "index_id",
    "generation",
    "label",
    "property",
    "state",
    "error",
    "progress",
];

const INDEX_LIST_MEMBERS: [&str; 2] = ["format_version", "indexes"];

const DESCRIPTOR_MEMBERS: [&str; 5] = ["label", "property", "index_id", "generation", "state"];

const SCHEMA_MEMBERS: [&str; 4] = [
    "format_version",
    "labels",
    "relationship_types",
    "property_keys",
];

const ADVERTISEMENT_MEMBERS: [&str; 2] = ["format_version", "entries"];

const CAPABILITY_ENTRY_MEMBERS: [&str; 2] = ["id", "metadata"];

/// The longest `storage_engine` or `build_version` a health document may hold.
const MAX_HEALTH_IDENTITY_BYTES: usize = 64;

const STORAGE_HEALTH_MEMBERS: [&str; 4] = [
    "state",
    "observed_state",
    "observed_age_ms",
    "background_errors",
];

const HOLD_MEMBERS: [&str; 3] = ["reason", "condition_observed", "remaining_ms"];

const HEALTH_MEMBERS: [&str; 18] = [
    "format_version",
    "state",
    "active_reads",
    "active_writes",
    "read_queue_depth",
    "reserved_bytes",
    "scheduler_id",
    "config_fingerprint",
    "capabilities",
    "storage_engine",
    "schema_version",
    "build_version",
    "storage_health",
    "memory_pressure",
    "readiness",
    "reasons",
    "generation",
    "holds",
];

const READINESS_MEMBERS: [&str; 5] = [
    "format_version",
    "readiness",
    "reasons",
    "holds",
    "generation",
];

/// Every member list of this file, for `accepted_members`.
#[rustfmt::skip]
pub(crate) const MEMBER_LISTS: [&[&str]; 22] = [
    &REQUEST_MEMBERS, &CANCEL_MEMBERS, &ERROR_MEMBERS, &ENVELOPE_MEMBERS, &TERMINAL_RECORD_MEMBERS,
    &HEADER_MEMBERS, &ROW_MEMBERS, &ROWS_MEMBERS, &DDL_MEMBERS, &PLAN_MEMBERS, &COMMITTED_MEMBERS,
    &INDEX_DDL_MEMBERS, &INDEX_JOB_MEMBERS, &INDEX_LIST_MEMBERS, &DESCRIPTOR_MEMBERS,
    &SCHEMA_MEMBERS, &ADVERTISEMENT_MEMBERS, &CAPABILITY_ENTRY_MEMBERS, &STORAGE_HEALTH_MEMBERS,
    &HOLD_MEMBERS, &HEALTH_MEMBERS, &READINESS_MEMBERS,
];

/// Encodes `value` as canonical JSON.
pub fn to_json<T: Serialize>(value: &T) -> Result<String, WireError> {
    serde_json::to_string(value).map_err(wire_error)
}

/// Decodes `json` strictly.
pub fn from_json<T: DeserializeOwned>(json: &str) -> Result<T, WireError> {
    serde_json::from_str(json).map_err(wire_error)
}

/// The serde message that carries `error`; [`wire_error`] turns it back.
pub(crate) fn serde_message(error: WireError) -> String {
    match MARKERS.iter().find(|(_, marked)| *marked == error) {
        Some((marker, _)) => (*marker).to_owned(),
        None => match error {
            WireError::Codec(message) => message,
            other => other.to_string(),
        },
    }
}

/// The typed error a marker names, tolerating serde_json's ` at line L column C` suffix;
/// any other failure is `Codec`.
pub(crate) fn wire_error(error: serde_json::Error) -> WireError {
    let message = error.to_string();
    MARKERS
        .iter()
        .find(|(marker, _)| {
            message
                .strip_prefix(marker)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(" at line "))
        })
        .map_or(WireError::Codec(message), |(_, marked)| marked.clone())
}

/// The longest string of a request that an error repeats. A longer one is not shown, so that no
/// long text is built for an error.
pub(crate) const LONG_STRING: usize = 256;

const LONG_STRING_REFUSED: &str = "a string longer than 256 bytes was not expected here";

fn long_string() -> WireError {
    WireError::Codec(LONG_STRING_REFUSED.to_owned())
}

/// Reads a document as far as its `format_version`, to fail where [`VersionProbe`] would fail on a
/// long string, without repeating it. Its other errors are of no account.
#[derive(Clone, Copy)]
struct LongVersion;

impl<'de> DeserializeSeed<'de> for LongVersion {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for LongVersion {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        match v.len() > LONG_STRING {
            true => Err(E::custom(LONG_STRING_REFUSED)),
            false => Ok(()),
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(name) = map.next_key::<String>()? {
            if name == "format_version" {
                return map.next_value_seed(self);
            }
            map.next_value::<IgnoredAny>()?;
        }
        Ok(())
    }
}

/// Reads only `format_version`; every other member is skipped by serde_json's non-recursive
/// `ignore_value`, so the probe neither materializes nor depth-limits the rest of the document.
#[derive(Deserialize)]
struct VersionProbe {
    #[serde(default)]
    format_version: Option<u32>,
}

/// The version check every decoder runs first: a non-object or a syntax failure anywhere is
/// `Codec`, an absent or non-`u32` version is `Codec`, and any other version is
/// `UnsupportedVersion`.
pub(crate) fn check_version(text: &str) -> Result<(), WireError> {
    // serde's derived struct visitor also accepts the array form, so require an object first.
    if !text
        .trim_start_matches([' ', '\t', '\n', '\r'])
        .starts_with('{')
    {
        return Err(WireError::Codec("expected a JSON object".to_owned()));
    }
    if text.len() > LONG_STRING {
        let mut document = serde_json::Deserializer::from_str(text);
        if let Err(error) = LongVersion.deserialize(&mut document) {
            if error.to_string().starts_with(LONG_STRING_REFUSED) {
                return Err(long_string());
            }
        }
    }
    let probe: VersionProbe = serde_json::from_str(text).map_err(wire_error)?;
    match probe.format_version {
        None => Err(WireError::Codec("missing format_version".to_owned())),
        Some(version) if WireVersion(version) == WireVersion::CURRENT => Ok(()),
        Some(_) => Err(WireError::UnsupportedVersion),
    }
}

pub(crate) fn utf8(bytes: &[u8]) -> Result<&str, WireError> {
    std::str::from_utf8(bytes).map_err(|_| WireError::Codec("body is not UTF-8".to_owned()))
}

/// Decodes a query request strictly, in spec order: version, handle, deadline, the remaining
/// members, and `params` last. A list or map parameter may take [`MAX_PARAMETER_BYTES`].
pub fn decode_request(bytes: &[u8]) -> Result<WireRequest, WireError> {
    decode_request_with_limit(bytes, MAX_PARAMETER_BYTES)
}

/// [`decode_request`] with another size limit for a list or map parameter; a limit below
/// [`MAX_VALUE_BYTES`](crate::MAX_VALUE_BYTES) acts as that.
pub fn decode_request_with_limit(
    bytes: &[u8],
    max_parameter_bytes: usize,
) -> Result<WireRequest, WireError> {
    let head = request_head(bytes)?;
    let RawJson::Object(params) = parse_level(head.params)? else {
        return Err(WireError::Codec("params must be an object".to_owned()));
    };
    let params = params
        .into_iter()
        .map(|(name, span)| Ok((name, decode_parameter(span.get(), max_parameter_bytes)?)))
        .collect::<Result<_, WireError>>()?;
    Ok(WireRequest {
        query_handle: head.query_handle,
        requested_deadline: head.requested_deadline,
        statement: head.statement,
        params,
        mode: head.mode,
        framing: head.framing,
        format_version: WireVersion::CURRENT,
    })
}

/// A request's members, with `params` still the text it came as.
pub(crate) struct RequestHead<'a> {
    pub(crate) query_handle: WireQueryHandle,
    pub(crate) requested_deadline: Option<WireRequestedDeadline>,
    pub(crate) statement: String,
    pub(crate) mode: WireExecutionMode,
    pub(crate) framing: WireFramingPreference,
    pub(crate) params: &'a str,
}

/// Everything of a query request that comes before its parameters.
pub(crate) fn request_head(bytes: &[u8]) -> Result<RequestHead<'_>, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    let query_handle = handle_member(&members, "query_handle")?;
    let requested_deadline = match members.get("requested_deadline") {
        None => None,
        Some(span) => match parse_level(span.get())? {
            RawJson::Null => None,
            // Every long name or string is an error here.
            RawJson::Object(members)
                if members.iter().any(|(name, value)| {
                    name.len() > LONG_STRING
                        || value.get().starts_with('"')
                            && matches!(parse_level(value.get()),
                                Ok(RawJson::Str(s)) if s.len() > LONG_STRING)
                }) =>
            {
                return Err(long_string())
            }
            RawJson::Object(_) => Some(
                serde_json::from_str::<WireRequestedDeadline>(span.get()).map_err(wire_error)?,
            ),
            _ => {
                return Err(WireError::Codec(
                    "requested_deadline must be an object or null".to_owned(),
                ))
            }
        },
    };
    let statement = string_member(&members, "statement")?;
    let mode = enum_member(&members, "mode")?;
    let framing = enum_member(&members, "framing")?;
    only_members(&members, &REQUEST_MEMBERS, "unknown request member")?;
    let params = member(&members, "params")?.get();
    Ok(RequestHead {
        query_handle,
        requested_deadline,
        statement,
        mode,
        framing,
        params,
    })
}

/// Decodes an owner cancellation strictly: version, handle, control, then unknown members.
pub fn decode_cancel_request(bytes: &[u8]) -> Result<WireCancelRequest, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    let handle = handle_member(&members, "handle")?;
    let control = match members.get("control") {
        Some(span) => {
            serde_json::from_str::<WireControlMetadata>(span.get()).map_err(wire_error)?
        }
        None => WireControlMetadata::default(),
    };
    only_members(&members, &CANCEL_MEMBERS, "unknown cancel member")?;
    Ok(WireCancelRequest {
        format_version: WireVersion::CURRENT,
        handle,
        control,
    })
}

/// Decodes a pre-admission error response strictly. The member set is disjoint from the success
/// and terminal envelopes', so neither of those decodes here (`remote_backend.rs` probes all
/// three in turn).
pub fn decode_error_response(bytes: &[u8]) -> Result<WireErrorResponse, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &ERROR_MEMBERS, "unknown error response member")?;
    let code = enum_member(&members, "code")?;
    let message = string_member(&members, "message")?;
    // `null` is refused by the plan's own object level: the encoder omits an absent plan.
    let partial_plan = members
        .get("partial_plan")
        .map(|span| decode_document(span.get()))
        .transpose()?;
    Ok(WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code,
        message,
        partial_plan,
    })
}

/// Decodes a success response strictly: version, the envelope members, `handle`,
/// `effective_deadline`, then the body from its borrowed span. An error envelope's members and a
/// terminal body's `kind` are unknown here (`remote_backend.rs` probes all three in turn).
pub fn decode_response(bytes: &[u8]) -> Result<WireResponse, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &ENVELOPE_MEMBERS, "unknown response member")?;
    let handle = members
        .get("handle")
        .map(|span| serde_json::from_str::<Option<WireQueryHandle>>(span.get()).map_err(wire_error))
        .transpose()?
        .flatten();
    // A derived struct also accepts serde's array form, so the object level is checked by hand.
    let effective_deadline = match members.get("effective_deadline") {
        None => None,
        Some(span) => match parse_level(span.get())? {
            RawJson::Null => None,
            RawJson::Object(_) => Some(
                serde_json::from_str::<WireEffectiveDeadline>(span.get()).map_err(wire_error)?,
            ),
            _ => {
                return Err(WireError::Codec(
                    "effective_deadline must be an object or null".to_owned(),
                ))
            }
        },
    };
    let body = decode_response_body(member(&members, "body")?.get())?;
    Ok(WireResponse {
        format_version: WireVersion::CURRENT,
        handle,
        effective_deadline,
        body,
    })
}

/// The strict success body decode shared by [`decode_response`] and the body's `Deserialize`.
pub(crate) fn decode_response_body(text: &str) -> Result<WireResponseBody, WireError> {
    let members = object_level(text, "response body must be an object")?;
    let kind = match members
        .get("kind")
        .map(|span| parse_level(span.get()))
        .transpose()?
    {
        Some(RawJson::Str(kind)) => kind,
        _ => {
            return Err(WireError::Codec(
                "missing or non-string body kind".to_owned(),
            ))
        }
    };
    match kind.as_str() {
        "rows" | "write" => {
            only_members(&members, &ROWS_MEMBERS, "unknown rows body member")?;
            let columns = string_array(&members, "columns")?;
            let rows = array_level(member(&members, "rows")?.get(), "rows")?
                .into_iter()
                .map(|row| {
                    array_level(row.get(), "rows")?
                        .into_iter()
                        .map(|cell| decode_root(cell.get()))
                        .collect()
                })
                .collect::<Result<_, WireError>>()?;
            let stats = member(&members, "stats")?;
            object_level(stats.get(), "stats must be an object")?;
            let stats = serde_json::from_str::<WireStats>(stats.get()).map_err(wire_error)?;
            Ok(if kind == "rows" {
                WireResponseBody::Rows {
                    columns,
                    rows,
                    stats,
                }
            } else {
                WireResponseBody::Write {
                    columns,
                    rows,
                    stats,
                }
            })
        }
        "ddl" => {
            only_members(&members, &DDL_MEMBERS, "unknown ddl body member")?;
            Ok(WireResponseBody::Ddl {
                job_id: u32_member(&members, "job_id")?,
                index_id: u32_member(&members, "index_id")?,
                generation: u32_member(&members, "generation")?,
                // `enum_member` also refuses serde's `{"building":null}` map form (U-29).
                state: enum_member(&members, "state")?,
            })
        }
        "plan" => {
            only_members(&members, &PLAN_MEMBERS, "unknown plan body member")?;
            Ok(WireResponseBody::Plan {
                plan: decode_document(member(&members, "plan")?.get())?,
            })
        }
        "committed" => {
            only_members(
                &members,
                &COMMITTED_MEMBERS,
                "unknown committed body member",
            )?;
            Ok(WireResponseBody::Committed)
        }
        _ => Err(WireError::Codec("unknown response body kind".to_owned())),
    }
}

/// Decodes an admitted terminal envelope strictly. Its body `kind` set is disjoint from the
/// success body's and its member set from the error response's, so neither decodes here.
pub fn decode_terminal_envelope(bytes: &[u8]) -> Result<WireTerminalEnvelope, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    decode_terminal_text(text, &ENVELOPE_MEMBERS)
}

/// The strict terminal decode shared with the NDJSON terminal record, which passes a `permitted`
/// set that also admits its leading `kind`. The caller has already checked the version.
pub(crate) fn decode_terminal_text(
    text: &str,
    permitted: &[&str],
) -> Result<WireTerminalEnvelope, WireError> {
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, permitted, "unknown terminal member")?;
    let body = object_level(
        member(&members, "body")?.get(),
        "terminal body must be an object",
    )?;
    let kind = match body
        .get("kind")
        .map(|span| parse_level(span.get()))
        .transpose()?
    {
        Some(RawJson::Str(kind)) => kind,
        _ => {
            return Err(WireError::Codec(
                "missing or non-string body kind".to_owned(),
            ))
        }
    };
    if !TERMINAL_KINDS.contains(&kind.as_str()) {
        return Err(WireError::Codec("unknown terminal body kind".to_owned()));
    }
    // serde's unit-variant enums also accept the `{"variant":null}` map form; `enum_member`
    // refuses it on the error response, so it is refused here too.
    for name in ["code", "reason"] {
        if let Some(span) = body.get(name) {
            if !matches!(parse_level(span.get())?, RawJson::Str(_)) {
                return Err(not_a_string(name));
            }
        }
    }
    // A derived struct also accepts serde's array form, so each nested object level is checked by
    // hand before the derive sees it.
    if let Some(stats) = body.get("stats") {
        object_level(stats.get(), "stats must be an object")?;
    }
    if let Some(deadline) = members.get("effective_deadline") {
        if !matches!(
            parse_level(deadline.get())?,
            RawJson::Null | RawJson::Object(_)
        ) {
            return Err(WireError::Codec(
                "effective_deadline must be an object or null".to_owned(),
            ));
        }
    }
    serde_json::from_str(text).map_err(wire_error)
}

/// Decodes one NDJSON record strictly. The `kind` is read first because only it says whether the
/// record is versioned; a header or terminal then checks its version before anything else.
pub(crate) fn decode_ndjson_record(text: &str) -> Result<WireNdjsonRecord, WireError> {
    let members = object_level(text, "an NDJSON record must be a JSON object")?;
    let kind = match parse_level(member(&members, "kind")?.get())? {
        RawJson::Str(kind) => kind,
        _ => return Err(not_a_string("kind")),
    };
    match kind.as_str() {
        "header" => {
            check_version(text)?;
            only_members(&members, &HEADER_MEMBERS, "unknown header member")?;
            let columns = string_array(&members, "columns")?;
            Ok(WireNdjsonRecord::Header(WireNdjsonHeader {
                format_version: WireVersion::CURRENT,
                columns,
            }))
        }
        "row" => {
            only_members(&members, &ROW_MEMBERS, "unknown row member")?;
            let values = array_level(member(&members, "values")?.get(), "values")?
                .into_iter()
                .map(|value| decode_root(value.get()))
                .collect::<Result<_, WireError>>()?;
            Ok(WireNdjsonRecord::Row(WireNdjsonRow { values }))
        }
        "terminal" => {
            check_version(text)?;
            decode_terminal_text(text, &TERMINAL_RECORD_MEMBERS).map(WireNdjsonRecord::Terminal)
        }
        _ => Err(WireError::Codec("unknown NDJSON record kind".to_owned())),
    }
}

/// Decodes a `POST`/`DELETE /indexes` request strictly. Identifier grammar is the server's job
/// (spec :396-402), so `label` and `property` are any strings here.
pub fn decode_index_ddl_request(bytes: &[u8]) -> Result<WireIndexDdlRequest, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &INDEX_DDL_MEMBERS, "unknown index request member")?;
    Ok(WireIndexDdlRequest {
        label: string_member(&members, "label")?,
        property: string_member(&members, "property")?,
        format_version: WireVersion::CURRENT,
    })
}

/// Decodes an index job strictly. `error` and `progress` may be absent but never `null`;
/// `progress` must be a canonical `u64` decimal. `error` is not checked against `state` (U-35).
pub fn decode_index_job(bytes: &[u8]) -> Result<WireIndexJob, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &INDEX_JOB_MEMBERS, "unknown index job member")?;
    let progress = optional_string(&members, "progress")?;
    if progress
        .as_deref()
        .is_some_and(|p| !canonical_u64_decimal(p))
    {
        return Err(WireError::Codec(
            "member `progress` must be a canonical u64 decimal string".to_owned(),
        ));
    }
    Ok(WireIndexJob {
        format_version: WireVersion::CURRENT,
        job_id: u32_member(&members, "job_id")?,
        kind: enum_member(&members, "kind")?,
        index_id: u32_member(&members, "index_id")?,
        generation: u32_member(&members, "generation")?,
        label: string_member(&members, "label")?,
        property: string_member(&members, "property")?,
        state: enum_member(&members, "state")?,
        error: optional_string(&members, "error")?,
        progress,
    })
}

/// Decodes an index list strictly; each descriptor is its own unversioned object level.
pub fn decode_index_list(bytes: &[u8]) -> Result<WireIndexList, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &INDEX_LIST_MEMBERS, "unknown index list member")?;
    let indexes = array_level(member(&members, "indexes")?.get(), "indexes")?
        .into_iter()
        .map(|span| {
            let descriptor = object_level(span.get(), "an index descriptor must be an object")?;
            only_members(
                &descriptor,
                &DESCRIPTOR_MEMBERS,
                "unknown index descriptor member",
            )?;
            Ok(WireIndexDescriptor {
                label: string_member(&descriptor, "label")?,
                property: string_member(&descriptor, "property")?,
                index_id: u32_member(&descriptor, "index_id")?,
                generation: u32_member(&descriptor, "generation")?,
                state: enum_member(&descriptor, "state")?,
            })
        })
        .collect::<Result<_, WireError>>()?;
    Ok(WireIndexList {
        format_version: WireVersion::CURRENT,
        indexes,
    })
}

/// Decodes a schema response strictly.
pub fn decode_schema_response(bytes: &[u8]) -> Result<WireSchemaResponse, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &SCHEMA_MEMBERS, "unknown schema member")?;
    Ok(WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: string_array(&members, "labels")?,
        relationship_types: string_array(&members, "relationship_types")?,
        property_keys: string_array(&members, "property_keys")?,
    })
}

/// Decodes a health response strictly. An absent `capabilities` is the empty current
/// advertisement; a present one, `null` included, goes through the strict advertisement decoder,
/// which checks its own version.
pub fn decode_health_response(bytes: &[u8]) -> Result<WireHealthResponse, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &HEALTH_MEMBERS, "unknown health member")?;
    let capabilities = match members.get("capabilities") {
        Some(span) => decode_capability_advertisement(span.get())?,
        None => WireCapabilityAdvertisement::default(),
    };
    let health = WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state: enum_member(&members, "state")?,
        active_reads: u64_member(&members, "active_reads")?,
        active_writes: u64_member(&members, "active_writes")?,
        read_queue_depth: u64_member(&members, "read_queue_depth")?,
        reserved_bytes: u64_member(&members, "reserved_bytes")?,
        scheduler_id: u64_member(&members, "scheduler_id")?,
        config_fingerprint: u64_member(&members, "config_fingerprint")?,
        capabilities,
        storage_engine: string_member(&members, "storage_engine")?,
        schema_version: u32_member(&members, "schema_version")?,
        build_version: string_member(&members, "build_version")?,
        storage_health: storage_health_member(member(&members, "storage_health")?.get())?,
        memory_pressure: enum_member(&members, "memory_pressure")?,
        readiness: enum_member(&members, "readiness")?,
        reasons: reasons_member(&members)?,
        generation: u64_member(&members, "generation")?,
        holds: holds_member(&members)?,
    };
    check_health_identity(&health)?;
    check_readiness(health.readiness, &health.reasons, &health.holds)?;
    Ok(health)
}

/// Decodes a `GET /ready` response strictly: every member is required.
pub fn decode_readiness_response(bytes: &[u8]) -> Result<WireReadinessResponse, WireError> {
    let text = utf8(bytes)?;
    check_version(text)?;
    let members = object_level(text, "expected a JSON object")?;
    only_members(&members, &READINESS_MEMBERS, "unknown readiness member")?;
    let document = WireReadinessResponse {
        format_version: WireVersion::CURRENT,
        readiness: enum_member(&members, "readiness")?,
        reasons: reasons_member(&members)?,
        holds: holds_member(&members)?,
        generation: u64_member(&members, "generation")?,
    };
    check_readiness(document.readiness, &document.reasons, &document.holds)?;
    Ok(document)
}

fn storage_health_member(text: &str) -> Result<WireStorageHealth, WireError> {
    let members = object_level(text, "storage_health must be a JSON object")?;
    only_members(
        &members,
        &STORAGE_HEALTH_MEMBERS,
        "unknown storage health member",
    )?;
    let present = |name: &str| members.contains_key(name);
    let health = WireStorageHealth {
        state: enum_member(&members, "state")?,
        observed_state: present("observed_state")
            .then(|| enum_member(&members, "observed_state"))
            .transpose()?,
        observed_age_ms: present("observed_age_ms")
            .then(|| u64_member(&members, "observed_age_ms"))
            .transpose()?,
        background_errors: present("background_errors")
            .then(|| u64_member(&members, "background_errors"))
            .transpose()?,
    };
    check_storage_health(&health)?;
    Ok(health)
}

fn holds_member(
    members: &BTreeMap<String, &RawValue>,
) -> Result<Vec<WireReadinessHold>, WireError> {
    array_level(member(members, "holds")?.get(), "holds")?
        .into_iter()
        .map(|item| {
            let hold = object_level(item.get(), "a hold must be a JSON object")?;
            only_members(&hold, &HOLD_MEMBERS, "unknown hold member")?;
            Ok(WireReadinessHold {
                reason: enum_member(&hold, "reason")?,
                condition_observed: enum_member(&hold, "condition_observed")?,
                remaining_ms: u64_member(&hold, "remaining_ms")?,
            })
        })
        .collect()
}

/// The reasons are in order, none twice, and they give the readiness answer. A hold is of a listed
/// reason that can be held, with time left, and the holds are in the same order.
pub(crate) fn check_readiness(
    readiness: WireReadiness,
    reasons: &[WireReadinessReason],
    holds: &[WireReadinessHold],
) -> Result<(), WireError> {
    let given = match reasons {
        [] => WireReadiness::Ready,
        [WireReadinessReason::SchedulerFailing] => WireReadiness::Degraded,
        _ => WireReadiness::NotReady,
    };
    let ordered = reasons.windows(2).all(|pair| pair[0] < pair[1]);
    let timed = holds.iter().all(|hold| hold.remaining_ms > 0);
    let held = holds.iter().map(|hold| hold.reason);
    let holds_fit = held.clone().all(|reason| {
        matches!(
            reason,
            WireReadinessReason::Stalled | WireReadinessReason::MemoryPressure
        ) && reasons.contains(&reason)
    }) && timed
        && held.clone().zip(held.skip(1)).all(|(one, next)| one < next);
    if ordered && holds_fit && readiness == given {
        Ok(())
    } else {
        Err(WireError::InvalidMetadata)
    }
}

/// What a poll read comes together: the state with its age, and the count only with them.
pub(crate) fn check_storage_health(health: &WireStorageHealth) -> Result<(), WireError> {
    let read = health.observed_state.is_some();
    if health.observed_age_ms.is_some() == read && (read || health.background_errors.is_none()) {
        Ok(())
    } else {
        Err(WireError::InvalidMetadata)
    }
}

/// The bounds of the identity members, one rule for both encodings: protobuf cannot tell an empty
/// string or a zero from an absent field, so neither is a value.
pub(crate) fn check_health_identity(health: &WireHealthResponse) -> Result<(), WireError> {
    let fits = |text: &str| !text.is_empty() && text.len() <= MAX_HEALTH_IDENTITY_BYTES;
    if fits(&health.storage_engine) && health.schema_version != 0 && fits(&health.build_version) {
        Ok(())
    } else {
        Err(WireError::InvalidMetadata)
    }
}

/// The strict advertisement decode shared by [`decode_health_response`] and the advertisement's
/// `Deserialize`: version first, the count bound before any entry is decoded, and ids required to
/// be strictly ascending (unsorted or repeated ids are refused, never sorted; U-39).
pub(crate) fn decode_capability_advertisement(
    text: &str,
) -> Result<WireCapabilityAdvertisement, WireError> {
    check_version(text)?;
    let members = object_level(text, "capabilities must be a JSON object")?;
    only_members(
        &members,
        &ADVERTISEMENT_MEMBERS,
        "unknown capabilities member",
    )?;
    let items = array_level(member(&members, "entries")?.get(), "entries")?;
    if items.len() > MAX_CAPABILITY_ENTRIES {
        return Err(WireError::InvalidMetadata);
    }
    let entries = items
        .into_iter()
        .map(|span| {
            let entry = object_level(span.get(), "a capability entry must be an object")?;
            only_members(
                &entry,
                &CAPABILITY_ENTRY_MEMBERS,
                "unknown capability entry member",
            )?;
            Ok(WireCapabilityEntry {
                id: decode_capability_id(member(&entry, "id")?.get())?,
                metadata: decode_capability_metadata(member(&entry, "metadata")?.get())?,
            })
        })
        .collect::<Result<Vec<_>, WireError>>()?;
    if entries.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(WireError::InvalidMetadata);
    }
    WireCapabilityAdvertisement::new(entries)
}

/// `str::parse::<u64>` alone would also accept a leading `+`.
fn canonical_u64_decimal(text: &str) -> bool {
    !text.is_empty()
        && text.bytes().all(|b| b.is_ascii_digit())
        && (text == "0" || !text.starts_with('0'))
        && text.parse::<u64>().is_ok()
}

pub(crate) fn object_level<'a>(
    text: &'a str,
    message: &str,
) -> Result<BTreeMap<String, &'a RawValue>, WireError> {
    match parse_level(text)? {
        RawJson::Object(members) => Ok(members),
        _ => Err(WireError::Codec(message.to_owned())),
    }
}

fn array_level<'a>(text: &'a str, name: &str) -> Result<Vec<&'a RawValue>, WireError> {
    match parse_level(text)? {
        RawJson::Array(items) => Ok(items),
        _ => Err(WireError::Codec(format!(
            "member `{name}` must be an array"
        ))),
    }
}

/// A mandatory handle member: absent is `InvalidQueryHandle`, like `null` or a non-string.
fn handle_member(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<WireQueryHandle, WireError> {
    match members.get(name) {
        Some(span) => serde_json::from_str(span.get()).map_err(wire_error),
        None => Err(WireError::InvalidQueryHandle),
    }
}

/// Unknown members are refused with fixed text that never names the member.
pub(crate) fn only_members(
    members: &BTreeMap<String, &RawValue>,
    known: &[&str],
    message: &str,
) -> Result<(), WireError> {
    if members.keys().all(|key| known.contains(&key.as_str())) {
        Ok(())
    } else {
        Err(WireError::Codec(message.to_owned()))
    }
}

pub(crate) fn member<'a>(
    members: &BTreeMap<String, &'a RawValue>,
    name: &str,
) -> Result<&'a RawValue, WireError> {
    members
        .get(name)
        .copied()
        .ok_or_else(|| WireError::Codec(format!("missing member `{name}`")))
}

fn string_array(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<Vec<String>, WireError> {
    array_level(member(members, name)?.get(), name)?
        .into_iter()
        .map(|item| match parse_level(item.get())? {
            RawJson::Str(item) => Ok(item),
            _ => Err(WireError::Codec(format!(
                "member `{name}` must hold strings"
            ))),
        })
        .collect()
}

/// Each item is read as a string first: serde alone would also take the map form of a variant.
fn reasons_member(
    members: &BTreeMap<String, &RawValue>,
) -> Result<Vec<WireReadinessReason>, WireError> {
    array_level(member(members, "reasons")?.get(), "reasons")?
        .into_iter()
        .map(|item| match parse_level(item.get())? {
            RawJson::Str(_) => serde_json::from_str(item.get()).map_err(wire_error),
            _ => Err(not_a_string("reasons")),
        })
        .collect()
}

/// Fixed text: serde's integer error would echo the number.
pub(crate) fn u32_member(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<u32, WireError> {
    serde_json::from_str(member(members, name)?.get())
        .map_err(|_| WireError::Codec(format!("member `{name}` must be a u32")))
}

/// Fixed text: serde's integer error would echo the number.
pub(crate) fn u64_member(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<u64, WireError> {
    serde_json::from_str(member(members, name)?.get())
        .map_err(|_| WireError::Codec(format!("member `{name}` must be a u64")))
}

fn not_a_string(name: &str) -> WireError {
    WireError::Codec(format!("member `{name}` must be a string"))
}

/// Absent is `None`; `null` is refused because encoders omit an absent member.
fn optional_string(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<Option<String>, WireError> {
    match members.get(name) {
        None => Ok(None),
        Some(_) => string_member(members, name).map(Some),
    }
}

pub(crate) fn string_member(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<String, WireError> {
    match parse_level(member(members, name)?.get())? {
        RawJson::Str(s) => Ok(s),
        _ => Err(not_a_string(name)),
    }
}

/// A unit-variant enum spelled as a JSON string; serde's `{"variant":null}` map form is refused.
pub(crate) fn enum_member<T: DeserializeOwned>(
    members: &BTreeMap<String, &RawValue>,
    name: &str,
) -> Result<T, WireError> {
    let span = member(members, name)?;
    match parse_level(span.get())? {
        RawJson::Str(s) if s.len() > LONG_STRING => Err(long_string()),
        RawJson::Str(_) => serde_json::from_str(span.get()).map_err(wire_error),
        _ => Err(not_a_string(name)),
    }
}

#[cfg(test)]
mod tests {
    use serde::de::Error as _;

    use super::{serde_message, wire_error, MARKERS};
    use crate::WireError;

    fn through_serde(message: &str) -> WireError {
        wire_error(serde_json::Error::custom(message))
    }

    #[test]
    fn an_error_without_a_marker_keeps_its_display_text() {
        for error in [
            WireError::UnknownEnum,
            WireError::ResponseBufferOverflow,
            WireError::UnresolvedName {
                kind: "label",
                id: 7,
            },
        ] {
            assert_eq!(serde_message(error.clone()), error.to_string());
        }
        assert_eq!(serde_message(WireError::Codec("plain".to_owned())), "plain");
    }

    #[test]
    fn every_marker_maps_back_to_its_own_variant_only() {
        for (i, (marker, error)) in MARKERS.iter().enumerate() {
            for (other, other_error) in &MARKERS[..i] {
                assert_ne!(marker, other, "{marker}");
                assert_ne!(error, other_error, "{marker}");
            }
            assert_eq!(serde_message(error.clone()), *marker);
            assert_eq!(through_serde(marker), *error);
            assert_eq!(
                through_serde(&format!("{marker} at line 1 column 7")),
                *error
            );
            for suffix in ["x", " query handle", " at", ": at line 1"] {
                let spoofed = format!("{marker}{suffix}");
                assert_eq!(through_serde(&spoofed), WireError::Codec(spoofed.clone()));
            }
        }
    }
}
