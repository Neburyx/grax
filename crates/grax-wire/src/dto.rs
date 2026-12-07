//! Query-path DTOs: the request, its handle and control fields, cancellation and the error
//! response.

use std::collections::BTreeMap;
use std::fmt;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::cell::{parse_level, RawJson};
use crate::codec::{serde_message, wire_error};
use crate::{
    WireCell, WireError, WireErrorCode, WirePlanDocument, WireVersion,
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

    /// Accepts only the canonical form: re-encoding must reproduce `text`, which rejects padding,
    /// non-base64url characters and non-zero trailing bits whatever the engine tolerates.
    fn parse(text: &str) -> Result<Self, WireError> {
        if text.len() != HANDLE_CHARS {
            return Err(WireError::InvalidQueryHandle);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(text)
            .map_err(|_| WireError::InvalidQueryHandle)?;
        let bytes = <[u8; 16]>::try_from(bytes).map_err(|_| WireError::InvalidQueryHandle)?;
        let handle = Self::from_bytes(bytes);
        if handle.0 == text {
            Ok(handle)
        } else {
            Err(WireError::InvalidQueryHandle)
        }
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

/// Stamped encoders emit `CURRENT` whatever the field holds (division §2.4).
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
        let within = reserved.len() <= MAX_CAPABILITY_METADATA_ENTRIES
            && reserved.iter().all(|(key, value)| {
                key.len() <= MAX_CAPABILITY_METADATA_KEY_BYTES
                    && value.len() <= MAX_CAPABILITY_METADATA_VALUE_BYTES
            });
        if within {
            Ok(Self { reserved })
        } else {
            Err(WireError::InvalidMetadata)
        }
    }
}

/// Decoded level by level so a repeated key is `DuplicateKey` and serde's array form is refused;
/// unknown siblings of `reserved` are accepted (U-19).
impl<'de> Deserialize<'de> for WireControlMetadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_control(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

fn decode_control(text: &str) -> Result<WireControlMetadata, WireError> {
    let RawJson::Object(members) = parse_level(text)? else {
        return Err(WireError::Codec("control must be a JSON object".to_owned()));
    };
    let reserved = members
        .get("reserved")
        .ok_or_else(|| WireError::Codec("missing member `reserved`".to_owned()))?;
    let RawJson::Object(entries) = parse_level(reserved.get())? else {
        return Err(WireError::Codec(
            "reserved must be a JSON object".to_owned(),
        ));
    };
    let reserved = entries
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
        .collect::<Result<_, WireError>>()?;
    WireControlMetadata::new(reserved)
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
