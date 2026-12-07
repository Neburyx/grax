//! Query-path DTOs: the request, its handle and its control fields.

use std::collections::BTreeMap;
use std::fmt;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

use crate::codec::serde_message;
use crate::{WireCell, WireError, WireVersion};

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
