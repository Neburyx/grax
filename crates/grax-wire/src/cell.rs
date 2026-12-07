//! The JSON result cell: canonical encoding and strict, level-by-level decoding.

use std::collections::BTreeMap;
use std::fmt;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::codec::{serde_message, wire_error};
use crate::WireError;

const TAG_KEY: &str = "$grax";
const PAYLOAD_KEY: &str = "v";
/// A user map with a key starting with this prefix must travel inside the `map` escape.
const RESERVED_PREFIX: &str = "$grax";
/// 2^53 − 1: the largest integer magnitude a JSON number carries exactly in JavaScript.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

const NAN: &str = "nan";
const INFINITY: &str = "inf";
const NEG_INFINITY: &str = "-inf";
const NEG_ZERO: &str = "-0";

/// One result value as it travels in a JSON response or request.
#[derive(Clone, Debug)]
pub enum WireCell {
    Null,
    Bool(bool),
    /// Native when `|n| ≤ 2^53 − 1`, otherwise the `int` tag.
    Int(i64),
    /// Native when finite and not `-0.0`, otherwise the `f64` tag. Equality is bitwise.
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<WireCell>),
    /// Native unless a key starts with `$grax`, in which case the whole map is `map`-escaped.
    Map(BTreeMap<String, WireCell>),
}

impl PartialEq for WireCell {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (WireCell::Null, WireCell::Null) => true,
            (WireCell::Bool(a), WireCell::Bool(b)) => a == b,
            (WireCell::Int(a), WireCell::Int(b)) => a == b,
            (WireCell::Float(a), WireCell::Float(b)) => a.to_bits() == b.to_bits(),
            (WireCell::Str(a), WireCell::Str(b)) => a == b,
            (WireCell::Bytes(a), WireCell::Bytes(b)) => a == b,
            (WireCell::List(a), WireCell::List(b)) => a == b,
            (WireCell::Map(a), WireCell::Map(b)) => a == b,
            (
                WireCell::Null
                | WireCell::Bool(_)
                | WireCell::Int(_)
                | WireCell::Float(_)
                | WireCell::Str(_)
                | WireCell::Bytes(_)
                | WireCell::List(_)
                | WireCell::Map(_),
                _,
            ) => false,
        }
    }
}

impl Serialize for WireCell {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            WireCell::Null => serializer.serialize_unit(),
            WireCell::Bool(b) => serializer.serialize_bool(*b),
            WireCell::Int(n) if is_js_safe(*n) => serializer.serialize_i64(*n),
            WireCell::Int(n) => envelope(serializer, "int", &n.to_string()),
            WireCell::Float(f) => match exceptional_float(*f) {
                Some(spelling) => envelope(serializer, "f64", spelling),
                None => serializer.serialize_f64(*f),
            },
            WireCell::Str(s) => serializer.serialize_str(s),
            WireCell::Bytes(bytes) => envelope(serializer, "bytes", &STANDARD.encode(bytes)),
            WireCell::List(items) => serializer.collect_seq(items),
            WireCell::Map(map) if map.keys().any(|k| k.starts_with(RESERVED_PREFIX)) => {
                envelope(serializer, "map", map)
            }
            WireCell::Map(map) => serializer.collect_map(map),
        }
    }
}

fn envelope<S: Serializer, T: Serialize + ?Sized>(
    serializer: S,
    tag: &str,
    payload: &T,
) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(2))?;
    map.serialize_entry(TAG_KEY, tag)?;
    map.serialize_entry(PAYLOAD_KEY, payload)?;
    map.end()
}

fn exceptional_float(f: f64) -> Option<&'static str> {
    if f.is_nan() {
        Some(NAN)
    } else if f == f64::INFINITY {
        Some(INFINITY)
    } else if f == f64::NEG_INFINITY {
        Some(NEG_INFINITY)
    } else if f == 0.0 && f.is_sign_negative() {
        Some(NEG_ZERO)
    } else {
        None
    }
}

fn is_js_safe(n: i64) -> bool {
    n.unsigned_abs() <= MAX_SAFE_INTEGER
}

/// One JSON level. Containers hold their children as raw spans borrowed from the parsed text, so
/// a parse never recurses into a child and serde_json's recursion limit never sees the cell depth.
enum RawJson<'a> {
    Null,
    Bool(bool),
    Integer(i128),
    Float(f64),
    Str(String),
    Array(Vec<&'a RawValue>),
    Object(BTreeMap<String, &'a RawValue>),
}

impl<'de> Deserialize<'de> for RawJson<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(RawJsonVisitor)
    }
}

struct RawJsonVisitor;

impl<'de> Visitor<'de> for RawJsonVisitor {
    type Value = RawJson<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(RawJson::Null)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
        Ok(RawJson::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(RawJson::Integer(i128::from(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(RawJson::Integer(i128::from(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
        Ok(RawJson::Float(v))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(RawJson::Str(v.to_owned()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut children = Vec::new();
        while let Some(child) = seq.next_element::<&'de RawValue>()? {
            children.push(child);
        }
        Ok(RawJson::Array(children))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut members = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            let child = map.next_value::<&'de RawValue>()?;
            if members.insert(key, child).is_some() {
                return Err(de::Error::custom(serde_message(WireError::DuplicateKey)));
            }
        }
        Ok(RawJson::Object(members))
    }
}

/// Every caller, `from_json::<WireCell>` included, enters here: the cell's own span is captured
/// once as an owned `RawValue`, and every deeper level borrows from it.
/// Requires serde_json's own `Deserializer` (not `from_value`, nor a buffering construct).
impl<'de> Deserialize<'de> for WireCell {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_cell(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

fn parse_level(text: &str) -> Result<RawJson<'_>, WireError> {
    serde_json::from_str(text).map_err(wire_error)
}

fn decode_cell(text: &str) -> Result<WireCell, WireError> {
    match parse_level(text)? {
        RawJson::Null => Ok(WireCell::Null),
        RawJson::Bool(b) => Ok(WireCell::Bool(b)),
        RawJson::Integer(n) => match i64::try_from(n) {
            Ok(n) if is_js_safe(n) => Ok(WireCell::Int(n)),
            _ => Err(WireError::InvalidTaggedInt),
        },
        RawJson::Float(f) if exceptional_float(f).is_some() => Err(WireError::InvalidEnvelope),
        // serde_json yields a float for an integer literal outside the i64/u64 range.
        RawJson::Float(_) if !text.contains(['.', 'e', 'E']) => Err(WireError::InvalidTaggedInt),
        RawJson::Float(f) => Ok(WireCell::Float(f)),
        RawJson::Str(s) => Ok(WireCell::Str(s)),
        RawJson::Array(children) => children
            .iter()
            .map(|child| decode_cell(child.get()))
            .collect::<Result<_, _>>()
            .map(WireCell::List),
        RawJson::Object(members) if members.contains_key(TAG_KEY) => decode_envelope(&members),
        RawJson::Object(members) => {
            if members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
                return Err(WireError::MapEscapeRequired);
            }
            decode_members(&members).map(WireCell::Map)
        }
    }
}

fn decode_members(
    members: &BTreeMap<String, &RawValue>,
) -> Result<BTreeMap<String, WireCell>, WireError> {
    members
        .iter()
        .map(|(key, child)| Ok((key.clone(), decode_cell(child.get())?)))
        .collect()
}

fn decode_envelope(members: &BTreeMap<String, &RawValue>) -> Result<WireCell, WireError> {
    let (Some(tag), Some(payload), 2) = (
        members.get(TAG_KEY),
        members.get(PAYLOAD_KEY),
        members.len(),
    ) else {
        return Err(WireError::InvalidEnvelope);
    };
    let RawJson::Str(tag) = parse_level(tag.get())? else {
        return Err(WireError::InvalidEnvelope);
    };
    // Checked before the payload is parsed, so an unknown tag wins over any payload fault.
    let decode: fn(RawJson<'_>) -> Result<WireCell, WireError> = match tag.as_str() {
        "int" => decode_tagged_int,
        "f64" => decode_tagged_float,
        "bytes" => decode_tagged_bytes,
        "map" => decode_map_escape,
        _ => return Err(WireError::UnknownTag),
    };
    decode(parse_level(payload.get())?)
}

fn decode_tagged_int(payload: RawJson<'_>) -> Result<WireCell, WireError> {
    let RawJson::Str(s) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    match s.parse::<i64>() {
        // The round-trip comparison rejects `+`, leading zeros and `-0`, which `parse` accepts.
        Ok(n) if n.to_string() == s && !is_js_safe(n) => Ok(WireCell::Int(n)),
        _ => Err(WireError::InvalidTaggedInt),
    }
}

fn decode_tagged_float(payload: RawJson<'_>) -> Result<WireCell, WireError> {
    let RawJson::Str(s) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    match s.as_str() {
        NAN => Ok(WireCell::Float(f64::NAN)),
        INFINITY => Ok(WireCell::Float(f64::INFINITY)),
        NEG_INFINITY => Ok(WireCell::Float(f64::NEG_INFINITY)),
        NEG_ZERO => Ok(WireCell::Float(-0.0)),
        _ => Err(WireError::InvalidEnvelope),
    }
}

fn decode_tagged_bytes(payload: RawJson<'_>) -> Result<WireCell, WireError> {
    let RawJson::Str(s) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    // `STANDARD` requires canonical padding and rejects non-zero trailing bits.
    STANDARD
        .decode(s)
        .map(WireCell::Bytes)
        .map_err(|_| WireError::NonCanonicalBase64)
}

fn decode_map_escape(payload: RawJson<'_>) -> Result<WireCell, WireError> {
    let RawJson::Object(members) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    // A map without a reserved key is canonically native, so escaping it is non-canonical.
    if !members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
        return Err(WireError::InvalidEnvelope);
    }
    decode_members(&members).map(WireCell::Map)
}
