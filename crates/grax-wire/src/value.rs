//! The native value model: values that JSON carries with no `$grax` envelope or escape.

use std::collections::BTreeMap;

use serde::de::{self, Deserializer};
use serde::ser::{self, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::cell::{
    check_encoded_size, decode_root, deeper, exceptional_float, is_js_safe, RESERVED_PREFIX,
};
use crate::codec::serde_message;
use crate::{WireCell, WireError};

/// A natively encodable value. Bytes are never native, so there is no bytes variant.
#[derive(Clone, Debug)]
pub enum WireValue {
    Null,
    Bool(bool),
    /// Only `|n| ≤ 2^53 − 1` is native.
    Int(i64),
    /// Only a finite float other than `-0.0` is native. Equality is bitwise.
    Float(f64),
    Str(String),
    List(Vec<WireValue>),
    /// Only a map with no key starting with `$grax` is native.
    Map(BTreeMap<String, WireValue>),
}

impl PartialEq for WireValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (WireValue::Null, WireValue::Null) => true,
            (WireValue::Bool(a), WireValue::Bool(b)) => a == b,
            (WireValue::Int(a), WireValue::Int(b)) => a == b,
            (WireValue::Float(a), WireValue::Float(b)) => a.to_bits() == b.to_bits(),
            (WireValue::Str(a), WireValue::Str(b)) => a == b,
            (WireValue::List(a), WireValue::List(b)) => a == b,
            (WireValue::Map(a), WireValue::Map(b)) => a == b,
            (
                WireValue::Null
                | WireValue::Bool(_)
                | WireValue::Int(_)
                | WireValue::Float(_)
                | WireValue::Str(_)
                | WireValue::List(_)
                | WireValue::Map(_),
                _,
            ) => false,
        }
    }
}

impl WireValue {
    /// Checks the nesting depth (as for a cell) and that every descendant is native.
    pub fn validate(&self) -> Result<(), WireError> {
        self.validate_at(0)
    }

    fn validate_at(&self, depth: usize) -> Result<(), WireError> {
        match self {
            WireValue::Null | WireValue::Bool(_) | WireValue::Str(_) => Ok(()),
            WireValue::Int(n) if is_js_safe(*n) => Ok(()),
            WireValue::Float(f) if exceptional_float(*f).is_none() => Ok(()),
            WireValue::Int(_) | WireValue::Float(_) => Err(WireError::UnsupportedValue),
            WireValue::List(items) => items
                .iter()
                .try_for_each(|item| item.validate_at(deeper(depth)?)),
            WireValue::Map(map) if map.keys().any(|k| k.starts_with(RESERVED_PREFIX)) => {
                Err(WireError::UnsupportedValue)
            }
            WireValue::Map(map) => map
                .values()
                .try_for_each(|value| value.validate_at(deeper(depth)?)),
        }
    }
}

/// The checked entry point: a value is validated and measured before anything is written.
impl Serialize for WireValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate()
            .and_then(|()| check_encoded_size(&Native(self)))
            .map_err(|e| ser::Error::custom(serde_message(e)))?;
        Native(self).serialize(serializer)
    }
}

/// A value already checked by its top-level [`WireValue`] serialization.
struct Native<'a>(&'a WireValue);

impl Serialize for Native<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            WireValue::Null => serializer.serialize_unit(),
            WireValue::Bool(b) => serializer.serialize_bool(*b),
            WireValue::Int(n) => serializer.serialize_i64(*n),
            WireValue::Float(f) => serializer.serialize_f64(*f),
            WireValue::Str(s) => serializer.serialize_str(s),
            WireValue::List(items) => serializer.collect_seq(items.iter().map(Native)),
            WireValue::Map(map) => {
                serializer.collect_map(map.iter().map(|(key, value)| (key, Native(value))))
            }
        }
    }
}

/// Decodes a cell under the full cell grammar and limits, then refuses any non-native part.
/// Like `WireCell`, it captures its own span once, so it cannot sit under a buffering serde
/// construct (`#[serde(tag = ...)]`, `untagged` or `flatten`), which routes through serde's
/// `Content` and cannot supply a raw span.
impl<'de> Deserialize<'de> for WireValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_root(span.get())
            .map_err(native_decode_error)
            .and_then(|cell| native_from_wire_cell(cell).ok_or(WireError::UnsupportedValue))
            .map_err(|e| de::Error::custom(serde_message(e)))
    }
}

/// Limits, duplicate keys and syntax errors keep their own error. Every other cell-grammar fault
/// comes from a JS-unsafe integer, a `-0.0`, a `$grax` key or a `$grax` member, i.e. a value
/// outside the native model.
fn native_decode_error(error: WireError) -> WireError {
    match error {
        WireError::InvalidTaggedInt
        | WireError::InvalidEnvelope
        | WireError::UnknownTag
        | WireError::NonCanonicalBase64
        | WireError::MapEscapeRequired
        | WireError::InvalidEntity => WireError::UnsupportedValue,
        WireError::NestingTooDeep
        | WireError::ValueTooLarge
        | WireError::DuplicateKey
        | WireError::Codec(_)
        | WireError::UnresolvedName { .. }
        | WireError::ResponseBufferOverflow
        | WireError::UnsupportedVersion
        | WireError::UnknownEnum
        | WireError::UnsupportedValue
        | WireError::InvalidQueryHandle
        | WireError::InvalidMetadata => error,
    }
}

/// `None` when any part of `cell` is not native: a tagged `int` or `f64`, a `map` escape, bytes or
/// an entity.
fn native_from_wire_cell(cell: WireCell) -> Option<WireValue> {
    match cell {
        WireCell::Null => Some(WireValue::Null),
        WireCell::Bool(b) => Some(WireValue::Bool(b)),
        WireCell::Int(n) if is_js_safe(n) => Some(WireValue::Int(n)),
        WireCell::Float(f) if exceptional_float(f).is_none() => Some(WireValue::Float(f)),
        WireCell::Str(s) => Some(WireValue::Str(s)),
        WireCell::List(items) => items
            .into_iter()
            .map(native_from_wire_cell)
            .collect::<Option<_>>()
            .map(WireValue::List),
        WireCell::Map(map) if !map.keys().any(|k| k.starts_with(RESERVED_PREFIX)) => map
            .into_iter()
            .map(|(key, value)| native_from_wire_cell(value).map(|value| (key, value)))
            .collect::<Option<_>>()
            .map(WireValue::Map),
        WireCell::Int(_)
        | WireCell::Float(_)
        | WireCell::Bytes(_)
        | WireCell::Map(_)
        | WireCell::Node(_)
        | WireCell::Edge(_)
        | WireCell::Path(_) => None,
    }
}
