//! The `EXPLAIN`/`PROFILE` plan document, decoded one node level at a time.

use std::collections::BTreeMap;

use serde::de::{self, Deserializer};
use serde::ser::{self, SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::cell::{deeper, parse_level, RawJson};
use crate::codec::{serde_message, wire_error};
use crate::WireError;

const PROFILE: &str = "profile";

/// An ordered, multi-segment plan; there is no synthetic root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WirePlanDocument {
    pub segments: Vec<WirePlanNode>,
}

/// One plan operator. Each `segments` root is depth 0 and each child one deeper.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WirePlanNode {
    pub id: u64,
    pub name: String,
    pub args: Vec<WirePlanArg>,
    pub children: Vec<WirePlanNode>,
    /// `None` for an unprofiled (`EXPLAIN`) node; the member is then omitted, never `null`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<WirePlanProfile>,
}

/// One ordered, named operator argument.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WirePlanArg {
    pub name: String,
    pub value: String,
}

/// One operator's complete profile; `time_coarse` is total nanoseconds as a canonical `u128`
/// decimal string. Only decoding inside a [`WirePlanDocument`] is strict: decoded on its own, a
/// profile reports a repeated key as `Codec` and accepts serde's array form.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WirePlanProfile {
    pub rows: u64,
    pub work: u64,
    #[serde(deserialize_with = "canonical_nanos")]
    pub time_coarse: String,
}

/// The fixed rejection text for a non-canonical `time_coarse`, shared with the protobuf decode.
pub(crate) const NON_CANONICAL_TIME_COARSE: &str =
    "time_coarse is not a canonical u128 decimal string";

/// The round-trip comparison rejects `+` and leading zeros, which `parse` accepts.
pub(crate) fn canonical_time_coarse(text: &str) -> bool {
    text.parse::<u128>()
        .is_ok_and(|nanos| nanos.to_string() == text)
}

fn canonical_nanos<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let s = String::deserialize(deserializer)?;
    if canonical_time_coarse(&s) {
        Ok(s)
    } else {
        Err(de::Error::custom(NON_CANONICAL_TIME_COARSE))
    }
}

impl WirePlanDocument {
    /// Checks that no node is deeper than `MAX_NESTING_DEPTH` (spec :352). It does not check that
    /// `time_coarse` is canonical.
    pub fn validate(&self) -> Result<(), WireError> {
        self.segments
            .iter()
            .try_for_each(|root| validate_node(root, 0))
    }
}

fn validate_node(node: &WirePlanNode, depth: usize) -> Result<(), WireError> {
    node.children
        .iter()
        .try_for_each(|child| validate_node(child, deeper(depth)?))
}

/// Checked: an over-deep document fails the whole encode with `NestingTooDeep` (spec :597-602),
/// which consumers rely on to drop an unrepresentable `partial_plan`. Validating before any node
/// is written also bounds the derived node encoder's recursion.
impl Serialize for WirePlanDocument {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate()
            .map_err(|e| ser::Error::custom(serde_message(e)))?;
        let mut document = serializer.serialize_struct("WirePlanDocument", 1)?;
        document.serialize_field("segments", &self.segments)?;
        document.end()
    }
}

/// Captures the document's span once; every node level borrows its children from it, so no parse
/// recurses into a child and serde_json's recursion limit never sees the plan depth.
/// As with `WireCell`, it cannot sit under a buffering serde construct (`#[serde(tag = ...)]`,
/// `untagged` or `flatten`), which routes through serde's `Content` and cannot supply a raw span.
impl<'de> Deserialize<'de> for WirePlanDocument {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_document(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DocumentLevel<'a> {
    #[serde(borrow)]
    segments: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeLevel<'a> {
    id: u64,
    name: String,
    #[serde(borrow)]
    args: Vec<&'a RawValue>,
    #[serde(borrow)]
    children: Vec<&'a RawValue>,
    #[serde(borrow)]
    profile: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArgLevel {
    name: String,
    value: String,
}

pub(crate) fn decode_document(text: &str) -> Result<WirePlanDocument, WireError> {
    let level: DocumentLevel<'_> = object_level(text)?;
    let segments = level
        .segments
        .iter()
        .map(|root| decode_node(root.get(), 0))
        .collect::<Result<_, _>>()?;
    Ok(WirePlanDocument { segments })
}

fn decode_node(text: &str, depth: usize) -> Result<WirePlanNode, WireError> {
    // The derived `Option` would read `"profile":null` as absent; a raw span has no padding.
    if object_members(text)?
        .get(PROFILE)
        .is_some_and(|span| span.get() == "null")
    {
        return Err(WireError::Codec("plan node profile is null".to_owned()));
    }
    let level: NodeLevel<'_> = serde_json::from_str(text).map_err(wire_error)?;
    let args = level
        .args
        .iter()
        .map(|arg| {
            object_level(arg.get()).map(|ArgLevel { name, value }| WirePlanArg { name, value })
        })
        .collect::<Result<_, _>>()?;
    let children = level
        .children
        .iter()
        .map(|child| decode_node(child.get(), deeper(depth)?))
        .collect::<Result<_, _>>()?;
    let profile = level
        .profile
        .map(|span| object_level(span.get()))
        .transpose()?;
    Ok(WirePlanNode {
        id: level.id,
        name: level.name,
        args,
        children,
        profile,
    })
}

/// Decodes one plan object level into a derived helper, checked first by
/// [`object_members`].
fn object_level<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, WireError> {
    object_members(text)?;
    serde_json::from_str(text).map_err(wire_error)
}

/// A derived struct reports a repeated member only as a serde message and also accepts serde's
/// array form of a struct; parsing the level as `RawJson` first makes the former `DuplicateKey`
/// and rejects the latter.
fn object_members(text: &str) -> Result<BTreeMap<String, &RawValue>, WireError> {
    match parse_level(text)? {
        RawJson::Object(members) => Ok(members),
        _ => Err(WireError::Codec(
            "plan level is not a JSON object".to_owned(),
        )),
    }
}
