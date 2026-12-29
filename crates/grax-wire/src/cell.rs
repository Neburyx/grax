//! The JSON result cell: canonical encoding and strict, level-by-level decoding.

use std::collections::BTreeMap;
use std::fmt;
use std::io;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use grax_core::{DatabaseId, EdgeId, NodeId};
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{self, SerializeMap, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::codec::{serde_message, wire_error};
use crate::WireError;

pub(crate) const TAG_KEY: &str = "$grax";
pub(crate) const PAYLOAD_KEY: &str = "v";
pub(crate) const NODE_MEMBERS: [&str; 4] = ["db", "id", "labels", "props"];
pub(crate) const EDGE_MEMBERS: [&str; 6] = ["db", "id", "type", "src", "dst", "props"];
pub(crate) const PATH_MEMBERS: [&str; 3] = ["db", "nodes", "edges"];
/// A user map with a key starting with this prefix must travel inside the `map` escape.
pub(crate) const RESERVED_PREFIX: &str = "$grax";
/// 2^53 − 1: the largest integer magnitude a JSON number carries exactly in JavaScript.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

const NAN: &str = "nan";
const INFINITY: &str = "inf";
const NEG_INFINITY: &str = "-inf";
const NEG_ZERO: &str = "-0";

/// The deepest accepted cell level; the top-level cell is depth 0 (spec :37-40).
pub const MAX_NESTING_DEPTH: usize = 64;
/// The largest accepted encoding of one answer value, in bytes. In a request it bounds every
/// parameter but a list or map, and every text, byte value and map key inside one.
pub const MAX_VALUE_BYTES: usize = 1 << 20;
/// The default largest encoding of one request parameter that is a list or map, in bytes. The
/// request size cap applies too, and by default is reached first.
pub const MAX_PARAMETER_BYTES: usize = 16 << 20;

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
    Node(WireNode),
    Edge(WireEdge),
    /// Valid only with `edges.len() + 1` nodes; checked on encode, decode and `validate`.
    Path(WirePath),
}

/// A node as it travels in a `node` envelope.
#[derive(Clone, Debug, PartialEq)]
pub struct WireNode {
    pub db: DatabaseId,
    pub id: NodeId,
    pub labels: Vec<String>,
    pub props: BTreeMap<String, WireCell>,
}

/// An edge as it travels in an `edge` envelope; `ty` is the JSON member `type`.
#[derive(Clone, Debug, PartialEq)]
pub struct WireEdge {
    pub db: DatabaseId,
    pub id: EdgeId,
    pub ty: String,
    pub src: NodeId,
    pub dst: NodeId,
    pub props: BTreeMap<String, WireCell>,
}

/// A path as it travels in a `path` envelope: ids only.
#[derive(Clone, Debug, PartialEq)]
pub struct WirePath {
    pub db: DatabaseId,
    pub nodes: Vec<NodeId>,
    pub edges: Vec<EdgeId>,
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
            (WireCell::Node(a), WireCell::Node(b)) => a == b,
            (WireCell::Edge(a), WireCell::Edge(b)) => a == b,
            (WireCell::Path(a), WireCell::Path(b)) => a == b,
            (
                WireCell::Null
                | WireCell::Bool(_)
                | WireCell::Int(_)
                | WireCell::Float(_)
                | WireCell::Str(_)
                | WireCell::Bytes(_)
                | WireCell::List(_)
                | WireCell::Map(_)
                | WireCell::Node(_)
                | WireCell::Edge(_)
                | WireCell::Path(_),
                _,
            ) => false,
        }
    }
}

impl WireCell {
    /// Checks the nesting depth and that every path has one more node than edges.
    pub fn validate(&self) -> Result<(), WireError> {
        self.validate_at(0)
    }

    /// Checks a response cell: `validate` first, then its canonical encoding against
    /// `min(max_bytes, MAX_VALUE_BYTES)`, counted without buffering. Over the limit is
    /// `ResponseBufferOverflow`, the response-direction size error (spec :296).
    pub fn validate_response_size(&self, max_bytes: usize) -> Result<(), WireError> {
        self.validate()?;
        if fits_within(&Canonical(self), max_bytes.min(MAX_VALUE_BYTES)) {
            Ok(())
        } else {
            Err(WireError::ResponseBufferOverflow)
        }
    }

    fn validate_at(&self, depth: usize) -> Result<(), WireError> {
        match self {
            WireCell::Null
            | WireCell::Bool(_)
            | WireCell::Int(_)
            | WireCell::Float(_)
            | WireCell::Str(_)
            | WireCell::Bytes(_) => Ok(()),
            WireCell::List(items) => items
                .iter()
                .try_for_each(|item| item.validate_at(deeper(depth)?)),
            WireCell::Map(map)
            | WireCell::Node(WireNode { props: map, .. })
            | WireCell::Edge(WireEdge { props: map, .. }) => map
                .values()
                .try_for_each(|value| value.validate_at(deeper(depth)?)),
            WireCell::Path(path) => check_path(path),
        }
    }
}

/// The depth of a child of a cell at `depth`; callers take it before visiting the child.
pub(crate) fn deeper(depth: usize) -> Result<usize, WireError> {
    if depth < MAX_NESTING_DEPTH {
        Ok(depth + 1)
    } else {
        Err(WireError::NestingTooDeep)
    }
}

fn check_path(path: &WirePath) -> Result<(), WireError> {
    if path.nodes.len() == path.edges.len() + 1 {
        Ok(())
    } else {
        Err(WireError::InvalidEntity)
    }
}

/// The checked entry point: limits and path counts are enforced once per top-level cell, so
/// nested cells encode through `Canonical` without re-checking.
impl Serialize for WireCell {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate()
            .and_then(|()| check_encoded_size(&Canonical(self)))
            .map_err(|e| ser::Error::custom(serde_message(e)))?;
        Canonical(self).serialize(serializer)
    }
}

/// Counts encoded bytes and fails once they pass `limit`; the output is never buffered.
struct ByteBudget {
    used: usize,
    limit: usize,
}

impl io::Write for ByteBudget {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.used = self.used.saturating_add(buf.len());
        if self.used > self.limit {
            Err(io::Error::other("encoding exceeds its byte limit"))
        } else {
            Ok(buf.len())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Requires an encoding whose depth is already validated, so the measuring recursion is bounded.
fn fits_within(encoding: &impl Serialize, limit: usize) -> bool {
    // Cell and value encodings have only string keys, so the budget is their one way to fail.
    serde_json::to_writer(ByteBudget { used: 0, limit }, encoding).is_ok()
}

pub(crate) fn check_encoded_size(encoding: &impl Serialize) -> Result<(), WireError> {
    if fits_within(encoding, MAX_VALUE_BYTES) {
        Ok(())
    } else {
        Err(WireError::ValueTooLarge)
    }
}

/// The JSON size check for a cell `validate()` has already passed; unlike `serialize`, it does not
/// validate again, and unlike `validate_response_size`, it fails as `ValueTooLarge`.
pub(crate) fn check_validated_cell_size(cell: &WireCell) -> Result<(), WireError> {
    check_encoded_size(&Canonical(cell))
}

/// Holds an already validated request parameter to the request's size limits. Every level is
/// visited once and only leaves and keys are measured on the way, then the whole once, so the work
/// is linear in the parameter's size.
fn check_parameter(cell: &WireCell) -> Result<(), WireError> {
    check_parameter_parts(cell)?;
    if fits_within(&Canonical(cell), MAX_PARAMETER_BYTES) {
        Ok(())
    } else {
        Err(WireError::ValueTooLarge)
    }
}

fn check_parameter_parts(cell: &WireCell) -> Result<(), WireError> {
    match cell {
        WireCell::Null | WireCell::Bool(_) | WireCell::Int(_) | WireCell::Float(_) => Ok(()),
        WireCell::List(items) => items.iter().try_for_each(check_parameter_parts),
        WireCell::Map(map) => map.iter().try_for_each(|(key, value)| {
            check_encoded_size(key)?;
            check_parameter_parts(value)
        }),
        WireCell::Str(_)
        | WireCell::Bytes(_)
        | WireCell::Node(_)
        | WireCell::Edge(_)
        | WireCell::Path(_) => check_validated_cell_size(cell),
    }
}

/// Encodes the `params` of a request under the parameter limits, not the answer value's.
pub(crate) fn serialize_parameters<S: Serializer>(
    params: &BTreeMap<String, WireCell>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    params
        .values()
        .try_for_each(|cell| cell.validate().and_then(|()| check_parameter(cell)))
        .map_err(|e| ser::Error::custom(serde_message(e)))?;
    CanonicalMap(params).serialize(serializer)
}

/// A cell already checked by its top-level [`WireCell`] serialization.
struct Canonical<'a>(&'a WireCell);

impl Serialize for Canonical<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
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
            WireCell::List(items) => serializer.collect_seq(items.iter().map(Canonical)),
            WireCell::Map(map) if map.keys().any(|k| k.starts_with(RESERVED_PREFIX)) => {
                envelope(serializer, "map", &CanonicalMap(map))
            }
            WireCell::Map(map) => CanonicalMap(map).serialize(serializer),
            WireCell::Node(node) => envelope(serializer, "node", &EntityPayload::Node(node)),
            WireCell::Edge(edge) => envelope(serializer, "edge", &EntityPayload::Edge(edge)),
            WireCell::Path(path) => envelope(serializer, "path", &EntityPayload::Path(path)),
        }
    }
}

struct CanonicalMap<'a>(&'a BTreeMap<String, WireCell>);

impl Serialize for CanonicalMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(key, value)| (key, Canonical(value))))
    }
}

/// An entity envelope's payload, in spec member order.
enum EntityPayload<'a> {
    Node(&'a WireNode),
    Edge(&'a WireEdge),
    Path(&'a WirePath),
}

impl Serialize for EntityPayload<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            EntityPayload::Node(node) => {
                let mut map = serializer.serialize_map(Some(4))?;
                map.serialize_entry("db", &uuid_string(node.db))?;
                map.serialize_entry("id", &node.id.0.to_string())?;
                map.serialize_entry("labels", &node.labels)?;
                map.serialize_entry("props", &CanonicalMap(&node.props))?;
                map.end()
            }
            EntityPayload::Edge(edge) => {
                let mut map = serializer.serialize_map(Some(6))?;
                map.serialize_entry("db", &uuid_string(edge.db))?;
                map.serialize_entry("id", &edge.id.0.to_string())?;
                map.serialize_entry("type", &edge.ty)?;
                map.serialize_entry("src", &edge.src.0.to_string())?;
                map.serialize_entry("dst", &edge.dst.0.to_string())?;
                map.serialize_entry("props", &CanonicalMap(&edge.props))?;
                map.end()
            }
            EntityPayload::Path(path) => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("db", &uuid_string(path.db))?;
                map.serialize_entry("nodes", &id_strings(path.nodes.iter().map(|n| n.0)))?;
                map.serialize_entry("edges", &id_strings(path.edges.iter().map(|e| e.0)))?;
                map.end()
            }
        }
    }
}

pub(crate) fn uuid_string(db: DatabaseId) -> String {
    format!("{:032x}", db.0)
}

fn id_strings(ids: impl Iterator<Item = u64>) -> Vec<String> {
    ids.map(|id| id.to_string()).collect()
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

pub(crate) fn exceptional_float(f: f64) -> Option<&'static str> {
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

pub(crate) fn is_js_safe(n: i64) -> bool {
    n.unsigned_abs() <= MAX_SAFE_INTEGER
}

/// One JSON level. Containers hold their children as raw spans borrowed from the parsed text, so
/// a parse never recurses into a child and serde_json's recursion limit never sees the cell depth.
pub(crate) enum RawJson<'a> {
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
/// Any serde_json deserializer that can hand over a raw span works (`from_str`, `from_slice`,
/// `from_reader` and `from_value` all do). Buffering serde constructs cannot: an internally tagged
/// enum (`#[serde(tag = ...)]`), `untagged` or `flatten` routes through serde's `Content`, which
/// cannot supply a raw span, so `WireCell` must never sit under one.
impl<'de> Deserialize<'de> for WireCell {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let span = Box::<RawValue>::deserialize(deserializer)?;
        decode_root(span.get()).map_err(|e| de::Error::custom(serde_message(e)))
    }
}

pub(crate) fn decode_root(text: &str) -> Result<WireCell, WireError> {
    // Raw-span preflight: every nested span lies inside this one, and nothing is parsed or
    // allocated from it yet.
    if text.len() > MAX_VALUE_BYTES {
        return Err(WireError::ValueTooLarge);
    }
    decode_cell(text, 0)
}

/// One request parameter. A list or map may take `max_bytes`, never less than `MAX_VALUE_BYTES`;
/// `decode_cell` holds everything else, at the top or inside, to `MAX_VALUE_BYTES`.
pub(crate) fn decode_parameter(text: &str, max_bytes: usize) -> Result<WireCell, WireError> {
    if text.len() > max_bytes.max(MAX_VALUE_BYTES) {
        return Err(WireError::ValueTooLarge);
    }
    decode_cell(text, 0)
}

pub(crate) fn parse_level(text: &str) -> Result<RawJson<'_>, WireError> {
    serde_json::from_str(text).map_err(wire_error)
}

pub(crate) fn decode_cell(text: &str, depth: usize) -> Result<WireCell, WireError> {
    // Only a list or an object may be longer, and an envelope's own check follows its tag. This
    // comes before `parse_level`, which copies a text.
    if text.len() > MAX_VALUE_BYTES && !text.starts_with(['[', '{']) {
        return Err(WireError::ValueTooLarge);
    }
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
            .map(|child| decode_cell(child.get(), deeper(depth)?))
            .collect::<Result<_, _>>()
            .map(WireCell::List),
        RawJson::Object(members) if members.contains_key(TAG_KEY) => {
            decode_envelope(&members, depth, text.len())
        }
        RawJson::Object(members) => {
            if members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
                return Err(WireError::MapEscapeRequired);
            }
            decode_members(&members, depth).map(WireCell::Map)
        }
    }
}

/// The values of a map at `depth`, each one level deeper.
fn decode_members(
    members: &BTreeMap<String, &RawValue>,
    depth: usize,
) -> Result<BTreeMap<String, WireCell>, WireError> {
    members
        .iter()
        .map(|(key, child)| {
            check_encoded_size(key)?;
            Ok((key.clone(), decode_cell(child.get(), deeper(depth)?)?))
        })
        .collect()
}

fn decode_envelope(
    members: &BTreeMap<String, &RawValue>,
    depth: usize,
    encoded_len: usize,
) -> Result<WireCell, WireError> {
    // Over one value's limit only the escape of a map is taken. Anything else is refused on its raw
    // text, before a tag or a payload is copied.
    let long = encoded_len > MAX_VALUE_BYTES;
    let (Some(tag), Some(payload), 2) = (
        members.get(TAG_KEY),
        members.get(PAYLOAD_KEY),
        members.len(),
    ) else {
        return Err(if long {
            WireError::ValueTooLarge
        } else {
            WireError::InvalidEnvelope
        });
    };
    if tag.get().len() > MAX_VALUE_BYTES || (long && !tag.get().starts_with('"')) {
        return Err(WireError::ValueTooLarge);
    }
    let RawJson::Str(tag) = parse_level(tag.get())? else {
        return Err(WireError::InvalidEnvelope);
    };
    if long && (tag != "map" || !payload.get().starts_with('{')) {
        return Err(WireError::ValueTooLarge);
    }
    // Checked before the payload is parsed, so an unknown tag wins over any payload fault.
    let decode: fn(RawJson<'_>, usize) -> Result<WireCell, WireError> = match tag.as_str() {
        "int" => |payload, _| decode_tagged_int(payload),
        "f64" => |payload, _| decode_tagged_float(payload),
        "bytes" => |payload, _| decode_tagged_bytes(payload),
        "map" => decode_map_escape,
        "node" => decode_node,
        "edge" => decode_edge,
        "path" => |payload, _| decode_path(payload),
        _ => return Err(WireError::UnknownTag),
    };
    decode(parse_level(payload.get())?, depth)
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

fn decode_map_escape(payload: RawJson<'_>, depth: usize) -> Result<WireCell, WireError> {
    let RawJson::Object(members) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    // A map without a reserved key is canonically native, so escaping it is non-canonical.
    if !members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
        return Err(WireError::InvalidEnvelope);
    }
    decode_members(&members, depth).map(WireCell::Map)
}

fn decode_node(payload: RawJson<'_>, depth: usize) -> Result<WireCell, WireError> {
    let [db, id, labels, props] = entity_members(payload, NODE_MEMBERS)?;
    Ok(WireCell::Node(WireNode {
        db: decode_uuid(db)?,
        id: NodeId(decode_id(id)?),
        labels: decode_array(labels, decode_string)?,
        props: decode_props(props, depth)?,
    }))
}

fn decode_edge(payload: RawJson<'_>, depth: usize) -> Result<WireCell, WireError> {
    let [db, id, ty, src, dst, props] = entity_members(payload, EDGE_MEMBERS)?;
    Ok(WireCell::Edge(WireEdge {
        db: decode_uuid(db)?,
        id: EdgeId(decode_id(id)?),
        ty: decode_string(ty)?,
        src: NodeId(decode_id(src)?),
        dst: NodeId(decode_id(dst)?),
        props: decode_props(props, depth)?,
    }))
}

fn decode_path(payload: RawJson<'_>) -> Result<WireCell, WireError> {
    let [db, nodes, edges] = entity_members(payload, PATH_MEMBERS)?;
    let path = WirePath {
        db: decode_uuid(db)?,
        nodes: decode_array(nodes, |id| decode_id(id).map(NodeId))?,
        edges: decode_array(edges, |id| decode_id(id).map(EdgeId))?,
    };
    check_path(&path)?;
    Ok(WireCell::Path(path))
}

/// The payload's member spans in `names` order; the payload must have exactly those members.
fn entity_members<'a, const N: usize>(
    payload: RawJson<'a>,
    names: [&str; N],
) -> Result<[&'a RawValue; N], WireError> {
    let RawJson::Object(members) = payload else {
        return Err(WireError::InvalidEnvelope);
    };
    if members.len() != N {
        return Err(WireError::InvalidEntity);
    }
    let spans = names
        .iter()
        .map(|name| members.get(*name).copied().ok_or(WireError::InvalidEntity))
        .collect::<Result<Vec<_>, _>>()?;
    <[&RawValue; N]>::try_from(spans).map_err(|_| WireError::InvalidEntity)
}

pub(crate) fn decode_string(span: &RawValue) -> Result<String, WireError> {
    match parse_level(span.get())? {
        RawJson::Str(s) => Ok(s),
        _ => Err(WireError::InvalidEntity),
    }
}

/// Lowercase 32-hex, no dashes.
pub(crate) fn decode_uuid(span: &RawValue) -> Result<DatabaseId, WireError> {
    let s = decode_string(span)?;
    let canonical = s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    match u128::from_str_radix(&s, 16) {
        Ok(db) if canonical => Ok(DatabaseId(db)),
        _ => Err(WireError::InvalidEntity),
    }
}

/// `0|[1-9][0-9]*` within `u64`.
pub(crate) fn decode_id(span: &RawValue) -> Result<u64, WireError> {
    let s = decode_string(span)?;
    match s.parse::<u64>() {
        // The round-trip comparison rejects `+` and leading zeros, which `parse` accepts.
        Ok(id) if id.to_string() == s => Ok(id),
        _ => Err(WireError::InvalidEntity),
    }
}

pub(crate) fn decode_array<T>(
    span: &RawValue,
    decode: impl Fn(&RawValue) -> Result<T, WireError>,
) -> Result<Vec<T>, WireError> {
    match parse_level(span.get())? {
        RawJson::Array(children) => children.into_iter().map(decode).collect(),
        _ => Err(WireError::InvalidEntity),
    }
}

/// `props` keys are taken literally: it is a fixed payload member, not a cell map.
fn decode_props(span: &RawValue, depth: usize) -> Result<BTreeMap<String, WireCell>, WireError> {
    match parse_level(span.get())? {
        RawJson::Object(members) => decode_members(&members, depth),
        _ => Err(WireError::InvalidEntity),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use serde::de::Expected;

    use super::{ByteBudget, RawJsonVisitor};

    #[test]
    fn byte_budget_counts_writes_and_flushes_as_a_no_op() {
        let mut budget = ByteBudget { used: 0, limit: 3 };
        assert_eq!(budget.write(b"abc").ok(), Some(3));
        assert!(budget.flush().is_ok());
        assert!(budget.write(b"d").is_err());
        assert!(budget.flush().is_ok());
    }

    #[test]
    fn raw_json_visitor_names_its_expectation() {
        assert_eq!(
            (&RawJsonVisitor as &dyn Expected).to_string(),
            "a JSON value"
        );
    }
}
