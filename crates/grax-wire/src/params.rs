//! Request parameters decoded from JSON straight to [`Value`], with no wire cell tree between.
//!
//! The accepted text, the values and every error are those of [`crate::decode_request`] followed
//! by [`crate::convert_wire_params`], so the walk has the shape of `cell`'s decoder: one object
//! level is read before any of its members, members are taken in key order, and whatever is not a
//! list, a map or an entity is handed to that decoder. One pass records where every list and object
//! ends, so that stepping over one costs nothing however deep the text is.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};

use grax_core::Value;
use serde_json::value::RawValue;

use crate::cell::{
    check_encoded_size, decode_array, decode_cell, decode_id, decode_string, decode_uuid, deeper,
    parse_level, RawJson, EDGE_MEMBERS, NODE_MEMBERS, PAYLOAD_KEY, RESERVED_PREFIX, TAG_KEY,
};
use crate::codec::{request_head, wire_error};
use crate::{
    WireCell, WireError, WireExecutionMode, WireFramingPreference, WireQueryHandle,
    WireRequestedDeadline, MAX_PARAMETER_BYTES, MAX_VALUE_BYTES,
};

/// A query request with its parameters as the engine takes them.
#[derive(Clone, Debug)]
pub struct DecodedRequest {
    pub query_handle: WireQueryHandle,
    pub requested_deadline: Option<WireRequestedDeadline>,
    pub statement: String,
    /// `Err` when every parameter is well formed but one holds an entity, which no [`Value`] can:
    /// the caller reports it where it would report a failed conversion.
    pub params: Result<HashMap<String, Value>, WireError>,
    pub mode: WireExecutionMode,
    pub framing: WireFramingPreference,
}

/// [`crate::decode_request`] with the parameters already converted.
///
/// The one difference from the two-step decoding: parameters of more than 4 GiB of text are
/// refused as too large ([`WireError::ValueTooLarge`]).
pub fn decode_query_request(bytes: &[u8]) -> Result<DecodedRequest, WireError> {
    decode_query_request_with_limit(bytes, MAX_PARAMETER_BYTES)
}

/// [`decode_query_request`] with another size limit for a list or map parameter; a limit below
/// [`MAX_VALUE_BYTES`] acts as that. Whatever the limit, parameters of more than 4 GiB of text are
/// refused as too large.
pub fn decode_query_request_with_limit(
    bytes: &[u8],
    max_parameter_bytes: usize,
) -> Result<DecodedRequest, WireError> {
    let head = request_head(bytes)?;
    let params = decode_params(head.params, max_parameter_bytes)?;
    Ok(DecodedRequest {
        query_handle: head.query_handle,
        requested_deadline: head.requested_deadline,
        statement: head.statement,
        params,
        mode: head.mode,
        framing: head.framing,
    })
}

type Params = Result<HashMap<String, Value>, WireError>;

/// `text` is the raw `params` member of a document that has already parsed as a whole.
fn decode_params(text: &str, max_bytes: usize) -> Result<Params, WireError> {
    if !text.starts_with('{') {
        parse_level(text)?;
        return Err(WireError::Codec("params must be an object".to_owned()));
    }
    let document = Document::new(text)?;
    let members = document.members(Span {
        start: 0,
        end: text.len(),
        container: 0,
    })?;
    let mut params = HashMap::with_capacity(members.len());
    for (name, span) in members {
        if span.end - span.start > max_bytes.max(MAX_VALUE_BYTES) {
            return Err(WireError::ValueTooLarge);
        }
        params.insert(name, document.cell(span, 0)?);
    }
    Ok(if document.entity.get() {
        Err(WireError::InvalidEntity)
    } else {
        Ok(params)
    })
}

/// A list or object of the text, in the order of their opening brackets.
struct Container {
    /// The offset past its closing bracket.
    end: u32,
    /// The index of the first container that opens after it has closed.
    next: u32,
    /// Its elements, or its members.
    items: u32,
}

/// One token of the text: a scalar, a key, or a whole list or object.
#[derive(Clone, Copy)]
struct Span {
    start: usize,
    end: usize,
    /// The index in [`Document::containers`], when this is a list or object.
    container: usize,
}

struct Document<'a> {
    text: &'a str,
    containers: Vec<Container>,
    /// Set once an entity has been checked: it is refused only after everything else has passed.
    entity: Cell<bool>,
}

impl<'a> Document<'a> {
    /// `text` must be well-formed JSON.
    fn new(text: &'a str) -> Result<Self, WireError> {
        // Offsets and counts are kept in 32 bits.
        if u32::try_from(text.len()).is_err() {
            return Err(WireError::ValueTooLarge);
        }
        let bytes = text.as_bytes();
        let mut containers: Vec<Container> = Vec::new();
        let mut open: Vec<usize> = Vec::new();
        let mut at = 0;
        while let Some(&byte) = bytes.get(at) {
            match byte {
                b',' => {
                    if let Some(&top) = open.last() {
                        containers[top].items += 1;
                    }
                }
                b']' | b'}' => {
                    if let Some(closed) = open.pop() {
                        let next = containers.len() as u32;
                        let container = &mut containers[closed];
                        container.end = at as u32 + 1;
                        container.next = next;
                    }
                }
                b':' | b' ' | b'\t' | b'\n' | b'\r' => {}
                _ => {
                    // Anything else is content, so what holds it is not empty.
                    if let Some(&top) = open.last() {
                        containers[top].items = containers[top].items.max(1);
                    }
                    if matches!(byte, b'[' | b'{') {
                        open.push(containers.len());
                        containers.push(Container {
                            end: 0,
                            next: 0,
                            items: 0,
                        });
                    } else if byte == b'"' {
                        at = string_end(bytes, at);
                        continue;
                    }
                }
            }
            at += 1;
        }
        Ok(Document {
            text,
            containers,
            entity: Cell::new(false),
        })
    }

    fn str(&self, span: Span) -> &'a str {
        &self.text[span.start..span.end]
    }

    /// The tokens directly inside a list or object; an object's are keys and values in turn.
    fn tokens(&self, span: Span) -> Tokens<'_, 'a> {
        Tokens {
            document: self,
            at: span.start + 1,
            last: span.end - 1,
            container: span.container + 1,
        }
    }

    /// One object level: the counterpart of `parse_level` on an object.
    fn members(&self, span: Span) -> Result<BTreeMap<String, Span>, WireError> {
        let mut members = BTreeMap::new();
        let mut tokens = self.tokens(span);
        while let (Some(key), Some(value)) = (tokens.next(), tokens.next()) {
            let Ok(key) = serde_json::from_str::<String>(self.str(key)) else {
                // The error names its position within the level, so the level is parsed for it.
                return Err(parse_level(self.str(span))
                    .err()
                    .unwrap_or(WireError::InvalidEnvelope));
            };
            if members.insert(key, value).is_some() {
                return Err(WireError::DuplicateKey);
            }
        }
        Ok(members)
    }

    /// The value of the cell at `depth`.
    fn cell(&self, span: Span, depth: usize) -> Result<Value, WireError> {
        match self.text.as_bytes()[span.start] {
            b'[' => {
                let mut items = Vec::with_capacity(self.containers[span.container].items as usize);
                for child in self.tokens(span) {
                    items.push(self.cell(child, deeper(depth)?)?);
                }
                Ok(Value::List(items))
            }
            b'{' => {
                let members = self.members(span)?;
                if members.contains_key(TAG_KEY) {
                    return self.envelope(span, &members, depth);
                }
                if members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
                    return Err(WireError::MapEscapeRequired);
                }
                self.map(members, depth)
            }
            _ => value_of(decode_cell(self.str(span), depth)?),
        }
    }

    /// A map at `depth`, built in key order from a whole iterator, so that its nodes are nearly
    /// full (those at the right edge may hold less), as few as its charge counts on.
    fn map(&self, members: BTreeMap<String, Span>, depth: usize) -> Result<Value, WireError> {
        let mut entries = Vec::with_capacity(members.len());
        for (key, child) in members {
            check_encoded_size(&key)?;
            entries.push((key, self.cell(child, deeper(depth)?)?));
        }
        Ok(Value::Map(entries.into_iter().collect()))
    }

    /// The counterpart of `cell::decode_envelope`, for the envelopes that hold cells. Every other
    /// one, and every faulty tag, is that decoder's.
    fn envelope(
        &self,
        span: Span,
        members: &BTreeMap<String, Span>,
        depth: usize,
    ) -> Result<Value, WireError> {
        let text = self.str(span);
        let long = text.len() > MAX_VALUE_BYTES;
        let (Some(&tag), Some(&payload), 2) = (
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
        let tag = self.str(tag);
        if tag.len() > MAX_VALUE_BYTES || (long && !tag.starts_with('"')) {
            return Err(WireError::ValueTooLarge);
        }
        let tag = match tag.starts_with('"').then(|| parse_level(tag)).transpose()? {
            Some(RawJson::Str(tag)) => tag,
            _ => return value_of(decode_cell(text, depth)?),
        };
        if !matches!(tag.as_str(), "map" | "node" | "edge") {
            if tag == "path" {
                // Only ids: checked as it stands and, like every entity, refused at the end.
                decode_cell(text, depth)?;
                return Ok(self.entity());
            }
            return value_of(decode_cell(text, depth)?);
        }
        if long && (tag != "map" || !self.str(payload).starts_with('{')) {
            return Err(WireError::ValueTooLarge);
        }
        if !self.str(payload).starts_with('{') {
            parse_level(self.str(payload))?;
            return Err(WireError::InvalidEnvelope);
        }
        match tag.as_str() {
            "map" => {
                let members = self.members(payload)?;
                if !members.keys().any(|k| k.starts_with(RESERVED_PREFIX)) {
                    return Err(WireError::InvalidEnvelope);
                }
                self.map(members, depth)
            }
            "node" => {
                let [db, id, labels, props] = self.entity_members(payload, NODE_MEMBERS)?;
                decode_uuid(self.raw(db)?)?;
                decode_id(self.raw(id)?)?;
                decode_array(self.raw(labels)?, decode_string)?;
                self.props(props, depth)?;
                Ok(self.entity())
            }
            _ => {
                let [db, id, ty, src, dst, props] = self.entity_members(payload, EDGE_MEMBERS)?;
                decode_uuid(self.raw(db)?)?;
                decode_id(self.raw(id)?)?;
                decode_string(self.raw(ty)?)?;
                decode_id(self.raw(src)?)?;
                decode_id(self.raw(dst)?)?;
                self.props(props, depth)?;
                Ok(self.entity())
            }
        }
    }

    /// Notes an entity and gives what stands for it until the whole text has been checked.
    fn entity(&self) -> Value {
        self.entity.set(true);
        Value::Null
    }

    fn entity_members<const N: usize>(
        &self,
        payload: Span,
        names: [&str; N],
    ) -> Result<[Span; N], WireError> {
        let members = self.members(payload)?;
        if members.len() != N {
            return Err(WireError::InvalidEntity);
        }
        let mut spans = [payload; N];
        for (span, name) in spans.iter_mut().zip(names) {
            *span = *members.get(name).ok_or(WireError::InvalidEntity)?;
        }
        Ok(spans)
    }

    /// An entity's properties are cells, checked like any and then dropped.
    fn props(&self, span: Span, depth: usize) -> Result<(), WireError> {
        if !self.str(span).starts_with('{') {
            parse_level(self.str(span))?;
            return Err(WireError::InvalidEntity);
        }
        self.map(self.members(span)?, depth).map(drop)
    }

    fn raw(&self, span: Span) -> Result<&'a RawValue, WireError> {
        serde_json::from_str(self.str(span)).map_err(wire_error)
    }
}

struct Tokens<'d, 'a> {
    document: &'d Document<'a>,
    at: usize,
    /// The offset of the closing bracket.
    last: usize,
    /// The index of the next container to be met.
    container: usize,
}

impl Iterator for Tokens<'_, '_> {
    type Item = Span;

    fn next(&mut self) -> Option<Span> {
        let bytes = self.document.text.as_bytes();
        while self.at < self.last
            && matches!(bytes[self.at], b',' | b':' | b' ' | b'\t' | b'\n' | b'\r')
        {
            self.at += 1;
        }
        if self.at >= self.last {
            return None;
        }
        let start = self.at;
        let container = self.container;
        self.at = match bytes[start] {
            b'[' | b'{' => {
                let entry = &self.document.containers[container];
                self.container = entry.next as usize;
                entry.end as usize
            }
            b'"' => string_end(bytes, start),
            _ => bytes[start..self.last]
                .iter()
                .position(|b| matches!(b, b',' | b':' | b' ' | b'\t' | b'\n' | b'\r'))
                .map_or(self.last, |len| start + len),
        };
        Some(Span {
            start,
            end: self.at,
            container,
        })
    }
}

/// The offset past the closing quote of the string that opens at `start`.
fn string_end(bytes: &[u8], start: usize) -> usize {
    let mut at = start + 1;
    while let Some(&byte) = bytes.get(at) {
        match byte {
            b'"' => return at + 1,
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
    bytes.len()
}

/// The value of a cell that holds no other cell, taking its text or bytes over.
fn value_of(cell: WireCell) -> Result<Value, WireError> {
    match cell {
        WireCell::Null => Ok(Value::Null),
        WireCell::Bool(b) => Ok(Value::Bool(b)),
        WireCell::Int(n) => Ok(Value::Int(n)),
        WireCell::Float(f) => Ok(Value::Float(f)),
        WireCell::Str(s) => Ok(Value::Str(s)),
        WireCell::Bytes(mut bytes) => {
            // Base64 decoding reserves by the encoded length.
            bytes.shrink_to_fit();
            Ok(Value::Bytes(bytes))
        }
        WireCell::List(_)
        | WireCell::Map(_)
        | WireCell::Node(_)
        | WireCell::Edge(_)
        | WireCell::Path(_) => Err(WireError::InvalidEntity),
    }
}

#[cfg(test)]
mod tests {
    use super::Document;

    #[test]
    fn a_document_is_built_without_a_panic_or_a_loop_whether_or_not_its_text_is_well_formed() {
        // One well-formed text, then a comma or closing bracket with nothing open and strings
        // that do not end.
        for text in ["[1,2]", ",", "]", "}", "\"open", "[\"open", "\"\\"] {
            assert!(Document::new(text).is_ok(), "{text}");
        }
    }
}
