//! What the rows of nodes and of relationships share.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use grax_core::{LabelId, PropKeyId, ResultCell, Value};
use grax_wire::{convert_value, EntityNameResolver, WireCell, WireError, MAX_VALUE_BYTES};

use super::names::MAX_NAME_BYTES;
use super::{LoadError, Names};
use crate::source::{CELL_BYTES, ROW_BYTES};
use crate::{Error, Piece, Reason};

// What a piece is cut by covers what is kept for each of its lines and cells.
const _: () = assert!(size_of::<(usize, Value)>() + size_of::<usize>() <= CELL_BYTES);
const _: () = assert!(size_of::<(usize, Value)>() + size_of::<usize>() + 88 <= ROW_BYTES);

/// What an import refuses to go over.
#[derive(Clone, Copy)]
pub(super) struct Limits {
    /// What all names may still take, in bytes.
    pub(super) names: usize,
    /// The largest node or relationship, as stored and as an answer carries it.
    pub(super) record: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            names: MAX_NAME_BYTES,
            record: MAX_VALUE_BYTES,
        }
    }
}

/// Gives `buffer`, which is empty, room for `wanted` items and no more.
pub(super) fn sized<T>(buffer: &mut Vec<T>, wanted: usize) {
    buffer.shrink_to(wanted);
    buffer.reserve_exact(wanted);
}

/// The ids of a piece's names.
pub(super) struct Ids {
    /// Of the labels or types, by place.
    pub(super) names: Vec<u32>,
    /// By the header's property number.
    pub(super) keys: Vec<PropKeyId>,
    /// The line whose names did not fit, and why; the ids of the rows before it are all there.
    pub(super) refused: Option<(u64, Reason)>,
}

impl Ids {
    /// Whether every name of the row at `line` has its id.
    pub(super) fn fits(&self, line: u64) -> bool {
        self.refused.as_ref().is_none_or(|(end, _)| line < *end)
    }
}

/// The names one piece uses, each with the line of its first use.
#[derive(Default)]
pub(super) struct PieceNames {
    /// The labels or types in the order of first use.
    names: Vec<(String, u64)>,
    places: HashMap<String, usize>,
    /// The header's properties that the piece stores, in the order of first use.
    used: Vec<(usize, u64)>,
    seen: Vec<bool>,
}

impl PieceNames {
    pub(super) fn clear(&mut self, properties: usize) {
        self.names.clear();
        self.places.clear();
        self.used.clear();
        self.seen.clear();
        self.seen.resize(properties, false);
    }

    /// The place of the label or type `name` among those of the piece.
    pub(super) fn name(&mut self, name: &str, line: u64) -> usize {
        if let Some(&place) = self.places.get(name) {
            return place;
        }
        let place = self.names.len();
        self.names.push((name.to_owned(), line));
        self.places.insert(name.to_owned(), place);
        place
    }

    pub(super) fn get(&self, place: usize) -> &str {
        &self.names[place].0
    }

    pub(super) fn property(&mut self, property: usize, line: u64) {
        if !std::mem::replace(&mut self.seen[property], true) {
            self.used.push((property, line));
        }
    }

    /// The number of labels or types.
    pub(super) fn len(&self) -> usize {
        self.names.len()
    }

    /// The bytes held on to, roughly.
    pub(super) fn held(&self) -> usize {
        // Each name is held twice, in the list and as a key.
        let text: usize = self.names.iter().map(|(name, _)| 2 * name.len()).sum();
        text + self.names.capacity() * size_of::<(String, u64)>()
            + self.places.capacity() * size_of::<(String, usize)>()
    }

    /// Gives the piece's names their ids, row by row, so that where the room for names ends
    /// does not depend on the pieces.
    pub(super) fn settle(
        &self,
        header: &[String],
        names: &mut Names,
        prop_keys: &mut Names,
        room: &mut usize,
    ) -> Ids {
        let mut ids = Ids {
            names: Vec::with_capacity(self.names.len()),
            keys: vec![PropKeyId(0); header.len()],
            refused: None,
        };
        let mut used = self.used.iter().peekable();
        let mut new_names = self.names.iter().peekable();
        while ids.refused.is_none() {
            let name_line = new_names.peek().map(|(_, line)| *line);
            let key_line = used.peek().map(|(_, line)| *line);
            let name_next = match (name_line, key_line) {
                (None, None) => break,
                (name, key) => name.is_some_and(|name| key.is_none_or(|key| name <= key)),
            };
            if name_next {
                if let Some((name, line)) = new_names.next() {
                    match names.id(name, room) {
                        Ok(id) => ids.names.push(id),
                        Err(reason) => ids.refused = Some((*line, reason)),
                    }
                }
            } else if let Some(&(property, line)) = used.next() {
                match prop_keys.id(&header[property], room) {
                    Ok(id) => ids.keys[property] = PropKeyId(id),
                    Err(reason) => ids.refused = Some((line, reason)),
                }
            }
        }
        ids
    }
}

/// The refusal of the row at `line` of `piece`.
pub(super) fn refusal(piece: &Piece, line: u64, reason: Reason) -> LoadError {
    refusal_in(piece, line, None, reason)
}

/// The same, naming the column.
pub(super) fn refusal_in(
    piece: &Piece,
    line: u64,
    column: Option<&str>,
    reason: Reason,
) -> LoadError {
    LoadError::from(Error {
        file: piece
            .path()
            .map_or_else(|| Path::new("").into(), Arc::clone),
        file_index: piece.file_index(),
        line,
        column: column.map(str::to_owned),
        reason,
    })
}

/// Whether a row may be more than one record or answer value may be. `name_bytes` is no less
/// than its labels or type take in an answer.
pub(super) fn may_be_too_large(
    limit: usize,
    name_bytes: usize,
    header: &[String],
    props: &[(usize, Value)],
) -> bool {
    let prop_bytes = props
        .iter()
        .map(|(p, value)| 6 * header[*p].len() + 4 + at_most(value));
    256 + name_bytes + prop_bytes.sum::<usize>() > limit
}

/// The properties of a row as an answer carries them.
pub(super) fn wire_props(
    header: &[String],
    props: &[(usize, Value)],
) -> BTreeMap<String, WireCell> {
    props
        .iter()
        .filter_map(|(p, value)| {
            let value = ResultCell::Value(value.clone());
            let cell = convert_value(&value, &NoNames).ok()?;
            Some((header[*p].clone(), cell))
        })
        .collect()
}

/// No less than the bytes of `value` in an answer: a byte of text takes six at most.
fn at_most(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) => 8,
        Value::Int(_) | Value::Float(_) => 64,
        Value::Str(text) => 6 * text.len() + 2,
        Value::Bytes(bytes) => 2 * bytes.len() + 64,
        Value::List(items) => 2 + items.iter().map(|item| at_most(item) + 1).sum::<usize>(),
        Value::Map(map) => {
            let entry = |(key, item): (&String, &Value)| 6 * key.len() + 4 + at_most(item);
            64 + map.iter().map(entry).sum::<usize>()
        }
    }
}

/// A plain value names nothing.
struct NoNames;

impl EntityNameResolver for NoNames {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }

    fn reltype(&self, _: grax_core::RelTypeId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }
}
