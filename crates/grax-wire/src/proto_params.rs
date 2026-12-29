//! A `RunRequest`'s parameters converted straight to [`Value`], with no wire cell tree between.
//!
//! The values and errors are those of [`run_request_params`](crate::proto::run_request_params)
//! followed by [`crate::convert_wire_params`].

use std::collections::{BTreeMap, HashMap};

use grax_core::Value;

use crate::proto::{self, check_parameter, database_id, value::Kind};
use crate::{WireError, MAX_PARAMETER_BYTES};

/// The named parameters of a `RunRequest` as the engine takes them. Their texts and byte values
/// are moved, not copied.
pub fn run_request_values(
    parameters: Vec<proto::Parameter>,
) -> Result<HashMap<String, Value>, WireError> {
    run_request_values_with_limit(parameters, MAX_PARAMETER_BYTES)
}

/// [`run_request_values`] with another size limit for a list or map parameter; a limit below
/// [`MAX_VALUE_BYTES`](crate::MAX_VALUE_BYTES) acts as that.
pub fn run_request_values_with_limit(
    parameters: Vec<proto::Parameter>,
    max_parameter_bytes: usize,
) -> Result<HashMap<String, Value>, WireError> {
    let mut params = HashMap::new();
    // An entity is refused only after every parameter has passed its other checks.
    let mut entity = false;
    for parameter in parameters {
        let value = parameter.value.ok_or(WireError::InvalidEnvelope)?;
        check_parameter(&value, max_parameter_bytes)?;
        let value = convert(value, &mut entity)?;
        if params.insert(exact(parameter.name), value).is_some() {
            return Err(WireError::DuplicateKey);
        }
    }
    if entity {
        Err(WireError::InvalidEntity)
    } else {
        Ok(params)
    }
}

/// The decoder of a request gives a short text more room than it needs, and what a parameter holds
/// is charged by its room.
fn exact(mut text: String) -> String {
    text.shrink_to_fit();
    text
}

/// An entity is checked, noted in `entity` and stood for by a null.
fn convert(value: proto::Value, entity: &mut bool) -> Result<Value, WireError> {
    Ok(match value.kind.ok_or(WireError::InvalidEnvelope)? {
        Kind::NullValue(_) => Value::Null,
        Kind::BoolValue(b) => Value::Bool(b),
        Kind::IntValue(n) => Value::Int(n),
        Kind::DoubleValue(f) => Value::Float(f),
        Kind::StringValue(s) => Value::Str(exact(s)),
        Kind::BytesValue(mut bytes) => {
            bytes.shrink_to_fit();
            Value::Bytes(bytes)
        }
        Kind::ListValue(list) => {
            let mut items = Vec::with_capacity(list.values.len());
            for item in list.values {
                items.push(convert(item, entity)?);
            }
            Value::List(items)
        }
        Kind::MapValue(map) => Value::Map(convert_entries(map.entries, entity)?),
        Kind::Node(node) => {
            database_id(&node.db)?;
            convert_entries(node.properties, entity)?;
            *entity = true;
            Value::Null
        }
        Kind::Edge(edge) => {
            database_id(&edge.db)?;
            convert_entries(edge.properties, entity)?;
            *entity = true;
            Value::Null
        }
        Kind::Path(path) => {
            if path.edges.len() + 1 != path.nodes.len() {
                return Err(WireError::InvalidEntity);
            }
            database_id(&path.db)?;
            *entity = true;
            Value::Null
        }
    })
}

/// Entries in any order; a repeated key or an absent value is rejected.
fn convert_entries(
    entries: Vec<proto::MapEntry>,
    entity: &mut bool,
) -> Result<BTreeMap<String, Value>, WireError> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let value = entry.value.ok_or(WireError::InvalidEnvelope)?;
        if map
            .insert(exact(entry.key), convert(value, entity)?)
            .is_some()
        {
            return Err(WireError::DuplicateKey);
        }
    }
    // Inserting one entry at a time leaves nodes partly empty, and each is allocated whole. A map of
    // more than one node is rebuilt from a whole iterator, which leaves its nodes nearly full (those
    // at the right edge may hold less).
    Ok(if map.len() > 11 {
        map.into_iter().collect()
    } else {
        map
    })
}
