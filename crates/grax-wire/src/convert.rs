//! Conversions between grax-core values and the wire model: result cells, statement outcomes and
//! failures out, request parameters in, and plan documents out.

use std::collections::{BTreeMap, HashMap};

use grax_core::{
    LabelId, PropKeyId, PropMap, PublicPlanDocument, PublicPlanNode, RelTypeId, ResultCell,
    StatementFailure, StatementOutcome, Value,
};

use crate::{
    WireCell, WireEdge, WireError, WireErrorCode, WireErrorResponse, WireIndexJobState, WireNode,
    WirePath, WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile, WireResponse,
    WireResponseBody, WireStats, WireVersion,
};

/// Resolves catalog ids to the names JSON entities carry. A miss is
/// [`WireError::UnresolvedName`] with kind `"label"`, `"relationship type"` or `"property key"`.
pub trait EntityNameResolver {
    fn label(&self, id: LabelId) -> Result<&str, WireError>;
    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError>;
    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError>;
}

/// Converts one result cell, returning the first resolver error unchanged. Nesting depth and path
/// counts are checked lazily, by [`WireCell::validate`] and encoding, not here
/// (`grax-cli/src/presentation.rs:180-186`).
pub fn convert_value<R: EntityNameResolver + ?Sized>(
    cell: &ResultCell,
    names: &R,
) -> Result<WireCell, WireError> {
    match cell {
        ResultCell::Value(value) => Ok(value_to_cell(value)),
        ResultCell::Node(node) => Ok(WireCell::Node(WireNode {
            db: node.db,
            id: node.id,
            labels: node
                .labels
                .iter()
                .map(|label| names.label(*label).map(str::to_owned))
                .collect::<Result<_, _>>()?,
            props: convert_props(&node.props, names)?,
        })),
        ResultCell::Edge(edge) => Ok(WireCell::Edge(WireEdge {
            db: edge.db,
            id: edge.id,
            ty: names.reltype(edge.ty)?.to_owned(),
            src: edge.src,
            dst: edge.dst,
            props: convert_props(&edge.props, names)?,
        })),
        ResultCell::Path(path) => Ok(WireCell::Path(WirePath {
            db: path.db,
            nodes: path.nodes.clone(),
            edges: path.edges.clone(),
        })),
        ResultCell::List(items) => items
            .iter()
            .map(|item| convert_value(item, names))
            .collect::<Result<_, _>>()
            .map(WireCell::List),
        ResultCell::Map(map) => map
            .iter()
            .map(|(key, value)| Ok((key.clone(), convert_value(value, names)?)))
            .collect::<Result<_, _>>()
            .map(WireCell::Map),
    }
}

/// Converts a successful statement outcome into a current-version response with no handle or
/// deadline; the caller sets both. A plan's depth is checked by encoding, not here.
pub fn convert_outcome<R: EntityNameResolver + ?Sized>(
    outcome: StatementOutcome,
    names: &R,
) -> Result<WireResponse, WireError> {
    let body = match outcome {
        StatementOutcome::Rows { columns, rows } => {
            let (rows, stats) = convert_rows(&rows, names)?;
            WireResponseBody::Rows {
                columns,
                rows,
                stats,
            }
        }
        StatementOutcome::Write { columns, rows } => {
            let (rows, stats) = convert_rows(&rows, names)?;
            WireResponseBody::Write {
                columns,
                rows,
                stats,
            }
        }
        StatementOutcome::Plan { plan } => WireResponseBody::Plan {
            plan: WirePlanDocument::from(plan),
        },
        StatementOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } => WireResponseBody::Ddl {
            job_id,
            index_id,
            generation,
            state: WireIndexJobState::from(state),
        },
    };
    Ok(WireResponse {
        format_version: WireVersion::CURRENT,
        handle: None,
        effective_deadline: None,
        body,
    })
}

fn convert_rows<R: EntityNameResolver + ?Sized>(
    rows: &[Vec<ResultCell>],
    names: &R,
) -> Result<(Vec<Vec<WireCell>>, WireStats), WireError> {
    let rows = rows
        .iter()
        .map(|row| row.iter().map(|cell| convert_value(cell, names)).collect())
        .collect::<Result<Vec<Vec<WireCell>>, WireError>>()?;
    let stats = WireStats {
        rows_returned: rows.len() as u64,
    };
    Ok((rows, stats))
}

/// Converts a statement failure into a current-version error response. Infallible: an over-deep
/// partial plan is carried and fails only when encoded, so the caller can drop it and keep the code
/// (`grax-server/src/http.rs:1546-1555`).
pub fn convert_failure(failure: &StatementFailure) -> WireErrorResponse {
    WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::from(failure.code),
        message: failure.public_message().to_owned(),
        partial_plan: failure.partial_plan.clone().map(WirePlanDocument::from),
    }
}

/// Two keys resolving to one name would otherwise drop a property silently.
fn convert_props<R: EntityNameResolver + ?Sized>(
    props: &PropMap,
    names: &R,
) -> Result<BTreeMap<String, WireCell>, WireError> {
    let mut converted = BTreeMap::new();
    for (key, value) in props {
        if converted
            .insert(names.propkey(*key)?.to_owned(), value_to_cell(value))
            .is_some()
        {
            return Err(WireError::InvalidEntity);
        }
    }
    Ok(converted)
}

fn value_to_cell(value: &Value) -> WireCell {
    match value {
        Value::Null => WireCell::Null,
        Value::Bool(b) => WireCell::Bool(*b),
        Value::Int(n) => WireCell::Int(*n),
        Value::Float(f) => WireCell::Float(*f),
        Value::Str(s) => WireCell::Str(s.clone()),
        Value::Bytes(bytes) => WireCell::Bytes(bytes.clone()),
        Value::List(items) => WireCell::List(items.iter().map(value_to_cell).collect()),
        Value::Map(map) => WireCell::Map(
            map.iter()
                .map(|(key, value)| (key.clone(), value_to_cell(value)))
                .collect(),
        ),
    }
}

/// Converts request parameters. `Value` has no entity variant, so an entity at any depth is
/// `InvalidEntity` (`spec/wire-format.md:71-73`).
pub fn convert_wire_params(
    params: &BTreeMap<String, WireCell>,
) -> Result<HashMap<String, Value>, WireError> {
    params
        .iter()
        .map(|(name, cell)| Ok((name.clone(), cell_to_value(cell)?)))
        .collect()
}

fn cell_to_value(cell: &WireCell) -> Result<Value, WireError> {
    match cell {
        WireCell::Null => Ok(Value::Null),
        WireCell::Bool(b) => Ok(Value::Bool(*b)),
        WireCell::Int(n) => Ok(Value::Int(*n)),
        WireCell::Float(f) => Ok(Value::Float(*f)),
        WireCell::Str(s) => Ok(Value::Str(s.clone())),
        WireCell::Bytes(bytes) => Ok(Value::Bytes(bytes.clone())),
        WireCell::List(items) => {
            // Sized up front: collecting through `Result` loses the length and can leave a list
            // with twice the capacity it needs, held as long as the statement is.
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(cell_to_value(item)?);
            }
            Ok(Value::List(values))
        }
        WireCell::Map(map) => map
            .iter()
            .map(|(key, value)| Ok((key.clone(), cell_to_value(value)?)))
            .collect::<Result<_, _>>()
            .map(Value::Map),
        WireCell::Node(_) | WireCell::Edge(_) | WireCell::Path(_) => Err(WireError::InvalidEntity),
    }
}

impl From<PublicPlanDocument> for WirePlanDocument {
    fn from(plan: PublicPlanDocument) -> Self {
        WirePlanDocument {
            segments: plan.segments.into_iter().map(plan_node).collect(),
        }
    }
}

fn plan_node(node: PublicPlanNode) -> WirePlanNode {
    WirePlanNode {
        id: node.id,
        name: node.name,
        args: node
            .args
            .into_iter()
            .map(|arg| WirePlanArg {
                name: arg.name,
                value: arg.value,
            })
            .collect(),
        children: node.children.into_iter().map(plan_node).collect(),
        profile: node.profile.map(|profile| WirePlanProfile {
            rows: profile.rows,
            work: profile.work,
            time_coarse: profile.time_coarse.as_nanos().to_string(),
        }),
    }
}
