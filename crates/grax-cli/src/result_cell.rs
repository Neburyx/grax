//! Recursive rendering for an arbitrary [`grax::ResultCell`] — the crate's one seam that dispatches
//! every leaf and container variant to the already-landed renderer that owns its grammar, so callers
//! never need to match on result-cell shape themselves.

use grax::{ResultCell, Value};

use crate::{render_edge_from_storage, render_node_from_storage, render_path_from_storage};
use crate::{render_value, RenderError, RenderSource};

/// Render `cell` completely, recursing through `List`/`Map` containers and dispatching every leaf
/// (`Value`, `Node`, `Edge`, `Path`) to its landed renderer.
///
/// Node and edge leaves resolve schema names through `storage`'s own catalog (a fresh committed
/// snapshot if `storage` is a [`grax_storage::Database`], or the live uncommitted view if it is a
/// [`grax::WriteTxn`] -- see [`crate::RenderSource`]) via
/// [`render_node_from_storage`]/[`render_edge_from_storage`]; a path leaf hydrates its bare ids and
/// resolves names through [`render_path_from_storage`], which may itself read `storage` at any
/// depth. Every entity occurrence pays its own landed helper's existing storage cost — this
/// function shares no catalog or name table across the tree. `List`/`Map` containers use the exact
/// delimiters, separators, and map-key quoting/escaping already locked for structurally equivalent
/// `Value::List`/`Value::Map` containers, so a human sees the same punctuation whether a container
/// holds scalars or entities. A failure anywhere in the tree returns the exact typed [`RenderError`]
/// from the landed helper that produced it; no partial string is ever observable.
pub fn render_result_cell_from_storage(
    cell: &ResultCell,
    storage: &dyn RenderSource,
) -> Result<String, RenderError> {
    let mut out = String::new();
    append_cell(&mut out, cell, storage)?;
    Ok(out)
}

fn append_cell(
    out: &mut String,
    cell: &ResultCell,
    storage: &dyn RenderSource,
) -> Result<(), RenderError> {
    match cell {
        ResultCell::Value(value) => {
            out.push_str(&render_value(value));
            Ok(())
        }
        ResultCell::Node(node) => {
            out.push_str(&render_node_from_storage(node, storage)?);
            Ok(())
        }
        ResultCell::Edge(edge) => {
            out.push_str(&render_edge_from_storage(edge, storage)?);
            Ok(())
        }
        ResultCell::Path(path) => {
            out.push_str(&render_path_from_storage(path, storage)?);
            Ok(())
        }
        ResultCell::List(items) => append_list(out, items, storage),
        ResultCell::Map(entries) => append_map(out, entries, storage),
    }
}

fn append_list(
    out: &mut String,
    items: &[ResultCell],
    storage: &dyn RenderSource,
) -> Result<(), RenderError> {
    out.push('[');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        append_cell(out, item, storage)?;
    }
    out.push(']');
    Ok(())
}

fn append_map(
    out: &mut String,
    entries: &std::collections::BTreeMap<String, ResultCell>,
    storage: &dyn RenderSource,
) -> Result<(), RenderError> {
    out.push('{');
    for (i, (key, value)) in entries.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(&render_value(&Value::Str(key.clone())));
        out.push_str(": ");
        append_cell(out, value, storage)?;
    }
    out.push('}');
    Ok(())
}
