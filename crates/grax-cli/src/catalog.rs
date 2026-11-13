//! Catalog-backed schema-name population for a directly supplied node or edge, plus one-shot
//! helpers that acquire a fresh catalog, populate a local name table, and render.

use std::collections::BTreeSet;

use grax::{EdgeSnapshot, NodeSnapshot};
use grax_storage::Catalog;
use grax_wire::WireError;

use crate::{render_edge, render_node, OwnedEntityNames, RenderError, RenderSource};

fn unresolved(kind: &'static str, id: u32) -> RenderError {
    RenderError::UnresolvedName(WireError::UnresolvedName { kind, id })
}

/// Resolve every label and property-key id referenced by `node` through `catalog`, inserting the
/// resolved names into `names`. Resolves every id into a local staging area first; `names` is
/// mutated only after every lookup succeeds, so a failed call never partially populates it.
pub fn populate_node_names(
    node: &NodeSnapshot,
    catalog: &dyn Catalog,
    names: &mut OwnedEntityNames,
) -> Result<(), RenderError> {
    let label_ids: BTreeSet<_> = node.labels.iter().copied().collect();
    let propkey_ids: BTreeSet<_> = node.props.keys().copied().collect();

    let mut resolved_labels = Vec::with_capacity(label_ids.len());
    for id in label_ids {
        let name = catalog
            .label_name(id)?
            .ok_or_else(|| unresolved("label", id.get()))?;
        resolved_labels.push((id, name));
    }
    let mut resolved_propkeys = Vec::with_capacity(propkey_ids.len());
    for id in propkey_ids {
        let name = catalog
            .propkey_name(id)?
            .ok_or_else(|| unresolved("property key", id.get()))?;
        resolved_propkeys.push((id, name));
    }

    for (id, name) in resolved_labels {
        names.insert_label(id, name);
    }
    for (id, name) in resolved_propkeys {
        names.insert_propkey(id, name);
    }
    Ok(())
}

/// Resolve the relationship type and every property-key id referenced by `edge` through
/// `catalog`, inserting the resolved names into `names`. Resolves every id into a local staging
/// area first; `names` is mutated only after every lookup succeeds.
pub fn populate_edge_names(
    edge: &EdgeSnapshot,
    catalog: &dyn Catalog,
    names: &mut OwnedEntityNames,
) -> Result<(), RenderError> {
    let reltype_name = catalog
        .reltype_name(edge.ty)?
        .ok_or_else(|| unresolved("relationship type", edge.ty.get()))?;

    let propkey_ids: BTreeSet<_> = edge.props.keys().copied().collect();
    let mut resolved_propkeys = Vec::with_capacity(propkey_ids.len());
    for id in propkey_ids {
        let name = catalog
            .propkey_name(id)?
            .ok_or_else(|| unresolved("property key", id.get()))?;
        resolved_propkeys.push((id, name));
    }

    names.insert_reltype(edge.ty, reltype_name);
    for (id, name) in resolved_propkeys {
        names.insert_propkey(id, name);
    }
    Ok(())
}

/// Render `node` by acquiring one catalog from `storage` -- a fresh committed snapshot if `storage`
/// is a [`grax_storage::Database`], or the live uncommitted view if it is a [`grax::WriteTxn`] (see
/// [`crate::RenderSource`]) -- fully populating a local name table, and only then rendering. Returns
/// the compact string on success or the typed [`RenderError`] cause (an unresolved name or a genuine
/// storage failure) on failure — never partial text.
pub fn render_node_from_storage(
    node: &NodeSnapshot,
    storage: &dyn RenderSource,
) -> Result<String, RenderError> {
    let catalog = storage.catalog()?;
    let mut names = OwnedEntityNames::new();
    populate_node_names(node, &*catalog, &mut names)?;
    let rendered = render_node(node, &names)?;
    Ok(rendered)
}

/// Render `edge` by acquiring one catalog from `storage` (see [`render_node_from_storage`]'s own
/// doc comment for which view that is), fully populating a local name table, and only then
/// rendering. Returns the compact string on success or the typed [`RenderError`] cause on failure —
/// never partial text.
pub fn render_edge_from_storage(
    edge: &EdgeSnapshot,
    storage: &dyn RenderSource,
) -> Result<String, RenderError> {
    let catalog = storage.catalog()?;
    let mut names = OwnedEntityNames::new();
    populate_edge_names(edge, &*catalog, &mut names)?;
    let rendered = render_edge(edge, &names)?;
    Ok(rendered)
}

/// Populate `names` from every hydrated node then every hydrated edge, in order, sharing one
/// caller-owned `catalog` across all of them. Calls only the landed staged primitives; performs no
/// catalog acquisition, hydration, or rendering of its own.
pub(crate) fn populate_path_names(
    nodes: &[NodeSnapshot],
    edges: &[EdgeSnapshot],
    catalog: &dyn Catalog,
    names: &mut OwnedEntityNames,
) -> Result<(), RenderError> {
    for node in nodes {
        populate_node_names(node, catalog, names)?;
    }
    for edge in edges {
        populate_edge_names(edge, catalog, names)?;
    }
    Ok(())
}
