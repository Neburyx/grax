use std::collections::BTreeSet;

use grax::{CollectedResultSet, LabelId, PropKeyId, RelTypeId};
use grax_storage::StorageError;
use grax_wire::WireError;

use crate::{OwnedEntityNames, RenderError, RenderSource};

/// Canonical machine-rendering error.
#[derive(Debug, thiserror::Error)]
pub enum MachineRenderError {
    /// A `grax-wire` value conversion, validation, or encoding failure.
    #[error(transparent)]
    Conversion(#[from] WireError),
    /// A catalog name-lookup failure -- or, via the `From<RenderError>` impl below, a
    /// `RenderSource`-backed catalog-*acquisition* failure that turned out to be a storage-layer
    /// read failure too, so the two origins classify identically rather than depending on where in
    /// `build_resolver` the failure happened.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A `RenderSource`-backed catalog-acquisition failure that is not itself a storage-layer read
    /// failure -- never constructed directly via `#[from]`; see the `From<RenderError>` impl below.
    /// Mirrors `RenderError::Facade`'s own rationale (Phase 6 Slice 4c, Story 3, Codex round 2).
    /// Boxed: `RenderError` itself has a `Machine(#[from] MachineRenderError)` variant, so an
    /// unboxed `RenderError` field here would make the two enums mutually recursive with no
    /// indirection -- an infinite-size type Rust rejects at compile time.
    #[error(transparent)]
    Render(Box<RenderError>),
}

/// Classifies a `RenderError` from [`RenderSource::catalog`] by its actual failure kind rather than
/// by *where* in [`build_resolver`] it originated: `RenderError::Storage` unwraps to the same
/// [`MachineRenderError::Storage`] a lookup-level [`StorageError`] already produces (via the
/// existing `#[from]` above), so an acquisition failure and a lookup failure classify identically;
/// every other `RenderError` variant falls back to [`MachineRenderError::Render`] (see that
/// variant's doc comment for why this is a safe fallback, not an assumed-unreachable case).
impl From<RenderError> for MachineRenderError {
    fn from(err: RenderError) -> Self {
        match err {
            RenderError::Storage(storage_err) => MachineRenderError::Storage(storage_err),
            other => MachineRenderError::Render(Box::new(other)),
        }
    }
}

/// Render `result` as a versioned JSON document through the canonical `grax-wire` contract.
///
/// Compatibility wrapper over [`crate::presentation::materialize_wire_rows`] +
/// [`crate::presentation::render_json`] -- deliberately **not**
/// [`crate::presentation::materialize_table`] (see `presentation.rs`'s own module doc comment): this
/// function never hydrates a path's node/edge records, matching its pre-existing contract exactly.
/// An unresolvable ID returns [`MachineRenderError::Conversion`]; a catalog-access failure returns
/// [`MachineRenderError::Storage`]. Path cells carry only `NodeId`/`EdgeId` and require no name
/// resolution.
pub fn render_json_from_storage(
    result: &CollectedResultSet,
    storage: &dyn RenderSource,
    tap: &crate::ObservationTap,
) -> Result<String, MachineRenderError> {
    let rows = crate::presentation::materialize_wire_rows(result, storage)?;
    tap.observe_rows(&result.columns, &rows);
    crate::presentation::render_json(&result.columns, &rows)
}

/// Render `result` as a versioned NDJSON stream through the canonical `grax-wire` framing
/// contract: one `Header` record, one `Row` per result row (in source order), then a clean
/// `Terminal` record.
///
/// Compatibility wrapper over [`crate::presentation::materialize_wire_rows`] +
/// [`crate::presentation::render_ndjson`]. See [`render_json_from_storage`]'s doc comment for why
/// this deliberately does not go through [`crate::presentation::materialize_table`]. Path cells
/// carry only `NodeId`/`EdgeId` and require no name resolution.
pub fn render_ndjson_from_storage(
    result: &CollectedResultSet,
    storage: &dyn RenderSource,
    tap: &crate::ObservationTap,
) -> Result<String, MachineRenderError> {
    let rows = crate::presentation::materialize_wire_rows(result, storage)?;
    tap.observe_rows(&result.columns, &rows);
    crate::presentation::render_ndjson(&result.columns, &rows)
}

/// Scan all result rows for referenced entity IDs and build a catalog-populated
/// `OwnedEntityNames`. Always acquires a catalog handle via `storage.catalog()`, even if no id was
/// ultimately collected -- this is the pre-existing, unchanged contract
/// `render_json_from_storage`/`render_ndjson_from_storage` (via `materialize_wire_rows`) depend on.
/// `presentation::materialize_table` does **not** use this function (see its own doc comment for
/// why a whole-result batch scan would regress table rendering's pre-existing, per-entity-occurrence
/// resolution granularity); it calls [`crate::populate_node_names`]/[`crate::populate_edge_names`]
/// directly, one catalog acquisition per entity occurrence, shared with that same occurrence's text
/// rendering.
pub(crate) fn build_resolver(
    rows: &[Vec<grax::ResultCell>],
    storage: &dyn RenderSource,
) -> Result<OwnedEntityNames, MachineRenderError> {
    let mut ids = ReferencedIds::default();
    for row in rows {
        for cell in row {
            ids.visit(cell);
        }
    }
    let catalog = storage.catalog()?;
    let mut names = OwnedEntityNames::new();
    for id in ids.labels {
        let name = catalog.label_name(id)?.ok_or(WireError::UnresolvedName {
            kind: "label",
            id: id.get(),
        })?;
        names.insert_label(id, name);
    }
    for id in ids.reltypes {
        let name = catalog.reltype_name(id)?.ok_or(WireError::UnresolvedName {
            kind: "relationship type",
            id: id.get(),
        })?;
        names.insert_reltype(id, name);
    }
    for id in ids.propkeys {
        let name = catalog.propkey_name(id)?.ok_or(WireError::UnresolvedName {
            kind: "property key",
            id: id.get(),
        })?;
        names.insert_propkey(id, name);
    }
    Ok(names)
}

/// Collects all label, reltype, and property-key IDs referenced by a set of result cells,
/// including those inside nested `List` and `Map` containers.
#[derive(Default)]
struct ReferencedIds {
    labels: BTreeSet<LabelId>,
    reltypes: BTreeSet<RelTypeId>,
    propkeys: BTreeSet<PropKeyId>,
}

impl ReferencedIds {
    fn visit(&mut self, cell: &grax::ResultCell) {
        match cell {
            grax::ResultCell::Value(_) | grax::ResultCell::Path(_) => {}
            grax::ResultCell::Node(node) => {
                self.labels.extend(node.labels.iter().copied());
                self.propkeys.extend(node.props.keys().copied());
            }
            grax::ResultCell::Edge(edge) => {
                self.reltypes.insert(edge.ty);
                self.propkeys.extend(edge.props.keys().copied());
            }
            grax::ResultCell::List(items) => {
                for item in items {
                    self.visit(item);
                }
            }
            grax::ResultCell::Map(map) => {
                for value in map.values() {
                    self.visit(value);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::MachineRenderError;
    use crate::RenderError;

    /// Phase 6 Slice 4c, Story 4 (proactively applying the same fix Codex review round 2 required
    /// for `RenderError` itself in Story 3): a `RenderError::Storage` from a `RenderSource`
    /// catalog-*acquisition* failure must unwrap to `MachineRenderError::Storage`, matching what a
    /// catalog-*lookup* failure (a raw `StorageError`, unaffected by this story) already produces --
    /// so the two origins classify identically for the same underlying failure kind.
    #[test]
    fn render_error_storage_unwraps_to_machine_render_error_storage() {
        let render_err = RenderError::Storage(grax_storage::StorageError::Cancelled);
        let rendered: MachineRenderError = render_err.into();
        assert!(
            matches!(
                rendered,
                MachineRenderError::Storage(grax_storage::StorageError::Cancelled)
            ),
            "expected RenderError::Storage to unwrap into MachineRenderError::Storage, got {rendered:?}"
        );
    }

    /// A `RenderError` that is *not* `Storage` falls back to `MachineRenderError::Render` rather
    /// than panicking or being silently misclassified as `Storage`.
    #[test]
    fn other_render_errors_fall_back_to_machine_render_error_render() {
        let render_err = RenderError::Facade(grax::Error::RollbackOnly);
        let rendered: MachineRenderError = render_err.into();
        let MachineRenderError::Render(boxed) = &rendered else {
            panic!("expected a non-Storage RenderError to fall back to MachineRenderError::Render, got {rendered:?}");
        };
        assert!(
            matches!(**boxed, RenderError::Facade(grax::Error::RollbackOnly)),
            "expected a non-Storage RenderError to fall back to MachineRenderError::Render, got {rendered:?}"
        );
    }
}
