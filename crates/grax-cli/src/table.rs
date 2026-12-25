//! Human table rendering for an already-collected [`grax::CollectedResultSet`] plus caller-supplied
//! elapsed metadata — sub-slice 1a's capstone presentation boundary.
//!
//! `render_table_from_storage` is now a compatibility wrapper over
//! [`crate::presentation::materialize_table`] + [`crate::presentation::render_table`] (Phase 6
//! Slice 5, sub-slice 5a): it materializes an owned [`crate::presentation::TablePresentation`]
//! while `storage` is live, then renders from owned data alone.

use grax::CollectedResultSet;
use grax_wire::WireError;
use std::time::Duration;

use crate::machine_render::MachineRenderError;
use crate::presentation::TimingSelection;
use crate::{RenderError, RenderSource};

/// Render `result` as a left-aligned, `char`-count-padded plain-text table, followed by a blank
/// line and a footer reporting the row count and, when `timing` is [`TimingSelection::On`], the
/// elapsed duration.
///
/// Every cell is rendered exactly once through [`crate::render_result_cell_from_storage`], so an
/// entity (or a nested container holding one) anywhere in `result` uses the exact same compact form
/// as rendering it directly; `storage` is required because any cell may recursively contain a node,
/// edge, or path needing name resolution. Column width is the maximum `char` count (not UTF-8 byte
/// length) across a column's header and every rendered cell in that column — full terminal-cell
/// display width (e.g. double-width CJK glyphs) is not modeled. `elapsed` is never measured here;
/// the caller supplies it. The result is one complete table string, ending with the footer line and
/// no trailing newline, or the exact typed [`RenderError`] from the first cell that failed to
/// render — never a partial table.
pub fn render_table_from_storage_timed(
    result: &CollectedResultSet,
    elapsed: Duration,
    storage: &dyn RenderSource,
    timing: TimingSelection,
    tap: &crate::ObservationTap,
) -> Result<String, RenderError> {
    shell::render_table_from_storage_timed(result, elapsed, storage, timing, tap)
        .map(|text| text.to_string())
}

/// The shell's own form of [`render_table_from_storage_timed`]: the same table, not yet formatted,
/// so that it can be written row by row.
pub(crate) mod shell {
    use super::*;
    use crate::presentation::ResultText;

    pub(crate) fn render_table_from_storage_timed(
        result: &CollectedResultSet,
        elapsed: Duration,
        storage: &dyn RenderSource,
        timing: TimingSelection,
        tap: &crate::ObservationTap,
    ) -> Result<ResultText, RenderError> {
        let presentation = crate::presentation::materialize_table(result, elapsed, storage)
            .map_err(flatten_machine_error)?;
        tap.observe_table(&presentation);
        Ok(ResultText::table(presentation, timing))
    }
}

/// Default-on compatibility wrapper over [`render_table_from_storage_timed`].
pub fn render_table_from_storage(
    result: &CollectedResultSet,
    elapsed: Duration,
    storage: &dyn RenderSource,
    tap: &crate::ObservationTap,
) -> Result<String, RenderError> {
    render_table_from_storage_timed(result, elapsed, storage, TimingSelection::On, tap)
}

/// The inverse of `MachineRenderError`'s own `impl From<RenderError>`: converts a
/// [`MachineRenderError`] produced by `materialize_table`'s shared materialization path back down
/// into the flat [`RenderError`] shape this function's own callers/tests expect.
/// `MachineRenderError::Storage` <-> `RenderError::Storage` mirrors the existing forward mapping
/// exactly; `MachineRenderError::Render(boxed)` unwraps back to the exact original `RenderError` it
/// was built from. `MachineRenderError::Conversion(WireError::UnresolvedName{..})` maps to the
/// matching `RenderError::UnresolvedName` — `error.rs`'s own doc comment states this variant is
/// specifically restricted to that one `WireError` variant ("Every `WireError` reaching
/// `RenderError::UnresolvedName` in this crate is specifically a
/// `grax_wire::WireError::UnresolvedName`"), so no other `WireError` payload may be routed there.
/// Every other `Conversion` payload falls back to the existing, already-legitimate
/// `RenderError::Machine` wrap; in practice this arm is not reachable for `render_table_from_storage`
/// today, since `materialize_table` runs text rendering before wire conversion per cell (see its own
/// doc comment), so any wire-conversion-specific failure for data that already passed text rendering
/// would require a `WireError` variant with no corresponding text-rendering check -- none exists at
/// present, but the arm stays as a defensive, exhaustive fallback rather than a `_` wildcard.
fn flatten_machine_error(err: MachineRenderError) -> RenderError {
    match err {
        MachineRenderError::Conversion(WireError::UnresolvedName { kind, id }) => {
            RenderError::UnresolvedName(WireError::UnresolvedName { kind, id })
        }
        MachineRenderError::Storage(s) => RenderError::Storage(s),
        MachineRenderError::Render(boxed) => *boxed,
        other => RenderError::Machine(other),
    }
}
