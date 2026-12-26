//! Owned, connection-independent presentation types, materialized while a storage view is live.
//! Every renderer here consumes only these types -- no further storage access after
//! materialization -- so a presented result can outlive the backing embedded transaction or
//! database view (Phase 6 Slice 5, sub-slice 5a, AC3).
//!
//! Two materialization paths exist deliberately, not two accidental copies of one idea:
//! [`materialize_table`] additionally hydrates every entity/path cell (via
//! [`render_result_cell_from_storage`]) to build compact table text, which for a `Path` cell means
//! fetching the node/edge records it references; [`materialize_wire_rows`] never does that -- a
//! `WirePath` carries only ids, so wire conversion alone never needs a record to exist or a path to
//! be topologically consistent, only to have the right length. Table rendering genuinely needs the
//! former. JSON/NDJSON rendering must keep using the latter: before this module existed,
//! `render_json_from_storage`/`render_ndjson_from_storage` never hydrated a path's records, so a
//! structurally valid path referencing an absent or disconnected record rendered successfully.
//! Routing them through the *table* materialization (as an earlier draft of this module did) would
//! regress that established contract, because table text's own hydration step would fail on data
//! JSON/NDJSON rendering was always able to handle. Keeping the two paths separate preserves both
//! contracts exactly.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use grax::{CollectedResultSet, ResultCell, Value};
use grax_wire::{
    encode_ndjson_record, to_json, WireCell, WireEdge, WireNdjsonHeader, WireNdjsonRecord,
    WireNdjsonRow, WireNode, WirePlanDocument, WirePlanNode, WireResponse, WireResponseBody,
    WireStats, WireTerminalBody, WireTerminalEnvelope, WireTerminalStats, WireVersion,
};

use crate::machine_render::{build_resolver, MachineRenderError};
use crate::{
    populate_edge_names, populate_node_names, render_edge, render_node, render_path_from_storage,
    render_value, OwnedEntityNames, RenderSource,
};

const SEPARATOR: &str = " | ";

/// One presented result cell: its compact table text and its canonical wire value, both resolved
/// while the backing [`RenderSource`] was live.
pub struct PresentedCell {
    pub text: String,
    pub wire: WireCell,
}

/// An owned snapshot of a tabular (`Read`/`Write`) statement result: columns, per-cell presented
/// data, and the caller-observed elapsed duration. Safe to render in any format after the backing
/// storage view is gone.
pub struct TablePresentation {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<PresentedCell>>,
    pub elapsed: Duration,
}

/// Whether a human table/plan renderer includes caller-observed elapsed-time presentation (Phase 6
/// Slice 6, sub-slice 6c). A CLI-only presentation choice, never a wire or engine concept -- it
/// governs only whether an already-measured [`Duration`] is shown, never whether one is measured.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TimingSelection {
    On,
    Off,
}

/// Materialize `result` into an owned [`TablePresentation`] while `storage` is live, for table
/// rendering. **Deliberately does no whole-result batch resolver scan** -- before this module
/// existed, `render_table_from_storage` never called anything like `build_resolver`; it resolved
/// each cell's names independently, per cell, via `render_result_cell_from_storage`, touching
/// `storage` at all only for a cell that actually contains an entity, exactly once per entity
/// *occurrence* (a `Node`/`Edge`, wherever it appears, including nested inside a `List`/`Map`). Per
/// cell (via `materialize_cell`), in row-major order: the first failure -- of either
/// representation, for any cell -- wins, reproducing `render_table_from_storage`'s pre-existing
/// error priority exactly. `materialize_cell` shares exactly the storage access baseline table
/// rendering already required: for each `Node`/`Edge` occurrence, ONE catalog acquisition serves
/// both its text and its wire value (an earlier draft acquired the catalog independently for each
/// representation -- twice per entity instead of once -- which could newly fail between the two
/// acquisitions where baseline would already have succeeded after its single one; see this
/// module's own tests for the regression proof). Returns the first failure encountered, never a
/// partial presentation.
pub fn materialize_table(
    result: &CollectedResultSet,
    elapsed: Duration,
    storage: &dyn RenderSource,
) -> Result<TablePresentation, MachineRenderError> {
    let mut rows = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let mut presented_row = Vec::with_capacity(row.len());
        for cell in row {
            presented_row.push(materialize_cell(cell, storage)?);
        }
        rows.push(presented_row);
    }
    Ok(TablePresentation {
        columns: result.columns.clone(),
        rows,
        elapsed,
    })
}

/// Materialize one cell into both its compact text and its canonical wire value, sharing storage
/// access between the two wherever baseline text-only rendering already paid for it. `Node`/`Edge`:
/// one catalog acquisition builds one [`OwnedEntityNames`], reused for both the pure
/// (non-storage-acquiring) [`render_node`]/[`render_edge`] and for `grax_wire::convert_value`.
/// `Path`: hydration and naming happen only for text (via [`render_path_from_storage`], exactly the
/// pre-existing single acquisition); wire conversion of a path needs no resolver at all (`WirePath`
/// carries only ids), so it is given an empty one and touches storage not at all. `Value`: no
/// storage access for either representation. `List`/`Map`: recurse per element/value, matching
/// [`crate::render_result_cell_from_storage`]'s own recursive dispatch and delimiter/quoting
/// conventions exactly, so a container's *number* of catalog acquisitions matches baseline (one per
/// contained entity occurrence) rather than being collapsed into, or split further than, baseline's
/// own granularity.
fn materialize_cell(
    cell: &ResultCell,
    storage: &dyn RenderSource,
) -> Result<PresentedCell, MachineRenderError> {
    match cell {
        ResultCell::Value(value) => {
            let text = render_value(value);
            let empty = OwnedEntityNames::new();
            let wire =
                grax_wire::convert_value(cell, &empty).map_err(MachineRenderError::Conversion)?;
            Ok(PresentedCell { text, wire })
        }
        ResultCell::Node(node) => {
            let catalog = storage.catalog()?;
            let mut names = OwnedEntityNames::new();
            populate_node_names(node, &*catalog, &mut names)?;
            let text = render_node(node, &names)?;
            let wire =
                grax_wire::convert_value(cell, &names).map_err(MachineRenderError::Conversion)?;
            Ok(PresentedCell { text, wire })
        }
        ResultCell::Edge(edge) => {
            let catalog = storage.catalog()?;
            let mut names = OwnedEntityNames::new();
            populate_edge_names(edge, &*catalog, &mut names)?;
            let text = render_edge(edge, &names)?;
            let wire =
                grax_wire::convert_value(cell, &names).map_err(MachineRenderError::Conversion)?;
            Ok(PresentedCell { text, wire })
        }
        ResultCell::Path(path) => {
            let text = render_path_from_storage(path, storage)?;
            let empty = OwnedEntityNames::new();
            let wire =
                grax_wire::convert_value(cell, &empty).map_err(MachineRenderError::Conversion)?;
            Ok(PresentedCell { text, wire })
        }
        ResultCell::List(items) => {
            let mut texts = Vec::with_capacity(items.len());
            let mut wires = Vec::with_capacity(items.len());
            for item in items {
                let presented = materialize_cell(item, storage)?;
                texts.push(presented.text);
                wires.push(presented.wire);
            }
            Ok(PresentedCell {
                text: format!("[{}]", texts.join(", ")),
                wire: WireCell::List(wires),
            })
        }
        ResultCell::Map(entries) => {
            let mut parts = Vec::with_capacity(entries.len());
            let mut wire_map = BTreeMap::new();
            for (key, value) in entries {
                let presented = materialize_cell(value, storage)?;
                parts.push(format!(
                    "{}: {}",
                    render_value(&Value::Str(key.clone())),
                    presented.text
                ));
                wire_map.insert(key.clone(), presented.wire);
            }
            Ok(PresentedCell {
                text: format!("{{{}}}", parts.join(", ")),
                wire: WireCell::Map(wire_map),
            })
        }
    }
}

/// Materialize `result` into owned wire cells alone, for JSON/NDJSON rendering. Never calls
/// `render_result_cell_from_storage` and so never hydrates a path's node/edge records -- matching
/// exactly what `render_json_from_storage`/`render_ndjson_from_storage` did before this module
/// existed (a `WirePath` carries only ids; `grax_wire::convert_value` needs no record to exist for
/// them). Structural validity (cell nesting depth; a path's own node/edge *count*) is still checked,
/// but lazily, at serialization time inside [`render_json`]/[`render_ndjson`] (via
/// `WireCell::validate`), exactly as it always was.
pub fn materialize_wire_rows(
    result: &CollectedResultSet,
    storage: &dyn RenderSource,
) -> Result<Vec<Vec<WireCell>>, MachineRenderError> {
    let resolver = build_resolver(&result.rows, storage)?;
    let mut rows = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let mut wire_row = Vec::with_capacity(row.len());
        for cell in row {
            let wire = grax_wire::convert_value(cell, &resolver)
                .map_err(MachineRenderError::Conversion)?;
            wire_row.push(wire);
        }
        rows.push(wire_row);
    }
    Ok(rows)
}

/// Materialize one already-resolved [`WireCell`] into compact table text, with **no storage
/// access** -- for a cell decoded from a remote read (sub-slice 5b onward), where no
/// [`RenderSource`] exists at all. Recurses through `List`/`Map` exactly as `materialize_cell`
/// does over a local [`ResultCell`] (`crate::materialize_table`'s own delimiter/quoting
/// conventions, reused verbatim so the two paths agree in *format*).
///
/// `Null`/`Bool`/`Int`/`Float`/`Str`/`Bytes` have an identical-shape counterpart in `grax::Value`
/// and are rendered by constructing that `Value` and calling [`render_value`] -- **byte-identical**
/// to embedded's own scalar rendering, not an approximation, since the payload shapes are identical
/// and `render_value`'s formatting is already deterministic and storage-independent.
///
/// `Node`/`Edge` build the same compact `(:Label {k:v})`/`[:TYPE {k:v}]` text
/// [`crate::render_node`]/[`crate::render_edge`] produce, directly from `WireNode`/`WireEdge`'s
/// already-resolved `labels`/`ty`/`props` -- no resolver needed. **One accepted divergence**:
/// `WireNode`/`WireEdge::props` is a `BTreeMap<String, WireCell>` (alphabetical by resolved name);
/// a local `NodeSnapshot`/`EdgeSnapshot`'s `PropMap` iterates ascending numeric `PropKeyId`
/// (interning) order, which is not generally alphabetical. This is real but unavoidable: the wire
/// format carries no numeric key at all, only the resolved name, so alphabetical-by-name is the only
/// order available, and it is itself deterministic and canonical.
///
/// `Path` cannot reproduce embedded's own hydrated arrow text at all -- a [`grax_wire::WirePath`]
/// carries only database identity plus node/edge ids, no snapshot data, names, endpoints, or
/// directions -- so it renders as its own canonical tagged-cell JSON text via [`grax_wire::to_json`]
/// (reusing `WireCell`'s own already-correct `Serialize` impl, not a hand-rolled string). A remote
/// path cell still goes through this shared presentation code, but it renders from the data available
/// on the wire, which cannot carry what the compact local rendering needs, so the text is not
/// byte-identical to the local one; the tagged-cell JSON text is the intended rendering for a remote
/// `Path` cell, not an exception.
pub fn wire_cell_table_text(cell: &WireCell) -> Result<String, MachineRenderError> {
    match cell {
        WireCell::Null => Ok(render_value(&Value::Null)),
        WireCell::Bool(b) => Ok(render_value(&Value::Bool(*b))),
        WireCell::Int(i) => Ok(render_value(&Value::Int(*i))),
        WireCell::Float(f) => Ok(render_value(&Value::Float(*f))),
        WireCell::Str(s) => Ok(render_value(&Value::Str(s.clone()))),
        WireCell::Bytes(b) => Ok(render_value(&Value::Bytes(b.clone()))),
        WireCell::List(items) => {
            let mut texts = Vec::with_capacity(items.len());
            for item in items {
                texts.push(wire_cell_table_text(item)?);
            }
            Ok(format!("[{}]", texts.join(", ")))
        }
        WireCell::Map(entries) => {
            let mut parts = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                parts.push(format!(
                    "{}: {}",
                    render_value(&Value::Str(key.clone())),
                    wire_cell_table_text(value)?
                ));
            }
            Ok(format!("{{{}}}", parts.join(", ")))
        }
        WireCell::Node(node) => wire_node_table_text(node),
        WireCell::Edge(edge) => wire_edge_table_text(edge),
        WireCell::Path(_) => Ok(to_json(cell)?),
    }
}

/// `WireNode`'s own compact table text: `(:Label1:Label2 {key1:val1, ...})`, mirroring
/// [`crate::render_node`]'s bracket/space/comma conventions exactly, over already-resolved names.
fn wire_node_table_text(node: &WireNode) -> Result<String, MachineRenderError> {
    let mut out = String::new();
    out.push('(');
    for label in &node.labels {
        out.push(':');
        out.push_str(label);
    }
    if !node.props.is_empty() {
        if !node.labels.is_empty() {
            out.push(' ');
        }
        out.push('{');
        for (i, (key, value)) in node.props.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(key);
            out.push(':');
            out.push_str(&wire_cell_table_text(value)?);
        }
        out.push('}');
    }
    out.push(')');
    Ok(out)
}

/// `WireEdge`'s own compact table text: `[:TYPE {key1:val1, ...}]`, mirroring
/// [`crate::render_edge`]'s bracket/space/comma conventions exactly, over an already-resolved type
/// name.
fn wire_edge_table_text(edge: &WireEdge) -> Result<String, MachineRenderError> {
    let mut out = String::new();
    out.push('[');
    out.push(':');
    out.push_str(&edge.ty);
    if !edge.props.is_empty() {
        out.push_str(" {");
        for (i, (key, value)) in edge.props.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(key);
            out.push(':');
            out.push_str(&wire_cell_table_text(value)?);
        }
        out.push('}');
    }
    out.push(']');
    Ok(out)
}

/// The widest a column is padded to. A longer cell is printed in full and leaves the other cells of
/// its column alone, so a table's size grows with its contents and not with its longest cell times
/// its row count.
const MAX_PADDED_WIDTH: usize = 200;

/// Render a [`TablePresentation`] as a left-aligned, `char`-count-padded plain-text table, followed
/// by a blank line and a footer reporting the row count and, when `timing` is [`TimingSelection::
/// On`], the elapsed duration. A column is padded to at most 200 characters. Pure over owned data --
/// no storage access.
pub fn render_table_timed(presentation: &TablePresentation, timing: TimingSelection) -> String {
    let mut out = String::new();
    write_table(&mut out, presentation, timing).expect("writing to a String cannot fail");
    out
}

/// [`render_table_timed`]'s text, written cell by cell.
fn write_table<W: fmt::Write>(
    out: &mut W,
    presentation: &TablePresentation,
    timing: TimingSelection,
) -> fmt::Result {
    let mut widths: Vec<usize> = presentation
        .columns
        .iter()
        .map(|header| header.chars().count())
        .collect();
    for row in &presentation.rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.text.chars().count());
        }
    }
    for width in &mut widths {
        *width = (*width).min(MAX_PADDED_WIDTH);
    }

    let header = presentation.columns.iter().map(String::as_str);
    write_line(out, header, &widths)?;
    for row in &presentation.rows {
        out.write_char('\n')?;
        write_line(out, row.iter().map(|cell| cell.text.as_str()), &widths)?;
    }
    write!(out, "\n\nRows: {}", presentation.rows.len())?;
    if timing == TimingSelection::On {
        write!(out, " | Elapsed: {:?}", presentation.elapsed)?;
    }
    Ok(())
}

/// A successful statement's text on its way to the output. A table is kept as its cells and
/// formatted while it is written, so it is never held as one string.
pub(crate) struct ResultText {
    body: ResultBody,
    #[cfg(test)]
    whole: std::sync::OnceLock<String>,
}

enum ResultBody {
    Text(String),
    Table(TablePresentation, TimingSelection),
}

impl ResultText {
    fn new(body: ResultBody) -> Self {
        ResultText {
            body,
            #[cfg(test)]
            whole: Default::default(),
        }
    }

    pub(crate) fn table(presentation: TablePresentation, timing: TimingSelection) -> Self {
        Self::new(ResultBody::Table(presentation, timing))
    }
}

impl From<String> for ResultText {
    fn from(text: String) -> Self {
        Self::new(ResultBody::Text(text))
    }
}

impl From<&str> for ResultText {
    fn from(text: &str) -> Self {
        Self::from(text.to_string())
    }
}

impl fmt::Display for ResultText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.body {
            ResultBody::Text(text) => f.write_str(text),
            ResultBody::Table(presentation, timing) => write_table(f, presentation, *timing),
        }
    }
}

/// Tests read a result as one string. Production code has no such way to build it.
#[cfg(test)]
impl std::ops::Deref for ResultText {
    type Target = str;

    fn deref(&self) -> &str {
        self.whole.get_or_init(|| self.to_string())
    }
}

#[cfg(test)]
impl AsRef<str> for ResultText {
    fn as_ref(&self) -> &str {
        self
    }
}

#[cfg(test)]
impl<T: AsRef<str> + ?Sized> PartialEq<T> for ResultText {
    fn eq(&self, other: &T) -> bool {
        **self == *other.as_ref()
    }
}

#[cfg(test)]
impl fmt::Debug for ResultText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

/// Default-on compatibility wrapper over [`render_table_timed`]. Reproduces the exact contract
/// `table.rs`'s pre-refactor `render_table_from_storage` established.
pub fn render_table(presentation: &TablePresentation) -> String {
    render_table_timed(presentation, TimingSelection::On)
}

fn write_line<'a, W: fmt::Write>(
    out: &mut W,
    cells: impl ExactSizeIterator<Item = &'a str>,
    widths: &[usize],
) -> fmt::Result {
    let last = cells.len().saturating_sub(1);
    for (i, text) in cells.enumerate() {
        out.write_str(text)?;
        if i != last {
            let pad = widths[i].saturating_sub(text.chars().count());
            write!(out, "{:pad$}{SEPARATOR}", "")?;
        }
    }
    Ok(())
}

// JSON and NDJSON are built whole before anything is printed, unlike a table: a failure part-way
// must not leave half a document that reads as a result. The memory this takes grows linearly with
// the result.

/// Render already-resolved wire cells as a versioned JSON document through the canonical
/// `grax-wire` contract. Pure over owned data -- no storage access. Takes raw columns/rows (not a
/// [`TablePresentation`]) so both [`materialize_table`]'s owned cells and
/// [`materialize_wire_rows`]'s wire-only rows can share this one renderer. Reproduces the exact
/// contract `machine_render.rs`'s pre-refactor `render_json_from_storage` established.
pub fn render_json(
    columns: &[String],
    rows: &[Vec<WireCell>],
) -> Result<String, MachineRenderError> {
    let stats = WireStats {
        rows_returned: rows.len() as u64,
    };
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: columns.to_vec(),
            rows: rows.to_vec(),
            stats,
        },
    };
    Ok(to_json(&response)?)
}

/// Render already-resolved wire cells as a versioned NDJSON stream through the canonical
/// `grax-wire` framing contract. Pure over owned data -- no storage access. Same raw-columns/rows
/// sharing rationale as [`render_json`]. Reproduces the exact contract `machine_render.rs`'s
/// pre-refactor `render_ndjson_from_storage` established.
pub fn render_ndjson(
    columns: &[String],
    rows: &[Vec<WireCell>],
) -> Result<String, MachineRenderError> {
    let header = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.to_vec(),
    });
    let mut out = encode_ndjson_record(&header)?;
    let mut rows_returned: u64 = 0;
    for row in rows {
        let record = WireNdjsonRecord::Row(WireNdjsonRow {
            values: row.clone(),
        });
        out.push_str(&encode_ndjson_record(&record)?);
        rows_returned += 1;
    }
    out.push_str(&encode_ndjson_record(&WireNdjsonRecord::Terminal(
        WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Clean {
                stats: WireTerminalStats { rows_returned },
            },
        },
    ))?);
    Ok(out)
}

/// An owned snapshot of a durable DDL job registration. Wire-owned state (Phase 6 Slice 5, sub-slice
/// 5c, Story 1): `state` is `grax_wire::WireIndexJobState`, not the embedded engine's own
/// `grax_core::IndexJobState`, so this struct can be constructed identically from an embedded
/// `Ddl` outcome (converted once, at construction) or a decoded remote `Ddl` response (already
/// wire-shaped) -- one shared presentation type for both backends, per AC1. Never touches storage --
/// a DDL registration carries no entity cells -- so it needs no materialization step of its own.
pub struct DdlPresentation {
    pub job_id: u32,
    pub index_id: u32,
    pub generation: u32,
    pub state: grax_wire::WireIndexJobState,
}

/// Render a [`DdlPresentation`] as plain text, reproducing `main.rs`'s pre-refactor
/// `render_ddl_registration`'s table-format contract exactly -- Stories 11-13's consolidation of
/// this module's own former private `render_job_state` and `main.rs`'s identically-named copy into
/// the one function `:index-job`'s administration renderer also uses.
pub fn render_ddl_table(presentation: &DdlPresentation) -> String {
    format!(
        "Job {}: index_id={} generation={} state={}",
        presentation.job_id,
        presentation.index_id,
        presentation.generation,
        crate::administration::render_index_job_state(presentation.state)
    )
}

/// Render a [`DdlPresentation`] as a versioned JSON document, reproducing `main.rs`'s pre-refactor
/// `render_ddl_registration_json`'s contract exactly. Constructs the current-version
/// `WireResponseBody::Ddl` envelope directly (state is already wire-owned) rather than round-tripping
/// through `grax_core::StatementOutcome`/`convert_outcome`.
pub fn render_ddl_json(presentation: &DdlPresentation) -> Result<String, MachineRenderError> {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Ddl {
            job_id: presentation.job_id,
            index_id: presentation.index_id,
            generation: presentation.generation,
            state: presentation.state,
        },
    };
    Ok(to_json(&response)?)
}

/// A `Ddl` registration has no rows to stream, so NDJSON renders the identical single-line document
/// JSON does (the shell's own established "one line per statement" convention for this shape) --
/// reproducing `main.rs`'s pre-refactor `render_ddl_registration`'s NDJSON contract exactly.
pub fn render_ddl_ndjson(presentation: &DdlPresentation) -> Result<String, MachineRenderError> {
    render_ddl_json(presentation)
}

/// Render the payload-free durable-commit acknowledgement as plain text (Phase 6 Slice 5, sub-slice
/// 5c, Story 2). Per the sub-slice division's own "OutcomeUnknown presentation text" governance
/// decision, this is the literal, unadorned word -- never "success" or other status-implying
/// phrasing, matching `grax-wire`'s own ADR-037 commit-truthfulness framing that `Committed` is a
/// distinct, third outcome shape, not a stand-in for a fully-detailed success.
pub fn render_committed_table() -> String {
    "Committed".to_string()
}

/// Render the payload-free durable-commit acknowledgement as a versioned JSON document. Constructs
/// and serializes an existing `WireResponseBody::Committed` -- never echoes a server response body.
pub fn render_committed_json() -> Result<String, MachineRenderError> {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Committed,
    };
    Ok(to_json(&response)?)
}

/// A payload-free acknowledgement has no rows to stream, so NDJSON renders the identical single-line
/// document JSON does -- the same "one line per statement" convention [`render_ddl_ndjson`] already
/// established for `Ddl`'s own no-rows shape.
pub fn render_committed_ndjson() -> Result<String, MachineRenderError> {
    render_committed_json()
}

/// Render a [`WirePlanDocument`] as a deterministic indented human tree (Phase 6 Slice 6a, Story 3;
/// AC3). Multiple segments are numbered ("Segment N:") exactly as `grax-query`'s own
/// `PlanDocument::Display` numbers them when there is more than one; a single segment gets no
/// header. Each node renders as `Name[id]` (or `Name[id](k=v, k=v)` when it has ordered arguments),
/// two spaces of indent per depth of nesting, children recursed in their existing order -- never
/// sorted, filtered, or merged across siblings. A profiled node (`profile.is_some()`) additionally
/// shows `rows=`/`work=`/`time=` on the same line; an explained node (`profile.is_none()`) shows
/// none of that -- the distinction is made per node, never by a document-level flag or by
/// re-deriving it from command text. `time=` is the coarse duration (`{:?}` of a `Duration` parsed
/// from the node's own canonical decimal-nanoseconds string, or -- for the small class of values
/// beyond `u64::MAX` nanoseconds the wire format's wider `u128` bound permits but a real profiled
/// drive never produces -- a raw `{nanos}ns` fallback) -- ADR-064's coarse/observer-effect caveat,
/// not a precision claim. No storage access, no fallible catalog lookup -- a plan document carries
/// no entity references at all, so this is infallible and needs no `RenderSource`.
///
/// Returns no trailing newline, matching every other renderer in this file.
pub fn render_plan_table(plan: &WirePlanDocument) -> String {
    render_plan_table_timed(plan, None)
}

/// Which caller-observed elapsed-time concept an overall plan-tree summary line describes (Phase 6
/// Slice 6, sub-slice 6c, Story 3). Never derived by inspecting the plan tree's own per-node profile
/// data -- an empty plan forest (zero segments) cannot otherwise distinguish EXPLAIN from PROFILE, so
/// the caller must supply this from the ORIGINAL statement's own parsed modifier, not from the
/// returned document.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PlanSummaryKind {
    Planning,
    Profile,
}

/// A caller-supplied overall elapsed-time summary for [`render_plan_table_timed`]'s own optional
/// trailing line. Distinct from any per-node `WirePlanProfile.time_coarse` -- this is the caller's
/// own wall-clock measurement around the whole statement boundary, never a sum of node times and
/// never claimed to be additive over them.
#[derive(Clone, Copy, Debug)]
pub struct PlanSummary {
    pub kind: PlanSummaryKind,
    pub elapsed: std::time::Duration,
}

/// [`render_plan_table`], with an optional overall elapsed-time summary line appended after the tree
/// (Phase 6 Slice 6, sub-slice 6c, Story 3). `None` reproduces `render_plan_table`'s own exact output
/// byte-for-byte -- `render_plan_table` is now a thin wrapper over this function. `Some(summary)`
/// appends `"Planning elapsed: {elapsed:?}"` or `"PROFILE elapsed: {elapsed:?}"` depending on
/// `summary.kind`, separated from the tree by a newline -- unless the tree itself rendered to nothing
/// (an empty plan forest), in which case the summary line is the entire output, with no leading blank
/// line. Every per-node `rows=`/`work=`/`time=` block is unaffected either way.
pub fn render_plan_table_timed(plan: &WirePlanDocument, summary: Option<PlanSummary>) -> String {
    let mut lines = Vec::new();
    let multi = plan.segments.len() > 1;
    for (i, segment) in plan.segments.iter().enumerate() {
        if multi {
            lines.push(format!("Segment {i}:"));
        }
        write_plan_node(&mut lines, segment, 0);
    }
    let mut out = lines.join("\n");
    if let Some(summary) = summary {
        let label = match summary.kind {
            PlanSummaryKind::Planning => "Planning elapsed",
            PlanSummaryKind::Profile => "PROFILE elapsed",
        };
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format!("{label}: {:?}", summary.elapsed));
    }
    out
}

fn write_plan_node(lines: &mut Vec<String>, node: &WirePlanNode, depth: usize) {
    let indent = "  ".repeat(depth);
    let header = if node.args.is_empty() {
        format!("{indent}{}[{}]", node.name, node.id)
    } else {
        let args = node
            .args
            .iter()
            .map(|a| format!("{}={}", a.name, a.value))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{indent}{}[{}]({args})", node.name, node.id)
    };
    let line = match &node.profile {
        Some(p) => {
            // `time_coarse` is validated as canonical decimal `u128` nanoseconds
            // (`deserialize_time_coarse`; `Duration::as_nanos()` on construction), not `u64` --
            // `Duration::from_nanos` only accepts `u64`, so a value beyond its range (never
            // produced by a real profiled drive, but not excluded by the wire format's own,
            // deliberately wider, u128 bound) falls back to a raw nanosecond count rather than
            // panicking or silently truncating.
            let nanos: u128 = p
                .time_coarse
                .parse()
                .expect("WirePlanProfile.time_coarse is always canonical decimal digits");
            let time = match u64::try_from(nanos) {
                Ok(n) => format!("{:?}", std::time::Duration::from_nanos(n)),
                Err(_) => format!("{nanos}ns"),
            };
            format!("{header} rows={} work={} time={time}", p.rows, p.work)
        }
        None => header,
    };
    lines.push(line);
    for child in &node.children {
        write_plan_node(lines, child, depth + 1);
    }
}

/// Render a [`WirePlanDocument`] as the existing versioned, tagged `WireResponseBody::Plan`
/// envelope (Phase 6 Slice 6a, Story 4; AC7). Never coerces the plan into `{columns, rows}` -- it is
/// a structurally distinct wire shape, exactly as [`render_ddl_json`] never coerces a DDL
/// registration into tabular rows. `plan.clone()` is the one allocation this costs beyond
/// [`render_plan_table`]'s borrow-only read; `WirePlanDocument` derives `Clone` for exactly this
/// reason.
pub fn render_plan_json(plan: &WirePlanDocument) -> Result<String, MachineRenderError> {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Plan { plan: plan.clone() },
    };
    Ok(to_json(&response)?)
}

/// A plan document has no rows to stream, so NDJSON renders the identical single-line document
/// JSON does -- the same convention [`render_ddl_ndjson`]/[`render_committed_ndjson`] already
/// established for their own no-rows shapes.
pub fn render_plan_ndjson(plan: &WirePlanDocument) -> Result<String, MachineRenderError> {
    render_plan_json(plan)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(text: String) -> PresentedCell {
        PresentedCell {
            text,
            wire: WireCell::Null,
        }
    }

    /// One long cell above many short rows.
    fn lopsided(long: usize, rows: usize) -> TablePresentation {
        let mut all = vec![vec![cell("x".repeat(long)), cell("1".to_string())]];
        all.extend((1..rows).map(|_| vec![cell("y".to_string()), cell("2".to_string())]));
        TablePresentation {
            columns: vec!["a".to_string(), "b".to_string()],
            rows: all,
            elapsed: Duration::ZERO,
        }
    }

    #[test]
    fn one_long_cell_does_not_pad_every_other_row_to_its_width() {
        let text = render_table(&lopsided(100_000, 1_000));
        assert!(text.len() < 100_000 + 1_000 * 210, "{} bytes", text.len());
    }

    /// Counts what reaches the output, and the largest single write of it.
    #[derive(Default)]
    struct Counted {
        bytes: usize,
        writes: usize,
        largest: usize,
    }

    impl std::io::Write for Counted {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.bytes += buf.len();
            self.writes += 1;
            self.largest = self.largest.max(buf.len());
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_table_is_written_in_pieces_and_its_size_follows_its_contents() {
        use std::io::Write as _;

        let (long, rows) = (1 << 20, 5_000);
        let text = ResultText::table(lopsided(long, rows), TimingSelection::Off);
        let mut out = Counted::default();
        write!(out, "{text}").unwrap();

        assert!(out.bytes < long + rows * 210, "{} bytes", out.bytes);
        assert!(out.writes >= rows, "{} writes", out.writes);
        assert_eq!(out.largest, long, "no write may hold more than one cell");
    }

    #[test]
    fn a_column_is_padded_to_at_most_the_limit() {
        for (long, width) in [(199, 199), (200, 200), (201, 200)] {
            let text = render_table_timed(&lopsided(long, 2), TimingSelection::Off);
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(lines[1], format!("{} | 1", "x".repeat(long)));
            assert_eq!(lines[2], format!("y{} | 2", " ".repeat(width - 1)));
        }
    }
}
