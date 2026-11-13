//! Owned, connection-independent administration presentation (Phase 6 Slice 5, Stories 11-13):
//! `:schema`/`:indexes`/`:index-job` route through `EmbeddedBackend` methods that copy their
//! `AdminRead<...>` projection into the canonical `grax-wire` DTO (`WireSchemaResponse`/
//! `WireIndexList`/`WireIndexJob`) while the charged data is still live -- `AdminRead<T>` itself
//! holds no storage view (only the already-materialized `T` plus a memory reservation), so unlike
//! table/path rendering there is no live-view lifetime to manage here, only the ordinary "convert
//! before the `AdminRead` drops" discipline. The renderers below consume only the resulting owned
//! wire value, mirroring `presentation.rs`'s own table/DDL renderers; they reproduce the pre-Story-
//! 11-13 plain-text contract in `main.rs` byte-for-byte, since `:schema`/`:indexes`/`:index-job`
//! output is independent of `FormatSelection` by established, tested precedent.

use grax_wire::{
    WireIndexDescriptor, WireIndexJob, WireIndexJobState, WireIndexList, WireIndexState,
    WireJobKind, WireSchemaResponse, WireVersion,
};

/// Copy a [`grax::SchemaView`] into the canonical, version-stamped wire shape.
pub fn schema_to_wire(schema: &grax::SchemaView) -> WireSchemaResponse {
    WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: schema.labels.clone(),
        relationship_types: schema.relationship_types.clone(),
        property_keys: schema.property_keys.clone(),
    }
}

/// Exhaustive, wildcard-free mapping of the current 4-variant catalog `IndexState` to its
/// `grax-wire` mirror -- `grax-wire` is a leaf over `grax-core` only and never depends on
/// `grax-storage`, so this mapping cannot live there (mirrors `grax-server`'s own private
/// `index_state_to_wire`, a design reference only; this function has no dependency on it).
fn index_state_to_wire(state: grax::IndexState) -> WireIndexState {
    match state {
        grax::IndexState::Building => WireIndexState::Building,
        grax::IndexState::Online => WireIndexState::Online,
        grax::IndexState::Failed => WireIndexState::Failed,
        grax::IndexState::Dropping => WireIndexState::Dropping,
    }
}

/// Copy a list of [`grax::IndexDescriptorView`]s into the canonical, version-stamped wire shape.
pub fn indexes_to_wire(indexes: &[grax::IndexDescriptorView]) -> WireIndexList {
    WireIndexList {
        format_version: WireVersion::CURRENT,
        indexes: indexes
            .iter()
            .map(|descriptor| WireIndexDescriptor {
                label: descriptor.label.clone(),
                property: descriptor.property.clone(),
                index_id: descriptor.index_id,
                generation: descriptor.generation,
                state: index_state_to_wire(descriptor.state),
            })
            .collect(),
    }
}

/// Exhaustive, wildcard-free mapping of `JobKind` to its `grax-wire` mirror -- same rationale as
/// [`index_state_to_wire`].
fn job_kind_to_wire(kind: grax::JobKind) -> WireJobKind {
    match kind {
        grax::JobKind::Create => WireJobKind::Create,
        grax::JobKind::Drop => WireJobKind::Drop,
    }
}

/// Copy a [`grax::IndexJobView`] into the canonical, version-stamped wire shape. `progress`
/// converts to a lossless decimal string here (never a bare JSON number, ADR-039/047) -- the same
/// point `grax-server`'s own equivalent conversion makes it.
pub fn index_job_to_wire(view: &grax::IndexJobView) -> WireIndexJob {
    WireIndexJob {
        format_version: WireVersion::CURRENT,
        job_id: view.job_id,
        kind: job_kind_to_wire(view.kind),
        index_id: view.index_id,
        generation: view.generation,
        label: view.label.clone(),
        property: view.property.clone(),
        state: WireIndexJobState::from(view.state),
        error: view.error.clone(),
        progress: view.progress.map(|p| p.to_string()),
    }
}

/// Deterministic plain-text rendering of a [`WireSchemaResponse`], independent of
/// `FormatSelection` (established precedent: `:schema`'s output never changes shape based on
/// `:format`). Reproduces `main.rs`'s pre-Story-11 `render_schema`'s contract exactly.
pub fn render_schema(schema: &WireSchemaResponse) -> String {
    let mut out = String::new();
    render_named_section(&mut out, "Labels", &schema.labels);
    render_named_section(&mut out, "Relationship types", &schema.relationship_types);
    render_named_section(&mut out, "Property keys", &schema.property_keys);
    out.pop();
    out
}

fn render_named_section(out: &mut String, heading: &str, names: &[String]) {
    out.push_str(&format!("{heading} ({}):\n", names.len()));
    for name in names {
        out.push_str(&format!("  {name:?}\n"));
    }
}

/// Exhaustive, wildcard-free mapping of the 4-variant `WireIndexState` to a fixed uppercase token.
fn render_wire_index_state(state: WireIndexState) -> &'static str {
    match state {
        WireIndexState::Building => "BUILDING",
        WireIndexState::Online => "ONLINE",
        WireIndexState::Failed => "FAILED",
        WireIndexState::Dropping => "DROPPING",
    }
}

/// Deterministic plain-text rendering of a [`WireIndexList`], independent of `FormatSelection`
/// (same precedent as `:schema`). Reproduces `main.rs`'s pre-Story-12 `render_indexes`'s contract
/// exactly.
pub fn render_indexes(indexes: &WireIndexList) -> String {
    let mut out = format!("Indexes ({}):\n", indexes.indexes.len());
    for descriptor in &indexes.indexes {
        out.push_str(&format!(
            "  label={:?} property={:?} index_id={} generation={} state={}\n",
            descriptor.label,
            descriptor.property,
            descriptor.index_id,
            descriptor.generation,
            render_wire_index_state(descriptor.state),
        ));
    }
    out.pop();
    out
}

fn render_wire_job_kind(kind: WireJobKind) -> &'static str {
    match kind {
        WireJobKind::Create => "CREATE",
        WireJobKind::Drop => "DROP",
    }
}

/// Exhaustive, wildcard-free mapping of the 6-variant `WireIndexJobState` to a fixed uppercase
/// token. Shared by both `:index-job`'s own rendering (below) and [`crate::presentation::
/// render_ddl_table`] (a `DdlPresentation`'s `state` is wire-owned already -- Phase 6 Slice 5,
/// sub-slice 5c, Story 1 -- so this function receives it directly, with no conversion at the call
/// site) -- the single point Stories 11-13 consolidate the two pre-existing, independently-duplicated
/// `render_job_state` copies (`main.rs` and `presentation.rs`) into.
pub(crate) fn render_index_job_state(state: WireIndexJobState) -> &'static str {
    match state {
        WireIndexJobState::Building => "BUILDING",
        WireIndexJobState::Online => "ONLINE",
        WireIndexJobState::Failed => "FAILED",
        WireIndexJobState::Cancelled => "CANCELLED",
        WireIndexJobState::Dropping => "DROPPING",
        WireIndexJobState::Removed => "REMOVED",
    }
}

/// Deterministic, single-line rendering of a [`WireIndexJob`], independent of `FormatSelection`
/// (same precedent as `:schema`/`:indexes`). Reproduces `main.rs`'s pre-Story-13 `render_index_job`'s
/// contract exactly -- including the `<none>` token for an absent `progress`/`error`, so
/// presence/absence is never ambiguous with an empty string.
pub fn render_index_job(job: &WireIndexJob) -> String {
    format!(
        "Job {}: kind={} index_id={} generation={} label={:?} property={:?} state={} \
         progress={} error={}",
        job.job_id,
        render_wire_job_kind(job.kind),
        job.index_id,
        job.generation,
        job.label,
        job.property,
        render_index_job_state(job.state),
        job.progress.as_deref().unwrap_or("<none>"),
        job.error
            .as_deref()
            .map(|e| format!("{e:?}"))
            .unwrap_or_else(|| "<none>".to_string()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Phase 6 Slice 4a, ported to the wire-DTO path by Phase 6 Slice 5, Story 12: exhaustively
    /// covers all 4 current `IndexState` catalog variants through the full `indexes_to_wire` +
    /// `render_indexes` pipeline -- one descriptor per native variant, so `index_state_to_wire`'s
    /// own mapping is proven exhaustive through conversion, not just `render_wire_index_state` in
    /// isolation on the already-converted wire enum. Proving this through real index-state
    /// transitions would require either nondeterministic background-scheduler timing (to observe a
    /// real `Building` -> `Online` transition) or fabricating `Failed`/`Dropping` states, neither of
    /// which is a deterministic, repeatable test. Every field on `IndexDescriptorView` is `pub`, so
    /// this is a direct test of pure functions, not a mock of private internals.
    #[test]
    fn indexes_to_wire_and_render_indexes_cover_all_four_catalog_states() {
        let descriptors = vec![
            grax::IndexDescriptorView {
                label: "Person".to_string(),
                property: "age".to_string(),
                index_id: 1,
                generation: 1,
                state: grax::IndexState::Building,
            },
            grax::IndexDescriptorView {
                label: "Company".to_string(),
                property: "name".to_string(),
                index_id: 2,
                generation: 3,
                state: grax::IndexState::Online,
            },
            grax::IndexDescriptorView {
                label: "Order".to_string(),
                property: "total".to_string(),
                index_id: 3,
                generation: 1,
                state: grax::IndexState::Failed,
            },
            grax::IndexDescriptorView {
                label: "Invoice".to_string(),
                property: "due".to_string(),
                index_id: 4,
                generation: 2,
                state: grax::IndexState::Dropping,
            },
        ];
        let rendered = render_indexes(&indexes_to_wire(&descriptors));
        assert_eq!(
            rendered,
            "Indexes (4):\n  label=\"Person\" property=\"age\" index_id=1 generation=1 \
             state=BUILDING\n  label=\"Company\" property=\"name\" index_id=2 generation=3 \
             state=ONLINE\n  label=\"Order\" property=\"total\" index_id=3 generation=1 \
             state=FAILED\n  label=\"Invoice\" property=\"due\" index_id=4 generation=2 \
             state=DROPPING"
        );
    }

    /// Phase 6 Slice 4b, ported to the wire-DTO path by Phase 6 Slice 5, Story 13: exhaustively
    /// covers all 6 `IndexJobState` variants through the full `index_job_to_wire` +
    /// `render_index_job` pipeline -- one job per native variant, so `WireIndexJobState::from`'s own
    /// mapping is proven exhaustive through conversion, not just `render_index_job_state` in
    /// isolation on the already-converted wire enum -- plus explicit progress/error rendering
    /// (present and absent) via synthetic `grax::IndexJobView` values. Same rationale as the
    /// `indexes` test above: proving all 6 states through real job transitions would require either
    /// nondeterministic scheduler timing or fabricating terminal states, neither deterministic.
    /// Every field on `IndexJobView` is `pub`, so this is a direct test of pure functions, not a
    /// mock of private internals.
    #[test]
    fn index_job_to_wire_and_render_index_job_cover_all_six_states() {
        let no_progress_no_error = grax::IndexJobView {
            job_id: 5,
            kind: grax::JobKind::Create,
            index_id: 3,
            generation: 1,
            label: "Person".to_string(),
            property: "age".to_string(),
            state: grax_core::IndexJobState::Building,
            error: None,
            progress: None,
        };
        assert_eq!(
            render_index_job(&index_job_to_wire(&no_progress_no_error)),
            "Job 5: kind=CREATE index_id=3 generation=1 label=\"Person\" property=\"age\" \
             state=BUILDING progress=<none> error=<none>"
        );

        let online = grax::IndexJobView {
            state: grax_core::IndexJobState::Online,
            ..no_progress_no_error.clone()
        };
        assert!(render_index_job(&index_job_to_wire(&online)).contains("state=ONLINE"));

        let with_progress_and_error = grax::IndexJobView {
            job_id: 9,
            kind: grax::JobKind::Drop,
            index_id: 4,
            generation: 2,
            label: "Company".to_string(),
            property: "size".to_string(),
            state: grax_core::IndexJobState::Failed,
            error: Some("value cannot be encoded".to_string()),
            progress: Some(42),
        };
        assert_eq!(
            render_index_job(&index_job_to_wire(&with_progress_and_error)),
            "Job 9: kind=DROP index_id=4 generation=2 label=\"Company\" property=\"size\" \
             state=FAILED progress=42 error=\"value cannot be encoded\""
        );

        let cancelled = grax::IndexJobView {
            state: grax_core::IndexJobState::Cancelled,
            ..no_progress_no_error.clone()
        };
        assert!(render_index_job(&index_job_to_wire(&cancelled)).contains("state=CANCELLED"));

        let dropping = grax::IndexJobView {
            state: grax_core::IndexJobState::Dropping,
            ..no_progress_no_error.clone()
        };
        assert!(render_index_job(&index_job_to_wire(&dropping)).contains("state=DROPPING"));

        let removed = grax::IndexJobView {
            state: grax_core::IndexJobState::Removed,
            ..no_progress_no_error
        };
        assert!(render_index_job(&index_job_to_wire(&removed)).contains("state=REMOVED"));
    }

    /// Phase 6 Slice 5, Story 11: `schema_to_wire` copies every field unchanged and stamps the
    /// current wire version.
    #[test]
    fn schema_to_wire_copies_every_field() {
        let schema = grax::SchemaView {
            labels: vec!["Person".to_string()],
            relationship_types: vec!["KNOWS".to_string()],
            property_keys: vec!["name".to_string()],
        };
        let wire = schema_to_wire(&schema);
        assert_eq!(wire.format_version, WireVersion::CURRENT);
        assert_eq!(wire.labels, vec!["Person".to_string()]);
        assert_eq!(wire.relationship_types, vec!["KNOWS".to_string()]);
        assert_eq!(wire.property_keys, vec!["name".to_string()]);

        assert_eq!(
            render_schema(&wire),
            "Labels (1):\n  \"Person\"\nRelationship types (1):\n  \"KNOWS\"\nProperty keys (1):\n  \"name\""
        );
    }
}
