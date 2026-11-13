//! Compact rendering for a single standalone edge, resolving its relationship type and property
//! keys through the shared wire resolver trait and delegating property values to the scalar renderer.

use grax::EdgeSnapshot;
use grax_wire::{EntityNameResolver, WireError};

use crate::render_value;

/// Render `edge` in its compact standalone form, e.g. `[:KNOWS {since:2020}]`.
///
/// The relationship type is resolved through `resolver` and always emitted, since `edge.ty` is
/// mandatory and singular. Property keys are likewise resolved through `resolver` and rendered in
/// `PropMap`'s native ascending numeric order; a resolver miss propagates as
/// `Err(WireError::UnresolvedName)` rather than fabricating, omitting, or falling back to a numeric
/// id. Database lineage, the edge's own id, and its endpoints are intentionally absent from this
/// standalone display — endpoint context belongs to path rendering.
pub fn render_edge(
    edge: &EdgeSnapshot,
    resolver: &dyn EntityNameResolver,
) -> Result<String, WireError> {
    let mut out = String::new();
    out.push('[');
    out.push(':');
    out.push_str(resolver.reltype(edge.ty)?);

    if !edge.props.is_empty() {
        out.push_str(" {");
        for (i, (&key, value)) in edge.props.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(resolver.propkey(key)?);
            out.push(':');
            out.push_str(&render_value(value));
        }
        out.push('}');
    }

    out.push(']');
    Ok(out)
}
