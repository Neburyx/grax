//! Compact rendering for a single hydrated node, resolving schema names through the shared wire
//! resolver trait and delegating property values to the scalar renderer.

use grax::NodeSnapshot;
use grax_wire::{EntityNameResolver, WireError};

use crate::render_value;

/// Render `node` in the phase specification's compact form, e.g. `(:Person {name:"Ada"})`.
///
/// Every label and property key is resolved through `resolver`; a resolver miss propagates as
/// `Err(WireError::UnresolvedName)` rather than fabricating, omitting, or falling back to a numeric
/// id. Label order follows `node.labels`; property order follows `PropMap`'s ascending numeric
/// `PropKeyId` order. Database lineage and the node id are intentionally absent from the compact
/// display.
pub fn render_node(
    node: &NodeSnapshot,
    resolver: &dyn EntityNameResolver,
) -> Result<String, WireError> {
    let mut out = String::new();
    out.push('(');

    for &label in &node.labels {
        out.push(':');
        out.push_str(resolver.label(label)?);
    }

    if !node.props.is_empty() {
        if !node.labels.is_empty() {
            out.push(' ');
        }
        out.push('{');
        for (i, (&key, value)) in node.props.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(resolver.propkey(key)?);
            out.push(':');
            out.push_str(&render_value(value));
        }
        out.push('}');
    }

    out.push(')');
    Ok(out)
}
