//! Compact rendering for a hydrated path, chaining the landed node/edge formatters and honoring
//! each edge's true stored direction relative to path traversal.

use grax::{EdgeSnapshot, PathSnapshot};

use crate::catalog::populate_path_names;
use crate::error::PathRenderError;
use crate::{render_edge, render_node, OwnedEntityNames, RenderError, RenderSource};

#[derive(Clone, Copy)]
enum Direction {
    Forward,
    Backward,
}

fn classify_segment(
    index: usize,
    preceding: grax::NodeId,
    following: grax::NodeId,
    edge: &EdgeSnapshot,
) -> Result<Direction, PathRenderError> {
    if edge.src == preceding && edge.dst == following {
        Ok(Direction::Forward)
    } else if edge.src == following && edge.dst == preceding {
        Ok(Direction::Backward)
    } else {
        Err(PathRenderError::InconsistentSegment {
            index,
            edge: edge.id,
            preceding,
            following,
            src: edge.src,
            dst: edge.dst,
        })
    }
}

/// Render `path` in traversal order by hydrating each referenced node and edge record through
/// `storage`, validating that every hydrated edge actually connects the two nodes it is positioned
/// between, and reusing the landed [`render_node`]/[`render_edge`] formatters over one shared,
/// storage-backed name table.
///
/// Each node and edge occurrence is hydrated through `storage`'s own view (a fresh committed
/// snapshot per call if `storage` is a [`grax_storage::Database`], or the live uncommitted view if
/// it is a [`grax::WriteTxn`] -- see [`crate::RenderSource`]; an accepted, unavoidable cost
/// proportional to path length either way); the catalog used for schema-name resolution is acquired
/// exactly once for the whole path and shared across every hydrated entity. A node/edge id with no
/// current record, an inconsistent path shape, or a segment whose edge does not connect its
/// positioned nodes are all typed [`RenderError`] failures — the operation never fabricates a name,
/// a direction, or partial output.
pub fn render_path_from_storage(
    path: &PathSnapshot,
    storage: &dyn RenderSource,
) -> Result<String, RenderError> {
    if path.nodes.len().checked_sub(1) != Some(path.edges.len()) {
        return Err(RenderError::InvalidPath(PathRenderError::LengthMismatch {
            nodes: path.nodes.len(),
            edges: path.edges.len(),
        }));
    }

    let mut nodes = Vec::with_capacity(path.nodes.len());
    for &id in &path.nodes {
        let node = storage.node(id)?.ok_or(PathRenderError::MissingNode(id))?;
        nodes.push(node);
    }

    let mut edges = Vec::with_capacity(path.edges.len());
    for &id in &path.edges {
        let edge = storage.edge(id)?.ok_or(PathRenderError::MissingEdge(id))?;
        edges.push(edge);
    }

    let mut directions = Vec::with_capacity(edges.len());
    for (i, edge) in edges.iter().enumerate() {
        let preceding = path.nodes[i];
        let following = path.nodes[i + 1];
        directions.push(classify_segment(i, preceding, following, edge)?);
    }

    let catalog = storage.catalog()?;
    let mut names = OwnedEntityNames::new();
    populate_path_names(&nodes, &edges, &*catalog, &mut names)?;

    let mut out = String::new();
    out.push_str(&render_node(&nodes[0], &names)?);
    for (i, edge) in edges.iter().enumerate() {
        match directions[i] {
            Direction::Forward => {
                out.push('-');
                out.push_str(&render_edge(edge, &names)?);
                out.push_str("->");
            }
            Direction::Backward => {
                out.push_str("<-");
                out.push_str(&render_edge(edge, &names)?);
                out.push('-');
            }
        }
        out.push_str(&render_node(&nodes[i + 1], &names)?);
    }
    Ok(out)
}
