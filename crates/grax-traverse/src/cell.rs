//! The cell a running pipeline holds per slot.

use std::collections::BTreeMap;

use grax_core::{EdgeId, NodeId, Value};

/// A slot's value during execution: a stored property value, an entity reference, or a runtime
/// container that may hold references. There is no `PartialEq`, because [`Value`] has none:
/// consumers compare cells through `grax_core::cmp`, by matching.
#[derive(Clone, Debug)]
pub enum EvalCell {
    /// Not yet bound.
    Empty,
    Value(Value),
    NodeRef(NodeId),
    EdgeRef(EdgeId),
    PathRef {
        nodes: Vec<NodeId>,
        edges: Vec<EdgeId>,
    },
    List(Vec<EvalCell>),
    Map(BTreeMap<String, EvalCell>),
}

impl EvalCell {
    /// The relationship this cell references, if it is an `EdgeRef`.
    pub fn as_edge(&self) -> Option<EdgeId> {
        match self {
            EvalCell::EdgeRef(id) => Some(*id),
            _ => None,
        }
    }
}

/// One hydrated output row.
pub type ResultRow = Vec<grax_core::ResultCell>;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use grax_core::{EdgeId, NodeId, ResultCell, Value};

    use super::{EvalCell, ResultRow};

    // `grax-query` keeps a `static NULL_CELL` (`eval.rs:126`): each shape must be const and `Sync`.
    static EMPTY: EvalCell = EvalCell::Empty;
    static NULL: EvalCell = EvalCell::Value(Value::Null);
    static NODE: EvalCell = EvalCell::NodeRef(NodeId(1));
    static EDGE: EvalCell = EvalCell::EdgeRef(EdgeId(2));
    static PATH: EvalCell = EvalCell::PathRef {
        nodes: Vec::new(),
        edges: Vec::new(),
    };
    static LIST: EvalCell = EvalCell::List(Vec::new());
    static MAP: EvalCell = EvalCell::Map(BTreeMap::new());

    fn assert_send_sync<T: Send + Sync>() {}

    /// Exhaustive with no wildcard, through the glob import `eval.rs` uses.
    fn shape(cell: &EvalCell) -> &'static str {
        use EvalCell::*;
        match cell {
            Empty => "empty",
            Value(_) => "value",
            NodeRef(_) => "node",
            EdgeRef(_) => "edge",
            PathRef { nodes: _, edges: _ } => "path",
            List(_) => "list",
            Map(_) => "map",
        }
    }

    fn statics() -> [&'static EvalCell; 7] {
        [&EMPTY, &NULL, &NODE, &EDGE, &PATH, &LIST, &MAP]
    }

    #[test]
    fn every_variant_is_const_constructible_and_sync() {
        assert_send_sync::<EvalCell>();
        let shapes: Vec<_> = statics().into_iter().map(shape).collect();
        assert_eq!(
            shapes,
            ["empty", "value", "node", "edge", "path", "list", "map"]
        );
    }

    #[test]
    fn as_edge_is_some_only_for_edge_refs() {
        for cell in statics() {
            let expected = matches!(cell, EvalCell::EdgeRef(_)).then_some(EdgeId(2));
            assert_eq!(cell.as_edge(), expected, "{cell:?}");
        }
    }

    #[test]
    fn variants_are_usable_as_functions() {
        let cells: Vec<EvalCell> = [EdgeId(5)].into_iter().map(EvalCell::EdgeRef).collect();
        let [cell] = cells.as_slice() else {
            panic!("one cell");
        };
        assert!(matches!(cell, EvalCell::EdgeRef(EdgeId(5))));
    }

    #[test]
    fn clone_keeps_nested_shape() {
        let nested = EvalCell::List(vec![EvalCell::Map(BTreeMap::from([(
            "k".to_owned(),
            EvalCell::PathRef {
                nodes: vec![NodeId(1), NodeId(2)],
                edges: vec![EdgeId(3)],
            },
        )]))]);
        let EvalCell::List(items) = nested.clone() else {
            panic!("clone changed the outer shape");
        };
        let [EvalCell::Map(map)] = items.as_slice() else {
            panic!("clone changed the inner shape");
        };
        assert!(matches!(
            &map["k"],
            EvalCell::PathRef { nodes, edges } if nodes == &[NodeId(1), NodeId(2)] && edges == &[EdgeId(3)]
        ));
    }

    #[test]
    fn result_row_is_a_vec_of_result_cells() {
        let row: ResultRow = vec![ResultCell::Value(Value::Null)];
        assert_eq!(row.len(), 1);
    }
}
