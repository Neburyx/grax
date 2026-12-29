//! One borrowed view over a runtime cell and a stored value, so that both are walked alike and
//! nothing is copied to be read.

use std::collections::btree_map::{self, BTreeMap};

use grax_core::resultcell::value_extra_bytes;
use grax_core::{EdgeId, NodeId, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::frame::{cell_bytes, cell_size};
use crate::preflight::value_depth;

/// A value held elsewhere.
#[derive(Clone, Copy)]
pub enum CellRef<'a> {
    Cell(&'a EvalCell),
    Value(&'a Value),
}

/// What a [`CellRef`] is. A list or a map is one whether stored or computed.
#[derive(Clone, Copy)]
pub enum View<'a> {
    Empty,
    /// Any [`Value`] but a list or a map.
    Scalar(&'a Value),
    List(ListRef<'a>),
    Map(MapRef<'a>),
    Node(NodeId),
    Edge(EdgeId),
    Path(&'a [NodeId], &'a [EdgeId]),
}

#[derive(Clone, Copy)]
pub enum ListRef<'a> {
    Cells(&'a [EvalCell]),
    Values(&'a [Value]),
}

#[derive(Clone, Copy)]
pub enum MapRef<'a> {
    Cells(&'a BTreeMap<String, EvalCell>),
    Values(&'a BTreeMap<String, Value>),
}

/// The entries of a map, in key order.
pub enum Entries<'a> {
    Cells(btree_map::Iter<'a, String, EvalCell>),
    Values(btree_map::Iter<'a, String, Value>),
}

impl<'a> CellRef<'a> {
    pub fn view(self) -> View<'a> {
        let value = match self {
            CellRef::Value(value) => value,
            CellRef::Cell(EvalCell::Value(value)) => value,
            CellRef::Cell(cell) => {
                return match cell {
                    EvalCell::Value(_) => unreachable!("matched above"),
                    EvalCell::Empty => View::Empty,
                    EvalCell::NodeRef(id) => View::Node(*id),
                    EvalCell::EdgeRef(id) => View::Edge(*id),
                    EvalCell::PathRef { nodes, edges } => View::Path(nodes, edges),
                    EvalCell::List(items) => View::List(ListRef::Cells(items)),
                    EvalCell::Map(map) => View::Map(MapRef::Cells(map)),
                }
            }
        };
        match value {
            Value::List(items) => View::List(ListRef::Values(items)),
            Value::Map(map) => View::Map(MapRef::Values(map)),
            scalar => View::Scalar(scalar),
        }
    }

    /// The bytes a copy would hold beyond its own size, as [`cell_size`] counts them.
    pub fn size(self) -> usize {
        match self {
            CellRef::Cell(cell) => cell_size(cell),
            CellRef::Value(value) => value_extra_bytes(value),
        }
    }

    /// [`CellRef::size`], refusing nesting past the bound of a result.
    pub(crate) fn bounded_size(self) -> Result<usize, TraverseError> {
        match self {
            CellRef::Cell(cell) => cell_bytes(cell, 0),
            CellRef::Value(value) => {
                value_depth(value, 0)?;
                Ok(value_extra_bytes(value))
            }
        }
    }

    /// A copy to keep.
    pub fn to_cell(self) -> EvalCell {
        match self {
            CellRef::Cell(cell) => cell.clone(),
            CellRef::Value(value) => EvalCell::Value(value.clone()),
        }
    }
}

impl<'a> ListRef<'a> {
    pub fn len(self) -> usize {
        match self {
            ListRef::Cells(items) => items.len(),
            ListRef::Values(items) => items.len(),
        }
    }

    /// The item at `index`, which is below [`ListRef::len`].
    pub fn get(self, index: usize) -> CellRef<'a> {
        match self {
            ListRef::Cells(items) => CellRef::Cell(&items[index]),
            ListRef::Values(items) => CellRef::Value(&items[index]),
        }
    }
}

impl<'a> MapRef<'a> {
    pub fn len(self) -> usize {
        match self {
            MapRef::Cells(map) => map.len(),
            MapRef::Values(map) => map.len(),
        }
    }

    pub fn get(self, key: &str) -> Option<CellRef<'a>> {
        match self {
            MapRef::Cells(map) => map.get(key).map(CellRef::Cell),
            MapRef::Values(map) => map.get(key).map(CellRef::Value),
        }
    }

    pub fn entries(self) -> Entries<'a> {
        match self {
            MapRef::Cells(map) => Entries::Cells(map.iter()),
            MapRef::Values(map) => Entries::Values(map.iter()),
        }
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = (&'a str, CellRef<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Entries::Cells(map) => map.next().map(|(k, v)| (k.as_str(), CellRef::Cell(v))),
            Entries::Values(map) => map.next().map(|(k, v)| (k.as_str(), CellRef::Value(v))),
        }
    }
}
