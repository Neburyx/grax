//! The `ModelGraph` oracle: a simple, obviously-correct in-memory reference the real engine is
//! checked against. `RemoveProp` and `SetProp(_, null)` are the **same** observable transition
//! (ADR-069 — null by absence).

use grax_core::{Direction, Value};
use std::collections::BTreeMap;

/// Which entity an op targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntityRef {
    Node(u64),
    Edge(u64),
}

/// A mutation in the oracle alphabet.
#[derive(Clone, Debug)]
pub enum Op {
    AddNode {
        id: u64,
        labels: Vec<u32>,
    },
    AddEdge {
        id: u64,
        src: u64,
        dst: u64,
        ty: u32,
    },
    SetProp {
        entity: EntityRef,
        key: u32,
        value: Value,
    },
    RemoveProp {
        entity: EntityRef,
        key: u32,
    },
    AddLabel {
        node: u64,
        label: u32,
    },
    RemoveLabel {
        node: u64,
        label: u32,
    },
    DeleteNode {
        id: u64,
    },
    DeleteEdge {
        id: u64,
    },
}

#[derive(Clone, Debug, Default)]
pub struct ModelNode {
    pub labels: Vec<u32>,
    pub props: BTreeMap<u32, Value>,
}

#[derive(Clone, Debug)]
pub struct ModelEdge {
    pub src: u64,
    pub dst: u64,
    pub ty: u32,
    pub props: BTreeMap<u32, Value>,
}

/// The reference graph.
#[derive(Clone, Debug, Default)]
pub struct ModelGraph {
    pub nodes: BTreeMap<u64, ModelNode>,
    pub edges: BTreeMap<u64, ModelEdge>,
}

impl ModelGraph {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply one op. Ignores structurally-invalid ops (e.g. an edge to a missing node) the way a
    /// rejected transaction would leave state unchanged.
    pub fn apply(&mut self, op: &Op) {
        match op {
            Op::AddNode { id, labels } => {
                self.nodes.entry(*id).or_default().labels = dedup_sorted(labels);
            }
            Op::AddEdge { id, src, dst, ty } => {
                if self.nodes.contains_key(src) && self.nodes.contains_key(dst) {
                    self.edges.insert(
                        *id,
                        ModelEdge {
                            src: *src,
                            dst: *dst,
                            ty: *ty,
                            props: BTreeMap::new(),
                        },
                    );
                }
            }
            // ADR-069: SET p = null is identical to REMOVE p (null by absence).
            Op::SetProp {
                entity,
                key,
                value: Value::Null,
            } => self.remove_prop(*entity, *key),
            Op::SetProp { entity, key, value } => {
                if let Some(props) = self.props_mut(*entity) {
                    props.insert(*key, value.clone());
                }
            }
            Op::RemoveProp { entity, key } => self.remove_prop(*entity, *key),
            Op::AddLabel { node, label } => {
                if let Some(n) = self.nodes.get_mut(node) {
                    if !n.labels.contains(label) {
                        n.labels.push(*label);
                        n.labels.sort_unstable();
                    }
                }
            }
            Op::RemoveLabel { node, label } => {
                if let Some(n) = self.nodes.get_mut(node) {
                    n.labels.retain(|l| l != label);
                }
            }
            Op::DeleteNode { id } => {
                // detach-style: drop incident edges too (keeps "no dangling edges" invariant)
                self.edges.retain(|_, e| e.src != *id && e.dst != *id);
                self.nodes.remove(id);
            }
            Op::DeleteEdge { id } => {
                self.edges.remove(id);
            }
        }
    }

    fn props_mut(&mut self, e: EntityRef) -> Option<&mut BTreeMap<u32, Value>> {
        match e {
            EntityRef::Node(id) => self.nodes.get_mut(&id).map(|n| &mut n.props),
            EntityRef::Edge(id) => self.edges.get_mut(&id).map(|e| &mut e.props),
        }
    }

    fn remove_prop(&mut self, e: EntityRef, key: u32) {
        if let Some(p) = self.props_mut(e) {
            p.remove(&key);
        }
    }

    /// Out-degree of a node (for topology parity checks).
    pub fn out_degree(&self, node: u64) -> u64 {
        self.edges.values().filter(|e| e.src == node).count() as u64
    }

    // ---- exact graph statistics (P1 oracle parity, ADR-062) --------------------------------

    /// Exact live node count.
    pub fn node_count(&self) -> u64 {
        self.nodes.len() as u64
    }

    /// Exact live edge count.
    pub fn edge_count(&self) -> u64 {
        self.edges.len() as u64
    }

    /// Exact live cardinality of nodes carrying `label`.
    pub fn label_cardinality(&self, label: u32) -> u64 {
        self.nodes
            .values()
            .filter(|n| n.labels.contains(&label))
            .count() as u64
    }

    /// Exact live edge count of relationship type `ty`.
    pub fn reltype_count(&self, ty: u32) -> u64 {
        self.edges.values().filter(|e| e.ty == ty).count() as u64
    }

    // ---- topology parity (mirrors `grax_topology::Topology` semantics exactly) --------------

    /// Neighbor set matching `Topology::neighbors`: each item is `(edge, other, ty, dir_tag)` with
    /// `dir_tag` = 0 for `Outgoing`, 1 for `Incoming`. Under `Both` a self-loop is emitted **once**
    /// (as `Outgoing`) — the incoming stream skips an edge whose neighbor is the node itself, which
    /// is exactly the engine's `src == node` dedup. Result is sorted (canonical for comparison).
    pub fn neighbors(
        &self,
        node: u64,
        dir: Direction,
        ty: Option<u32>,
    ) -> Vec<(u64, u64, u32, u8)> {
        let ty_ok = |t: u32| ty.is_none_or(|f| f == t);
        let mut v = Vec::new();
        if matches!(dir, Direction::Outgoing | Direction::Both) {
            for (&eid, e) in &self.edges {
                if e.src == node && ty_ok(e.ty) {
                    v.push((eid, e.dst, e.ty, 0));
                }
            }
        }
        if matches!(dir, Direction::Incoming | Direction::Both) {
            for (&eid, e) in &self.edges {
                if e.dst == node && ty_ok(e.ty) {
                    if matches!(dir, Direction::Both) && e.src == node {
                        continue; // self-loop already emitted as Outgoing
                    }
                    v.push((eid, e.src, e.ty, 1));
                }
            }
        }
        v.sort_unstable();
        v
    }

    /// Degree matching `Topology::degree`: `Both` counts a self-loop **once**
    /// (`out + in − self_loops`).
    pub fn degree(&self, node: u64, dir: Direction, ty: Option<u32>) -> u64 {
        let ty_ok = |t: u32| ty.is_none_or(|f| f == t);
        let out = self
            .edges
            .values()
            .filter(|e| e.src == node && ty_ok(e.ty))
            .count() as u64;
        let inc = self
            .edges
            .values()
            .filter(|e| e.dst == node && ty_ok(e.ty))
            .count() as u64;
        match dir {
            Direction::Outgoing => out,
            Direction::Incoming => inc,
            Direction::Both => {
                let selfl = self
                    .edges
                    .values()
                    .filter(|e| e.src == node && e.dst == node && ty_ok(e.ty))
                    .count() as u64;
                out + inc - selfl
            }
        }
    }

    /// Bound-endpoint lookup matching `Topology::edges_between`: each item is `(edge, ty, dir_tag)`.
    /// `Outgoing` finds stored `from → into`, `Incoming` finds stored `into → from`; under `Both` a
    /// self-loop query (`from == into`) is deduplicated to one `Outgoing`. Result is sorted.
    pub fn edges_between(
        &self,
        from: u64,
        into: u64,
        dir: Direction,
        ty: Option<u32>,
    ) -> Vec<(u64, u32, u8)> {
        let ty_ok = |t: u32| ty.is_none_or(|f| f == t);
        let mut v = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        if matches!(dir, Direction::Outgoing | Direction::Both) {
            for (&eid, e) in &self.edges {
                if e.src == from && e.dst == into && ty_ok(e.ty) {
                    seen.insert(eid);
                    v.push((eid, e.ty, 0));
                }
            }
        }
        if matches!(dir, Direction::Incoming | Direction::Both) {
            for (&eid, e) in &self.edges {
                if e.src == into && e.dst == from && ty_ok(e.ty) {
                    if matches!(dir, Direction::Both) && seen.contains(&eid) {
                        continue;
                    }
                    v.push((eid, e.ty, 1));
                }
            }
        }
        v.sort_unstable();
        v
    }

    /// The maximum per-node **total** adjacency-entry count (out + in, a self-loop counted twice) —
    /// the quantity `max_degree_upper_bound` tracks (a scan-cost proxy, stale-high after deletes).
    /// The engine's upper bound must be `>=` this.
    pub fn max_total_degree(&self) -> u64 {
        self.nodes
            .keys()
            .map(|&n| {
                let out = self.edges.values().filter(|e| e.src == n).count() as u64;
                let inc = self.edges.values().filter(|e| e.dst == n).count() as u64;
                out + inc
            })
            .max()
            .unwrap_or(0)
    }
}

fn dedup_sorted(labels: &[u32]) -> Vec<u32> {
    let mut v = labels.to_vec();
    v.sort_unstable();
    v.dedup();
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_null_equals_remove_prop() {
        let mut a = ModelGraph::new();
        let mut b = ModelGraph::new();
        a.apply(&Op::AddNode {
            id: 1,
            labels: vec![],
        });
        b.apply(&Op::AddNode {
            id: 1,
            labels: vec![],
        });
        a.apply(&Op::SetProp {
            entity: EntityRef::Node(1),
            key: 7,
            value: Value::Int(5),
        });
        b.apply(&Op::SetProp {
            entity: EntityRef::Node(1),
            key: 7,
            value: Value::Int(5),
        });
        // SET p = null  vs  REMOVE p  -> identical observable state (ADR-069)
        a.apply(&Op::SetProp {
            entity: EntityRef::Node(1),
            key: 7,
            value: Value::Null,
        });
        b.apply(&Op::RemoveProp {
            entity: EntityRef::Node(1),
            key: 7,
        });
        assert!(!a.nodes[&1].props.contains_key(&7));
        assert!(!b.nodes[&1].props.contains_key(&7));
    }

    #[test]
    fn delete_node_detaches_edges() {
        let mut g = ModelGraph::new();
        g.apply(&Op::AddNode {
            id: 1,
            labels: vec![],
        });
        g.apply(&Op::AddNode {
            id: 2,
            labels: vec![],
        });
        g.apply(&Op::AddEdge {
            id: 10,
            src: 1,
            dst: 2,
            ty: 0,
        });
        g.apply(&Op::DeleteNode { id: 1 });
        assert!(g.edges.is_empty(), "no dangling edges after node delete");
    }
}
