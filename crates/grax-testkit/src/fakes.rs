//! Test **fakes**. `FakeTopology` is a **test-local** `Topology` impl — deliberately **not** a
//! `grax_topology::TopologyImpl` variant (P0C gate:
//! `topology_enum_dispatch_and_fake_is_not_a_variant`). It locks
//! the `neighbors`/`degree`/`edges_between` semantics (incoming/outgoing/both, typed/untyped,
//! self-loop dedup) and can inject a mid-iteration fault (typed error, never a silent empty range).

use grax_core::{
    DatabaseId, Direction, EdgeId, EdgeRef, EdgeSnapshot, LabelId, NodeId, NodeSnapshot, PropKeyId,
    PropMap, RelTypeId,
};
use grax_storage::{Catalog, Storage, StorageError};
use grax_topology::{Neighbors, Topology, TopologyError};
use std::collections::{BTreeMap, BTreeSet};

/// (edge, other-endpoint, type)
type Adj = Vec<(u64, u64, u32)>;

/// An in-memory topology for tests. NOT a production backend.
#[derive(Default)]
pub struct FakeTopology {
    out: BTreeMap<u64, Adj>,
    inc: BTreeMap<u64, Adj>,
    fault_nodes: BTreeSet<u64>,
}

impl FakeTopology {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_edge(&mut self, edge: u64, src: u64, dst: u64, ty: u32) {
        self.out.entry(src).or_default().push((edge, dst, ty));
        self.inc.entry(dst).or_default().push((edge, src, ty));
    }

    /// Make `node` yield a typed error partway through a scan (fault injection).
    pub fn inject_fault(&mut self, node: u64) {
        self.fault_nodes.insert(node);
    }

    fn collect(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Vec<Result<EdgeRef, TopologyError>> {
        let node = n.get();
        let want = |ty: u32| t.map(|r| r.get() == ty).unwrap_or(true);
        let mut items: Vec<Result<EdgeRef, TopologyError>> = Vec::new();
        let mut seen: BTreeSet<u64> = BTreeSet::new();

        if matches!(d, Direction::Outgoing | Direction::Both) {
            if let Some(adj) = self.out.get(&node) {
                for &(e, other, ty) in adj {
                    if want(ty) {
                        seen.insert(e);
                        items.push(Ok(EdgeRef {
                            edge: EdgeId(e),
                            other: NodeId(other),
                            ty: RelTypeId(ty),
                            dir: Direction::Outgoing,
                        }));
                    }
                }
            }
        }
        if matches!(d, Direction::Incoming | Direction::Both) {
            if let Some(adj) = self.inc.get(&node) {
                for &(e, other, ty) in adj {
                    // under Both, a self-loop already emitted as Outgoing is deduplicated
                    if want(ty) && !(matches!(d, Direction::Both) && seen.contains(&e)) {
                        items.push(Ok(EdgeRef {
                            edge: EdgeId(e),
                            other: NodeId(other),
                            ty: RelTypeId(ty),
                            dir: Direction::Incoming,
                        }));
                    }
                }
            }
        }
        if self.fault_nodes.contains(&node) {
            items.push(Err(TopologyError::Storage(StorageError::Io(
                "injected mid-iteration fault".into(),
            ))));
        }
        items
    }
}

impl Topology for FakeTopology {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        Ok(Neighbors::owned(self.collect(n, d, t)))
    }

    fn degree(&self, n: NodeId, d: Direction, t: Option<RelTypeId>) -> Result<u64, TopologyError> {
        // equals the count of successful neighbor items (Both counts a self-loop once)
        Ok(self.collect(n, d, t).iter().filter(|r| r.is_ok()).count() as u64)
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        let items = self
            .collect(from, d, t)
            .into_iter()
            .filter(|r| match r {
                Ok(er) => er.other == into,
                Err(_) => true, // propagate faults
            })
            .collect();
        Ok(Neighbors::owned(items))
    }
}

/// An in-memory `Storage`/`Catalog` for round-trip tests. NOT a production backend.
pub struct FakeStorage {
    db: DatabaseId,
    nodes: BTreeMap<u64, (Vec<u32>, PropMap)>,
    edges: BTreeMap<u64, (u32, u64, u64, PropMap)>,
    labels: BTreeMap<String, u32>,
    reltypes: BTreeMap<String, u32>,
    propkeys: BTreeMap<String, u32>,
}

impl FakeStorage {
    pub fn new(db: DatabaseId) -> Self {
        FakeStorage {
            db,
            nodes: BTreeMap::new(),
            edges: BTreeMap::new(),
            labels: BTreeMap::new(),
            reltypes: BTreeMap::new(),
            propkeys: BTreeMap::new(),
        }
    }

    pub fn put_node(&mut self, id: u64, labels: Vec<u32>, props: PropMap) {
        self.nodes.insert(id, (labels, props));
    }
    pub fn put_edge(&mut self, id: u64, ty: u32, src: u64, dst: u64, props: PropMap) {
        self.edges.insert(id, (ty, src, dst, props));
    }
    pub fn intern_label(&mut self, name: &str, id: u32) {
        self.labels.insert(name.to_owned(), id);
    }
    pub fn intern_reltype(&mut self, name: &str, id: u32) {
        self.reltypes.insert(name.to_owned(), id);
    }
    pub fn intern_propkey(&mut self, name: &str, id: u32) {
        self.propkeys.insert(name.to_owned(), id);
    }
}

impl Storage for FakeStorage {
    fn database_id(&self) -> DatabaseId {
        self.db
    }
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, StorageError> {
        Ok(self
            .nodes
            .get(&id.get())
            .map(|(labels, props)| NodeSnapshot {
                db: self.db,
                id,
                labels: labels.iter().map(|l| LabelId(*l)).collect(),
                props: props.clone(),
            }))
    }
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, StorageError> {
        Ok(self
            .edges
            .get(&id.get())
            .map(|(ty, src, dst, props)| EdgeSnapshot {
                db: self.db,
                id,
                ty: RelTypeId(*ty),
                src: NodeId(*src),
                dst: NodeId(*dst),
                props: props.clone(),
            }))
    }
}

impl Catalog for FakeStorage {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        Ok(self.labels.get(name).map(|i| LabelId(*i)))
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        Ok(self
            .labels
            .iter()
            .find(|(_, v)| **v == id.get())
            .map(|(k, _)| k.clone()))
    }
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        Ok(self.reltypes.get(name).map(|i| RelTypeId(*i)))
    }
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        Ok(self
            .reltypes
            .iter()
            .find(|(_, v)| **v == id.get())
            .map(|(k, _)| k.clone()))
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        Ok(self.propkeys.get(name).map(|i| PropKeyId(*i)))
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        Ok(self
            .propkeys
            .iter()
            .find(|(_, v)| **v == id.get())
            .map(|(k, _)| k.clone()))
    }
}
