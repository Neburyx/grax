//! Grax topology: adjacency views over the storage read products.
//!
//! [`Topology`] is the traversal-facing adjacency contract. [`StoreProductTopology`] implements it
//! once, generically, over any sealed [`grax_storage::TopologyReadProduct`]: a `SnapshotRead`
//! (one coherent committed snapshot) or a `LocalRead` (one live write owner, including its pending
//! effects). [`TopologyImpl`] is the closed, statically dispatched selector over the store-backed
//! product; test fakes implement [`Topology`] directly and are never a selector variant.
//!
//! Semantics shared by every implementation:
//! - outgoing items precede incoming items;
//! - `Direction::Both` emits a self-loop once, as `Outgoing`, and its degree is
//!   `out + in - self_loops`;
//! - every yielded [`EdgeRef`] reports a primitive direction (`Outgoing` or `Incoming`);
//! - a missing node yields an empty stream, zero degree, and an empty pair result;
//! - storage failures surface as typed [`TopologyError::Storage`] values, never as silent ends.

#![forbid(unsafe_code)]

use std::marker::PhantomData;

use grax_core::{Direction, EdgeId, EdgeRef, ErrorCode, MemoryGovernor, NodeId, RelTypeId};
use grax_storage::StorageError;

/// Storage `degree` direction tags (`grax_storage::Database::degree`).
const DEGREE_OUTGOING: u8 = 0;
const DEGREE_INCOMING: u8 = 1;

/// Topology failures.
#[derive(Debug, thiserror::Error)]
pub enum TopologyError {
    /// A storage read failed. Display includes the inner error; `source()` is that `StorageError`.
    #[error("topology storage error: {0}")]
    Storage(#[from] StorageError),
    /// A caller required a node that does not exist. Topology reads themselves treat a missing node
    /// as empty / zero and never construct this.
    #[error("node {0} does not exist")]
    MissingNode(NodeId),
}

impl TopologyError {
    /// Stable classification. Exhaustive, no wildcard: a new variant must be classified here.
    pub const fn code(&self) -> ErrorCode {
        match self {
            TopologyError::Storage(e) => e.code(),
            TopologyError::MissingNode(_) => ErrorCode::NodeNotFound,
        }
    }
}

/// Adjacency access used by traversal and query execution.
pub trait Topology {
    /// The neighbor stream, borrowing the topology for `'read`.
    type Neighbors<'read>: Iterator<Item = Result<EdgeRef, TopologyError>> + 'read
    where
        Self: 'read;

    /// Neighbors of `n` in direction `d`, optionally restricted to relationship type `t`.
    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError>;

    /// The number of successful items [`Topology::neighbors`] yields for the same arguments.
    fn degree(&self, n: NodeId, d: Direction, t: Option<RelTypeId>) -> Result<u64, TopologyError>;

    /// Edges joining `from` and `into`: `Outgoing` finds stored `from -> into`, `Incoming` finds
    /// stored `into -> from`, `Both` is their union (a `from == into` query yields each self-loop
    /// once, as `Outgoing`). Every item's `other` is `into`.
    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError>;
}

/// Streaming neighbor cursor over one node's outgoing then incoming adjacency cursors.
///
/// Items are pulled one at a time from the storage cursors; nothing is buffered.
pub struct StoreCursor<'t, C = grax_storage::AdjCursor> {
    out: Option<C>,
    inc: Option<C>,
    node: u64,
    /// Set under `Both` only: the outgoing pass already emitted every self-loop.
    skip_incoming_self_loops: bool,
    /// Ties the stream to its topology borrow without adding any auto-trait constraint.
    _borrow: PhantomData<&'t ()>,
}

impl<C> Iterator for StoreCursor<'_, C>
where
    C: Iterator<Item = Result<(u64, u64, u32), StorageError>>,
{
    type Item = Result<EdgeRef, TopologyError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.out.as_mut().and_then(Iterator::next) {
            return Some(
                item.map(|(edge, other, ty)| edge_ref(edge, other, ty, Direction::Outgoing))
                    .map_err(TopologyError::from),
            );
        }
        let inc = self.inc.as_mut()?;
        loop {
            match inc.next()? {
                Ok((_, other, _)) if self.skip_incoming_self_loops && other == self.node => {}
                Ok((edge, other, ty)) => {
                    return Some(Ok(edge_ref(edge, other, ty, Direction::Incoming)))
                }
                Err(e) => return Some(Err(TopologyError::Storage(e))),
            }
        }
    }
}

/// The neighbor stream returned by [`Topology::neighbors`] / [`Topology::edges_between`].
pub enum Neighbors<'t, C = grax_storage::AdjCursor> {
    /// Streams from storage adjacency cursors.
    Store(Box<StoreCursor<'t, C>>),
    /// An already-bounded item list (pair lookups and test fakes).
    Owned(std::vec::IntoIter<Result<EdgeRef, TopologyError>>),
}

impl<C> Neighbors<'_, C> {
    /// A stream over an already-collected item list.
    pub fn owned(items: Vec<Result<EdgeRef, TopologyError>>) -> Self {
        Neighbors::Owned(items.into_iter())
    }
}

impl<C> Iterator for Neighbors<'_, C>
where
    C: Iterator<Item = Result<(u64, u64, u32), StorageError>>,
{
    type Item = Result<EdgeRef, TopologyError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Neighbors::Store(cur) => cur.next(),
            Neighbors::Owned(items) => items.next(),
        }
    }
}

/// Topology over one owned storage read product and an optional memory governor that charges
/// each open adjacency cursor.
pub struct StoreProductTopology<R: grax_storage::TopologyReadProduct> {
    read: R,
    governor: Option<MemoryGovernor>,
}

impl<R: grax_storage::TopologyReadProduct> StoreProductTopology<R> {
    /// A topology over `read` whose cursors are not governor-charged.
    pub fn new(read: R) -> Self {
        StoreProductTopology {
            read,
            governor: None,
        }
    }

    /// A topology over `read` whose adjacency cursors are charged to `governor`.
    pub fn with_governor(read: R, governor: MemoryGovernor) -> Self {
        StoreProductTopology {
            read,
            governor: Some(governor),
        }
    }

    /// The read product every topology read goes through.
    pub fn read(&self) -> &R {
        &self.read
    }
}

impl<R: grax_storage::TopologyReadProduct> Topology for StoreProductTopology<R> {
    type Neighbors<'read>
        = Neighbors<'read, R::AdjCursor<'read>>
    where
        Self: 'read;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        let node = n.get();
        let ty = t.map(RelTypeId::get);
        let governor = self.governor.as_ref();
        // Every cursor is opened here, before the stream exists, so an open (or governor) failure
        // is this call's `Err`, never a later stream item.
        let out = match d {
            Direction::Outgoing | Direction::Both => {
                Some(self.read.out_cursor(node, ty, governor)?)
            }
            Direction::Incoming => None,
        };
        let inc = match d {
            Direction::Incoming | Direction::Both => Some(self.read.in_cursor(node, ty, governor)?),
            Direction::Outgoing => None,
        };
        Ok(Neighbors::Store(Box::new(StoreCursor {
            out,
            inc,
            node,
            skip_incoming_self_loops: matches!(d, Direction::Both),
            _borrow: PhantomData,
        })))
    }

    fn degree(&self, n: NodeId, d: Direction, t: Option<RelTypeId>) -> Result<u64, TopologyError> {
        let node = n.get();
        let ty = t.map(RelTypeId::get);
        match d {
            Direction::Outgoing => Ok(self.read.degree(node, DEGREE_OUTGOING, ty)?),
            Direction::Incoming => Ok(self.read.degree(node, DEGREE_INCOMING, ty)?),
            Direction::Both => {
                let out = self.read.degree(node, DEGREE_OUTGOING, ty)?;
                let inc = self.read.degree(node, DEGREE_INCOMING, ty)?;
                let self_loops = self.read.self_loop_degree(node, ty)?;
                out.checked_add(inc)
                    .and_then(|sum| sum.checked_sub(self_loops))
                    .ok_or(TopologyError::Storage(StorageError::CounterOverflow(
                        "topology both-direction degree",
                    )))
            }
        }
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        let ty = t.map(RelTypeId::get);
        let mut items = Vec::new();
        if matches!(d, Direction::Outgoing | Direction::Both) {
            for (edge, ty) in self.read.pair(from.get(), into.get(), ty, true)? {
                items.push(Ok(edge_ref(edge, into.get(), ty, Direction::Outgoing)));
            }
        }
        // With `from == into` the incoming pass would find exactly the self-loops already emitted.
        if matches!(d, Direction::Incoming) || (matches!(d, Direction::Both) && from != into) {
            for (edge, ty) in self.read.pair(from.get(), into.get(), ty, false)? {
                items.push(Ok(edge_ref(edge, into.get(), ty, Direction::Incoming)));
            }
        }
        Ok(Neighbors::owned(items))
    }
}

/// The closed topology selector. Statically dispatched; fakes are never a variant.
pub enum TopologyImpl<R: grax_storage::TopologyReadProduct> {
    Store(StoreProductTopology<R>),
}

impl<R: grax_storage::TopologyReadProduct> TopologyImpl<R> {
    /// The store-backed topology over `read`, without governor charging.
    pub fn store(read: R) -> Self {
        Self::Store(StoreProductTopology::new(read))
    }

    /// The store-backed topology over `read`, charging adjacency cursors to `governor`.
    pub fn store_with_governor(read: R, governor: MemoryGovernor) -> Self {
        Self::Store(StoreProductTopology::with_governor(read, governor))
    }

    /// The read product the selected topology reads through.
    pub fn read(&self) -> &R {
        match self {
            Self::Store(topology) => topology.read(),
        }
    }
}

impl<R: grax_storage::TopologyReadProduct> From<StoreProductTopology<R>> for TopologyImpl<R> {
    fn from(topology: StoreProductTopology<R>) -> Self {
        Self::Store(topology)
    }
}

impl<R: grax_storage::TopologyReadProduct> Topology for TopologyImpl<R> {
    type Neighbors<'read>
        = Neighbors<'read, R::AdjCursor<'read>>
    where
        Self: 'read;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        match self {
            Self::Store(topology) => topology.neighbors(n, d, t),
        }
    }

    fn degree(&self, n: NodeId, d: Direction, t: Option<RelTypeId>) -> Result<u64, TopologyError> {
        match self {
            Self::Store(topology) => topology.degree(n, d, t),
        }
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        match self {
            Self::Store(topology) => topology.edges_between(from, into, d, t),
        }
    }
}

fn edge_ref(edge: u64, other: u64, ty: u32, dir: Direction) -> EdgeRef {
    EdgeRef {
        edge: EdgeId(edge),
        other: NodeId(other),
        ty: RelTypeId(ty),
        dir,
    }
}
