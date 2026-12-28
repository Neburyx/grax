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
use grax_storage::{AdjShare, StorageError};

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

    /// As [`Topology::neighbors`], for one source of an expansion that holds `share`: what is
    /// opened for one source may be used for the next.
    fn neighbors_sharing(
        &self,
        share: &mut Share,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        let _ = share;
        self.neighbors(n, d, t)
    }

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

/// What one expansion keeps from one source to the next. Dropping it lets all of it go.
#[derive(Default)]
pub struct Share {
    out: AdjShare,
    inc: AdjShare,
}

/// Streaming neighbor cursor over an outgoing then an incoming cursor: a node's adjacency, or the
/// relationships joining a pair of nodes.
///
/// Items are pulled one at a time from the storage cursors; nothing is buffered. A direction's
/// cursor (and its governor charge) is dropped as soon as it reports its end, and both are dropped
/// at the first error, which is yielded once; after either end or an error the stream is terminal.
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
        if let Some(out) = self.out.as_mut() {
            match out.next() {
                Some(Ok((edge, other, ty))) => {
                    return Some(Ok(edge_ref(edge, other, ty, Direction::Outgoing)))
                }
                Some(Err(e)) => return Some(Err(self.fail(e))),
                None => self.out = None,
            }
        }
        let inc = self.inc.as_mut()?;
        loop {
            match inc.next() {
                Some(Ok((_, other, _))) if self.skip_incoming_self_loops && other == self.node => {}
                Some(Ok((edge, other, ty))) => {
                    return Some(Ok(edge_ref(edge, other, ty, Direction::Incoming)))
                }
                Some(Err(e)) => return Some(Err(self.fail(e))),
                None => {
                    self.inc = None;
                    return None;
                }
            }
        }
    }
}

impl<C> StoreCursor<'_, C> {
    /// Release both directions so an error is yielded once and the stream is terminal after it.
    fn fail(&mut self, e: StorageError) -> TopologyError {
        self.out = None;
        self.inc = None;
        TopologyError::Storage(e)
    }
}

/// The neighbor stream returned by [`Topology::neighbors`] / [`Topology::edges_between`].
pub enum Neighbors<'t, C = grax_storage::AdjCursor> {
    /// Streams from storage adjacency cursors.
    Store(Box<StoreCursor<'t, C>>),
    /// An already-bounded item list (test fakes).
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

impl<R: grax_storage::TopologyReadProduct> StoreProductTopology<R> {
    /// The stream of `node`'s adjacency in direction `d`, over the cursors `open` gives, outgoing
    /// for `true`.
    fn stream<'t>(
        node: u64,
        d: Direction,
        mut open: impl FnMut(bool) -> Result<R::AdjCursor<'t>, StorageError>,
    ) -> Result<Neighbors<'t, R::AdjCursor<'t>>, TopologyError> {
        // Every cursor is opened here, before the stream exists, so an open (or governor) failure
        // is this call's `Err`, never a later stream item.
        let out = match d {
            Direction::Outgoing | Direction::Both => Some(open(true)?),
            Direction::Incoming => None,
        };
        let inc = match d {
            Direction::Incoming | Direction::Both => Some(open(false)?),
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
        let (node, ty) = (n.get(), t.map(RelTypeId::get));
        let governor = self.governor.as_ref();
        Self::stream(node, d, |outgoing| {
            if outgoing {
                self.read.out_cursor(node, ty, governor)
            } else {
                self.read.in_cursor(node, ty, governor)
            }
        })
    }

    fn neighbors_sharing(
        &self,
        share: &mut Share,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        let (node, ty) = (n.get(), t.map(RelTypeId::get));
        let governor = self.governor.as_ref();
        Self::stream(node, d, |outgoing| {
            let share = if outgoing {
                &mut share.out
            } else {
                &mut share.inc
            };
            self.read.shared_cursor(share, outgoing, node, ty, governor)
        })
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
        let (a, b) = (from.get(), into.get());
        let ty = t.map(RelTypeId::get);
        let governor = self.governor.as_ref();
        let out = match d {
            Direction::Outgoing | Direction::Both => {
                Some(self.read.pair_cursor(a, b, ty, true, governor)?)
            }
            Direction::Incoming => None,
        };
        // With `from == into` the incoming pass would find exactly the self-loops already emitted.
        let inc = match d {
            Direction::Both if from == into => None,
            Direction::Incoming | Direction::Both => {
                Some(self.read.pair_cursor(a, b, ty, false, governor)?)
            }
            Direction::Outgoing => None,
        };
        Ok(Neighbors::Store(Box::new(StoreCursor {
            out,
            inc,
            node: a,
            skip_incoming_self_loops: false,
            _borrow: PhantomData,
        })))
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

    fn neighbors_sharing(
        &self,
        share: &mut Share,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Self::Neighbors<'_>, TopologyError> {
        match self {
            Self::Store(topology) => topology.neighbors_sharing(share, n, d, t),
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

#[cfg(test)]
mod tests {
    //! Probe-cursor tests for `StoreCursor`'s streaming, release, and terminal semantics. Only
    //! closed-inventory-allowlisted macros may appear here.

    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;

    type Step = Result<(u64, u64, u32), StorageError>;

    /// One ordered record of every probe event: `"pull out"`, `"drop inc"`, ...
    type Log = Rc<RefCell<Vec<String>>>;

    struct Probe {
        name: &'static str,
        steps: std::vec::IntoIter<Step>,
        log: Log,
    }

    impl Iterator for Probe {
        type Item = Step;

        fn next(&mut self) -> Option<Step> {
            self.log.borrow_mut().push(format!("pull {}", self.name));
            self.steps.next()
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            self.log.borrow_mut().push(format!("drop {}", self.name));
        }
    }

    fn ok(edge: u64, other: u64) -> Step {
        Ok((edge, other, 0))
    }

    fn err() -> Step {
        Err(StorageError::Io("probe failure".to_string()))
    }

    fn cursor(
        node: u64,
        out: Option<Vec<Step>>,
        inc: Option<Vec<Step>>,
        both: bool,
    ) -> (StoreCursor<'static, Probe>, Log) {
        let log = Log::default();
        let probe = |name, steps: Vec<Step>| Probe {
            name,
            steps: steps.into_iter(),
            log: Rc::clone(&log),
        };
        let cur = StoreCursor {
            out: out.map(|steps| probe("out", steps)),
            inc: inc.map(|steps| probe("inc", steps)),
            node,
            skip_incoming_self_loops: both,
            _borrow: PhantomData,
        };
        (cur, log)
    }

    fn events(log: &Log) -> Vec<String> {
        log.borrow().clone()
    }

    /// `(edge, other, outgoing?)` of a successful item; anything else fails the test.
    fn item(next: Option<Result<EdgeRef, TopologyError>>) -> (u64, u64, bool) {
        match next {
            Some(Ok(r)) => {
                assert!(r.is_primitive());
                (
                    r.edge.get(),
                    r.other.get(),
                    matches!(r.dir, Direction::Outgoing),
                )
            }
            Some(Err(e)) => panic!("unexpected error item: {e}"),
            None => panic!("unexpected end of stream"),
        }
    }

    fn is_probe_error(next: &Option<Result<EdgeRef, TopologyError>>) -> bool {
        matches!(next, Some(Err(TopologyError::Storage(StorageError::Io(_)))))
    }

    #[test]
    fn pulls_one_storage_item_per_next() {
        let (mut cur, log) = cursor(1, Some(vec![ok(10, 2), ok(11, 3), ok(12, 4)]), None, false);
        assert!(events(&log).is_empty(), "opening pulls nothing");
        for (i, edge) in [10, 11, 12].into_iter().enumerate() {
            assert_eq!(item(cur.next()), (edge, edge - 8, true));
            assert_eq!(events(&log).len(), i + 1);
        }
        assert!(cur.next().is_none());
        assert_eq!(
            events(&log),
            vec!["pull out", "pull out", "pull out", "pull out", "drop out"]
        );
    }

    #[test]
    fn outgoing_eof_releases_out_cursor_before_incoming() {
        let (mut cur, log) = cursor(
            1,
            Some(vec![ok(10, 2)]),
            Some(vec![ok(20, 3), ok(21, 4)]),
            true,
        );
        assert_eq!(item(cur.next()), (10, 2, true));
        // This call observes the outgoing end, releases that cursor, then yields from incoming.
        assert_eq!(item(cur.next()), (20, 3, false));
        assert_eq!(
            events(&log),
            vec!["pull out", "pull out", "drop out", "pull inc"]
        );
        assert_eq!(item(cur.next()), (21, 4, false));
        assert!(
            !events(&log).contains(&"drop inc".to_string()),
            "incoming still open"
        );
    }

    #[test]
    fn incoming_eof_releases_and_stays_terminal() {
        let (mut cur, log) = cursor(1, None, Some(vec![ok(20, 3)]), false);
        assert_eq!(item(cur.next()), (20, 3, false));
        assert!(cur.next().is_none());
        for _ in 0..3 {
            assert!(cur.next().is_none());
        }
        assert_eq!(
            events(&log),
            vec!["pull inc", "pull inc", "drop inc"],
            "released at the end and never polled again"
        );
    }

    #[test]
    fn error_clears_both_slots_once_then_terminal() {
        let (mut cur, log) = cursor(
            1,
            Some(vec![ok(10, 2), err(), ok(11, 3)]),
            Some(vec![ok(20, 3)]),
            true,
        );
        assert_eq!(item(cur.next()), (10, 2, true));
        assert!(is_probe_error(&cur.next()));
        for _ in 0..3 {
            assert!(cur.next().is_none());
        }
        assert_eq!(
            events(&log),
            vec!["pull out", "pull out", "drop out", "drop inc"],
            "both released at the error; nothing pulled after it"
        );
    }

    #[test]
    fn incoming_error_is_single_and_terminal() {
        let (mut cur, log) = cursor(
            1,
            Some(Vec::new()),
            Some(vec![ok(20, 3), err(), ok(21, 4)]),
            false,
        );
        assert_eq!(item(cur.next()), (20, 3, false));
        assert!(is_probe_error(&cur.next()));
        for _ in 0..3 {
            assert!(cur.next().is_none());
        }
        assert_eq!(
            events(&log),
            vec!["pull out", "drop out", "pull inc", "pull inc", "drop inc"]
        );
    }

    #[test]
    fn both_skips_incoming_self_loop() {
        let (cur, _log) = cursor(
            5,
            Some(vec![ok(1, 5)]),
            Some(vec![ok(1, 5), ok(2, 7)]),
            true,
        );
        let items: Vec<_> = cur.map(|next| item(Some(next))).collect();
        assert_eq!(items, vec![(1, 5, true), (2, 7, false)]);
    }
}
