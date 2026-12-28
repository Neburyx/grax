//! `CREATE`: stages each input row's new nodes, then its new relationships, through the statement's
//! write transaction, and yields the row with the created entities bound.

use std::collections::VecDeque;

use std::mem::size_of;

use grax_core::resultcell::{prop_map_extra_bytes, value_extra_bytes};
use grax_core::{
    LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId, Reservation, Value,
};
use grax_storage::WriteTxn;

use crate::cell::EvalCell;
use crate::error::{map_write_error, TraverseError};
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// The rows the batched path evaluates and then stages in one `WriteTxn::ingest`.
pub(crate) const CHUNK_ROWS: usize = 4096;

/// One node a `CREATE` pattern introduces. A node the pattern reuses (already bound) has no spec:
/// it appears only as an edge endpoint slot.
pub struct CreateNodeSpec<'t> {
    /// Receives the created node's `NodeRef`.
    pub slot: usize,
    pub labels: Vec<LabelId>,
    /// Evaluated on the row's frame, in order; a repeated key keeps the last value.
    pub props: Vec<(PropKeyId, ProjectFn<'t>)>,
}

/// One relationship a `CREATE` pattern introduces, between two slots that hold nodes by the time
/// the relationships are created. The direction is already resolved: `from_slot` is the source.
pub struct CreateEdgeSpec<'t> {
    pub from_slot: usize,
    pub to_slot: usize,
    /// Receives the created relationship's `EdgeRef` when the pattern names it.
    pub edge_slot: Option<usize>,
    pub rel_type: RelTypeId,
    pub props: Vec<(PropKeyId, ProjectFn<'t>)>,
}

/// Whether a chunk of rows may be evaluated before any of it is staged: exactly one new node, or
/// only unnamed relationships between already-bound nodes (the two bulk-loading shapes).
///
/// A property expression reaches the store only through point reads keyed by an entity already in
/// the row's own frame (property access, label tests, `labels`, `keys`, `properties`); it has no
/// pattern, subquery, scan or adjacency form. With one new node, no earlier row's node is ever
/// bound into a later row; with unnamed relationships only, no created entity is bound at all, and
/// a relationship changes no node's labels or properties. So no expression can observe an earlier
/// row of the same chunk, and the two paths cannot diverge. Every other shape streams: several new
/// nodes, a named relationship, nodes mixed with relationships, and a pattern that creates nothing.
/// An expression form that reads the store by pattern would reopen this rule.
pub(crate) fn shape_is_batchable(
    nodes: &[CreateNodeSpec<'_>],
    edges: &[CreateEdgeSpec<'_>],
) -> bool {
    (nodes.len() == 1 && edges.is_empty())
        || (nodes.is_empty() && !edges.is_empty() && edges.iter().all(|e| e.edge_slot.is_none()))
}

/// One spec's evaluated write: the endpoints (relationships only) and the properties.
type Write = (Option<(NodeId, NodeId)>, PropMap);

/// One evaluated row of a chunk: its frame, its charge, and its writes; `node` is the node created
/// for it.
struct Buffered {
    snapshot: FrameSnapshot,
    bytes: usize,
    /// What the properties in `writes` hold, charged until storage takes them.
    property_bytes: usize,
    writes: Vec<Write>,
    node: Option<NodeId>,
}

/// What a buffered row of one write is charged besides its frame and properties.
#[cfg(test)]
pub(crate) const ONE_WRITE_ROW: usize = size_of::<Buffered>() + size_of::<Write>();

/// Creates, for each input row, every node spec in written order and then every edge spec in
/// written order, and yields the row with the input's slots intact.
///
/// Each node is bound into its slot before the next spec's properties are evaluated, so a later
/// spec's expression sees an earlier node. A property cell must be a storable value: an unbound
/// slot, a node, a relationship or a path (also inside a list or map) is `NotAPropertyValue`,
/// raised before storage is called, so it does not poison the write transaction; whatever the row
/// already staged stays staged (on the batched path, the failing chunk is staged not at all), and
/// the caller must not commit after an error. Storage errors go through [`map_write_error`]; an
/// edge endpoint slot that holds no node is `SlotNotNode`.
///
/// When the shape is one of the two bulk-loading shapes and the context has neither a cancellation
/// token nor a deadline, rows are taken [`CHUNK_ROWS`] at a time: the whole chunk is evaluated,
/// held under `EagerFrontier`, staged in one `WriteTxn::ingest` (each row's property values are
/// released as storage takes them), then yielded row by row. A yielded
/// row stays charged until the next pull (across a chunk boundary, until the next chunk has
/// filled), and the pull that finds no more rows clears the frame's slots before releasing the
/// last. Otherwise each row is staged as it is pulled.
///
/// Each input row passes one control checkpoint after it is pulled and before it is staged or
/// evaluated into a chunk, so a cancel or a deadline stops the operator between rows with nothing
/// of the stopped row staged. Under `test` or the `control-test` feature the live-cursor count is
/// sampled immediately before every node or relationship is staged.
///
/// After an error, or at the end of its input, the input is dropped and every later `next` is
/// `Ok(false)` without a pull.
pub struct Create<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    nodes: Vec<CreateNodeSpec<'t>>,
    edges: Vec<CreateEdgeSpec<'t>>,
    write: &'t WriteTxn<'t>,
    batchable: bool,
    /// The path chosen on the first pull; a context lasts one drive.
    batched: Option<bool>,
    chunk: VecDeque<Buffered>,
    reservation: Option<Reservation>,
    /// On the batched path, the bytes still charged for the row in the frame.
    emitted: usize,
}

impl<'t, P> Create<'t, P> {
    /// Stages through `write` per row of `input`, recording rows under `id`.
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        nodes: Vec<CreateNodeSpec<'t>>,
        edges: Vec<CreateEdgeSpec<'t>>,
        write: &'t WriteTxn<'t>,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            batchable: shape_is_batchable(&nodes, &edges),
            nodes,
            edges,
            write,
            batched: None,
            chunk: VecDeque::new(),
            reservation: None,
            emitted: 0,
        }
    }

    /// Stages one row's nodes, then its relationships, binding each created id as it goes.
    fn stage_row(&self, frame: &mut Frame, governor: &MemoryGovernor) -> Result<(), TraverseError> {
        for spec in &self.nodes {
            // Held until storage, which charges what it keeps, has taken the properties.
            let mut held = Staged::new(governor);
            let props = props(&spec.props, frame, &mut held)?;
            #[cfg(any(test, feature = "control-test"))]
            crate::cursor::sample_at_mutation();
            let id = self
                .write
                .create_node(spec.labels.clone(), props)
                .map_err(map_write_error)?;
            frame.set_slot(spec.slot, EvalCell::NodeRef(id));
        }
        for spec in &self.edges {
            let from = frame.node_at(spec.from_slot)?;
            let to = frame.node_at(spec.to_slot)?;
            let mut held = Staged::new(governor);
            let props = props(&spec.props, frame, &mut held)?;
            #[cfg(any(test, feature = "control-test"))]
            crate::cursor::sample_at_mutation();
            let id = self
                .write
                .create_edge(from, to, spec.rel_type, props)
                .map_err(map_write_error)?;
            if let Some(slot) = spec.edge_slot {
                frame.set_slot(slot, EvalCell::EdgeRef(id));
            }
        }
        Ok(())
    }

    /// The writes of one row of a batchable shape, evaluated on its frame, their properties
    /// charged to `held`.
    fn evaluate(&self, frame: &Frame, held: &mut Staged<'_>) -> Result<Vec<Write>, TraverseError> {
        // One node, or no node and these relationships.
        let count = self.nodes.len() + self.edges.len();
        held.add(count * size_of::<Write>())?;
        let mut writes = Vec::with_capacity(count);
        if let [node] = self.nodes.as_slice() {
            writes.push((None, props(&node.props, frame, held)?));
        } else {
            for spec in &self.edges {
                let ends = (frame.node_at(spec.from_slot)?, frame.node_at(spec.to_slot)?);
                writes.push((Some(ends), props(&spec.props, frame, held)?));
            }
        }
        Ok(writes)
    }

    /// Pulls and evaluates up to [`CHUNK_ROWS`] rows, charging each before it is kept. Stops at the
    /// chunk size without pulling further, so an input with more rows is not pulled past it.
    fn fill_chunk(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError>
    where
        P: ProfileSink,
    {
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?;
        while self.chunk.len() < CHUNK_ROWS {
            let Some(input) = self.input.as_mut() else {
                break;
            };
            if !input.next(frame, ctx)? {
                self.input = None;
                break;
            }
            // No control is attached on this path, so only the hook runs; kept fallible regardless.
            ctx.checkpoint()?;
            let mut early = Staged::new(ctx.governor);
            let writes = self.evaluate(frame, &mut early)?;
            // The row's entry and its vector of writes are held as long as its frame is.
            let bytes = frame
                .measured_bytes()?
                .saturating_add(size_of::<Buffered>())
                .saturating_add(writes.capacity() * size_of::<Write>());
            let property_bytes = writes.iter().fold(0usize, |total, (_, props)| {
                total.saturating_add(prop_map_extra_bytes(props))
            });
            // The chunk takes the row in one step.
            drop(early);
            reservation.try_grow(bytes.saturating_add(property_bytes))?;
            self.chunk.push_back(Buffered {
                snapshot: frame.snapshot(),
                bytes,
                property_bytes,
                writes,
                node: None,
            });
        }
        // The last row of the previous chunk stayed charged while this one filled.
        self.reservation = Some(reservation);
        self.emitted = 0;
        Ok(())
    }

    /// Stages the whole chunk in one `ingest`. No property is evaluated in here: a read of this
    /// transaction would be refused while the ingest is active.
    fn write_chunk(&mut self) -> Result<(), TraverseError> {
        let (nodes, edges) = (&self.nodes, &self.edges);
        let chunk = &mut self.chunk;
        let reservation = &mut self.reservation;
        // The closure's error type is `StorageError`, so an injected failure is carried out.
        let mut carried = None;
        self.write
            .ingest(|batch| {
                for row in chunk.iter_mut() {
                    for (i, (ends, props)) in row.writes.drain(..).enumerate() {
                        match ends {
                            None => {
                                #[cfg(any(test, feature = "control-test"))]
                                crate::cursor::sample_at_mutation();
                                let labels = nodes[0].labels.clone();
                                row.node = Some(batch.create_node(labels, props)?);
                            }
                            Some((from, to)) => {
                                #[cfg(any(test, feature = "control-test"))]
                                crate::cursor::sample_at_mutation();
                                batch.create_edge(from, to, edges[i].rel_type, props)?;
                            }
                        }
                    }
                    // Storage has taken the row's properties and charges what it keeps of them.
                    if let Some(reservation) = reservation.as_mut() {
                        reservation.shrink(row.property_bytes);
                    }
                    if injected_failure() {
                        carried = Some(INJECTED);
                        break;
                    }
                }
                Ok(())
            })
            .map_err(map_write_error)?;
        carried.map_or(Ok(()), Err)
    }

    fn next_streaming(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<bool, TraverseError>
    where
        P: ProfileSink,
    {
        let Some(input) = self.input.as_mut() else {
            return Ok(false);
        };
        if !input.next(frame, ctx)? {
            return Ok(false);
        }
        ctx.checkpoint()?;
        self.stage_row(frame, ctx.governor)?;
        if injected_failure() {
            return Err(INJECTED);
        }
        Ok(true)
    }

    fn next_batched(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<bool, TraverseError>
    where
        P: ProfileSink,
    {
        if !self.chunk.is_empty() {
            if let Some(reservation) = self.reservation.as_mut() {
                reservation.shrink(self.emitted);
            }
        }
        if self.chunk.is_empty() && self.input.is_some() {
            self.fill_chunk(frame, ctx)?;
            // An input that ends at a chunk boundary leaves nothing to stage.
            if !self.chunk.is_empty() {
                self.write_chunk()?;
            }
        }
        let Some(row) = self.chunk.pop_front() else {
            return Ok(false);
        };
        frame.restore(row.snapshot);
        if let Some(id) = row.node {
            frame.set_slot(self.nodes[0].slot, EvalCell::NodeRef(id));
        }
        self.emitted = row.bytes;
        Ok(true)
    }
}

/// Raised after a row is staged when `control_test` armed a create failure.
const INJECTED: TraverseError = TraverseError::NotAPropertyValue("an injected create failure");

#[cfg(any(test, feature = "control-test"))]
fn injected_failure() -> bool {
    crate::control_test::create_failure_due()
}

/// Without the seam no create fails by injection.
#[cfg(not(any(test, feature = "control-test")))]
const fn injected_failure() -> bool {
    false
}

/// Converts a cell to a storable value. `Null` passes through: storage drops null entries.
pub(crate) fn property_value(cell: &EvalCell) -> Result<Value, TraverseError> {
    match cell {
        EvalCell::Value(v) => Ok(v.clone()),
        EvalCell::Empty => Err(TraverseError::NotAPropertyValue("an unbound value")),
        EvalCell::NodeRef(_) => Err(TraverseError::NotAPropertyValue("a node")),
        EvalCell::EdgeRef(_) => Err(TraverseError::NotAPropertyValue("an edge")),
        EvalCell::PathRef { .. } => Err(TraverseError::NotAPropertyValue("a path")),
        EvalCell::List(cells) => cells
            .iter()
            .map(property_value)
            .collect::<Result<_, _>>()
            .map(Value::List),
        EvalCell::Map(cells) => cells
            .iter()
            .map(|(k, c)| Ok((k.clone(), property_value(c)?)))
            .collect::<Result<_, _>>()
            .map(Value::Map),
    }
}

/// Properties that take no more than this in all are not charged before they are all evaluated.
const UNCHARGED_BYTES: usize = 64 << 10;

/// What properties on their way to storage take, charged past a small allowance and released on
/// drop.
pub(crate) struct Staged<'g> {
    governor: &'g MemoryGovernor,
    bytes: usize,
    charge: Option<Reservation>,
}

impl<'g> Staged<'g> {
    pub(crate) fn new(governor: &'g MemoryGovernor) -> Self {
        Self {
            governor,
            bytes: 0,
            charge: None,
        }
    }

    fn add(&mut self, bytes: usize) -> Result<(), TraverseError> {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes <= UNCHARGED_BYTES {
            return Ok(());
        }
        match &mut self.charge {
            Some(charge) => charge.try_grow(self.bytes - charge.bytes())?,
            None => {
                let owner = MemoryOwner::EagerFrontier;
                self.charge = Some(self.governor.try_reserve(owner, self.bytes)?);
            }
        }
        Ok(())
    }
}

/// Each property in turn, charged to `held` before the next is evaluated.
pub(crate) fn props(
    specs: &[(PropKeyId, ProjectFn<'_>)],
    frame: &Frame,
    held: &mut Staged<'_>,
) -> Result<PropMap, TraverseError> {
    specs
        .iter()
        .map(|(key, f)| {
            let value = property_value(&f(frame)?)?;
            held.add(
                size_of::<PropKeyId>()
                    .saturating_add(size_of::<Value>())
                    .saturating_add(value_extra_bytes(&value)),
            )?;
            Ok((*key, value))
        })
        .collect()
}

impl<P: ProfileSink> Operator<P> for Create<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let batched = *self
            .batched
            .get_or_insert(self.batchable && !ctx.is_controlled());
        let step = if batched {
            self.next_batched(frame, ctx)
        } else {
            self.next_streaming(frame, ctx)
        };
        if let Ok(true) = step {
            ctx.profile().record_row(self.id);
        } else {
            if matches!(step, Ok(false)) && self.reservation.is_some() {
                frame.clear_slots();
            }
            self.input = None;
            self.chunk.clear();
            self.reservation = None;
        }
        step
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::rc::Rc;

    use grax_core::{
        CancellationToken, EdgeId, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId,
        PropMap, RelTypeId, Value,
    };
    use grax_storage::{Database, StorageError, WriteLimits, WriteTxn};

    use super::{
        property_value, Create, CreateEdgeSpec, CreateNodeSpec, CHUNK_ROWS, ONE_WRITE_ROW,
    };
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::pipe::ProjectFn;
    use crate::profile::CollectProfile;
    use crate::test_ops::{assert_err, fresh, node_ids, reopen, Probe, Trip};

    type Ctx<'a> = ExecCtx<'a, CollectProfile>;

    const OP: OpId = OpId(1);

    /// Every yielded row's first `width` slots, then the terminal (`Ok` at the end of input).
    fn drive(
        op: &mut dyn Operator<CollectProfile>,
        ctx: &Ctx<'_>,
        frame: &mut Frame,
        width: usize,
    ) -> (Vec<Vec<EvalCell>>, Result<(), TraverseError>) {
        let mut rows = Vec::new();
        loop {
            match op.next(frame, ctx) {
                Ok(true) => rows.push((0..width).map(|i| frame.get(i).clone()).collect()),
                Ok(false) => return (rows, Ok(())),
                Err(e) => return (rows, Err(e)),
            }
        }
    }

    fn int(i: i64) -> EvalCell {
        EvalCell::Value(Value::Int(i))
    }

    fn lit(v: Value) -> ProjectFn<'static> {
        Box::new(move |_| Ok(EvalCell::Value(v.clone())))
    }

    fn slot_of(i: usize) -> ProjectFn<'static> {
        Box::new(move |frame| Ok(frame.get(i).clone()))
    }

    fn node_spec(
        slot: usize,
        props: Vec<(PropKeyId, ProjectFn<'static>)>,
    ) -> CreateNodeSpec<'static> {
        CreateNodeSpec {
            slot,
            labels: vec![LabelId(1)],
            props,
        }
    }

    fn edge_spec(
        from_slot: usize,
        to_slot: usize,
        edge_slot: Option<usize>,
    ) -> CreateEdgeSpec<'static> {
        CreateEdgeSpec {
            from_slot,
            to_slot,
            edge_slot,
            rel_type: RelTypeId(1),
            props: Vec::new(),
        }
    }

    fn debug<T: std::fmt::Debug>(t: T) -> String {
        format!("{t:?}")
    }

    fn node_of(cell: &EvalCell) -> NodeId {
        match cell {
            EvalCell::NodeRef(id) => *id,
            cell => panic!("not a node: {cell:?}"),
        }
    }

    fn edge_of(cell: &EvalCell) -> EdgeId {
        cell.as_edge()
            .unwrap_or_else(|| panic!("not an edge: {cell:?}"))
    }

    /// A committed node's labels and properties (`Debug`: `Value` has no `PartialEq`).
    fn stored(db: &Database, id: NodeId) -> String {
        let node = db.node(id).expect("read").expect("present");
        debug((node.labels, node.props))
    }

    fn props_of(entries: &[(u32, Value)]) -> PropMap {
        entries
            .iter()
            .map(|(k, v)| (PropKeyId(*k), v.clone()))
            .collect()
    }

    #[test]
    fn one_node_per_row_in_row_order() {
        let (authority, owned) = fresh("create-rows", WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = owned.handle().begin_write().expect("write");
        let (probe, _) = Probe::new(
            vec![vec![int(10)], vec![int(20)], vec![int(30)]],
            Trip::Never,
        );
        let nodes = vec![node_spec(1, vec![(PropKeyId(0), slot_of(0))])];
        let mut op = Create::new(OP, Box::new(probe), nodes, Vec::new(), &write);
        let (rows, end) = drive(&mut op, &ctx, &mut Frame::new(2, 0), 2);
        drop(op);
        end.expect("drive");
        write.commit().expect("commit");
        let ids: Vec<NodeId> = rows.iter().map(|row| node_of(&row[1])).collect();
        let values: Vec<String> = rows.iter().map(|row| debug(&row[0])).collect();
        assert_eq!(
            values,
            [int(10), int(20), int(30)].map(debug),
            "input slots intact"
        );
        let owned = reopen(&authority, owned);
        assert_eq!(
            node_ids(owned.handle()),
            ids,
            "one node per row, in row order"
        );
        for (id, v) in ids.iter().zip([10, 20, 30]) {
            let want = (vec![LabelId(1)], props_of(&[(0, Value::Int(v))]));
            assert_eq!(stored(owned.handle(), *id), debug(want));
        }
        assert_eq!((profile.rows_for(OP), profile.work_for(OP)), (3, 0));
    }

    #[test]
    fn edges_follow_nodes_in_written_order() {
        let (authority, owned) = fresh("create-edges", WriteLimits::default());
        let reused = owned
            .handle()
            .create_node(Vec::new(), PropMap::new())
            .expect("r");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = owned.handle().begin_write().expect("write");
        let (probe, _) = Probe::new(vec![vec![EvalCell::NodeRef(reused)]], Trip::Never);
        let nodes = vec![
            node_spec(1, Vec::new()),
            node_spec(2, Vec::new()),
            node_spec(3, Vec::new()),
        ];
        let mut named = edge_spec(1, 2, Some(4));
        named.props = vec![(PropKeyId(0), lit(Value::Int(7)))];
        // `(c)<-[:R2]-(b)` written as the consumer swaps an `Incoming` step: c is the source.
        let mut swapped = edge_spec(3, 2, Some(5));
        swapped.rel_type = RelTypeId(2);
        let mut unnamed = edge_spec(0, 1, None);
        unnamed.rel_type = RelTypeId(3);
        let edges = vec![named, swapped, unnamed];
        let mut op = Create::new(OP, Box::new(probe), nodes, edges, &write);
        let (rows, end) = drive(&mut op, &ctx, &mut Frame::new(6, 0), 6);
        drop(op);
        end.expect("drive");
        write.commit().expect("commit");
        let [row] = rows.as_slice() else {
            panic!("one row");
        };
        assert_eq!(node_of(&row[0]), reused, "the reused endpoint is kept");
        let [a, b, c] = [1, 2, 3].map(|i| node_of(&row[i]));
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(
            node_ids(db),
            [reused, a, b, c],
            "no node for the reused endpoint"
        );
        let e1 = db.edge(edge_of(&row[4])).expect("read").expect("e1");
        assert_eq!((e1.src, e1.dst, e1.ty), (a, b, RelTypeId(1)));
        assert_eq!(debug(e1.props), debug(props_of(&[(0, Value::Int(7))])));
        let e2 = db.edge(edge_of(&row[5])).expect("read").expect("e2");
        assert_eq!((e2.src, e2.dst, e2.ty), (c, b, RelTypeId(2)));
        let out = db.out_neighbors(reused).expect("out");
        assert_eq!(
            debug(out.iter().map(|&(_, n, t)| (n, t)).collect::<Vec<_>>()),
            debug([(a, RelTypeId(3))])
        );
    }

    #[test]
    fn a_later_spec_sees_an_earlier_node() {
        let (_authority, owned) = fresh("create-sees", WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = owned.handle().begin_write().expect("write");
        let (probe, _) = Probe::new(vec![Vec::new()], Trip::Never);
        let earlier: ProjectFn<'static> = Box::new(|frame| match frame.get(1) {
            EvalCell::NodeRef(id) => Ok(int(id.0 as i64)),
            cell => Ok(cell.clone()),
        });
        let nodes = vec![
            node_spec(1, Vec::new()),
            node_spec(2, vec![(PropKeyId(0), earlier)]),
        ];
        let mut op = Create::new(OP, Box::new(probe), nodes, Vec::new(), &write);
        let (rows, end) = drive(&mut op, &ctx, &mut Frame::new(3, 0), 3);
        drop(op);
        end.expect("drive");
        write.commit().expect("commit");
        let [a, b] = [1, 2].map(|i| node_of(&rows[0][i]));
        let want = (vec![LabelId(1)], props_of(&[(0, Value::Int(a.0 as i64))]));
        assert_eq!(stored(owned.handle(), b), debug(want));
    }

    #[test]
    fn property_values_convert_or_refuse() {
        let path = EvalCell::PathRef {
            nodes: vec![NodeId(1)],
            edges: Vec::new(),
        };
        let nested = |inner: EvalCell| EvalCell::Map(BTreeMap::from([("k".to_owned(), inner)]));
        let refused = [
            (EvalCell::Empty, "an unbound value"),
            (EvalCell::NodeRef(NodeId(1)), "a node"),
            (EvalCell::EdgeRef(EdgeId(1)), "an edge"),
            (path, "a path"),
            (
                EvalCell::List(vec![int(1), EvalCell::NodeRef(NodeId(1))]),
                "a node",
            ),
            (nested(EvalCell::EdgeRef(EdgeId(1))), "an edge"),
        ];
        for (cell, payload) in refused {
            assert_err(
                &property_value(&cell),
                &TraverseError::NotAPropertyValue(payload),
            );
        }
        let mixed = EvalCell::List(vec![int(1), nested(EvalCell::Value(Value::Null))]);
        let want = Value::List(vec![
            Value::Int(1),
            Value::Map(BTreeMap::from([("k".to_owned(), Value::Null)])),
        ]);
        assert_eq!(
            debug(property_value(&mixed)),
            debug(Ok::<_, ()>(want.clone()))
        );

        let (_authority, owned) = fresh("create-values", WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = owned.handle().begin_write().expect("write");
        let (probe, _) = Probe::new(vec![vec![mixed]], Trip::Never);
        let props = vec![
            (PropKeyId(0), lit(Value::Null)),
            (PropKeyId(1), slot_of(0)),
            (PropKeyId(2), lit(Value::Int(1))),
            (PropKeyId(2), lit(Value::Int(2))),
        ];
        let mut op = Create::new(
            OP,
            Box::new(probe),
            vec![node_spec(1, props)],
            Vec::new(),
            &write,
        );
        let (rows, end) = drive(&mut op, &ctx, &mut Frame::new(2, 0), 2);
        drop(op);
        end.expect("drive");
        write.commit().expect("commit");
        let stored_as = (vec![LabelId(1)], props_of(&[(1, want), (2, Value::Int(2))]));
        assert_eq!(
            stored(owned.handle(), node_of(&rows[0][1])),
            debug(stored_as),
            "null dropped, last key kept"
        );
    }

    /// `CREATE (x {ok: 1}), (y {bad: <a node>})` over one row: `x` is staged, then `y` is refused.
    /// Returns `x`.
    fn refused_after_staging(write: &WriteTxn<'_>) -> NodeId {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (probe, seen) = Probe::new(vec![vec![EvalCell::NodeRef(NodeId(99))]], Trip::Never);
        let nodes = vec![
            node_spec(1, vec![(PropKeyId(0), lit(Value::Int(1)))]),
            node_spec(2, vec![(PropKeyId(1), slot_of(0))]),
        ];
        let mut op = Create::new(OP, Box::new(probe), nodes, Vec::new(), write);
        let mut frame = Frame::new(3, 0);
        let (rows, end) = drive(&mut op, &ctx, &mut frame, 3);
        assert!(rows.is_empty());
        assert_err(&end, &TraverseError::NotAPropertyValue("a node"));
        assert!(
            matches!(frame.get(2), EvalCell::Empty),
            "y was never created"
        );
        assert!(!write.is_poisoned(), "refused before storage was called");
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(seen.pulls.get(), 1, "not pulled again");
        node_of(frame.get(1))
    }

    #[test]
    fn a_refused_property_does_not_poison() {
        let (authority, owned) = fresh("create-partial", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        refused_after_staging(&write);
        write.rollback();
        let owned = reopen(&authority, owned);
        assert!(
            node_ids(owned.handle()).is_empty(),
            "rolled back: nothing durable"
        );

        let write = owned.handle().begin_write().expect("write");
        let x = refused_after_staging(&write);
        let later = write
            .create_node(Vec::new(), PropMap::new())
            .expect("still writable");
        write
            .commit()
            .expect("not poisoned, so the staged prefix commits");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [x, later], "x and the later node; no y");
        let want = (vec![LabelId(1)], props_of(&[(0, Value::Int(1))]));
        assert_eq!(stored(db, x), debug(want));
    }

    #[test]
    fn write_too_large_maps_and_poisons() {
        let limits = WriteLimits {
            max_write_mutations: 2,
            ..WriteLimits::default()
        };
        let (_authority, owned) = fresh("create-too-large", limits);
        let db = owned.handle();
        let [n0, n1] = [0, 1].map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        // A never-fired token keeps the streaming path (the batched one is `control_tests`').
        let ctx =
            ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(CancellationToken::new());
        // A labelled node costs four mutations (`commit_truth.rs:338-405`). The edge's cost is
        // storage's own (`db.rs` `batch_apply_create_edge`) and only the mapping matters here, so
        // its leg matches the reason's prefix.
        let shapes = [
            (vec![node_spec(0, Vec::new())], Vec::new(), "mutations 4/2"),
            (Vec::new(), vec![edge_spec(0, 1, None)], "mutations "),
        ];
        for (nodes, edges, cost) in shapes {
            let write = db.begin_write().expect("write");
            let row = vec![EvalCell::NodeRef(n0), EvalCell::NodeRef(n1)];
            let (probe, seen) = Probe::new(vec![row.clone(), row], Trip::Never);
            let mut op = Create::new(OP, Box::new(probe), nodes, edges, &write);
            let mut frame = Frame::new(2, 0);
            let (rows, end) = drive(&mut op, &ctx, &mut frame, 2);
            assert!(rows.is_empty());
            match end {
                Err(TraverseError::WriteTooLarge(reason)) => {
                    assert!(reason.contains(cost), "{reason}")
                }
                end => panic!("expected WriteTooLarge, got {end:?}"),
            }
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
            assert_eq!(seen.pulls.get(), 1);
            drop(op);
            assert!(write.is_poisoned());
            assert!(matches!(
                write.commit(),
                Err(StorageError::WriteTooLarge { .. })
            ));
        }
    }

    #[test]
    fn edge_endpoints_and_props_are_checked() {
        let (_authority, owned) = fresh("create-endpoints", WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        // Slot 0 holds a value, slot 1 nothing, slot 2 the row's staged node. The last case has
        // both a bad endpoint and a bad property: the endpoint is checked first.
        let cases = [
            (0, 2, false, TraverseError::SlotNotNode(0)),
            (2, 1, false, TraverseError::SlotNotNode(1)),
            (2, 2, true, TraverseError::NotAPropertyValue("a node")),
            (0, 2, true, TraverseError::SlotNotNode(0)),
        ];
        for (from, to, node_prop, want) in cases {
            let write = owned.handle().begin_write().expect("write");
            let (probe, seen) = Probe::new(vec![vec![int(1), EvalCell::Empty]], Trip::Never);
            let mut edge = edge_spec(from, to, None);
            if node_prop {
                edge.props = vec![(PropKeyId(0), slot_of(2))];
            }
            let nodes = vec![node_spec(2, Vec::new())];
            let mut op = Create::new(OP, Box::new(probe), nodes, vec![edge], &write);
            let mut frame = Frame::new(3, 0);
            let (rows, end) = drive(&mut op, &ctx, &mut frame, 3);
            assert!(rows.is_empty());
            assert_err(&end, &want);
            node_of(frame.get(2));
            assert!(!write.is_poisoned(), "refused before storage was called");
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
            assert_eq!(seen.pulls.get(), 1, "not pulled again");
        }
    }

    #[test]
    fn input_errors_end_and_no_cap() {
        let (authority, owned) = fresh("create-input", WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(1, 0);
        // Batched (no token): the error ends the fill, so row 1 is never yielded. Streaming (a
        // never-fired token): row 1 is yielded first.
        for (token, yielded) in [(None, 0), (Some(CancellationToken::new()), 1)] {
            let mut ctx = ExecCtx::new(&profile, &gov, Caps::default());
            if let Some(token) = token {
                ctx = ctx.with_cancel(token);
            }
            let write = owned.handle().begin_write().expect("write");
            let (probe, seen) = Probe::new(vec![Vec::new(), Vec::new()], Trip::Fail(2));
            let mut op = Create::new(
                OP,
                Box::new(probe),
                vec![node_spec(0, Vec::new())],
                Vec::new(),
                &write,
            );
            let (rows, end) = drive(&mut op, &ctx, &mut frame, 1);
            assert_eq!(rows.len(), yielded);
            assert_err(&end, &TraverseError::Dangling("test"));
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
            assert_eq!(seen.pulls.get(), 2, "not pulled again");
            assert_eq!(gov.in_use(), 0);
            drop(op);
            write.rollback();
        }

        // Under `max_rows: 0`, both paths: batched (no token) and streaming (a never-fired token).
        let write = owned.handle().begin_write().expect("write");
        for token in [None, Some(CancellationToken::new())] {
            let mut capped = ExecCtx::new(
                &profile,
                &gov,
                Caps {
                    max_rows: 0,
                    ..Caps::default()
                },
            );
            if let Some(token) = token {
                capped = capped.with_cancel(token);
            }
            let (empty, seen) = Probe::new(Vec::new(), Trip::Never);
            let mut op = Create::new(
                OP,
                Box::new(empty),
                vec![node_spec(0, Vec::new())],
                Vec::new(),
                &write,
            );
            let (rows, end) = drive(&mut op, &capped, &mut frame, 1);
            assert!(rows.is_empty() && end.is_ok());
            assert!(!op.next(&mut frame, &capped).expect("ended"));
            assert_eq!(seen.pulls.get(), 1, "the end drops the input");
            drop(op);
            let (two, _) = Probe::new(vec![Vec::new(), Vec::new()], Trip::Never);
            let mut op = Create::new(
                OP,
                Box::new(two),
                vec![node_spec(0, Vec::new())],
                Vec::new(),
                &write,
            );
            let (rows, end) = drive(&mut op, &capped, &mut frame, 1);
            assert_eq!(rows.len(), 2, "Create has no row cap of its own");
            end.expect("drive");
            drop(op);
        }
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        assert_eq!(node_ids(owned.handle()).len(), 4);
    }

    /// `rows` one-list rows in slot 0, noting the frontier's charge on entry to each pull.
    struct Frontier {
        rows: usize,
        seen: Rc<RefCell<Vec<usize>>>,
    }

    impl Operator<CollectProfile> for Frontier {
        fn next(&mut self, frame: &mut Frame, ctx: &Ctx<'_>) -> Result<bool, TraverseError> {
            let held = ctx.governor.in_use_by(MemoryOwner::EagerFrontier);
            self.seen.borrow_mut().push(held);
            if self.rows == 0 {
                return Ok(false);
            }
            self.rows -= 1;
            frame.set_slot(0, EvalCell::List(vec![int(1); 4]));
            Ok(true)
        }
    }

    #[test]
    fn an_emitted_row_stays_charged_until_the_next_pull() {
        let (_authority, owned) = fresh("create-emitted", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        let gov = MemoryGovernor::new(1 << 30);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let held = || gov.in_use_by(MemoryOwner::EagerFrontier);
        let seen = Rc::default();
        let input = Frontier {
            rows: CHUNK_ROWS + 2,
            seen: Rc::clone(&seen),
        };
        let nodes = vec![node_spec(1, Vec::new())];
        let mut op = Create::new(OP, Box::new(input), nodes, Vec::new(), &write);
        let mut frame = Frame::new(2, 0);

        assert!(op.next(&mut frame, &ctx).expect("row"));
        let row = frame.measured_bytes().expect("measure") + ONE_WRITE_ROW;
        assert_eq!(held(), CHUNK_ROWS * row, "the emitted row is still charged");
        for emitted in 2..=CHUNK_ROWS {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(held(), (CHUNK_ROWS + 1 - emitted) * row);
        }
        assert!(op.next(&mut frame, &ctx).expect("the second chunk"));
        assert_eq!(
            seen.borrow()[CHUNK_ROWS..],
            [row, 2 * row, 3 * row],
            "the old chunk's last row is charged while the next fills"
        );
        assert_eq!(held(), 2 * row, "and released once it has");
        assert!(op.next(&mut frame, &ctx).expect("the last row"));
        assert_eq!(held(), row);

        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!((0..2).all(|s| matches!(frame.get(s), EvalCell::Empty)));
        frame.set_slot(0, int(7));
        for _ in 0..2 {
            assert!(!op.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::Value(Value::Int(7))));
        }
        drop(op);
        write.rollback();
    }

    #[test]
    fn each_property_is_charged_before_the_next_is_evaluated() {
        let (_authority, owned) = fresh("create-charged", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        let gov = MemoryGovernor::new(64 << 10);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (probe, _) = Probe::new(vec![vec![int(1)]], Trip::Never);
        let fails: ProjectFn<'static> =
            Box::new(|_| Err(TraverseError::NotAPropertyValue("a later property")));
        let large = lit(Value::Str("x".repeat(128 << 10)));
        let nodes = vec![node_spec(
            1,
            vec![(PropKeyId(0), large), (PropKeyId(1), fails)],
        )];
        let mut op = Create::new(OP, Box::new(probe), nodes, Vec::new(), &write);
        let (rows, end) = drive(&mut op, &ctx, &mut Frame::new(2, 0), 2);
        assert!(rows.is_empty());
        let refused = matches!(
            &end,
            Err(TraverseError::Resource(limit)) if limit.owner == MemoryOwner::EagerFrontier
        );
        assert!(refused, "{end:?}");
        assert_eq!(gov.in_use(), 0);
        drop(op);
        write.rollback();
    }

    #[test]
    fn a_stored_value_is_not_charged_after_the_write_has_taken_it() {
        let (_authority, owned) = fresh("create-consumed", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        let gov = MemoryGovernor::new(1 << 24);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let big = EvalCell::List(vec![int(1); 1000]);
        let (probe, _) = Probe::new(vec![vec![big.clone()], vec![big]], Trip::Never);
        let nodes = vec![node_spec(1, vec![(PropKeyId(0), slot_of(0))])];
        let mut op = Create::new(OP, Box::new(probe), nodes, Vec::new(), &write);
        let mut frame = Frame::new(2, 0);
        for left in [2, 1] {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            let row = frame.measured_bytes().expect("measure") + ONE_WRITE_ROW;
            assert_eq!(
                gov.in_use_by(MemoryOwner::EagerFrontier),
                left * row,
                "the frames only: storage has the values"
            );
        }
        drop(op);
        write.rollback();
    }
}
