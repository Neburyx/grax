//! The `CREATE` surface (inventory §1f, the `Create`, `CreateNodeSpec` and `CreateEdgeSpec` rows).
//!
//! `execute.rs:43` imports the three names. `compile_create` (`execute.rs:4012-4061`) types the
//! spec lists `Vec<CreateNodeSpec<'t>>` and `Vec<CreateEdgeSpec<'t>>` (`:4024-4025`), builds both
//! as struct literals with every field named (`:4045-4051`, `:4079-4083`), and boxes
//! `Create::new(id, eager, nodes, edges, write)` over an input-side `Eager`, inside an output-side
//! `Eager` (`:4016-4021`, `:4057-4060`), with `write: &'t WriteTxn<'t>` (`:3902`).
//!
//! A missing member, bound, lifetime or signature is a compile error here; behaviour is proven by
//! the operator's own tests.
//!
//! The rest mirrors the compile path at the consumer's own text: the `PhysicalPlan::Create` arm
//! (`execute.rs:2833-2843`, no input-side `Eager` over an `ApplySeek`), `compile_create`
//! (`:4008-4061`) and `compile_create_node` (`:4065-4085`), over stand-ins for the bound clause and
//! the compiler (`maybe_timed`, `:2771-2777`; the resolvers, `:3926-3987`). Its legs drive the
//! frozen and unfrozen inputs, timed and untimed, a reused endpoint, both written arrows and the
//! refused undirected one over a real write transaction. Not mirrored (A1 does not itemise them):
//! the resolvers' `Known` arms and the `BoundRelType::Any` refusal.
//!
//! Under `control-test`, `control_test` is used as the consumer's `CreateNodeProperty` flows use it
//! (`phase6b_slice4d.rs:1486-1537`, `:1729-1885`): the armed hook over an `UNWIND` arm and a
//! per-item sequence arm, one database each, and the injected create failure.

use std::collections::HashMap;

use grax_core::{LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, WriteLimits, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    map_write_error, AppliedSeekFn, ApplySeek, ApplyUnwind, Caps, CollectProfile, Create,
    CreateEdgeSpec, CreateNodeSpec, Eager, EvalCell, ExecCtx, Frame, NoProfile, OpId, Operator,
    ProfileSink, ProjectFn, SingleRow, Timed, TraverseError, UnwindSource,
};

#[cfg(feature = "control-test")]
use grax_core::{CancellationToken, Deadline, ErrorCode};
#[cfg(feature = "control-test")]
use grax_storage::TraversalScanProduct;
#[cfg(feature = "control-test")]
use grax_traverse::{control_test, Project};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

fn int<'t>(i: i64) -> ProjectFn<'t> {
    Box::new(move |_| Ok(EvalCell::Value(Value::Int(i))))
}

/// `compile_create` for `CREATE (a:L {v: 1})-[r:R {w: 2}]->(b:L)`: slots `a` 0, `b` 1, `r` 2.
fn compile_create<'t, P: ProfileSink + 't>(
    child: BoxedOp<'t, P>,
    write: &'t WriteTxn<'t>,
) -> BoxedOp<'t, P> {
    let eager: BoxedOp<'t, P> = Box::new(Eager::new(OpId(1), child));
    let mut nodes: Vec<CreateNodeSpec<'t>> = Vec::new();
    let mut edges: Vec<CreateEdgeSpec<'t>> = Vec::new();
    for (slot, props) in [(0, vec![(PropKeyId(0), int(1))]), (1, Vec::new())] {
        nodes.push(CreateNodeSpec {
            slot,
            labels: vec![LabelId(0)],
            props,
        });
    }
    edges.push(CreateEdgeSpec {
        from_slot: 0,
        to_slot: 1,
        edge_slot: Some(2),
        rel_type: RelTypeId(0),
        props: vec![(PropKeyId(1), int(2))],
    });
    let create: BoxedOp<'t, P> = Box::new(Create::new(OpId(2), eager, nodes, edges, write));
    Box::new(Eager::new(OpId(3), create))
}

#[test]
fn create_value_position() {
    let target = TemporaryDatabaseTarget::reserve("contract-create").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let write = owned.handle().begin_write().expect("write");
    let mut op = compile_create(Box::new(SingleRow::new(OpId(0))), &write);
    let mut frame = Frame::new(3, 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    let a = frame.node_at(0).expect("a");
    assert!(frame.node_at(1).is_ok());
    assert!(frame.get(2).as_edge().is_some());
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    drop(op);
    assert_eq!(profile.rows_for(OpId(2)), 1);
    assert!(
        owned.handle().node(a).expect("read").is_none(),
        "not committed"
    );
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    assert!(
        owned.handle().node(a).expect("read").is_none(),
        "rolled back"
    );
}

// ---- the `compile_create` arm (`execute.rs:2833-2844`, `:4007-4085`) ---------------------------

/// `bind.rs:275-316`, cut to what `compile_create` reads: a name stands for an `Unknown` label,
/// type or key (interned when resolved), and a property value is a read of a slot.
enum NodeBinding {
    Fresh(usize),
    Reused(usize),
}

struct BoundCreateNode {
    binding: NodeBinding,
    labels: Vec<&'static str>,
    props: Vec<(&'static str, usize)>,
}

struct BoundCreateEdge {
    slot: Option<usize>,
    rel_type: &'static str,
    direction: PatternDirection,
    props: Vec<(&'static str, usize)>,
}

struct BoundCreatePath {
    start: BoundCreateNode,
    steps: Vec<(BoundCreateEdge, BoundCreateNode)>,
}

/// `ast::Direction`, which `execute.rs` imports as `PatternDirection`.
enum PatternDirection {
    Outgoing,
    Incoming,
    Either,
}

/// The `Create` arm's input, compiled already: `ApplySeek` or any other operator.
enum PhysicalPlan<'t, P> {
    ApplySeek(BoxedOp<'t, P>),
    Scan(BoxedOp<'t, P>),
}

/// `ExecError`, cut to the arms `compile_create` raises.
#[derive(Debug)]
enum ExecError {
    Unsupported(&'static str),
    Traverse(TraverseError),
}

impl From<TraverseError> for ExecError {
    fn from(e: TraverseError) -> Self {
        Self::Traverse(e)
    }
}

const EXECUTE_WRITE: &str = "a write statement must be executed via execute_write";
const DIRECTED: &str = "CREATE requires a directed relationship";

/// The compiler state `compile_create` reads (`execute.rs:720-760`): the write transaction, its
/// read view, the id counter with its node groups, and the timing flag.
struct Compiler<'t, LR> {
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    next_id: u16,
    node_groups: Vec<Vec<OpId>>,
    timed: bool,
}

impl<'t, LR> Compiler<'t, LR> {
    fn new(write: &'t WriteTxn<'t>, local_read: &'t LR, timed: bool) -> Self {
        Self {
            write: Some(write),
            local_read: Some(local_read),
            // `OpId(0)` is the hand-built input's.
            next_id: 1,
            node_groups: Vec::new(),
            timed,
        }
    }

    /// `execute.rs:2742-2766`.
    fn begin_node(&mut self) -> usize {
        self.node_groups.push(Vec::new());
        self.node_groups.len() - 1
    }

    fn fresh_id_for(&mut self, group: usize) -> OpId {
        let id = OpId(self.next_id);
        self.next_id += 1;
        self.node_groups[group].push(id);
        id
    }

    /// `execute.rs:2771-2777`.
    fn maybe_timed<P: ProfileSink + 't>(&self, id: OpId, op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
        if self.timed {
            Box::new(Timed::new(id, op))
        } else {
            op
        }
    }

    /// `execute.rs:3902-3912`.
    fn write_txn(&self) -> Result<&'t WriteTxn<'t>, ExecError> {
        self.write.ok_or(ExecError::Unsupported(EXECUTE_WRITE))
    }

    fn local_read(&self) -> Result<&'t LR, ExecError> {
        self.local_read.ok_or(ExecError::Unsupported(EXECUTE_WRITE))
    }

    /// `execute.rs:3926-3975`, the `Unknown` arms.
    fn resolve_label(&self, l: &str) -> Result<LabelId, ExecError> {
        Ok(self.write_txn()?.intern_label(l).map_err(map_write_error)?)
    }

    fn resolve_rel_type(&self, r: &str) -> Result<RelTypeId, ExecError> {
        Ok(self
            .write_txn()?
            .intern_reltype(r)
            .map_err(map_write_error)?)
    }

    /// `execute.rs:3979-3987`, each value a read of its slot.
    fn compile_write_props(
        &mut self,
        props: &[(&str, usize)],
    ) -> Result<Vec<(PropKeyId, ProjectFn<'t>)>, ExecError> {
        let write = self.write_txn()?;
        props
            .iter()
            .map(|&(k, slot)| {
                let key = write.intern_propkey(k).map_err(map_write_error)?;
                let value: ProjectFn<'t> = Box::new(move |frame| Ok(frame.get(slot).clone()));
                Ok((key, value))
            })
            .collect()
    }

    /// The `PhysicalPlan::Create` arm (`execute.rs:2833-2844`).
    fn compile_plan<P: ProfileSink + 't>(
        &mut self,
        input: PhysicalPlan<'t, P>,
        patterns: &[BoundCreatePath],
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let group = self.begin_node();
        // `ApplySeek` already breaks the read/write frontier under its own
        // `MemoryOwner::EagerFrontier` reservation, so it gets no second input-side `Eager`.
        let already_frozen = matches!(&input, PhysicalPlan::ApplySeek(_));
        let (PhysicalPlan::ApplySeek(child) | PhysicalPlan::Scan(child)) = input;
        self.compile_create(group, child, patterns, already_frozen)
    }

    /// `execute.rs:4007-4061`.
    fn compile_create<P: ProfileSink + 't>(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        patterns: &[BoundCreatePath],
        already_frozen: bool,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let eager: BoxedOp<'t, P> = if already_frozen {
            child
        } else {
            let eager_id = self.fresh_id_for(group);
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)))
        };

        let mut nodes: Vec<CreateNodeSpec<'t>> = Vec::new();
        let mut edges: Vec<CreateEdgeSpec<'t>> = Vec::new();

        for path in patterns {
            let mut prev_slot = self.compile_create_node(&path.start, &mut nodes)?;
            for (edge, node) in &path.steps {
                let node_slot = self.compile_create_node(node, &mut nodes)?;
                let rel_type = self.resolve_rel_type(edge.rel_type)?;
                let props = self.compile_write_props(&edge.props)?;
                let edge_slot = edge.slot;
                let (from_slot, to_slot) = match edge.direction {
                    PatternDirection::Outgoing => (prev_slot, node_slot),
                    PatternDirection::Incoming => (node_slot, prev_slot),
                    PatternDirection::Either => return Err(ExecError::Unsupported(DIRECTED)),
                };
                edges.push(CreateEdgeSpec {
                    from_slot,
                    to_slot,
                    edge_slot,
                    rel_type,
                    props,
                });
                prev_slot = node_slot;
            }
        }

        let id = self.fresh_id_for(group);
        let create: BoxedOp<'t, P> =
            self.maybe_timed(id, Box::new(Create::new(id, eager, nodes, edges, write)));
        let out_id = self.fresh_id_for(group);
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, create))))
    }

    /// `execute.rs:4063-4085`.
    fn compile_create_node(
        &mut self,
        node: &BoundCreateNode,
        out: &mut Vec<CreateNodeSpec<'t>>,
    ) -> Result<usize, ExecError> {
        let slot = match node.binding {
            NodeBinding::Fresh(s) => s,
            NodeBinding::Reused(s) => return Ok(s),
        };
        let mut labels = Vec::with_capacity(node.labels.len());
        for l in &node.labels {
            labels.push(self.resolve_label(l)?);
        }
        let props = self.compile_write_props(&node.props)?;
        out.push(CreateNodeSpec {
            slot,
            labels,
            props,
        });
        Ok(slot)
    }
}

// ---- fixtures and the flow builder ------------------------------------------------------------

type Owned = OwnedTemporaryDatabase<Database>;

/// `phase6b_slice4d.rs:23-45`: anchors `a` and `b` joined by `BASE`, a target, and the names the
/// flows create interned; committed. Returns `[a, b]`.
fn seeded(tag: &str) -> (TemporaryCleanupAuthority, Owned, [NodeId; 2]) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let write = owned.handle().begin_write().expect("write");
    let label = |name| write.intern_label(name).expect("label");
    let (anchor, target) = (label("Anchor"), label("Target"));
    label("Out");
    let key = write.intern_propkey("key").expect("key");
    write.intern_propkey("value").expect("value");
    let base = write.intern_reltype("BASE").expect("type");
    let node = |l, k: &str| {
        let props = PropMap::from([(key, Value::Str(k.into()))]);
        write.create_node(vec![l], props).expect("node")
    };
    let ends = [node(anchor, "a"), node(anchor, "b")];
    write
        .create_edge(ends[0], ends[1], base, PropMap::new())
        .expect("edge");
    node(target, "t");
    write.commit().expect("commit");
    (authority, owned, ends)
}

/// `CREATE (:Out {value: r})` (`phase6b_slice4d.rs:53`), `r` in slot 0, the node bound to slot 1.
fn create_out() -> Vec<BoundCreatePath> {
    vec![BoundCreatePath {
        start: BoundCreateNode {
            binding: NodeBinding::Fresh(1),
            labels: vec!["Out"],
            props: vec![("value", 0)],
        },
        steps: Vec::new(),
    }]
}

/// Drives `op` to its end, returning every row's first `width` slots.
fn drive<P: ProfileSink>(
    mut op: BoxedOp<'_, P>,
    ctx: &ExecCtx<'_, P>,
    width: usize,
) -> Result<Vec<Vec<EvalCell>>, TraverseError> {
    let mut frame = Frame::new(width, 0);
    let mut rows = Vec::new();
    while op.next(&mut frame, ctx)? {
        rows.push((0..width).map(|i| frame.get(i).clone()).collect());
    }
    Ok(rows)
}

fn rows_param(rows: &[i64]) -> HashMap<String, Value> {
    let list = Value::List(rows.iter().map(|&r| Value::Int(r)).collect());
    HashMap::from([("rows".to_string(), list)])
}

// ---- the arm's legs ----------------------------------------------------------------------------

#[test]
fn already_frozen_reuse_and_timing() {
    let (_authority, owned, [a, b]) = seeded("contract-create-arm");
    let params = rows_param(&[1, 2]);
    let write = owned.handle().begin_write().expect("write");
    let read = write.local_read();
    for timed in [false, true] {
        for frozen in [false, true] {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(8);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut compiler = Compiler::new(&write, &read, timed);
            let before = read.node_count().expect("count");
            let (input, patterns) = if frozen {
                // `MATCH (a:Anchor) CREATE (a)-[:OUT]->(:Out)`: `a` reused, the target fresh.
                let seek: AppliedSeekFn<'_, CollectProfile> =
                    Box::new(move |_, _| Ok(Box::new([Ok(a), Ok(b)].into_iter()) as Box<_>));
                let seek: BoxedOp<'_, CollectProfile> = Box::new(ApplySeek::new(
                    OpId(0),
                    Box::new(SingleRow::new(OpId(0))),
                    0,
                    seek,
                    None,
                ));
                let reused = BoundCreateNode {
                    binding: NodeBinding::Reused(0),
                    labels: Vec::new(),
                    props: Vec::new(),
                };
                let edge = BoundCreateEdge {
                    slot: None,
                    rel_type: "OUT",
                    direction: PatternDirection::Outgoing,
                    props: Vec::new(),
                };
                let fresh = BoundCreateNode {
                    binding: NodeBinding::Fresh(1),
                    labels: vec!["Out"],
                    props: Vec::new(),
                };
                let path = BoundCreatePath {
                    start: reused,
                    steps: vec![(edge, fresh)],
                };
                (PhysicalPlan::ApplySeek(seek), vec![path])
            } else {
                let unwind: BoxedOp<'_, CollectProfile> = Box::new(ApplyUnwind::new(
                    OpId(0),
                    None,
                    UnwindSource::Parameter("rows".into()),
                    &params,
                    0,
                ));
                (PhysicalPlan::Scan(unwind), create_out())
            };
            let mut op = compiler.compile_plan(input, &patterns).expect("compiles");
            assert!(op.next(&mut Frame::new(2, 0), &ctx).expect("first row"));
            // The output-side `Eager` (a `LIMIT` above `CREATE`): one row out, both created.
            let early = read.node_count().expect("count") - before;
            assert_eq!(early, 2, "output Eager");
            assert_eq!(drive(op, &ctx, 2).expect("drive").len(), 1);
            let ids = &compiler.node_groups[0];
            assert_eq!(ids.len(), if frozen { 2 } else { 3 }, "no input-side Eager");
            assert_eq!(profile.rows_for(ids[ids.len() - 2]), 2, "Create's rows");
            for &id in ids {
                assert_eq!(profile.time_coarse_for(id).is_zero(), !timed, "{id:?}");
            }
            let created = read.node_count().expect("count") - before;
            assert_eq!(created, 2, "a reused node gets no spec");
            assert_eq!(gov.in_use(), 0);
        }
    }
    drop(read);
    write.rollback();
}

/// `CREATE (x:Out)-[r:OUT]->(y:Out)-[s:OUT]->(z:Out)` and the `<-` form, `x`, `y`, `r`, `z`, `s`
/// in slots 1 to 5, each `value` the row's; and `-[]-`.
fn chain(direction: fn() -> PatternDirection) -> Vec<BoundCreatePath> {
    let node = |slot| BoundCreateNode {
        binding: NodeBinding::Fresh(slot),
        labels: vec!["Out"],
        props: vec![("value", 0)],
    };
    let edge = |slot| BoundCreateEdge {
        slot: Some(slot),
        rel_type: "OUT",
        direction: direction(),
        props: vec![("value", 0)],
    };
    vec![BoundCreatePath {
        start: node(1),
        steps: vec![(edge(3), node(2)), (edge(5), node(4))],
    }]
}

#[test]
fn edge_direction_follows_the_written_arrow() {
    let (_authority, owned, _) = seeded("contract-create-direction");
    let params = rows_param(&[7]);
    let write = owned.handle().begin_write().expect("write");
    let read = write.local_read();
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let db = owned.handle().database_id();
    let out = write.intern_label("Out").expect("Out");
    let seven = format!("{:?}", [Value::Int(7)]);
    let outgoing: fn() -> PatternDirection = || PatternDirection::Outgoing;
    let incoming: fn() -> PatternDirection = || PatternDirection::Incoming;
    for (direction, swapped) in [(outgoing, false), (incoming, true)] {
        let mut compiler = Compiler::new(&write, &read, false);
        let unwind: BoxedOp<'_, NoProfile> = Box::new(ApplyUnwind::new(
            OpId(0),
            None,
            UnwindSource::Parameter("rows".into()),
            &params,
            0,
        ));
        let plan = PhysicalPlan::Scan(unwind);
        let op = compiler
            .compile_plan(plan, &chain(direction))
            .expect("compiles");
        let row = drive(op, &ctx, 6).expect("drive").remove(0);
        let [_, EvalCell::NodeRef(x), EvalCell::NodeRef(y), r, EvalCell::NodeRef(z), s] = &row[..]
        else {
            panic!("x, y and z bound: {row:?}")
        };
        for (edge, (from, to)) in [(r, (*x, *y)), (s, (*y, *z))] {
            let edge = edge.as_edge().expect("edge bound");
            let e = read.edge(edge, db).expect("read").expect("staged");
            let ends = if swapped { (to, from) } else { (from, to) };
            assert_eq!((e.src, e.dst), ends);
            let props: Vec<_> = e.props.values().collect();
            assert_eq!(format!("{props:?}"), seven);
        }
        let n = read.node(*x, db).expect("read").expect("staged");
        assert_eq!(n.labels, vec![out], "the spec's labels");
        let props: Vec<_> = n.props.values().collect();
        assert_eq!(format!("{props:?}"), seven, "the spec's props");
    }
    let mut compiler = Compiler::new(&write, &read, false);
    let plan = PhysicalPlan::Scan(Box::new(SingleRow::new(OpId(0))) as BoxedOp<'_, NoProfile>);
    let either = chain(|| PatternDirection::Either);
    let Err(ExecError::Unsupported(reason)) = compiler.compile_plan(plan, &either) else {
        panic!("an undirected relationship is refused")
    };
    assert_eq!(reason, DIRECTED);
    drop(read);
    write.rollback();
}

/// `execute.rs:3926-3934`: a resolver's storage refusal reaches the caller through
/// `map_write_error`; here interning a new label past a zero mutation budget.
#[test]
fn a_resolver_refusal_arrives_through_map_write_error() {
    let target = TemporaryDatabaseTarget::reserve("contract-create-resolve").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let limits = WriteLimits {
        max_write_mutations: 0,
        ..WriteLimits::default()
    };
    let owned =
        OwnedTemporaryDatabase::create(&authority, |p| Database::create_with_limits(p, limits))
            .expect("db");
    let write = owned.handle().begin_write().expect("write");
    let read = write.local_read();
    let mut compiler = Compiler::new(&write, &read, false);
    let unit: BoxedOp<'_, NoProfile> = Box::new(SingleRow::new(OpId(0)));
    let plan = PhysicalPlan::Scan(unit);
    let Err(ExecError::Traverse(error)) = compiler.compile_plan(plan, &create_out()) else {
        panic!("a new label past the budget is refused")
    };
    assert!(
        matches!(error, TraverseError::WriteTooLarge(_)),
        "{error:?}"
    );
    drop(read);
    write.rollback();
}

// ---- `control_test` (gated) ------------------------------------------------------------------

#[cfg(feature = "control-test")]
fn reopen(authority: &TemporaryCleanupAuthority, owned: Owned) -> Owned {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |p| Database::open(p)).expect("reopen")
}

/// The consumer's `normalize_state` (`phase6b_slice4d.rs:245-372`), cut to what a `CREATE`
/// changes: the commit sequence and counts, then each node and its outgoing relationships.
#[cfg(feature = "control-test")]
fn state(db: &Database) -> Vec<String> {
    let counts = (db.commit_seq(), db.node_count(), db.edge_count());
    let mut out = vec![format!("{counts:?}")];
    let view = db.snapshot_read().expect("snapshot");
    for id in view.all_nodes_cursor(None).expect("cursor") {
        let id = NodeId(id.expect("id"));
        let node = db.node(id).expect("read").expect("present");
        out.push(format!("{id:?} {:?} {:?}", node.labels, node.props));
        for (edge, _, _) in db.out_neighbors(id).expect("out") {
            let e = db.edge(edge).expect("read").expect("present");
            out.push(format!("{:?}", (e.src, e.dst, e.ty, e.props)));
        }
    }
    out
}

#[cfg(feature = "control-test")]
#[derive(Clone, Copy, Debug)]
enum ControlTrip {
    Cancel,
    Deadline,
    Both,
}

/// One arm of `phase6b_slice4d.rs` over `db`'s `[1, 2]` in one write transaction: `UNWIND $rows
/// AS r CREATE (:Out {value: r})` (`:646-787`), or per item `WITH $item AS r CREATE ..`
/// (`sequence`, `:926-1074`, each success followed by `on_mutation()`, `:1042`). Commits on
/// success, rolls back on error; the terminal, the statements attempted and the nodes staged.
#[cfg(feature = "control-test")]
fn run_arm(
    db: &Database,
    sequence: bool,
    ctx: &ExecCtx<'_, CollectProfile>,
) -> (Result<(), TraverseError>, usize, u64) {
    let write = db.begin_write().expect("write");
    let read = write.local_read();
    let statements: Vec<HashMap<String, Value>> = if sequence {
        let item = |i| HashMap::from([("item".to_string(), Value::Int(i))]);
        vec![item(1), item(2)]
    } else {
        vec![rows_param(&[1, 2])]
    };
    let (mut terminal, mut attempted) = (Ok(()), 0);
    for params in &statements {
        attempted += 1;
        let input: BoxedOp<'_, CollectProfile> = if sequence {
            let item: ProjectFn<'_> = Box::new(|_| Ok(EvalCell::Value(params["item"].clone())));
            let unit = Box::new(SingleRow::new(OpId(0)));
            Box::new(Project::new(OpId(0), unit, vec![(0, item)]))
        } else {
            let source = UnwindSource::Parameter("rows".into());
            Box::new(ApplyUnwind::new(OpId(0), None, source, params, 0))
        };
        let mut compiler = Compiler::new(&write, &read, false);
        let op = compiler.compile_plan(PhysicalPlan::Scan(input), &create_out());
        terminal = drive(op.expect("compiles"), ctx, 2).map(|_| ());
        if terminal.is_err() {
            break;
        }
        if sequence {
            control_test::on_mutation();
        }
    }
    let staged = read.node_count().expect("count");
    drop(read);
    if terminal.is_ok() {
        write.commit().expect("commit");
    } else {
        write.rollback();
    }
    (terminal, attempted, staged)
}

/// `phase6b_slice4d.rs:1778-1817`; also the nodes staged when the trip stopped the arm.
#[cfg(feature = "control-test")]
fn run_armed_control(
    db: &Database,
    sequence: bool,
    trip: ControlTrip,
) -> (Result<(), TraverseError>, usize, u64) {
    use std::cell::Cell;
    use std::rc::Rc;

    let _reset = control_test::ResetGuard::new();
    let checkpoints = Rc::new(Cell::new(0usize));
    let observed = Rc::clone(&checkpoints);
    let token = CancellationToken::new();
    let armed_token = token.clone();
    control_test::set_on_mutation(Some(Box::new(move || {
        let next = observed.get() + 1;
        observed.set(next);
        if next == 1 {
            if matches!(trip, ControlTrip::Cancel | ControlTrip::Both) {
                armed_token.cancel();
            }
            if matches!(trip, ControlTrip::Deadline | ControlTrip::Both) {
                control_test::set_deadline_forced(true);
            }
        }
    })));
    let deadline = matches!(trip, ControlTrip::Deadline | ControlTrip::Both)
        .then(|| Deadline::after(std::time::Duration::from_secs(3600)));
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(8);
    let mut ctx = ExecCtx::new(&profile, &gov, Caps::default());
    if matches!(trip, ControlTrip::Cancel | ControlTrip::Both) {
        ctx = ctx.with_cancel(token.clone());
    }
    if let Some(deadline) = deadline {
        ctx = ctx.with_deadline(deadline);
    }
    let (terminal, attempted, staged) = run_arm(db, sequence, &ctx);
    assert_eq!(attempted, 1, "the first statement stops");
    assert_eq!(gov.in_use(), 0);
    (terminal, checkpoints.get(), staged)
}

/// `phase6b_slice4d.rs:1819-1885`, the `CreateNodeProperty` consumer: one database per arm.
#[cfg(feature = "control-test")]
#[test]
fn controlled_terminals_and_cancel_first_precedence_match() {
    let gov = MemoryGovernor::new(1 << 20);
    let far = Deadline::after(std::time::Duration::from_secs(3600));
    let later = ExecCtx::new(&NoProfile, &gov, Caps::default()).with_deadline(far);
    for trip in [
        ControlTrip::Cancel,
        ControlTrip::Deadline,
        ControlTrip::Both,
    ] {
        let tag = format!("create-control-{trip:?}");
        let (unwind_authority, unwind_owned, _) = seeded(&format!("{tag}-unwind"));
        let (sequence_authority, sequence_owned, _) = seeded(&format!("{tag}-sequence"));
        let unwind_baseline = state(unwind_owned.handle());
        let sequence_baseline = state(sequence_owned.handle());
        assert_eq!(unwind_baseline, sequence_baseline);
        let (unwind, unwind_checkpoints, unwind_staged) =
            run_armed_control(unwind_owned.handle(), false, trip);
        let (sequence, sequence_checkpoints, sequence_staged) =
            run_armed_control(sequence_owned.handle(), true, trip);
        assert!(later.check_control().is_ok(), "the guard reset the seam");
        assert_eq!(unwind_checkpoints, 1, "{trip:?}");
        assert_eq!(sequence_checkpoints, 1, "{trip:?}");
        // F6: the unwind arm trips on `ApplyUnwind`'s checkpoint, the sequence arm on `Create`'s,
        // so neither stages a node.
        assert_eq!((unwind_staged, sequence_staged), (3, 3), "{trip:?}");
        let expected = if matches!(trip, ControlTrip::Deadline) {
            ErrorCode::DeadlineExceeded
        } else {
            ErrorCode::Cancelled
        };
        assert_eq!(unwind.map_err(|e| e.code()), Err(expected));
        assert_eq!(sequence.map_err(|e| e.code()), Err(expected));
        assert_eq!(state(unwind_owned.handle()), unwind_baseline);
        assert_eq!(state(sequence_owned.handle()), sequence_baseline);
        let unwind_owned = reopen(&unwind_authority, unwind_owned);
        let sequence_owned = reopen(&sequence_authority, sequence_owned);
        assert_eq!(state(unwind_owned.handle()), unwind_baseline);
        assert_eq!(state(sequence_owned.handle()), sequence_baseline);
    }
}

/// `phase6b_slice4d.rs:1729-1751` over `:1486-1537`: item one's `CREATE` succeeds, item two's is
/// staged and then fails with a `TypeError`; both arms roll back to the baseline, which reopens.
/// Disarmed, both arms commit the same state.
#[cfg(feature = "control-test")]
#[test]
fn an_injected_create_failure_rolls_back_both_arms() {
    use std::cell::Cell;
    use std::rc::Rc;

    let _reset = control_test::ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(8);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut committed = Vec::new();
    for sequence in [false, true] {
        let tag = format!("create-staged-failure-{sequence}");
        let (authority, owned, _) = seeded(&tag);
        let baseline = state(owned.handle());
        assert_eq!(baseline.len(), 1 + 3 + 1, "counts, three nodes, one edge");
        control_test::set_create_failure_after_successes(Some(1));
        let (terminal, attempted, staged) = run_arm(owned.handle(), sequence, &ctx);
        control_test::set_create_failure_after_successes(None);
        assert_eq!(terminal.map_err(|e| e.code()), Err(ErrorCode::TypeError));
        // F7: one countdown across both items' `Create`s.
        assert_eq!(attempted, if sequence { 2 } else { 1 });
        assert_eq!(staged, 3 + 2, "item two was staged before it failed");
        assert_eq!(state(owned.handle()), baseline);
        let owned = reopen(&authority, owned);
        assert_eq!(state(owned.handle()), baseline);
        let calls = Rc::new(Cell::new(0usize));
        let seen = Rc::clone(&calls);
        control_test::set_on_mutation(Some(Box::new(move || seen.set(seen.get() + 1))));
        let (terminal, _, _) = run_arm(owned.handle(), sequence, &ctx);
        assert!(terminal.is_ok(), "disarmed, the same statement commits");
        // Unwind: a checkpoint per row and per node staged (2 + 2). Sequence: per item, the
        // node's checkpoint and the `on_mutation()` after its success (2 × (1 + 1)).
        assert_eq!(calls.get(), 4, "hook calls");
        committed.push(state(owned.handle()));
    }
    assert_eq!(committed[0], committed[1], "the arms commit the same state");
    assert_eq!(committed[0].len(), 1 + 5 + 1);
}
