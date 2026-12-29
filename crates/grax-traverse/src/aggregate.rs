//! The aggregate functions of `spec/aggregate-semantics.md`, their fold and the `Aggregate`
//! operator that groups rows and folds each group.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::mem::size_of;
use std::rc::Rc;

use grax_core::{DatabaseId, MemoryOwner, Reservation, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{cell_bytes, cell_size, Frame};
use crate::groupkey::GroupKey;
use crate::held::{keep, Staged};
use crate::order;
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

mod by_node;
use by_node::{ByKey, Partials, SAMPLE_ROWS};
mod parts;
pub use parts::{Folded, Parts};

/// One aggregate function. `count` is two kinds: `count(*)` counts rows, `count(e)` non-null values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    /// `count(*)`: every row, `NULL` included.
    CountStar,
    /// `count(e)`: the non-null inputs.
    Count,
    /// `sum(e)`: `Int` when every numeric input is an `Int`, otherwise `Float`.
    Sum,
    /// `avg(e)`: a `Float`, or `NULL` with no numeric input.
    Avg,
    /// `min(e)` under the total order.
    Min,
    /// `max(e)` under the total order.
    Max,
    /// `collect(e)`: the non-null inputs in arrival order.
    Collect,
}

/// One function's running state over one group.
struct Accumulator {
    kind: AggKind,
    state: State,
}

enum State {
    Count(i64),
    Sum {
        int: i128,
        float: f64,
        saw_float: bool,
    },
    Avg {
        sum: f64,
        count: i64,
    },
    Extreme(Option<EvalCell>),
    Collect(Vec<EvalCell>),
}

impl Accumulator {
    fn new(kind: AggKind) -> Self {
        let state = match kind {
            AggKind::CountStar | AggKind::Count => State::Count(0),
            AggKind::Sum => State::Sum {
                int: 0,
                float: 0.0,
                saw_float: false,
            },
            AggKind::Avg => State::Avg { sum: 0.0, count: 0 },
            AggKind::Min | AggKind::Max => State::Extreme(None),
            AggKind::Collect => State::Collect(Vec::new()),
        };
        Self { kind, state }
    }

    fn push(&mut self, cell: EvalCell, db: DatabaseId) -> Result<(), TraverseError> {
        let stores = self.stores(&cell, db)?;
        self.commit(cell, stores).map(drop)
    }

    fn skips(&self, cell: &EvalCell) -> bool {
        self.kind != AggKind::CountStar && is_null(cell)
    }

    /// Whether pushing `cell` would store it (a `collect` push, or a `min`/`max` first input or
    /// replacement), decided before anything changes so the caller can reserve first.
    fn stores(&self, cell: &EvalCell, db: DatabaseId) -> Result<bool, TraverseError> {
        if self.skips(cell) {
            return Ok(false);
        }
        match &self.state {
            // Checked even unopposed, so a too-deep input fails whatever its position.
            State::Extreme(None) => order::order_key(cell, db).map(|_| true),
            State::Extreme(Some(incumbent)) => {
                let wanted = if self.kind == AggKind::Min {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                };
                let ord = order::total_cmp(cell, incumbent, db)?;
                Ok(ord == wanted || (ord.is_eq() && ranks_before(cell, incumbent)))
            }
            State::Collect(_) => Ok(true),
            _ => Ok(false),
        }
    }

    /// The bytes a storing push of `cell` adds, and the bytes of the incumbent it releases.
    fn store_delta(&self, cell: &EvalCell) -> Result<(usize, usize), TraverseError> {
        let added = cell_bytes(cell, 0)?;
        Ok(match &self.state {
            State::Extreme(Some(old)) => (added, cell_bytes(old, 0)?),
            State::Collect(_) => (added.saturating_add(size_of::<EvalCell>()), 0),
            _ => (added, 0),
        })
    }

    /// Applies `cell` as `stores` decided; returns the incumbent a `min`/`max` replacement released.
    fn commit(&mut self, cell: EvalCell, stores: bool) -> Result<Option<EvalCell>, TraverseError> {
        if self.skips(&cell) {
            return Ok(None);
        }
        match &mut self.state {
            State::Count(n) => *n = n.checked_add(1).ok_or(TraverseError::Arithmetic("count"))?,
            State::Sum {
                int,
                float,
                saw_float,
            } => match cell {
                EvalCell::Value(Value::Int(x)) => {
                    // An `i128` cannot overflow before 2^64 pushes; saturating then still fails
                    // the final range check.
                    *int = int.saturating_add(i128::from(x));
                    *float += x as f64;
                }
                EvalCell::Value(Value::Float(x)) => {
                    *float += x;
                    *saw_float = true;
                }
                _ => {}
            },
            State::Avg { sum, count } => {
                if let Some(x) = as_f64(&cell) {
                    *count = count
                        .checked_add(1)
                        .ok_or(TraverseError::Arithmetic("avg"))?;
                    *sum += x;
                }
            }
            State::Extreme(best) if stores => return Ok(best.replace(cell)),
            State::Extreme(_) => {}
            State::Collect(items) => items.push(cell),
        }
        Ok(None)
    }

    /// `push`, charged: what the push stores is reserved before it is stored, and the incumbent a
    /// replacement releases is shrunk after; a refusal leaves the accumulator untouched.
    fn push_charged(
        &mut self,
        cell: EvalCell,
        db: DatabaseId,
        held: Option<&mut Staged<'_>>,
        reservation: &mut Reservation,
    ) -> Result<(), TraverseError> {
        let stores = self.stores(&cell, db)?;
        let mut released = 0;
        if stores {
            let (added, old) = self.store_delta(&cell)?;
            keep(held, reservation, added)?;
            released = old;
        }
        self.commit(cell, stores)?;
        reservation.shrink(released);
        Ok(())
    }

    fn finish(self) -> Result<EvalCell, TraverseError> {
        Ok(match self.state {
            State::Count(n) => EvalCell::Value(Value::Int(n)),
            State::Sum {
                saw_float: true,
                float,
                ..
            } => EvalCell::Value(Value::Float(float)),
            State::Sum { int, .. } => EvalCell::Value(Value::Int(
                i64::try_from(int).map_err(|_| TraverseError::Arithmetic("sum"))?,
            )),
            State::Avg { count: 0, .. } => EvalCell::Value(Value::Null),
            State::Avg { sum, count } => EvalCell::Value(Value::Float(sum / count as f64)),
            State::Extreme(best) => best.unwrap_or(EvalCell::Value(Value::Null)),
            State::Collect(items) => EvalCell::List(items),
        })
    }
}

fn is_null(cell: &EvalCell) -> bool {
    matches!(cell, EvalCell::Empty | EvalCell::Value(Value::Null))
}

fn as_f64(cell: &EvalCell) -> Option<f64> {
    match cell {
        EvalCell::Value(Value::Int(x)) => Some(*x as f64),
        EvalCell::Value(Value::Float(x)) => Some(*x),
        _ => None,
    }
}

/// Which of two order-equal numbers `min`/`max` keep, whatever their arrival order: an `Int` over a
/// `Float`, then the lower bits (`+0.0` over `-0.0`). Non-numeric ties are not ranked.
fn numeric_rank(cell: &EvalCell) -> Option<(u8, u64)> {
    match cell {
        EvalCell::Value(Value::Int(_)) => Some((0, 0)),
        EvalCell::Value(Value::Float(x)) => Some((1, x.to_bits())),
        _ => None,
    }
}

fn ranks_before(candidate: &EvalCell, incumbent: &EvalCell) -> bool {
    matches!(
        (numeric_rank(candidate), numeric_rank(incumbent)),
        (Some(c), Some(i)) if c < i
    )
}

/// Folds `cells`, in order, into the value of `kind` (`spec/aggregate-semantics.md` §1–§6).
///
/// - `NULL` and `EvalCell::Empty` are skipped by every kind but `CountStar`. With nothing left,
///   `count` is `0`, `sum` is `Int 0`, `collect` is `[]` and the others are `NULL`.
/// - `sum` over `Int`s is exact: it keeps an `i128` total and checks only the final total against
///   `i64`, so a transient overflow recovers (`phase4_agg.rs:796-817`, which widens the spec's
///   per-step check as its §4 allows). Any `Float` input makes the result a `Float`. `sum` and `avg`
///   skip non-numeric inputs; `avg` is computed in `f64`, so its sum never overflows.
/// - `min`/`max` follow the total order (`NULL` skipped, `NaN` above every other number). Between
///   order-equal numbers an `Int` beats a `Float` and `+0.0` beats `-0.0` in either arrival order;
///   between order-equal non-numbers the first arrival is kept.
/// - `collect` keeps entities as references.
///
/// # Errors
///
/// `Arithmetic("count")` when a count leaves `i64`, `Arithmetic("avg")` when `avg`'s count does,
/// and `Arithmetic("sum")` when the final `Int` total does; `Cap("max_result_nesting_depth")` when
/// a `min`/`max` input nests past the bound.
pub fn aggregate_over(
    kind: AggKind,
    cells: Vec<EvalCell>,
    db: DatabaseId,
) -> Result<EvalCell, TraverseError> {
    let mut acc = Accumulator::new(kind);
    for cell in cells {
        acc.push(cell, db)?;
    }
    acc.finish()
}

/// A grouping key: `key`'s value per row, written to `out_slot` on its group's row.
pub struct GroupColumn<'t> {
    pub key: ProjectFn<'t>,
    pub out_slot: usize,
}

/// One aggregate: `kind` over `arg`'s value per row (`None` for `count(*)`), its result written to
/// `out_slot`.
pub struct AggColumn<'t> {
    pub kind: AggKind,
    pub arg: Option<ProjectFn<'t>>,
    pub out_slot: usize,
}

/// One group: its key cells as first seen and one accumulator per `AggColumn`.
struct Group {
    keys: Vec<EvalCell>,
    accs: Vec<Accumulator>,
}

/// Groups its input's rows by the `GroupColumn` keys and emits one row per group.
///
/// Keys group under the grouping regime of `aggregate-semantics.md` §7: nodes, relationships and
/// paths by identity, values with `1 ≡ 1.0`, `NaN ≡ NaN` and `NULL ≡ NULL` (an unbound cell is
/// `NULL`), and a stored list with an equal runtime list. The whole input is drained on the first
/// `next` and then dropped; groups are emitted in first-occurrence order, each writing its first-seen
/// key cells and finalized aggregates into their `out_slot`s; every other slot was cleared when
/// the input ended. With no keys there is exactly one group, even over no rows.
///
/// The buffered groups are charged to `MemoryOwner::Query` before they grow. The last row's cells
/// are read from the frame after it is emitted, so the charge is released, and the `out_slot`s
/// cleared, at the pull that finds no more groups. The drain checks cancel and deadline before every
/// input pull, the first included. Any error (including `Arithmetic` from a group's finalize, raised
/// when that group is emitted) releases the input and the buffer, and every later `next` returns `Ok(false)`.
pub struct Aggregate<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    groups: Vec<GroupColumn<'t>>,
    aggs: Vec<AggColumn<'t>>,
    db: DatabaseId,
    by_node: Option<usize>,
    sample: u64,
    /// The key that no two nodes share a value of, where one is known.
    unique_key: Option<usize>,
    /// Set when the rows go over from folding by node to folding by key.
    told_by_key: Option<Rc<Cell<bool>>>,
    pending: VecDeque<Group>,
    reservation: Option<Reservation>,
    parts: Option<Box<dyn Parts<P> + 't>>,
}

impl<'t, P> Aggregate<'t, P> {
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        groups: Vec<GroupColumn<'t>>,
        aggs: Vec<AggColumn<'t>>,
        db: DatabaseId,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            groups,
            aggs,
            db,
            by_node: None,
            sample: SAMPLE_ROWS,
            unique_key: None,
            told_by_key: None,
            pending: VecDeque::new(),
            reservation: None,
            parts: None,
        }
    }

    /// Folds rows by the node in `slot` first and reads the keys once for each node. Every key
    /// must depend on that node alone, nothing the keys read may change while the rows arrive,
    /// and `collect`, whose list is in row order, must not be among the aggregates. A float `sum` or
    /// `avg` over several nodes of one key adds node by node and can differ in the last digits.
    pub fn grouping_by_node(mut self, slot: usize) -> Self {
        self.by_node = Some(slot);
        self
    }

    /// Says that no two nodes being grouped by have the same value, `null` apart, of the key at
    /// `key` among the grouping keys. Grouping by node then opens the group of such a value without
    /// looking for one that has it.
    pub fn with_unique_key(mut self, key: usize) -> Self {
        self.unique_key = Some(key);
        self
    }

    /// `told` is set when the rows go over to folding by key, and so to reading the keys of each.
    pub fn telling_when_by_key(mut self, told: Rc<Cell<bool>>) -> Self {
        self.told_by_key = Some(told);
        self
    }
}

impl<P> Aggregate<'_, P> {
    /// The index of `keys`' group, opened and charged first if it is new. `held` is what their
    /// row has charged.
    fn open(
        &self,
        keys: Vec<EvalCell>,
        mut held: Option<&mut Staged<'_>>,
        index: &mut HashMap<GroupKey, usize>,
        table: &mut Vec<Group>,
        reservation: &mut Reservation,
    ) -> Result<usize, TraverseError> {
        let (key, indexed) = Self::indexed(&keys, held.as_deref_mut())?;
        if let Some(&at) = index.get(&key) {
            return Ok(at);
        }
        let at = self.push(keys, indexed, held, table, reservation)?;
        index.insert(key, at);
        Ok(at)
    }

    /// The key that finds `keys`' group, and the bytes finding it by that key takes.
    fn indexed(
        keys: &[EvalCell],
        held: Option<&mut Staged<'_>>,
    ) -> Result<(GroupKey, usize), TraverseError> {
        let (key, key_bytes) = GroupKey::of_cells(keys.iter(), held)?;
        let indexed = key_bytes.saturating_add(size_of::<(GroupKey, usize)>());
        Ok((key, indexed))
    }

    /// Opens and charges a group of `keys`, `indexed` being what finding it by them takes.
    fn push(
        &self,
        keys: Vec<EvalCell>,
        indexed: usize,
        held: Option<&mut Staged<'_>>,
        table: &mut Vec<Group>,
        reservation: &mut Reservation,
    ) -> Result<usize, TraverseError> {
        keep(held, reservation, self.group_bytes(&keys, indexed)?)?;
        Ok(self.add_group(keys, table))
    }

    /// A group of `keys`, charged by the caller.
    fn add_group(&self, keys: Vec<EvalCell>, table: &mut Vec<Group>) -> usize {
        let accs = self.aggs.iter().map(|a| Accumulator::new(a.kind)).collect();
        table.push(Group { keys, accs });
        table.len() - 1
    }

    /// What a new group of `keys` is charged.
    fn group_bytes(&self, keys: &[EvalCell], indexed: usize) -> Result<usize, TraverseError> {
        let mut bytes = indexed
            .saturating_add(self.aggs.len().saturating_mul(size_of::<Accumulator>()))
            .saturating_add(size_of::<Group>());
        for cell in keys {
            bytes = bytes
                .saturating_add(size_of::<EvalCell>())
                .saturating_add(cell_bytes(cell, 0)?);
        }
        Ok(bytes)
    }
}

impl<P: ProfileSink> Aggregate<'_, P> {
    fn drain(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let in_parts = match self.parts.take() {
            Some(mut parts) => parts.fold(self, ctx)?,
            None => None,
        };
        let mut folded = match in_parts {
            Some(folded) => folded,
            None => {
                let folded = self.start_fold(ctx.governor)?;
                let folded = self.fold(folded, input.as_mut(), frame, ctx)?;
                folded.expect("only a part gives a fold up")
            }
        };
        if let Some((slot, open)) = folded.partials.take() {
            self.flush(slot, open, frame, ctx, folded.by_key(self.unique_key))?;
        }
        // An input that ends without pulling its own input again leaves that row's cells here,
        // charged by an operator that the input's drop releases. Only the out slots are read above.
        frame.clear_slots();
        self.pending = folded.table.into();
        self.reservation = Some(folded.reservation);
        Ok(())
    }

    /// Folds every row of `input` into `into`. `None` only for a part whose partial table was
    /// refused.
    ///
    /// The fold is taken by value so that the row loop has its parts in locals of its own.
    pub fn fold(
        &self,
        into: Folded,
        input: &mut dyn Operator<P>,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Option<Folded>, TraverseError> {
        // Locals are dropped last first: what is charged must go before the charges do.
        let mut reservation = into.reservation;
        let mut partials = into.partials;
        let mut index = into.index;
        let mut table = into.table;
        let (mut rows, part) = (into.rows, into.part);
        if self.by_node.is_some() && partials.is_none() {
            if let Some(told) = &self.told_by_key {
                told.set(true);
            }
        }
        // A row's arguments, taken before its partial group takes them in.
        let mut cells = Vec::new();
        loop {
            ctx.check_control()?;
            if !input.next(frame, ctx)? {
                break;
            }
            rows += 1;
            // What the row's values take until a group keeps them.
            let mut held = Staged::new(ctx.governor, MemoryOwner::Query);
            if let Some((slot, mut open)) = partials.take() {
                let node = match frame.get(slot) {
                    EvalCell::NodeRef(id) => Some(Some(*id)),
                    EvalCell::Empty | EvalCell::Value(Value::Null) => Some(None),
                    _ => None,
                };
                let mut taken = false;
                if let Some(node) = node {
                    // Every argument is held until the partial group takes the row, those it
                    // then drops included.
                    held.add(self.aggs.len() * size_of::<EvalCell>())?;
                    for col in &self.aggs {
                        let cell = match &col.arg {
                            Some(arg) => arg(&*frame)?,
                            None => EvalCell::Empty,
                        };
                        held.add(cell_size(&cell))?;
                        cells.push(cell);
                    }
                    let kinds = self.aggs.iter().map(|a| a.kind);
                    taken = open.fold(node, &mut cells, &mut held, kinds, self.db)?;
                    if taken && !open.groups_nothing() {
                        partials = Some((slot, open));
                        continue;
                    }
                }
                if part {
                    return Ok(None);
                }
                // The arguments a partial group took are no longer the row's.
                if taken {
                    held = Staged::new(ctx.governor, MemoryOwner::Query);
                }
                // Refused, or not worth it: the rows so far become groups by key, and the rest
                // are folded as they come. A row the sample ended on has been taken in.
                // The rows still to come must find these groups by their keys.
                let by_key = ByKey {
                    index: &mut index,
                    table: &mut table,
                    reservation: &mut reservation,
                    unique_key: None,
                };
                self.flush(slot, open, frame, ctx, by_key)?;
                if let Some(told) = &self.told_by_key {
                    told.set(true);
                }
                if taken {
                    continue;
                }
            }
            let at = {
                // The keys and the copy that looks them up are gone once the group is had.
                let mut keyed = Staged::new(ctx.governor, MemoryOwner::Query);
                let keys = self.keys(frame, &mut keyed)?;
                self.open(
                    keys,
                    Some(&mut keyed),
                    &mut index,
                    &mut table,
                    &mut reservation,
                )?
            };
            for (i, (col, acc)) in self.aggs.iter().zip(&mut table[at].accs).enumerate() {
                let cell = match (cells.get_mut(i), &col.arg) {
                    (Some(taken), _) => std::mem::replace(taken, EvalCell::Empty),
                    (None, Some(arg)) => arg(&*frame)?,
                    (None, None) => EvalCell::Empty,
                };
                acc.push_charged(cell, self.db, Some(&mut held), &mut reservation)?;
            }
            cells.clear();
        }
        Ok(Some(Folded {
            partials,
            index,
            table,
            reservation,
            rows,
            part,
        }))
    }

    /// The frame's key cells, an unbound one as `NULL`. Their places are added to `held` first,
    /// and what each holds before the next is evaluated.
    fn keys(&self, frame: &Frame, held: &mut Staged<'_>) -> Result<Vec<EvalCell>, TraverseError> {
        held.add(self.groups.len() * size_of::<EvalCell>())?;
        self.groups
            .iter()
            .map(|g| {
                let cell = match (g.key)(frame)? {
                    EvalCell::Empty => EvalCell::Value(Value::Null),
                    cell => cell,
                };
                held.add(cell_size(&cell))?;
                Ok(cell)
            })
            .collect()
    }

    fn advance(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.drain(frame, ctx)?;
        let Some(group) = self.pending.pop_front() else {
            return Ok(false);
        };
        for (col, cell) in self.groups.iter().zip(group.keys) {
            frame.set_slot(col.out_slot, cell);
        }
        for (col, acc) in self.aggs.iter().zip(group.accs) {
            frame.set_slot(col.out_slot, acc.finish()?);
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }

    /// Releases the input's cursors, the groups and their charge, and fuses the operator.
    fn finish(&mut self) {
        self.input = None;
        self.pending = VecDeque::new();
        self.reservation = None;
    }
}

impl<P: ProfileSink> Operator<P> for Aggregate<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let result = self.advance(frame, ctx);
        // The last row's cells are still in the frame and still charged: free both together.
        if matches!(result, Ok(false)) && self.reservation.is_some() {
            let keys = self.groups.iter().map(|g| g.out_slot);
            for slot in keys.chain(self.aggs.iter().map(|a| a.out_slot)) {
                frame.set_slot(slot, EvalCell::Empty);
            }
        }
        if !matches!(result, Ok(true)) {
            self.finish();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::{HashMap, VecDeque};
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use grax_core::{
        CancellationToken, DatabaseId, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, Value,
    };
    use grax_storage::{Database, SnapshotRead};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::{
        aggregate_over, Accumulator, AggColumn, AggKind, Aggregate, Group, GroupColumn, State,
    };
    use crate::cell::EvalCell;
    use crate::cursor::live_cursors;
    use crate::eager::Eager;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::groupkey::{GroupKey, KeyCell};
    use crate::order::tests::{depth_shapes, is_depth_cap};
    use crate::pipe::{Limit, ProjectFn};
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::{
        assert_err, assert_fused, assert_panicked_with, boom, governed, over_nodes, refused,
        stopped, Probe, Probed, Trip, BASE,
    };
    use AggKind::*;

    const DB: DatabaseId = DatabaseId(0);
    const MAX: i64 = i64::MAX;
    const MIN: i64 = i64::MIN;
    const NAN: f64 = f64::NAN;
    const INF: f64 = f64::INFINITY;

    fn int(x: i64) -> EvalCell {
        EvalCell::Value(Value::Int(x))
    }
    fn flt(x: f64) -> EvalCell {
        EvalCell::Value(Value::Float(x))
    }
    fn s(x: &str) -> EvalCell {
        EvalCell::Value(Value::Str(x.into()))
    }
    fn bool(x: bool) -> EvalCell {
        EvalCell::Value(Value::Bool(x))
    }
    fn null() -> EvalCell {
        EvalCell::Value(Value::Null)
    }
    fn empty() -> EvalCell {
        EvalCell::Empty
    }
    fn node(id: u64) -> EvalCell {
        EvalCell::NodeRef(NodeId(id))
    }
    fn edge(id: u64) -> EvalCell {
        EvalCell::EdgeRef(EdgeId(id))
    }
    fn path(n: u64) -> EvalCell {
        EvalCell::PathRef {
            nodes: vec![NodeId(n)],
            edges: Vec::new(),
        }
    }
    fn list(items: Vec<EvalCell>) -> EvalCell {
        EvalCell::List(items)
    }
    fn stored(xs: &[i64]) -> EvalCell {
        EvalCell::Value(Value::List(xs.iter().map(|&x| Value::Int(x)).collect()))
    }

    /// `EvalCell` has no `PartialEq`; its `Debug` text tells `Int(1)` from `Float(1.0)`, `0.0` from
    /// `-0.0` and a stored list from a runtime one, which is the strictness the consumer asserts
    /// (`phase4_agg.rs:101-137`).
    fn text(r: &Result<EvalCell, TraverseError>) -> String {
        format!("{r:?}")
    }

    fn ok(cell: EvalCell) -> Result<EvalCell, TraverseError> {
        Ok(cell)
    }

    fn overflow(tag: &'static str) -> Result<EvalCell, TraverseError> {
        Err(TraverseError::Arithmetic(tag))
    }

    fn check(kind: AggKind, inputs: Vec<EvalCell>, expected: Result<EvalCell, TraverseError>) {
        let label = format!("{kind:?} over {inputs:?}");
        let got = aggregate_over(kind, inputs, DB);
        assert_eq!(text(&got), text(&expected), "{label}");
    }

    /// Every permutation of `items`, each as its own `Vec`.
    fn orders(items: Vec<EvalCell>) -> Vec<Vec<EvalCell>> {
        if items.len() <= 1 {
            return vec![items];
        }
        let mut out = Vec::new();
        for i in 0..items.len() {
            let mut rest = items.clone();
            let head = rest.remove(i);
            for mut tail in orders(rest) {
                tail.insert(0, head.clone());
                out.push(tail);
            }
        }
        out
    }

    #[test]
    fn the_spec_table_holds_for_every_kind() {
        let cases = vec![
            // §2: empty input.
            (CountStar, vec![], ok(int(0))),
            (Count, vec![], ok(int(0))),
            (Sum, vec![], ok(int(0))),
            (Avg, vec![], ok(null())),
            (Min, vec![], ok(null())),
            (Max, vec![], ok(null())),
            (Collect, vec![], ok(list(vec![]))),
            // §2: all-`NULL` reduces to empty, except that `count(*)` counts the rows.
            (CountStar, vec![null(), empty()], ok(int(2))),
            (Count, vec![null(), empty()], ok(int(0))),
            (Sum, vec![null(), empty()], ok(int(0))),
            (Avg, vec![null(), empty()], ok(null())),
            (Min, vec![null(), empty()], ok(null())),
            (Max, vec![null(), empty()], ok(null())),
            (Collect, vec![null(), empty()], ok(list(vec![]))),
            // §1, §3: null elimination; `count(*)` against `count(e)`.
            (CountStar, vec![int(1), null(), int(2)], ok(int(3))),
            (Count, vec![int(1), null(), empty(), int(2)], ok(int(2))),
            (
                Count,
                vec![s("a"), node(1), list(vec![]), bool(false)],
                ok(int(4)),
            ),
            (Sum, vec![int(1), null(), int(2)], ok(int(3))),
            (Avg, vec![int(1), null(), int(2)], ok(flt(1.5))),
            (Max, vec![int(1), null(), int(2), empty()], ok(int(2))),
            (Min, vec![null(), int(2), int(1)], ok(int(1))),
            // §4: promotion and result types.
            (Sum, vec![int(1), int(2)], ok(int(3))),
            (Sum, vec![int(1), flt(0.5)], ok(flt(1.5))),
            (Sum, vec![int(2), flt(0.0)], ok(flt(2.0))),
            (Sum, vec![flt(1.0), flt(2.0)], ok(flt(3.0))),
            (Avg, vec![int(1), int(2), int(3)], ok(flt(2.0))),
            // §4: `Int` overflow, both signs; totals at the bounds fit.
            (Sum, vec![int(MAX), int(1)], overflow("sum")),
            (Sum, vec![int(MIN), int(-1)], overflow("sum")),
            (Sum, vec![int(MAX - 1), int(1)], ok(int(MAX))),
            (Sum, vec![int(MIN + 1), int(-1)], ok(int(MIN))),
            // §4: `NaN` and `±Inf` follow IEEE.
            (Sum, vec![int(1), flt(NAN)], ok(flt(NAN))),
            (Avg, vec![flt(NAN), int(1)], ok(flt(NAN))),
            (Sum, vec![flt(INF), int(1)], ok(flt(INF))),
            (Sum, vec![flt(INF), flt(-INF)], ok(flt(NAN))),
            (Avg, vec![flt(-INF), int(1)], ok(flt(-INF))),
            // §4: non-numeric inputs are skipped like `NULL`.
            (
                Sum,
                vec![s("x"), bool(true), node(1), stored(&[1])],
                ok(int(0)),
            ),
            (
                Sum,
                vec![s("x"), flt(2.5), list(vec![int(1)])],
                ok(flt(2.5)),
            ),
            (Avg, vec![s("x"), bool(true)], ok(null())),
            // §5: `NaN` is the numeric terminal-max.
            (Max, vec![flt(1.0), flt(NAN), int(2)], ok(flt(NAN))),
            (Min, vec![flt(NAN), int(2), flt(1.5)], ok(flt(1.5))),
            (Min, vec![flt(NAN), flt(NAN)], ok(flt(NAN))),
            (Max, vec![flt(INF), flt(NAN)], ok(flt(NAN))),
            (Min, vec![int(MIN), flt(-INF)], ok(flt(-INF))),
            // §5: mixed types and entities follow the total order.
            (Min, vec![s("a"), int(5), bool(true)], ok(bool(true))),
            (Max, vec![s("a"), int(5), bool(true)], ok(s("a"))),
            (Max, vec![int(5), node(1), s("z")], ok(node(1))),
            (Min, vec![node(2), node(1)], ok(node(1))),
            (Max, vec![edge(1), node(9)], ok(edge(1))),
            (Max, vec![path(1), edge(9), node(9)], ok(path(1))),
            (
                Min,
                vec![stored(&[2]), list(vec![int(1), int(5)])],
                ok(list(vec![int(1), int(5)])),
            ),
            // §6: `collect` keeps arrival order, duplicates, references and nested `NULL`s.
            (
                Collect,
                vec![node(1), null(), s("x"), empty(), node(1)],
                ok(list(vec![node(1), s("x"), node(1)])),
            ),
            (
                Collect,
                vec![list(vec![null()]), int(1)],
                ok(list(vec![list(vec![null()]), int(1)])),
            ),
        ];
        for (kind, inputs, expected) in cases {
            check(kind, inputs, expected);
        }
    }

    #[test]
    fn sum_with_a_float_is_float_in_every_order() {
        for inputs in orders(vec![int(MAX), int(1), flt(0.5)]) {
            let got = aggregate_over(Sum, inputs.clone(), DB);
            assert!(
                matches!(got, Ok(EvalCell::Value(Value::Float(_)))),
                "{inputs:?}: {got:?}"
            );
        }
        check(Sum, vec![int(MAX), int(1)], overflow("sum"));
    }

    #[test]
    fn min_max_tie_keeps_int_in_both_orders() {
        for kind in [Min, Max] {
            for inputs in orders(vec![int(1), flt(1.0)]) {
                check(kind, inputs, ok(int(1)));
            }
        }
    }

    #[test]
    fn min_max_signed_zero_keeps_positive_zero() {
        for kind in [Min, Max] {
            for inputs in orders(vec![flt(0.0), flt(-0.0)]) {
                let got = aggregate_over(kind, inputs, DB);
                let Ok(EvalCell::Value(Value::Float(x))) = got else {
                    panic!("{kind:?}: {got:?}");
                };
                assert_eq!(x.to_bits(), 0.0f64.to_bits(), "{kind:?}");
            }
        }
    }

    #[test]
    fn sum_and_avg_skip_non_numeric_inputs() {
        check(Sum, vec![s("x"), int(5), s("y")], ok(int(5)));
        check(Sum, vec![s("x"), s("y")], ok(int(0)));
        check(Avg, vec![s("x"), int(4), int(6)], ok(flt(5.0)));
    }

    #[test]
    fn transient_int_overflow_recovers_in_every_order() {
        for inputs in orders(vec![int(MAX), int(-1), int(1)]) {
            check(Sum, inputs, ok(int(MAX)));
        }
        for inputs in orders(vec![int(MIN), int(-1), int(1)]) {
            check(Sum, inputs, ok(int(MIN)));
        }
        check(Sum, vec![int(MAX), int(MAX)], overflow("sum"));
    }

    #[test]
    fn a_non_numeric_tie_keeps_the_first_arrival() {
        let runtime = || list(vec![int(1)]);
        for kind in [Min, Max] {
            check(kind, vec![stored(&[1]), runtime()], ok(stored(&[1])));
            check(kind, vec![runtime(), stored(&[1])], ok(runtime()));
        }
    }

    #[test]
    fn counters_are_checked() {
        let seeded = |kind, state, cell| {
            let mut acc = Accumulator { kind, state };
            acc.push(cell, DB).and_then(|()| acc.finish())
        };
        for kind in [CountStar, Count] {
            let got = seeded(kind, State::Count(MAX), int(1));
            assert_eq!(text(&got), text(&overflow("count")), "{kind:?}");
            let got = seeded(kind, State::Count(MAX - 1), int(1));
            assert_eq!(text(&got), text(&ok(int(MAX))), "{kind:?}");
        }
        let avg = State::Avg {
            sum: 0.0,
            count: MAX,
        };
        assert_eq!(text(&seeded(Avg, avg, int(1))), text(&overflow("avg")));
        let sum = State::Sum {
            int: i128::MAX,
            float: 0.0,
            saw_float: false,
        };
        assert_eq!(text(&seeded(Sum, sum, int(1))), text(&overflow("sum")));
    }

    /// A split statement's `avg` can differ from one thread's by more than its last digits.
    #[test]
    fn an_avg_added_in_pieces_differs_where_large_values_cancel() {
        let big = 1_i64 << 54;
        let gov = MemoryGovernor::new(1 << 10);
        let mut none = gov.try_reserve(MemoryOwner::Query, 0).unwrap();
        let piece = |inputs: &[i64]| {
            let mut acc = Accumulator::new(Avg);
            for &x in inputs {
                acc.push(int(x), DB).unwrap();
            }
            acc
        };
        check(Avg, vec![int(big), int(-big), int(1)], ok(flt(1.0 / 3.0)));
        let mut pieces = piece(&[big]);
        pieces
            .merge(piece(&[-big, 1]), false, DB, &mut none)
            .unwrap();
        assert_eq!(text(&pieces.finish()), text(&ok(flt(0.0))));
    }

    #[test]
    fn min_max_nesting_is_bounded() {
        for kind in [Min, Max] {
            for deep in depth_shapes(65) {
                for inputs in [
                    vec![deep.clone(), int(1)],
                    vec![int(1), deep.clone()],
                    vec![deep],
                ] {
                    let got = aggregate_over(kind, inputs, DB);
                    assert!(is_depth_cap(&got), "{kind:?}: {got:?}");
                }
            }
        }
        for ok64 in depth_shapes(64) {
            check(Min, vec![ok64.clone(), int(1)], ok(int(1)));
            check(Max, vec![int(1), ok64.clone()], ok(ok64));
        }
    }

    const AGG: OpId = OpId(1);

    /// Writes each scripted row into slots `0..row.len()`, then ends; counts pulls.
    struct Scripted {
        rows: VecDeque<Vec<EvalCell>>,
        pulls: Rc<Cell<usize>>,
    }

    impl<P: ProfileSink> Operator<P> for Scripted {
        fn next(
            &mut self,
            frame: &mut Frame,
            _ctx: &ExecCtx<'_, P>,
        ) -> Result<bool, TraverseError> {
            self.pulls.set(self.pulls.get() + 1);
            let Some(row) = self.rows.pop_front() else {
                return Ok(false);
            };
            for (slot, c) in row.into_iter().enumerate() {
                frame.set_slot(slot, c);
            }
            Ok(true)
        }
    }

    fn slot(i: usize) -> ProjectFn<'static> {
        Box::new(move |frame| Ok(frame.get(i).clone()))
    }

    fn key(from: usize, out_slot: usize) -> GroupColumn<'static> {
        GroupColumn {
            key: slot(from),
            out_slot,
        }
    }

    fn agg(kind: AggKind, from: Option<usize>, out_slot: usize) -> AggColumn<'static> {
        AggColumn {
            kind,
            arg: from.map(slot),
            out_slot,
        }
    }

    fn aggregate<P: ProfileSink>(
        rows: Vec<Vec<EvalCell>>,
        keys: Vec<GroupColumn<'static>>,
        aggs: Vec<AggColumn<'static>>,
    ) -> (Aggregate<'static, P>, Rc<Cell<usize>>) {
        let pulls = Rc::new(Cell::new(0));
        let src = Scripted {
            rows: rows.into(),
            pulls: Rc::clone(&pulls),
        };
        (Aggregate::new(AGG, Box::new(src), keys, aggs, DB), pulls)
    }

    /// The `out` slots of each emitted row, as Debug text, until the end.
    fn emitted<P: ProfileSink>(
        op: &mut Aggregate<'_, P>,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
        out: &[usize],
    ) -> Vec<String> {
        let mut rows = Vec::new();
        while op.next(frame, ctx).expect("pull") {
            rows.push(row_of(frame, out));
        }
        rows
    }

    fn row_of(frame: &Frame, out: &[usize]) -> String {
        format!(
            "{:?}",
            out.iter().map(|&s| frame.get(s)).collect::<Vec<_>>()
        )
    }

    fn row(cells: &[EvalCell]) -> String {
        format!("{cells:?}")
    }

    fn column(cells: Vec<EvalCell>) -> Vec<Vec<EvalCell>> {
        cells.into_iter().map(|c| vec![c]).collect()
    }

    fn walk(nodes: &[u64], edge: u64) -> EvalCell {
        EvalCell::PathRef {
            nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
            edges: vec![EdgeId(edge)],
        }
    }

    /// Groups slot 0 into slot 1 and counts rows into slot 2.
    fn count_by_slot_0(cells: Vec<EvalCell>) -> Vec<String> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut op, _) = aggregate(
            column(cells),
            vec![key(0, 1)],
            vec![agg(CountStar, None, 2)],
        );
        let rows = emitted(&mut op, &mut Frame::new(3, 0), &ctx, &[1, 2]);
        assert_eq!(profile.rows_for(AGG), rows.len() as u64);
        assert_eq!(profile.work_for(AGG), 0);
        assert_eq!(gov.in_use(), 0);
        rows
    }

    #[test]
    fn entities_group_by_identity() {
        let cells = vec![
            node(1),
            node(2),
            node(1),
            edge(1),
            edge(1),
            walk(&[1, 2], 5),
            walk(&[1, 2], 5),
            walk(&[2, 1], 5),
        ];
        let expected = [
            row(&[node(1), int(2)]),
            row(&[node(2), int(1)]),
            row(&[edge(1), int(2)]),
            row(&[walk(&[1, 2], 5), int(2)]),
            row(&[walk(&[2, 1], 5), int(1)]),
        ];
        assert_eq!(count_by_slot_0(cells), expected);
    }

    #[test]
    fn values_group_under_the_hash_regime() {
        let cells = vec![
            int(1),
            flt(1.0),
            flt(NAN),
            s("a"),
            flt(NAN),
            empty(),
            null(),
            stored(&[1, 2]),
            list(vec![int(1), int(2)]),
            s("b"),
            s("a"),
        ];
        // First occurrence order and first representation; the unbound key is emitted as `NULL`.
        let expected = [
            row(&[int(1), int(2)]),
            row(&[flt(NAN), int(2)]),
            row(&[s("a"), int(2)]),
            row(&[null(), int(2)]),
            row(&[stored(&[1, 2]), int(2)]),
            row(&[s("b"), int(1)]),
        ];
        assert_eq!(count_by_slot_0(cells), expected);
    }

    #[test]
    fn nodes_of_a_real_scan_are_one_group_each() {
        let target = TemporaryDatabaseTarget::reserve("aggregate-identity").expect("reserve");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        let ids: Vec<NodeId> = (0..3)
            .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let scan = AllNodesScan::new(OpId(0), &view, 0);
        let aggs = vec![agg(CountStar, None, 2), agg(Collect, Some(0), 3)];
        let mut op = Aggregate::new(AGG, Box::new(scan), vec![key(0, 1)], aggs, DB);
        let rows = emitted(&mut op, &mut Frame::new(4, 0), &ctx, &[1, 2, 3]);
        let expected: Vec<String> = ids
            .iter()
            .map(|&id| {
                let n = EvalCell::NodeRef(id);
                row(&[n.clone(), int(1), list(vec![n])])
            })
            .collect();
        assert_eq!(rows, expected);
    }

    #[test]
    fn only_out_slots_are_written() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = vec![
            vec![int(1), s("m1")],
            vec![int(2), s("m2")],
            vec![int(1), s("m3")],
        ];
        let (mut op, _) = aggregate(rows, vec![key(0, 2)], vec![agg(Sum, Some(0), 3)]);
        let got = emitted(&mut op, &mut Frame::new(4, 0), &ctx, &[0, 1, 2, 3]);
        let expected = [
            row(&[empty(), empty(), int(1), int(2)]),
            row(&[empty(), empty(), int(2), int(2)]),
        ];
        assert_eq!(got, expected);
    }

    #[test]
    fn zero_rows_without_keys_is_one_row_of_empty_values() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(8, 0);
        let kinds = [CountStar, Count, Sum, Avg, Min, Max, Collect];
        let aggs = || {
            kinds
                .iter()
                .enumerate()
                .map(|(i, &kind)| agg(kind, (kind != CountStar).then_some(0), i + 1))
                .collect::<Vec<_>>()
        };
        let out = [1, 2, 3, 4, 5, 6, 7];

        let (mut op, pulls) = aggregate(Vec::new(), Vec::new(), aggs());
        let empties = [int(0), int(0), int(0), null(), null(), null(), list(vec![])];
        assert_eq!(emitted(&mut op, &mut frame, &ctx, &out), [row(&empties)]);
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(pulls.get(), 1);

        let (mut op, _) = aggregate(Vec::new(), vec![key(0, 1)], vec![agg(CountStar, None, 2)]);
        assert!(emitted(&mut op, &mut frame, &ctx, &[1, 2]).is_empty());

        let (mut op, _) = aggregate(column(vec![int(5)]), Vec::new(), aggs());
        let one = [
            int(1),
            int(1),
            int(5),
            flt(5.0),
            int(5),
            int(5),
            list(vec![int(5)]),
        ];
        assert_eq!(emitted(&mut op, &mut frame, &ctx, &out), [row(&one)]);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn several_aggregates_per_group() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(11, 0);
        let rows = || {
            vec![
                vec![s("NYC"), int(30), node(0)],
                vec![s("LA"), int(20), node(1)],
                vec![s("NYC"), int(35), node(2)],
                vec![s("LA"), int(25), node(3)],
            ]
        };
        // `sum` twice over the same argument, as `RETURN sum(a.age), sum(a.age)` compiles.
        let aggs = || {
            vec![
                agg(CountStar, None, 4),
                agg(Sum, Some(1), 5),
                agg(Avg, Some(1), 6),
                agg(Min, Some(1), 7),
                agg(Max, Some(1), 8),
                agg(Collect, Some(2), 9),
                agg(Sum, Some(1), 10),
            ]
        };
        let out = [3, 4, 5, 6, 7, 8, 9, 10];

        let (mut op, _) = aggregate(rows(), vec![key(0, 3)], aggs());
        let nyc = [s("NYC"), int(2), int(65), flt(32.5)];
        let nyc_tail = [int(30), int(35), list(vec![node(0), node(2)]), int(65)];
        let la = [s("LA"), int(2), int(45), flt(22.5)];
        let la_tail = [int(20), int(25), list(vec![node(1), node(3)]), int(45)];
        assert_eq!(
            emitted(&mut op, &mut frame, &ctx, &out),
            [row(&[nyc, nyc_tail].concat()), row(&[la, la_tail].concat())]
        );

        let (mut op, _) = aggregate(rows(), Vec::new(), aggs());
        let all = list((0..4).map(node).collect());
        let whole = [int(4), int(110), flt(27.5), int(20), int(35), all, int(110)];
        assert_eq!(emitted(&mut op, &mut frame, &ctx, &out[1..]), [row(&whole)]);
    }

    #[test]
    fn an_overflowing_sum_surfaces_from_next() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(4, 0);

        let rows = column(vec![int(MAX), int(MAX)]);
        let (mut op, _) = aggregate(rows, Vec::new(), vec![agg(Sum, Some(0), 1)]);
        let got = op.next(&mut frame, &ctx).map(|_| frame.get(1).clone());
        assert_eq!(text(&got), text(&overflow("sum")));

        let rows = vec![
            vec![s("b"), int(1)],
            vec![s("a"), int(MAX)],
            vec![s("a"), int(MAX)],
        ];
        let (mut op, _) = aggregate(rows, vec![key(0, 2)], vec![agg(Sum, Some(1), 3)]);
        assert!(op.next(&mut frame, &ctx).expect("group b"));
        assert_eq!(row_of(&frame, &[2, 3]), row(&[s("b"), int(1)]));
        let got = op.next(&mut frame, &ctx).map(|_| frame.get(3).clone());
        assert_eq!(text(&got), text(&overflow("sum")));
    }

    #[test]
    fn the_charge_covers_the_table() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(7, 0);
        let rows = vec![
            vec![s("a"), s("x")],
            vec![s("b"), s("yy")],
            vec![s("a"), s("zzzz")],
            vec![s("c"), null()],
        ];
        let aggs = vec![
            agg(Collect, Some(1), 3),
            agg(Max, Some(1), 4),
            agg(Min, Some(1), 5),
            agg(CountStar, None, 6),
        ];
        let (mut op, _) = aggregate(rows, vec![key(0, 2)], aggs);

        // Per group: the key (one `KeyCell` and its text), the stored key cell, four accumulators
        // and the group and index entries.
        let group = |k: &str| {
            (size_of::<KeyCell>() + k.len())
                + (size_of::<EvalCell>() + k.len())
                + 4 * size_of::<Accumulator>()
                + size_of::<Group>()
                + size_of::<(GroupKey, usize)>()
        };
        let collected = 3 * size_of::<EvalCell>() + "x".len() + "yy".len() + "zzzz".len();
        // `max` replaced "x" with "zzzz" (the "x" released); `min` kept "x" without a charge.
        let extremes = "zzzz".len() + "yy".len() + "x".len() + "yy".len();
        let table = group("a") + group("b") + group("c") + collected + extremes;

        assert!(op.next(&mut frame, &ctx).expect("row a"));
        assert_eq!(gov.in_use_by(MemoryOwner::Query), table);
        assert!(op.next(&mut frame, &ctx).expect("row b"));
        assert_eq!(gov.in_use_by(MemoryOwner::Query), table);
        assert!(op.next(&mut frame, &ctx).expect("row c"));
        assert_eq!(gov.in_use_by(MemoryOwner::Query), table);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert_eq!(profile.rows_for(AGG), 3);
    }

    #[test]
    fn a_collected_list_stays_charged_until_the_next_pull() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(2, 0);
        let rows = column(vec![s("x"), s("yy")]);
        let (mut op, _) = aggregate(rows, Vec::new(), vec![agg(Collect, Some(0), 1)]);

        assert!(op.next(&mut frame, &ctx).expect("the list"));
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            entry(1) + item("x") + item("yy"),
            "the list is in the frame"
        );
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert_eq!(
            row_of(&frame, &[1]),
            row(&[empty()]),
            "freed with its charge"
        );
    }

    /// Per group of `aggs` accumulators: the accumulators and the group and index entries.
    fn entry(aggs: usize) -> usize {
        aggs * size_of::<Accumulator>() + size_of::<Group>() + size_of::<(GroupKey, usize)>()
    }

    /// A group under one string key: its entry, the key's `KeyCell` and the stored cell, each with
    /// the text.
    fn group_of(k: &str, aggs: usize) -> usize {
        entry(aggs) + size_of::<KeyCell>() + size_of::<EvalCell>() + 2 * k.len()
    }

    /// One collected string: the list element and its text.
    fn item(x: &str) -> usize {
        size_of::<EvalCell>() + x.len()
    }

    fn probed<P: ProfileSink>(
        rows: Vec<Vec<EvalCell>>,
        trip: Trip,
        keys: Vec<GroupColumn<'static>>,
        aggs: Vec<AggColumn<'static>>,
    ) -> (Aggregate<'static, P>, Rc<Probed>) {
        let (src, seen) = Probe::new(rows, trip);
        (Aggregate::new(AGG, Box::new(src), keys, aggs, DB), seen)
    }

    fn pair(k: &str, v: EvalCell) -> Vec<EvalCell> {
        vec![s(k), v]
    }

    /// Rows `(a, "x")`, `(b, "yy")`, `(a, "zzzz")`.
    fn three() -> Vec<Vec<EvalCell>> {
        vec![pair("a", s("x")), pair("b", s("yy")), pair("a", s("zzzz"))]
    }

    #[test]
    fn the_charge_is_exact_mid_drain_and_released_at_the_end() {
        let aggs = || vec![agg(CountStar, None, 3), agg(Collect, Some(1), 4)];
        let pushes = [item("x"), item("yy"), item("zzzz")];
        // Keyed, a group is charged with its first row; with no keys the sole group is charged
        // before the first pull (R1-5).
        let by_key = [
            0,
            group_of("a", 2) + pushes[0],
            group_of("b", 2) + pushes[1],
            pushes[2],
        ];
        let sole = [entry(2), pushes[0], pushes[1], pushes[2]];
        for (keys, deltas) in [(vec![key(0, 2)], by_key), (Vec::new(), sole)] {
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, seen) = probed(three(), Trip::Never, keys, aggs());
            let mut frame = Frame::new(5, 0);
            assert!(op.next(&mut frame, &ctx).expect("first row"));
            let mut held = BASE;
            let expected: Vec<usize> = deltas.iter().map(|d| (held += d, held).1).collect();
            assert_eq!(*seen.charged.borrow(), expected, "sampled at each pull");
            assert_eq!(gov.in_use(), held, "held past the last row");
            while op.next(&mut frame, &ctx).expect("row") {}
            assert_eq!(gov.in_use(), BASE);
        }
    }

    #[test]
    fn every_error_fuses_and_releases() {
        let deep = || depth_shapes(65)[0].clone();
        let cap = || TraverseError::Cap("max_result_nesting_depth");
        let boom_key = || GroupColumn {
            key: boom(0),
            out_slot: 2,
        };
        let boom_arg = || AggColumn {
            kind: Collect,
            arg: Some(boom(1)),
            out_slot: 3,
        };
        let sums = vec![
            pair("b", int(1)),
            pair("a", int(MAX)),
            pair("a", int(MAX)),
            pair("c", int(1)),
        ];
        // (rows, trip, key, aggregate, rows emitted first, pulls, error)
        let cases = [
            (
                three(),
                Trip::Fail(3),
                key(0, 2),
                agg(Collect, Some(1), 3),
                0,
                3,
                TraverseError::Dangling("test"),
            ),
            (
                vec![pair("a", s("x")), pair("boom", s("y")), pair("c", s("z"))],
                Trip::Never,
                boom_key(),
                agg(Collect, Some(1), 3),
                0,
                2,
                TraverseError::Dangling("boom"),
            ),
            (
                vec![pair("a", s("x")), pair("a", s("boom")), pair("c", s("z"))],
                Trip::Never,
                key(0, 2),
                boom_arg(),
                0,
                2,
                TraverseError::Dangling("boom"),
            ),
            (
                vec![pair("a", s("x")), vec![deep(), s("y")]],
                Trip::Never,
                key(0, 2),
                agg(Collect, Some(1), 3),
                0,
                2,
                cap(),
            ),
            (
                vec![pair("a", s("x")), pair("a", deep())],
                Trip::Never,
                key(0, 2),
                agg(Collect, Some(1), 3),
                0,
                2,
                cap(),
            ),
            (
                vec![pair("a", s("x")), pair("a", deep())],
                Trip::Never,
                key(0, 2),
                agg(Min, Some(1), 3),
                0,
                2,
                cap(),
            ),
            (
                sums,
                Trip::Never,
                key(0, 2),
                agg(Sum, Some(1), 3),
                1,
                5,
                TraverseError::Arithmetic("sum"),
            ),
        ];
        for (rows, trip, group, aggregate, before, pulls, want) in cases {
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, seen) = probed(rows, trip, vec![group], vec![aggregate]);
            let mut frame = Frame::new(4, 0);
            for _ in 0..before {
                assert!(op.next(&mut frame, &ctx).expect("a row before the error"));
            }
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(seen.pulls.get(), pulls, "{want:?}");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
        }
    }

    #[test]
    fn a_refusal_is_a_query_resource_error_with_nothing_held() {
        let text = |k: &str, v: &str| pair(k, s(v));
        let g = |k: &str| group_of(k, 1);
        // (rows, keyed, kind, arg, peak charge, its last growth, pulls when that growth is refused)
        let cases = [
            (three(), false, CountStar, None, entry(1), entry(1), 0),
            (
                vec![text("a", "x"), text("b", "x")],
                true,
                CountStar,
                None,
                g("a") + g("b"),
                g("b"),
                2,
            ),
            (
                vec![text("a", "x"), text("a", "yy")],
                true,
                Collect,
                Some(1),
                g("a") + item("x") + item("yy"),
                item("yy"),
                2,
            ),
            (
                vec![text("a", "x"), text("a", "zzzz")],
                true,
                Max,
                Some(1),
                g("a") + "x".len() + "zzzz".len(),
                "zzzz".len(),
                2,
            ),
        ];
        for (rows, keyed, kind, arg, peak, last, pulls) in cases {
            for cap in [BASE + peak, BASE + peak - 1] {
                let (gov, _held) = governed(cap);
                let profile = CollectProfile::new(2);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default());
                let keys = if keyed { vec![key(0, 2)] } else { Vec::new() };
                let aggs = vec![agg(kind, arg, 3)];
                let (mut op, seen) = probed(rows.clone(), Trip::Never, keys, aggs);
                let mut frame = Frame::new(4, 0);
                let first = op.next(&mut frame, &ctx);
                if cap == BASE + peak {
                    assert!(first.expect("the peak fits"), "{kind:?}");
                    while op.next(&mut frame, &ctx).expect("row") {}
                    assert_eq!(gov.in_use(), BASE);
                } else {
                    assert_err(&first, &refused(last, cap));
                    assert_eq!(seen.pulls.get(), pulls, "{kind:?}");
                    assert_fused(&mut op, &mut frame, &ctx, &seen);
                }
            }
        }
    }

    /// What an extreme or a `collect` holds, as Debug text.
    fn kept(acc: &Accumulator) -> String {
        match &acc.state {
            State::Extreme(cell) => format!("{cell:?}"),
            State::Collect(items) => format!("{items:?}"),
            _ => String::new(),
        }
    }

    #[test]
    fn a_refused_charge_mutates_nothing() {
        // R1-3: a refused growth leaves the table, the index and the accumulator as they were.
        let gov = MemoryGovernor::new(4);
        let mut refusing = gov.try_reserve(MemoryOwner::Query, 0).expect("reserve");
        let (op, _) = probed::<CollectProfile>(
            Vec::new(),
            Trip::Never,
            vec![key(0, 1)],
            vec![agg(Max, Some(0), 2)],
        );
        let (mut index, mut table) = (HashMap::new(), Vec::new());
        let got = op.open(vec![s("a")], None, &mut index, &mut table, &mut refusing);
        assert!(matches!(got, Err(TraverseError::Resource(_))), "{got:?}");
        assert!(table.is_empty() && index.is_empty(), "no group opened");

        let mut collect = Accumulator::new(Collect);
        let got = collect.push_charged(s("a"), DB, None, &mut refusing);
        assert!(matches!(got, Err(TraverseError::Resource(_))), "{got:?}");
        assert_eq!(kept(&collect), "[]");
        let mut max = Accumulator {
            kind: Max,
            state: State::Extreme(Some(s("a"))),
        };
        let got = max.push_charged(s("zzzzz"), DB, None, &mut refusing);
        assert!(matches!(got, Err(TraverseError::Resource(_))), "{got:?}");
        assert_eq!(kept(&max), format!("{:?}", Some(s("a"))));
        assert_eq!(gov.in_use(), 0);

        let roomy = MemoryGovernor::new(1 << 20);
        let mut admitting = roomy.try_reserve(MemoryOwner::Query, 0).expect("reserve");
        collect
            .push_charged(s("a"), DB, None, &mut admitting)
            .expect("stored");
        max.push_charged(s("zzzzz"), DB, None, &mut admitting)
            .expect("replaced");
        assert_eq!(kept(&collect), format!("{:?}", [s("a")]));
        assert_eq!(kept(&max), format!("{:?}", Some(s("zzzzz"))));
        assert_eq!(roomy.in_use(), item("a") + "zzzzz".len() - "a".len());
    }

    #[test]
    fn control_is_checked_before_every_pull() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(4, 0);
        let collect = || vec![agg(Collect, Some(1), 3)];
        // No keys, so the sole group is charged before the first check and released by the error.
        for (ctx, want) in stopped(&profile, &gov) {
            let (mut op, seen) = probed(three(), Trip::Never, Vec::new(), collect());
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(seen.pulls.get(), 0, "not pulled");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
        }
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (mut op, seen) = probed(three(), Trip::Cancel(2, token), vec![key(0, 2)], collect());
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        assert_eq!(seen.pulls.get(), 2, "seen before the third pull");
        assert_fused(&mut op, &mut frame, &ctx, &seen);
    }

    #[test]
    fn an_unwind_or_a_drop_releases_the_charge() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(4, 0);
        let collect = || vec![agg(Collect, Some(1), 3)];

        let (mut op, seen) = probed(three(), Trip::Panic(3), vec![key(0, 2)], collect());
        let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
        assert!(unwound.is_err(), "the panic propagates");
        assert!(
            seen.charged.borrow()[2] > BASE,
            "two rows held when it unwound"
        );
        assert_eq!(gov.in_use(), BASE, "released by the unwind");
        drop(op);
        assert_eq!(gov.in_use(), BASE);

        let (mut op, _) = probed(three(), Trip::Never, vec![key(0, 2)], collect());
        assert!(op.next(&mut frame, &ctx).expect("first group"));
        assert!(gov.in_use() > BASE, "the second group is still held");
        drop(op);
        assert_eq!(gov.in_use(), BASE, "released on a drop mid-emission");
    }

    /// Keys slot 0, failing (or panicking) on the second row with the scan's cursor open below.
    fn second_fails(panics: bool) -> ProjectFn<'static> {
        let rows = Cell::new(0);
        Box::new(move |frame| {
            rows.set(rows.get() + 1);
            if rows.get() != 2 {
                return Ok(frame.get(0).clone());
            }
            assert_eq!(live_cursors(), 1, "the scan's cursor is open");
            if panics {
                panic!("the key panics on the second row");
            }
            Err(TraverseError::Dangling("key"))
        })
    }

    fn count_scan<'t>(view: &'t SnapshotRead, key: ProjectFn<'t>) -> Aggregate<'t, CollectProfile> {
        let scan = AllNodesScan::new(OpId(0), view, 0);
        let group = GroupColumn { key, out_slot: 1 };
        let aggs = vec![agg(CountStar, None, 2)];
        Aggregate::new(AGG, Box::new(scan), vec![group], aggs, DB)
    }

    #[test]
    fn a_real_scan_releases_its_cursor_on_every_exit() {
        over_nodes("aggregate-cursors", 3, |view| {
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut frame = Frame::new(3, 0);
            let released = || (live_cursors(), gov.in_use());

            let mut op = count_scan(view, slot(0));
            assert!(op.next(&mut frame, &ctx).expect("first group"));
            assert_eq!(
                live_cursors(),
                0,
                "the scan is dropped before the first row"
            );
            drop(op);
            assert_eq!(released(), (0, BASE));

            let mut op = count_scan(view, second_fails(false));
            assert_err(&op.next(&mut frame, &ctx), &TraverseError::Dangling("key"));
            assert_eq!(released(), (0, BASE));
            assert!(!op.next(&mut frame, &ctx).expect("fused"));

            let mut op = count_scan(view, second_fails(true));
            let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
            assert_panicked_with(unwound, "the key panics on the second row");
            assert_eq!(released(), (0, BASE));
            drop(op);
            assert_eq!(released(), (0, BASE));
        });
    }

    #[test]
    fn the_frame_is_cleared_when_the_drain_ends_the_input() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let big = list(vec![int(1); 1000]);
        let (rows, _) = Probe::new(vec![vec![big]], Trip::Never);
        // `Limit` ends without pulling `Eager` again, so `Eager` never clears the frame itself.
        let eager = Eager::new(OpId(0), Box::new(rows));
        let limit = Limit::new(OpId(2), Box::new(eager), 1);
        let count = AggColumn {
            kind: CountStar,
            arg: None,
            out_slot: 1,
        };
        let mut op = Aggregate::new(OpId(1), Box::new(limit), Vec::new(), vec![count], DB);
        let mut frame = Frame::new(2, 0);
        assert!(op.next(&mut frame, &ctx).expect("one group"));
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), 0);
        assert!(
            matches!(frame.get(0), EvalCell::Empty),
            "the collected row is not left in the frame uncharged"
        );
        assert!(matches!(frame.get(1), EvalCell::Value(Value::Int(1))));
    }

    /// Long enough to be charged before a group keeps it.
    const LONG: usize = 70 << 10;

    fn long(of: &str) -> EvalCell {
        s(&of.repeat(LONG))
    }

    #[test]
    fn each_key_is_charged_before_the_next_is_evaluated() {
        let gov = MemoryGovernor::new(1 << 22);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let seen = std::cell::RefCell::new(Vec::new());
        let sampled = |from: usize| GroupColumn {
            key: Box::new({
                let (seen, gov) = (&seen, &gov);
                move |frame: &Frame| {
                    seen.borrow_mut().push(gov.in_use());
                    Ok(frame.get(from).clone())
                }
            }),
            out_slot: 2 + from,
        };
        // The second row's group exists, so nothing keeps its keys.
        let src = Scripted {
            rows: vec![vec![long("k"), int(1)], vec![long("k"), int(1)]].into(),
            pulls: Rc::new(Cell::new(0)),
        };
        let keys = vec![sampled(0), sampled(1)];
        let aggs = vec![agg(CountStar, None, 4)];
        let mut op = Aggregate::new(AGG, Box::new(src), keys, aggs, DB);
        let mut frame = Frame::new(5, 0);
        assert!(Operator::<CollectProfile>::next(&mut op, &mut frame, &ctx).expect("row"));
        let seen = seen.borrow();
        assert_eq!(seen.len(), 4);
        for row in seen.chunks(2) {
            // The places of both, and what the first holds.
            assert_eq!(
                row[1] - row[0],
                2 * size_of::<EvalCell>() + LONG,
                "{seen:?}"
            );
        }
    }

    #[test]
    fn taking_a_part_in_releases_nothing_that_it_then_charges() {
        for by_node in [false, true] {
            // A group both have, and a group only the second part has.
            for other in [1, 2] {
                let gov = MemoryGovernor::new(1 << 22);
                let profile = CollectProfile::new(2);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default());
                let (mut op, _) = aggregate::<CollectProfile>(
                    Vec::new(),
                    vec![key(0, 2)],
                    vec![agg(Max, Some(1), 3)],
                );
                if by_node {
                    op = op.grouping_by_node(0);
                }
                let part = |id: u64, value: EvalCell| {
                    let key = if by_node {
                        node(id)
                    } else {
                        long(&id.to_string())
                    };
                    let mut src = Scripted {
                        rows: vec![vec![key, value]].into(),
                        pulls: Rc::new(Cell::new(0)),
                    };
                    let slot = by_node.then_some(1 << 21);
                    let folded = op.start_part(&gov, slot).expect("part");
                    let mut frame = Frame::new(4, 0);
                    op.fold(folded, &mut src, &mut frame, &ctx)
                        .expect("fold")
                        .expect("fitted")
                };
                let mut first = part(1, long("a"));
                let second = part(other, long("b"));
                assert_eq!(first.by_node(), by_node);
                let before = gov.in_use();
                super::parts::TAKING_IN.with_borrow_mut(Vec::clear);
                assert!(op.absorb(&mut first, second, &ctx).expect("absorb"));
                super::parts::TAKING_IN.with_borrow(|seen| {
                    assert_eq!(seen, &[before], "{by_node} {other}");
                });
                drop(first);
                assert_eq!(gov.in_use(), 0);
            }
        }
    }

    #[test]
    fn the_keys_of_a_row_whose_group_exists_are_released_before_its_arguments_are_taken() {
        let gov = MemoryGovernor::new(1 << 22);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let seen = std::cell::RefCell::new(Vec::new());
        let collect = AggColumn {
            kind: Collect,
            arg: Some(Box::new(|frame: &Frame| {
                seen.borrow_mut().push(gov.in_use());
                Ok(frame.get(1).clone())
            })),
            out_slot: 3,
        };
        let src = Scripted {
            rows: vec![vec![long("k"), s("x")], vec![long("k"), s("y")]].into(),
            pulls: Rc::new(Cell::new(0)),
        };
        let mut op = Aggregate::new(AGG, Box::new(src), vec![key(0, 2)], vec![collect], DB);
        let mut frame = Frame::new(4, 0);
        assert!(Operator::<CollectProfile>::next(&mut op, &mut frame, &ctx).expect("row"));
        // Between the two, the group took the first row's value and nothing else.
        let seen = seen.borrow();
        assert_eq!(seen[1] - seen[0], item("x"), "{seen:?}");
    }
}
