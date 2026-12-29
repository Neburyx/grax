//! `UNWIND`: one row per item of a list, evaluated once for a leading generator and once per row of
//! its driving child.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::mem::size_of;

use grax_core::{MemoryOwner, Reservation, Value};

use crate::cell::EvalCell;
use crate::cellref::CellRef;
use crate::error::TraverseError;
use crate::exec::{value_limit, ExecCtx, OpId, Operator};
use crate::frame::{cell_bytes, Frame};
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// Where `UNWIND` reads the value it expands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnwindSource {
    /// The named statement parameter; an absent one reads as `Null`.
    Parameter(String),
    /// Entry `key` of the map value held in `slot`; an absent key, or a slot holding anything but
    /// a map value, reads as `Null`.
    Property { slot: usize, key: String },
    /// The value held in `slot`.
    Slot(usize),
}

/// One item of a written list, as its callback has it.
pub enum ListItem<'a> {
    /// Held elsewhere, and copied once it has been admitted.
    Held(CellRef<'a>),
    /// Computed for this list.
    Made(EvalCell),
}

/// An item that has passed the size check and been charged. Only the operator makes one, and
/// `'row` keeps it to the call it was made in.
pub struct Admitted<'row>(EvalCell, PhantomData<fn(&'row ()) -> &'row ()>);

/// Admits one item of a written list; using it gives it up.
pub struct Admit<'a, 'row>(
    &'a mut dyn FnMut(ListItem<'_>) -> Result<Admitted<'row>, TraverseError>,
);

impl<'row> Admit<'_, 'row> {
    /// Caps and charges `item` and gives it to keep, or refuses it.
    pub fn admit(self, item: ListItem<'_>) -> Result<Admitted<'row>, TraverseError> {
        (self.0)(item)
    }
}

/// The item of a written list at an index, over the current row: what [`Admit::admit`] gave for it.
pub type ItemFn<'t> = Box<
    dyn for<'row> FnMut(usize, &Frame, Admit<'_, 'row>) -> Result<Admitted<'row>, TraverseError>
        + 't,
>;

/// A source that `UNWIND` computes rather than reads in place.
pub enum UnwindExpr<'t> {
    /// A written list of `len` items, computed one at a time.
    List { len: usize, item: ItemFn<'t> },
    /// Any other expression, computed once per evaluation.
    Value(ProjectFn<'t>),
}

enum Source<'t> {
    Read(UnwindSource),
    Computed(UnwindExpr<'t>),
}

/// The items of the current evaluation that are still to be emitted.
enum Items {
    Values(std::vec::IntoIter<Value>),
    Cells(std::vec::IntoIter<EvalCell>),
}

impl Iterator for Items {
    type Item = EvalCell;

    fn next(&mut self) -> Option<EvalCell> {
        match self {
            Items::Values(values) => values.next().map(EvalCell::Value),
            Items::Cells(cells) => cells.next(),
        }
    }
}

static NULL: Value = Value::Null;

/// Expands its source into one row per item, binding each item into `slot`.
///
/// With no child the source is evaluated once; with a child, once per child row, in child order,
/// the child's slots left in place. `Null` yields no row, a list one row per item in stored order,
/// and any other value one row holding it unchanged.
///
/// A source read in place runs in stage order: resolve the value (a borrow); refuse an item count
/// (`Null` 0, a list its length, else 1) above `max_unwind_list_len` with
/// `Cap("max_unwind_list_len")`; charge the value's bytes to `MemoryOwner::Unwind`; and only then
/// clone the value, once. A computed value is capped and charged the same way once it exists. A
/// written list is capped by its length first, and each item is charged as it is computed, all
/// before the first row. The charge for a value is `max(2 × (size_of::<Value>() + heap),
/// size_of::<u64>())`, saturating, where `heap` is a string's or byte string's length, a list's
/// `len × size_of::<Value>()` plus its items' heaps, a map's `len × size_of::<Value>()` plus each
/// key's length and its value's heap, and 0 otherwise. It is held while the evaluation's rows are
/// emitted, and released, with `slot` cleared, at the pull that finds them exhausted, before the
/// child is pulled again. One row counter spans every evaluation: the row after `max_rows` raises
/// `Cap("max_rows")` unbound. Any error releases the child, the items and the charge, and every
/// later `next` returns `Ok(false)`.
///
/// Cancel and the deadline are checked before every child pull, before the leading evaluation,
/// before every item of a written list is computed and before every item is emitted, so a cancel
/// between two items of one evaluation stops the next one. A fused or finished generator checks
/// nothing. The check before every emitted item is a checkpoint, where the test-only mutation hook
/// runs first.
pub struct ApplyUnwind<'t, P> {
    id: OpId,
    child: Option<Box<dyn Operator<P> + 't>>,
    leading: bool,
    source: Source<'t>,
    otherwise: Option<ProjectFn<'t>>,
    params: &'t HashMap<String, Value>,
    slot: usize,
    items: Option<Items>,
    reservation: Option<Reservation>,
    emitted: u64,
}

impl<'t, P> ApplyUnwind<'t, P> {
    /// Unwinds `source` into `slot`, once, or once per row of `child`.
    pub fn new(
        id: OpId,
        child: Option<Box<dyn Operator<P> + 't>>,
        source: UnwindSource,
        params: &'t HashMap<String, Value>,
        slot: usize,
    ) -> Self {
        Self::build(id, child, Source::Read(source), params, slot)
    }

    /// As [`Self::new`], over a source that is computed.
    pub fn computed(
        id: OpId,
        child: Option<Box<dyn Operator<P> + 't>>,
        source: UnwindExpr<'t>,
        params: &'t HashMap<String, Value>,
        slot: usize,
    ) -> Self {
        Self::build(id, child, Source::Computed(source), params, slot)
    }

    fn build(
        id: OpId,
        child: Option<Box<dyn Operator<P> + 't>>,
        source: Source<'t>,
        params: &'t HashMap<String, Value>,
        slot: usize,
    ) -> Self {
        Self {
            id,
            leading: child.is_none(),
            child,
            source,
            otherwise: None,
            params,
            slot,
            items: None,
            reservation: None,
            emitted: 0,
        }
    }

    /// Computes a [`UnwindSource::Property`] with `otherwise` in a row whose slot holds neither a
    /// map value nor `Null`, rather than reading it as `Null`.
    pub fn or_else(mut self, otherwise: ProjectFn<'t>) -> Self {
        self.otherwise = Some(otherwise);
        self
    }

    /// Drops the child, the items and the charge; every later pull ends.
    fn close(&mut self) {
        self.child = None;
        self.leading = false;
        self.items = None;
        self.reservation = None;
    }
}

/// The source's value for the current frame, borrowed; `None` reads as `Null`.
fn resolve<'a>(
    source: &UnwindSource,
    params: &'a HashMap<String, Value>,
    frame: &'a Frame,
) -> Option<&'a Value> {
    match source {
        UnwindSource::Parameter(name) => params.get(name),
        UnwindSource::Property { slot, key } => match frame.get(*slot) {
            EvalCell::Value(Value::Map(map)) => map.get(key),
            _ => None,
        },
        UnwindSource::Slot(slot) => match frame.get(*slot) {
            EvalCell::Value(value) => Some(value),
            _ => None,
        },
    }
}

fn cell_count(cell: &EvalCell) -> u64 {
    match cell {
        EvalCell::Empty => 0,
        EvalCell::Value(value) => item_count(value),
        EvalCell::List(items) => items.len() as u64,
        _ => 1,
    }
}

/// [`unwind_bytes`] for a cell; one that is no plain value is counted as its cell and its heap.
fn cell_charge(cell: &EvalCell) -> Result<usize, TraverseError> {
    Ok(match cell {
        EvalCell::Empty => unwind_bytes(&NULL),
        EvalCell::Value(value) => unwind_bytes(value),
        other => size_of::<EvalCell>()
            .saturating_add(cell_bytes(other, 0)?)
            .saturating_mul(2),
    })
}

fn value_items(value: Value) -> Items {
    Items::Values(match value {
        Value::Null => Vec::new().into_iter(),
        Value::List(items) => items.into_iter(),
        other => vec![other].into_iter(),
    })
}

fn cell_items(cell: EvalCell) -> Items {
    match cell {
        EvalCell::Empty => Items::Cells(Vec::new().into_iter()),
        EvalCell::Value(value) => value_items(value),
        EvalCell::List(items) => Items::Cells(items.into_iter()),
        other => Items::Cells(vec![other].into_iter()),
    }
}

fn item_count(value: &Value) -> u64 {
    match value {
        Value::Null => 0,
        Value::List(items) => items.len() as u64,
        _ => 1,
    }
}

/// The consumer's model of one evaluation's bytes (`phase6b_slice4d.rs:546-571`): twice the value
/// and its heap, at least one `u64`.
fn unwind_bytes(value: &Value) -> usize {
    size_of::<Value>()
        .saturating_add(heap(value))
        .saturating_mul(2)
        .max(size_of::<u64>())
}

fn heap(value: &Value) -> usize {
    match value {
        Value::Str(value) => value.len(),
        Value::Bytes(value) => value.len(),
        Value::List(values) => values.iter().fold(
            values.len().saturating_mul(size_of::<Value>()),
            |total, value| total.saturating_add(heap(value)),
        ),
        Value::Map(values) => values.iter().fold(
            values.len().saturating_mul(size_of::<Value>()),
            |total, (key, value)| total.saturating_add(key.len()).saturating_add(heap(value)),
        ),
        _ => 0,
    }
}

impl<P: ProfileSink> ApplyUnwind<'_, P> {
    /// Caps, then charges, an evaluation of `count` items that takes `bytes`.
    fn charge(
        reservation: &mut Option<Reservation>,
        ctx: &ExecCtx<'_, P>,
        count: u64,
        bytes: usize,
    ) -> Result<(), TraverseError> {
        if count > ctx.caps().max_unwind_list_len {
            return Err(TraverseError::Cap("max_unwind_list_len"));
        }
        let held = match reservation.take() {
            Some(held) => held,
            None => ctx.governor.try_reserve(MemoryOwner::Unwind, 0)?,
        };
        reservation.insert(held).try_grow(bytes)?;
        Ok(())
    }

    /// Resolves, caps, charges and clones one evaluation, in that order: nothing is charged before
    /// the cap passes, and nothing is cloned before the charge is held.
    fn evaluate(&mut self, frame: &Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let reservation = &mut self.reservation;
        let computed = match &mut self.source {
            Source::Read(source) => {
                let in_place = match source {
                    UnwindSource::Property { slot, .. } => matches!(
                        frame.get(*slot),
                        EvalCell::Value(Value::Map(_) | Value::Null)
                    ),
                    _ => true,
                };
                match (&mut self.otherwise, source) {
                    (Some(otherwise), _) if !in_place => otherwise(frame)?,
                    (_, UnwindSource::Slot(slot))
                        if !matches!(frame.get(*slot), EvalCell::Value(_)) =>
                    {
                        let cell = frame.get(*slot);
                        Self::charge(reservation, ctx, cell_count(cell), cell_charge(cell)?)?;
                        self.items = Some(cell_items(cell.clone()));
                        return Ok(());
                    }
                    (_, source) => {
                        let value = resolve(source, self.params, frame).unwrap_or(&NULL);
                        Self::charge(reservation, ctx, item_count(value), unwind_bytes(value))?;
                        self.items = Some(value_items(value.clone()));
                        return Ok(());
                    }
                }
            }
            Source::Computed(UnwindExpr::Value(value)) => value(frame)?,
            Source::Computed(UnwindExpr::List { len, item }) => {
                Self::charge(reservation, ctx, *len as u64, 2 * size_of::<Value>())?;
                let limit = value_limit(ctx.governor);
                if len.saturating_mul(size_of::<EvalCell>()) > limit {
                    return Err(TraverseError::Cap("max_value_bytes"));
                }
                let mut cells = Vec::new();
                let mut size = 0usize;
                for index in 0..*len {
                    ctx.check_control()?;
                    let Admitted(cell, _) = item(
                        index,
                        frame,
                        Admit(&mut |source| {
                            let held = match &source {
                                ListItem::Held(held) => held.bounded_size()?,
                                ListItem::Made(cell) => cell_bytes(cell, 0)?,
                            };
                            let cell_size = size_of::<EvalCell>().saturating_add(held);
                            size = size.saturating_add(cell_size);
                            if size > limit {
                                return Err(TraverseError::Cap("max_value_bytes"));
                            }
                            let bytes = cell_size.saturating_mul(2);
                            Self::charge(reservation, ctx, *len as u64, bytes)?;
                            let cell = match source {
                                ListItem::Held(held) => held.to_cell(),
                                ListItem::Made(cell) => cell,
                            };
                            Ok(Admitted(cell, PhantomData))
                        }),
                    )?;
                    cells.push(cell);
                }
                self.items = Some(Items::Cells(cells.into_iter()));
                return Ok(());
            }
        };
        let count = cell_count(&computed);
        Self::charge(reservation, ctx, count, cell_charge(&computed)?)?;
        self.items = Some(cell_items(computed));
        Ok(())
    }

    /// Releases the exhausted evaluation's charge and clears `slot`.
    fn release(&mut self, frame: &mut Frame) {
        self.items = None;
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(reservation.bytes());
        }
        frame.set_slot(self.slot, EvalCell::Empty);
    }

    fn pull(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        loop {
            if let Some(item) = self.items.as_mut().and_then(Iterator::next) {
                ctx.checkpoint()?;
                if self.emitted >= ctx.caps().max_rows {
                    return Err(TraverseError::Cap("max_rows"));
                }
                frame.set_slot(self.slot, item);
                self.emitted += 1;
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
            if self.items.is_some() {
                self.release(frame);
            }
            if self.child.is_some() || self.leading {
                ctx.check_control()?;
            }
            let more = match self.child.as_mut() {
                Some(child) => child.next(frame, ctx)?,
                None => std::mem::take(&mut self.leading),
            };
            if !more {
                self.close();
                return Ok(false);
            }
            self.evaluate(frame, ctx)?;
        }
    }
}

impl<P: ProfileSink> Operator<P> for ApplyUnwind<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let pulled = self.pull(frame, ctx);
        if pulled.is_err() {
            self.close();
        }
        pulled
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::{BTreeMap, HashMap};
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    use grax_core::{CancellationToken, Deadline, MemoryGovernor, MemoryOwner, NodeId, Value};

    use super::{ApplyUnwind, ListItem, UnwindExpr, UnwindSource};
    use crate::cell::EvalCell;
    use crate::eager::Eager;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::test_ops::{
        assert_err, assert_fused, assert_panicked_with, governed, refused_by, stopped, Probe,
        Probed, Trip, Watched, BASE,
    };

    const UNWIND: OpId = OpId(1);
    /// The child writes slots from 0; the generator binds slot 1.
    const SLOT: usize = 1;

    type Rows = Vec<(EvalCell, Value)>;

    fn params(entries: &[(&str, Value)]) -> HashMap<String, Value> {
        entries
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    fn ints(items: &[i64]) -> Value {
        Value::List(items.iter().map(|&i| Value::Int(i)).collect())
    }

    fn rows_param(value: Value) -> HashMap<String, Value> {
        params(&[("rows", value)])
    }

    fn parameter() -> UnwindSource {
        UnwindSource::Parameter("rows".into())
    }

    /// Each emitted row's slot 0 and unwound value, then the terminal.
    fn drive(
        op: &mut dyn Operator<CollectProfile>,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> (Rows, Result<(), TraverseError>) {
        let mut frame = Frame::new(2, 0);
        let mut rows = Vec::new();
        loop {
            match op.next(&mut frame, ctx) {
                Ok(true) => match frame.get(SLOT) {
                    EvalCell::Value(value) => rows.push((frame.get(0).clone(), value.clone())),
                    cell => panic!("slot {SLOT} holds {cell:?}"),
                },
                Ok(false) => return (rows, Ok(())),
                Err(error) => return (rows, Err(error)),
            }
        }
    }

    /// Structural equality by `Debug` text: `Value` has no `PartialEq`.
    fn same(rows: &Rows, want: &[Value]) {
        let got: Vec<&Value> = rows.iter().map(|(_, value)| value).collect();
        assert_eq!(
            format!("{got:?}"),
            format!("{:?}", want.iter().collect::<Vec<_>>())
        );
    }

    fn leading<'t>(params: &'t HashMap<String, Value>) -> ApplyUnwind<'t, CollectProfile> {
        ApplyUnwind::new(UNWIND, None, parameter(), params, SLOT)
    }

    fn caps(max_rows: u64, max_unwind_list_len: u64) -> Caps {
        Caps {
            max_rows,
            max_unwind_list_len,
            ..Caps::default()
        }
    }

    #[test]
    fn a_leading_parameter_unwinds_once() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let p = rows_param(ints(&[10, 20, 30]));
        let mut op = leading(&p);
        let (rows, end) = drive(&mut op, &ctx);
        assert!(end.is_ok());
        same(&rows, &[Value::Int(10), Value::Int(20), Value::Int(30)]);
        let mut frame = Frame::new(2, 0);
        for _ in 0..3 {
            assert!(!op.next(&mut frame, &ctx).expect("ended"));
        }

        let absent = params(&[]);
        for p in [rows_param(Value::Null), rows_param(ints(&[])), absent] {
            let (rows, end) = drive(&mut leading(&p), &ctx);
            assert!(end.is_ok() && rows.is_empty(), "no row");
        }

        let map = BTreeMap::from([
            ("a".to_string(), Value::Int(1)),
            ("b".to_string(), Value::Str("x".into())),
            ("c".to_string(), ints(&[2])),
        ]);
        let singletons = [
            Value::Int(7),
            Value::Float(1.5),
            Value::Str("s".into()),
            Value::Bool(true),
            Value::Bytes(vec![1, 2]),
            Value::Map(map),
        ];
        for value in singletons {
            let p = rows_param(value.clone());
            let (rows, end) = drive(&mut leading(&p), &ctx);
            assert!(end.is_ok());
            same(&rows, &[value]);
        }

        let mixed = vec![
            Value::Int(1),
            Value::Str("a".into()),
            Value::Bool(true),
            Value::Null,
        ];
        let p = rows_param(Value::List(mixed.clone()));
        let (rows, end) = drive(&mut leading(&p), &ctx);
        assert!(end.is_ok());
        same(&rows, &mixed);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn a_child_drives_one_evaluation_per_row() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let outer = (0..3).map(|k| vec![EvalCell::NodeRef(NodeId(k))]).collect();
        let (child, seen) = Probe::new(outer, Trip::Never);
        let p = rows_param(ints(&[1, 2]));
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &p, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert!(end.is_ok());
        same(&rows, &[1, 2, 1, 2, 1, 2].map(Value::Int));
        let outer_ids: Vec<u64> = rows
            .iter()
            .map(|(cell, _)| match cell {
                EvalCell::NodeRef(NodeId(k)) => *k,
                cell => panic!("slot 0 holds {cell:?}"),
            })
            .collect();
        assert_eq!(outer_ids, [0, 0, 1, 1, 2, 2], "the child's slot survives");
        assert_eq!(seen.pulls.get(), 4, "once per outer row, then the end");

        let map = |key: &str, items: &[i64]| {
            let entry = BTreeMap::from([(key.to_string(), ints(items))]);
            vec![EvalCell::Value(Value::Map(entry))]
        };
        let outer = vec![
            map("items", &[1, 2]),
            map("other", &[7]),
            vec![EvalCell::Value(Value::Int(5))],
            vec![EvalCell::NodeRef(NodeId(3))],
            vec![EvalCell::Empty],
            map("items", &[9]),
        ];
        let (child, seen) = Probe::new(outer, Trip::Never);
        let source = UnwindSource::Property {
            slot: 0,
            key: "items".into(),
        };
        let none = params(&[]);
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), source, &none, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert!(end.is_ok());
        same(&rows, &[1, 2, 9].map(Value::Int));
        assert_eq!(seen.pulls.get(), 7);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn the_list_cap_precedes_the_charge() {
        let profile = CollectProfile::new(2);
        let refused = |source: Value, cap: u64| {
            let gov = MemoryGovernor::new(size_of::<u64>() - 1);
            let ctx = ExecCtx::new(&profile, &gov, caps(u64::MAX, cap));
            let p = rows_param(source);
            let mut op = leading(&p);
            let mut frame = Frame::new(2, 0);
            let got = op.next(&mut frame, &ctx);
            assert_err(&got, &TraverseError::Cap("max_unwind_list_len"));
            assert_eq!(gov.in_use_by(MemoryOwner::Unwind), 0, "nothing charged");
            assert!(matches!(frame.get(SLOT), EvalCell::Empty), "no row");
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
        };
        refused(ints(&[1, 2, 3]), 2);
        refused(Value::Int(1), 0);

        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&profile, &gov, caps(u64::MAX, 2));
        let p = rows_param(ints(&[1, 2]));
        let (rows, end) = drive(&mut leading(&p), &ctx);
        assert!(end.is_ok());
        assert_eq!(rows.len(), 2, "the exact cap succeeds");
        let ctx = ExecCtx::new(&profile, &gov, caps(u64::MAX, 0));
        let p = rows_param(Value::Null);
        let (rows, end) = drive(&mut leading(&p), &ctx);
        assert!(end.is_ok() && rows.is_empty(), "`Null` counts 0");

        // D-4: the million-item list is ~32 MB, ~64 MB with its single clone.
        assert_eq!(size_of::<Value>(), 32);
        let million = 1_000_000;
        let gov = MemoryGovernor::new(usize::MAX);
        let ctx = ExecCtx::new(&profile, &gov, caps(u64::MAX, million));
        let p = rows_param(Value::List(vec![Value::Int(0); 1_000_000]));
        let mut op = leading(&p);
        let mut frame = Frame::new(2, 0);
        let mut emitted = 0u64;
        while op.next(&mut frame, &ctx).expect("row") {
            emitted += 1;
        }
        assert_eq!(emitted, million);
        drop(op);
        drop(p);
        refused(Value::List(vec![Value::Int(0); 1_000_001]), million);
    }

    #[test]
    fn the_row_cap_is_cumulative() {
        let profile = CollectProfile::new(2);
        let gov = MemoryGovernor::new(1 << 20);
        let p = params(&[(
            "rows",
            Value::List(vec![Value::Str("a".into()), Value::Str("b".into())]),
        )]);
        let outer = || (0..2).map(|k| vec![EvalCell::NodeRef(NodeId(k))]).collect();

        let ctx = ExecCtx::new(&profile, &gov, caps(3, u64::MAX));
        let (child, seen) = Probe::new(outer(), Trip::Never);
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &p, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert_eq!(rows.len(), 3);
        assert_err(&end, &TraverseError::Cap("max_rows"));
        assert_eq!(profile.rows_for(UNWIND), 3);
        let pulls = seen.pulls.get();
        let mut frame = Frame::new(2, 0);
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(seen.pulls.get(), pulls, "not pulled again");

        let ctx = ExecCtx::new(&profile, &gov, caps(4, u64::MAX));
        let (child, _) = Probe::new(outer(), Trip::Never);
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &p, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert!(end.is_ok());
        assert_eq!(rows.len(), 4, "the exact cap succeeds");
    }

    #[test]
    fn rows_are_attributed_and_no_work_is() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let p = rows_param(ints(&[1, 2, 3, 4]));
        let (rows, end) = drive(&mut leading(&p), &ctx);
        assert!(end.is_ok());
        assert_eq!(rows.len(), 4);
        assert_eq!(profile.rows_for(UNWIND), 4);
        assert_eq!(profile.work_for(UNWIND), 0);
    }

    /// The consumer's byte model (`phase6b_slice4d.rs:546-571`), written out independently of
    /// `unwind_bytes`: each list or map entry costs one `Value` plus its own heap.
    fn model(value: &Value) -> usize {
        fn heap(value: &Value) -> usize {
            let entry = size_of::<Value>();
            match value {
                Value::Str(s) => s.len(),
                Value::Bytes(b) => b.len(),
                Value::List(items) => items.iter().map(|item| entry + heap(item)).sum(),
                Value::Map(map) => map.iter().map(|(k, v)| entry + k.len() + heap(v)).sum(),
                _ => 0,
            }
        }
        (2 * (size_of::<Value>() + heap(value))).max(size_of::<u64>())
    }

    fn strs(items: &[&str]) -> Value {
        Value::List(items.iter().map(|s| Value::Str((*s).into())).collect())
    }

    /// The generator over `$rows`, driven by a child of one empty row.
    fn once(p: &HashMap<String, Value>) -> (ApplyUnwind<'_, CollectProfile>, Rc<Probed>) {
        let (child, seen) = Probe::new(vec![vec![]], Trip::Never);
        let op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), p, SLOT);
        (op, seen)
    }

    fn outer3() -> Vec<Vec<EvalCell>> {
        (0..3).map(|k| vec![EvalCell::NodeRef(NodeId(k))]).collect()
    }

    #[test]
    fn each_evaluation_charges_the_model_exactly() {
        let profile = CollectProfile::new(2);
        let nested = Value::Map(BTreeMap::from([("key".to_string(), strs(&["xy"]))]));
        // Sizes by hand from `size_of::<Value>() == 32` (T3).
        let shapes = [
            (Value::Null, 64, 0),
            (ints(&[]), 64, 0),
            (Value::Bytes(vec![0; 5]), 74, 1),
            (strs(&["ab", "c"]), 198, 2),
            (nested, 202, 1),
        ];
        for (value, bytes, items) in shapes {
            assert_eq!(model(&value), bytes, "{value:?}");
            let p = rows_param(value);

            let (gov, _held) = governed(BASE + bytes);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, _) = once(&p);
            let mut frame = Frame::new(2, 0);
            let mut rows = 0;
            while op.next(&mut frame, &ctx).expect("the exact fit succeeds") {
                if rows == 0 {
                    assert_eq!(
                        gov.in_use_by(MemoryOwner::Unwind),
                        bytes,
                        "at the first yield"
                    );
                }
                rows += 1;
            }
            assert_eq!((rows, gov.in_use()), (items, BASE));

            let cap = BASE + bytes - 1;
            let (gov, _held) = governed(cap);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, seen) = once(&p);
            let mut frame = Frame::new(2, 0);
            let want = refused_by(MemoryOwner::Unwind, bytes, cap);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert!(matches!(frame.get(SLOT), EvalCell::Empty), "no row");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
        }
    }

    #[test]
    fn the_charge_is_released_before_the_next_child_pull() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let p = rows_param(strs(&["ab", "c"]));
        let (child, watch) = Watched::new(outer3(), Trip::Never, SLOT);
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &p, SLOT);
        let mut frame = Frame::new(2, 0);
        for _ in 0..6 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
        }
        assert_eq!(
            gov.in_use_by(MemoryOwner::Unwind),
            198,
            "held to the last row"
        );
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), BASE, "released while the operator is alive");
        let watch = watch.borrow();
        assert_eq!(watch.len(), 4);
        for (held, cell) in watch.iter() {
            assert_eq!(*held, 0, "no `Unwind` bytes at a child pull");
            assert!(
                matches!(cell, EvalCell::Empty),
                "the slot is cleared: {cell:?}"
            );
        }

        let mut op = leading(&p);
        let (rows, end) = drive(&mut op, &ctx);
        assert!(end.is_ok() && rows.len() == 2);
        assert_eq!(gov.in_use(), BASE, "released while the operator is alive");
    }

    #[test]
    fn control_is_checked_before_every_pull_and_item() {
        let profile = CollectProfile::new(2);
        let p = rows_param(ints(&[1, 2, 3]));
        let mut frame = Frame::new(2, 0);
        // No room for a charge: an evaluation would be refused with `Resource`.
        let (gov, _held) = governed(BASE);
        for (ctx, want) in stopped(&profile, &gov) {
            let (mut op, seen) = once(&p);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(seen.pulls.get(), 0, "not pulled: {want:?}");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
            let mut op = leading(&p);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
        }

        let (gov, _held) = governed(1 << 20);
        let cancellable = |caps: Caps| {
            let token = CancellationToken::new();
            let ctx = ExecCtx::new(&profile, &gov, caps).with_cancel(token.clone());
            (ctx, token)
        };
        let (ctx, token) = cancellable(Caps::default());
        let mut op = leading(&p);
        assert_eq!(drive(&mut op, &ctx).0.len(), 3);
        token.cancel();
        assert!(!op
            .next(&mut frame, &ctx)
            .expect("a finished generator checks nothing"));

        // Checked before each item, not at the pull that finds the items exhausted.
        let (ctx, token) = cancellable(Caps::default());
        let mut op = leading(&p);
        for _ in 0..3 {
            assert!(op.next(&mut frame, &ctx).expect("item"));
        }
        token.cancel();
        assert!(!op.next(&mut frame, &ctx).expect("no item left to check"));

        let (ctx, token) = cancellable(Caps::default());
        let mut op = leading(&p);
        assert!(op.next(&mut frame, &ctx).expect("item 1"));
        token.cancel();
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        assert_eq!(gov.in_use(), BASE);
        assert!(!op.next(&mut frame, &ctx).expect("fused"));

        // Cancelled by the child's second pull: seen before that row's first item.
        let (ctx, token) = cancellable(Caps::default());
        let two = rows_param(ints(&[1, 2]));
        let (child, seen) = Probe::new(outer3(), Trip::Cancel(2, token));
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &two, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert_eq!((rows.len(), seen.pulls.get()), (2, 2));
        assert_err(&end, &TraverseError::Cancelled);
        assert_fused(&mut op, &mut frame, &ctx, &seen);

        // With no item to check, only the check before the next pull sees the cancel.
        let (ctx, token) = cancellable(Caps::default());
        let null = rows_param(Value::Null);
        let (child, seen) = Probe::new(outer3(), Trip::Cancel(1, token));
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &null, SLOT);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        assert_eq!(seen.pulls.get(), 1);
        assert_fused(&mut op, &mut frame, &ctx, &seen);

        // `next` takes the context per call: item 1 under no deadline, item 2 under an expired one.
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let expired = ExecCtx::new(&profile, &gov, Caps::default())
            .with_deadline(Deadline::after(Duration::ZERO));
        let mut op = leading(&p);
        assert!(op.next(&mut frame, &ctx).expect("item 1, no deadline"));
        assert_err(
            &op.next(&mut frame, &expired),
            &TraverseError::DeadlineExceeded,
        );
        assert_eq!(gov.in_use(), BASE);
        assert!(!op.next(&mut frame, &expired).expect("fused"));

        let (ctx, token) = cancellable(caps(1, u64::MAX));
        let mut op = leading(&p);
        assert!(op.next(&mut frame, &ctx).expect("row 1"));
        token.cancel();
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
    }

    /// Panics on the second row it records, while the generator holds its charge.
    struct PanicsOnRow2(Cell<usize>);

    impl ProfileSink for PanicsOnRow2 {
        fn record_row(&self, _: OpId) {
            self.0.set(self.0.get() + 1);
            assert!(self.0.get() < 2, "the sink panics on row 2");
        }
        fn record_work(&self, _: OpId, _: u64) {}
        fn now(&self) -> Option<Instant> {
            None
        }
        fn record_time(&self, _: OpId, _: Option<Instant>) {}
    }

    #[test]
    fn every_error_unwind_and_drop_releases_the_charge() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let two = rows_param(ints(&[1, 2]));
        let mut frame = Frame::new(2, 0);

        let (child, seen) = Probe::new(outer3(), Trip::Fail(2));
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &two, SLOT);
        let (rows, end) = drive(&mut op, &ctx);
        assert_eq!(rows.len(), 2);
        assert_err(&end, &TraverseError::Dangling("test"));
        assert_fused(&mut op, &mut frame, &ctx, &seen);

        let (child, _) = Probe::new(outer3(), Trip::Panic(2));
        let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), parameter(), &two, SLOT);
        let unwound = catch_unwind(AssertUnwindSafe(|| drive(&mut op, &ctx)));
        assert_panicked_with(unwound, "the probe panics on pull 2");
        assert_eq!(gov.in_use(), BASE);

        let capped = ExecCtx::new(&profile, &gov, caps(1, u64::MAX));
        let mut op = leading(&two);
        assert!(op.next(&mut frame, &capped).expect("row 1"));
        assert_eq!(gov.in_use_by(MemoryOwner::Unwind), model(&ints(&[1, 2])));
        assert_err(
            &op.next(&mut frame, &capped),
            &TraverseError::Cap("max_rows"),
        );
        assert_eq!(gov.in_use(), BASE);
        assert!(!op.next(&mut frame, &capped).expect("fused"));

        let mut op = leading(&two);
        assert!(op.next(&mut frame, &ctx).expect("row 1"));
        assert!(gov.in_use() > BASE);
        drop(op);
        assert_eq!(gov.in_use(), BASE, "released on a drop mid-emission");

        let sink = PanicsOnRow2(Cell::new(0));
        let ctx = ExecCtx::new(&sink, &gov, Caps::default());
        let mut op = ApplyUnwind::new(UNWIND, None, parameter(), &two, SLOT);
        assert!(op.next(&mut frame, &ctx).expect("row 1"));
        assert!(
            gov.in_use_by(MemoryOwner::Unwind) > 0,
            "held when it unwinds"
        );
        let unwound = catch_unwind(AssertUnwindSafe(move || op.next(&mut frame, &ctx)));
        assert_panicked_with(unwound, "the sink panics on row 2");
        assert_eq!(gov.in_use(), BASE, "released by the unwind");
    }

    #[test]
    fn the_input_row_and_a_computed_list_stay_charged_while_it_expands() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let none = params(&[]);
        let held = EvalCell::List((0..100).map(|k| EvalCell::NodeRef(NodeId(k))).collect());
        let (input, _) = Probe::new(vec![vec![held.clone()], vec![held]], Trip::Never);
        let below = Eager::new(UNWIND, Box::new(input));
        let source = UnwindExpr::Value(Box::new(|_: &Frame| Ok(EvalCell::Value(ints(&[1, 2, 3])))));
        let mut op = ApplyUnwind::computed(UNWIND, Some(Box::new(below)), source, &none, SLOT);
        let mut frame = Frame::new(2, 0);
        // `Eager` buffers both rows, and releases one only when it is pulled for the next.
        for rows_left in [2, 1] {
            for _ in 0..3 {
                assert!(op.next(&mut frame, &ctx).expect("item"));
                let row = frame.measured_bytes().expect("measure");
                assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), rows_left * row);
                assert_eq!(gov.in_use_by(MemoryOwner::Unwind), model(&ints(&[1, 2, 3])));
            }
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
    }

    /// A written list of `len` strings of `width` bytes, running `before` ahead of each item.
    fn written<'t>(len: usize, width: usize, before: impl FnMut(usize) + 't) -> UnwindExpr<'t> {
        let mut before = before;
        UnwindExpr::List {
            len,
            item: Box::new(move |index, _: &Frame, admit| {
                before(index);
                admit.admit(ListItem::Made(EvalCell::Value(Value::Str(
                    "x".repeat(width),
                ))))
            }),
        }
    }

    #[test]
    fn a_written_list_is_capped_by_its_length_and_charged_as_it_is_computed() {
        let profile = CollectProfile::new(2);
        let none = params(&[]);
        let mut frame = Frame::new(2, 0);

        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&profile, &gov, caps(u64::MAX, 2));
        let source = written(3, 1, |_| panic!("no item is computed past the cap"));
        let mut op = ApplyUnwind::computed(UNWIND, None, source, &none, SLOT);
        assert_err(
            &op.next(&mut frame, &ctx),
            &TraverseError::Cap("max_unwind_list_len"),
        );
        assert_eq!(gov.in_use(), 0);

        let computed = Cell::new(0);
        let gov = MemoryGovernor::new(3_000);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let source = written(10, 1_000, |_| computed.set(computed.get() + 1));
        let mut op = ApplyUnwind::computed(UNWIND, None, source, &none, SLOT);
        let refused = op.next(&mut frame, &ctx);
        assert!(
            matches!(refused, Err(TraverseError::Resource(_))),
            "{refused:?}"
        );
        assert_eq!(computed.get(), 2, "the second item does not fit");
        assert!(matches!(frame.get(SLOT), EvalCell::Empty), "no row");
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn a_cancel_or_deadline_stops_a_written_list_being_computed() {
        let profile = CollectProfile::new(2);
        let gov = MemoryGovernor::new(1 << 20);
        let none = params(&[]);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let computed = Cell::new(0);
        let source = written(100, 1, |index| {
            computed.set(computed.get() + 1);
            if index == 4 {
                token.cancel();
            }
        });
        let mut op = ApplyUnwind::computed(UNWIND, None, source, &none, SLOT);
        let mut frame = Frame::new(2, 0);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        assert_eq!(computed.get(), 5);
        assert_eq!(gov.in_use(), 0);

        let ctx = ExecCtx::new(&profile, &gov, Caps::default())
            .with_deadline(Deadline::after(Duration::ZERO));
        let source = written(100, 1, |_| panic!("the deadline has passed"));
        let mut op = ApplyUnwind::computed(UNWIND, None, source, &none, SLOT);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::DeadlineExceeded);
    }

    #[test]
    fn a_list_in_a_slot_is_charged_and_copied() {
        let profile = CollectProfile::new(2);
        let none = params(&[]);
        let cells = EvalCell::List((0..100).map(|k| EvalCell::NodeRef(NodeId(k))).collect());
        for (held, items) in [(cells, 100), (EvalCell::Value(ints(&[1, 2])), 2)] {
            let gov = MemoryGovernor::new(1 << 20);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (child, _) = Probe::new(vec![vec![held.clone()]], Trip::Never);
            let source = UnwindSource::Slot(0);
            let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), source, &none, SLOT);
            let mut frame = Frame::new(2, 0);
            let mut rows = 0;
            while op.next(&mut frame, &ctx).expect("row") {
                assert!(gov.in_use_by(MemoryOwner::Unwind) > 0);
                rows += 1;
            }
            assert_eq!((rows, gov.in_use()), (items, 0));

            let gov = MemoryGovernor::new(64);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (child, _) = Probe::new(vec![vec![held]], Trip::Never);
            let source = UnwindSource::Slot(0);
            let mut op = ApplyUnwind::new(UNWIND, Some(Box::new(child)), source, &none, SLOT);
            let refused = op.next(&mut frame, &ctx);
            assert!(
                matches!(refused, Err(TraverseError::Resource(_))),
                "{refused:?}"
            );
        }
    }
}
