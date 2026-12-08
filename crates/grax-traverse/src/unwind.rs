//! `UNWIND`: one row per item of a value read from a statement parameter or from a map in a slot,
//! evaluated once for a leading generator and once per row of its driving child.

use std::collections::HashMap;
use std::mem::size_of;

use grax_core::{MemoryOwner, Reservation, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// Where `UNWIND` reads the value it expands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnwindSource {
    /// The named statement parameter; an absent one reads as `Null`.
    Parameter(String),
    /// Entry `key` of the map value held in `slot`; an absent key, or a slot holding anything but
    /// a map value, reads as `Null`.
    Property { slot: usize, key: String },
}

static NULL: Value = Value::Null;

/// Expands its source into one row per item, binding each item into `slot` as a value.
///
/// With no child the source is evaluated once; with a child, once per child row, in child order,
/// the child's slots left in place. `Null` yields no row, a list one row per item in stored order,
/// and any other value one row holding it unchanged.
///
/// Each evaluation runs in stage order: resolve the value (a borrow); refuse an item count (`Null`
/// 0, a list its length, else 1) above `max_unwind_list_len` with `Cap("max_unwind_list_len")`;
/// charge `unwind_bytes(value)` to `MemoryOwner::Unwind`; and only then clone the value, once. The
/// charge is held while the evaluation's rows are emitted, and released, with `slot` cleared, at
/// the pull that finds them exhausted, before the child is pulled again. One row counter spans
/// every evaluation: the row after `max_rows` raises `Cap("max_rows")` unbound. Any error releases
/// the child, the items and the charge, and every later `next` returns `Ok(false)`.
pub struct ApplyUnwind<'t, P> {
    id: OpId,
    child: Option<Box<dyn Operator<P> + 't>>,
    leading: bool,
    source: UnwindSource,
    params: &'t HashMap<String, Value>,
    slot: usize,
    items: Option<std::vec::IntoIter<Value>>,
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
        Self {
            id,
            leading: child.is_none(),
            child,
            source,
            params,
            slot,
            items: None,
            reservation: None,
            emitted: 0,
        }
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
    /// Resolves, caps, charges and clones one evaluation, in that order: nothing is charged before
    /// the cap passes, and nothing is cloned before the charge is held.
    fn evaluate(&mut self, frame: &Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let value = resolve(&self.source, self.params, frame).unwrap_or(&NULL);
        if item_count(value) > ctx.caps().max_unwind_list_len {
            return Err(TraverseError::Cap("max_unwind_list_len"));
        }
        let reservation = match self.reservation.take() {
            Some(reservation) => reservation,
            None => ctx.governor.try_reserve(MemoryOwner::Unwind, 0)?,
        };
        self.reservation
            .insert(reservation)
            .try_grow(unwind_bytes(value))?;
        let items = match value.clone() {
            Value::Null => Vec::new(),
            Value::List(items) => items,
            other => vec![other],
        };
        self.items = Some(items.into_iter());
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
                if self.emitted >= ctx.caps().max_rows {
                    return Err(TraverseError::Cap("max_rows"));
                }
                frame.set_slot(self.slot, EvalCell::Value(item));
                self.emitted += 1;
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
            if self.items.is_some() {
                self.release(frame);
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
    use std::collections::{BTreeMap, HashMap};
    use std::mem::size_of;

    use grax_core::{MemoryGovernor, MemoryOwner, NodeId, Value};

    use super::{ApplyUnwind, UnwindSource};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::profile::CollectProfile;
    use crate::test_ops::{assert_err, Probe, Trip};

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
}
