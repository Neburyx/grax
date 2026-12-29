//! `DISTINCT`: first-occurrence de-duplication over a slot tuple.

use std::collections::HashSet;

use grax_core::{MemoryOwner, Reservation};

use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::Frame;
use crate::groupkey::GroupKey;
use crate::held::Staged;
use crate::profile::ProfileSink;

/// Yields each row whose key over `slots` has not been seen, leaving the frame as its input wrote
/// it. The seen set is charged to `MemoryOwner::Query` before each insert. The pull that finds the
/// input ended clears the frame's slots before the input is dropped.
pub struct Distinct<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    slots: Vec<usize>,
    seen: HashSet<GroupKey>,
    reservation: Option<Reservation>,
    pace: Pace,
}

impl<'t, P> Distinct<'t, P> {
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>, slots: Vec<usize>) -> Self {
        Self {
            id,
            input: Some(input),
            slots,
            seen: HashSet::new(),
            reservation: None,
            pace: Pace::default(),
        }
    }
}

impl<P: ProfileSink> Distinct<'_, P> {
    fn advance(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let Some(input) = self.input.as_mut() else {
            return Ok(false);
        };
        loop {
            self.pace.turn(ctx)?;
            if !input.next(frame, ctx)? {
                return Ok(false);
            }
            let mut held = Staged::new(ctx.governor, MemoryOwner::Query);
            let (key, bytes) = GroupKey::of(frame, &self.slots, Some(&mut held))?;
            if self.seen.contains(&key) {
                continue;
            }
            let reservation = match &mut self.reservation {
                Some(reservation) => reservation,
                slot => slot.insert(ctx.governor.try_reserve(MemoryOwner::Query, 0)?),
            };
            held.keep(reservation, bytes)?;
            self.seen.insert(key);
            ctx.profile().record_row(self.id);
            return Ok(true);
        }
    }

    /// Releases the input's cursors, the seen set and its charge, and fuses the operator.
    fn finish(&mut self) {
        self.input = None;
        self.seen = HashSet::new();
        self.reservation = None;
    }
}

impl<P: ProfileSink> Operator<P> for Distinct<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let result = self.advance(frame, ctx);
        // An input that ends without pulling its own input again leaves that row's cells here,
        // charged by an operator that the input's drop releases.
        if matches!(result, Ok(false)) && self.input.is_some() {
            frame.clear_slots();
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
    use std::collections::VecDeque;
    use std::rc::Rc;

    use grax_core::{EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, Value};
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::Distinct;
    use crate::cell::EvalCell;
    use crate::cursor::live_cursors;
    use crate::eager::Eager;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::groupkey::GroupKey;
    use crate::groupkey::KeyCell;
    use crate::pipe::{Filter, Limit, Predicate};
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::Failing;
    use crate::test_ops::{assert_err, refused};

    const SRC: OpId = OpId(0);
    const DISTINCT: OpId = OpId(1);

    /// Writes each scripted row into slots `0..row.len()`, then ends (or fails); counts pulls.
    struct Scripted {
        rows: VecDeque<Vec<EvalCell>>,
        fail_at_end: bool,
        pulls: Rc<Cell<usize>>,
    }

    fn scripted(rows: Vec<Vec<EvalCell>>) -> (Scripted, Rc<Cell<usize>>) {
        let pulls = Rc::new(Cell::new(0));
        let src = Scripted {
            rows: rows.into(),
            fail_at_end: false,
            pulls: Rc::clone(&pulls),
        };
        (src, pulls)
    }

    fn column(cells: Vec<EvalCell>) -> Vec<Vec<EvalCell>> {
        cells.into_iter().map(|c| vec![c]).collect()
    }

    impl<P: ProfileSink> Operator<P> for Scripted {
        fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            self.pulls.set(self.pulls.get() + 1);
            let Some(row) = self.rows.pop_front() else {
                if self.fail_at_end {
                    return Failing.next(frame, ctx);
                }
                return Ok(false);
            };
            for (slot, c) in row.into_iter().enumerate() {
                frame.set_slot(slot, c);
            }
            Ok(true)
        }
    }

    fn v(value: Value) -> EvalCell {
        EvalCell::Value(value)
    }

    fn int(x: i64) -> EvalCell {
        v(Value::Int(x))
    }

    /// Drains `op` and returns slot 0 of each row.
    fn drain<P: ProfileSink>(
        op: &mut Distinct<'_, P>,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Vec<EvalCell> {
        let mut out = Vec::new();
        while op.next(frame, ctx).expect("pull") {
            out.push(frame.get(0).clone());
        }
        out
    }

    fn measure(cells: Vec<EvalCell>) -> usize {
        let mut frame = Frame::new(cells.len(), 0);
        let slots: Vec<usize> = (0..cells.len()).collect();
        for (slot, c) in cells.into_iter().enumerate() {
            frame.set_slot(slot, c);
        }
        GroupKey::of(&frame, &slots, None).expect("key").1
    }

    #[test]
    fn drops_duplicates_keeping_the_first_occurrence_in_order() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (src, pulls) = scripted(column(vec![
            int(1),
            int(2),
            v(Value::Float(1.0)),
            v(Value::Null),
            int(3),
            v(Value::Null),
            int(2),
        ]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let mut frame = Frame::new(1, 0);
        let out = drain(&mut distinct, &mut frame, &ctx);
        let shapes: Vec<String> = out.iter().map(|c| format!("{c:?}")).collect();
        assert_eq!(
            shapes,
            [int(1), int(2), v(Value::Null), int(3)].map(|c| format!("{c:?}"))
        );
        assert!(!distinct.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(pulls.get(), 8);
        assert_eq!(profile.rows_for(DISTINCT), 4);
        assert_eq!(profile.work_for(DISTINCT), 0);
        assert_eq!(gov.in_use(), 0);
    }

    fn path(nodes: &[u64], edges: &[u64]) -> EvalCell {
        EvalCell::PathRef {
            nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
            edges: edges.iter().map(|&e| EdgeId(e)).collect(),
        }
    }

    #[test]
    fn dedups_nodes_by_identity_and_paths_by_sequence() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);

        let node = |n| EvalCell::NodeRef(NodeId(n));
        let (src, _) = scripted(column(vec![node(1), node(2), node(1)]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let out = drain(&mut distinct, &mut frame, &ctx);
        let ids: Vec<_> = out.iter().map(|c| format!("{c:?}")).collect();
        assert_eq!(ids, [node(1), node(2)].map(|c| format!("{c:?}")));

        let forward = path(&[1, 2], &[5]);
        let reverse = path(&[2, 1], &[5]);
        let (src, _) = scripted(column(vec![
            forward.clone(),
            reverse.clone(),
            forward.clone(),
        ]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let kept: Vec<_> = drain(&mut distinct, &mut frame, &ctx)
            .iter()
            .map(|c| format!("{c:?}"))
            .collect();
        assert_eq!(kept, [forward, reverse].map(|c| format!("{c:?}")));
    }

    #[test]
    fn stored_and_runtime_lists_are_one_row() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let stored = v(Value::List(vec![Value::Int(1), Value::Int(2)]));
        let runtime = EvalCell::List(vec![int(1), int(2)]);
        let (src, _) = scripted(column(vec![stored, runtime]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let mut frame = Frame::new(1, 0);
        assert_eq!(drain(&mut distinct, &mut frame, &ctx).len(), 1);
    }

    #[test]
    fn only_the_given_slots_are_keyed() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let s = |x: &str| v(Value::Str(x.into()));
        let (src, _) = scripted(vec![
            vec![int(1), s("a")],
            vec![int(1), s("b")],
            vec![int(2), s("a")],
        ]);
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let mut frame = Frame::new(2, 0);
        let mut second = Vec::new();
        while distinct.next(&mut frame, &ctx).expect("pull") {
            second.push(format!("{:?}", frame.get(1)));
        }
        assert_eq!(second, [format!("{:?}", s("a")), format!("{:?}", s("a"))]);
    }

    #[test]
    fn reserves_under_query_per_new_key_and_releases_at_end_and_on_drop() {
        let m1 = measure(vec![int(1)]);
        let m2 = measure(vec![v(Value::Str("long enough".into()))]);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = || column(vec![int(1), int(1), v(Value::Str("long enough".into()))]);
        let mut frame = Frame::new(1, 0);

        let (src, pulls) = scripted(rows());
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert_eq!(gov.in_use_by(MemoryOwner::Query), m1);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert_eq!(pulls.get(), 3, "the duplicate was pulled and skipped");
        assert_eq!(gov.in_use_by(MemoryOwner::Query), m1 + m2);
        assert!(!distinct.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0, "released at end");

        let (src, _) = scripted(rows());
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert!(gov.in_use() > 0);
        drop(distinct);
        assert_eq!(gov.in_use(), 0, "released on drop");
    }

    #[test]
    fn a_refusal_is_a_query_resource_error_before_the_insert() {
        let m1 = measure(vec![int(1)]);
        let m2 = measure(vec![int(2)]);
        let gov = MemoryGovernor::new(m1 + m2 - 1);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);

        let (src, _) = scripted(column(vec![int(1), int(2)]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.advance(&mut frame, &ctx).expect("row"));
        let err = distinct.advance(&mut frame, &ctx).expect_err("refused");
        let TraverseError::Resource(limit) = err else {
            panic!("expected a governor refusal");
        };
        assert_eq!(limit.owner, MemoryOwner::Query);
        assert_eq!(distinct.seen.len(), 1, "the refused key is not inserted");
        assert_eq!(gov.in_use_by(MemoryOwner::Query), m1);
        drop(distinct);

        let (src, pulls) = scripted(column(vec![int(1), int(2)]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert!(distinct.next(&mut frame, &ctx).is_err());
        assert_eq!(gov.in_use(), 0, "released on the error");
        assert!(!distinct.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(pulls.get(), 2);
    }

    #[test]
    fn an_error_releases_the_input_and_the_seen_set_and_fuses() {
        let target = TemporaryDatabaseTarget::reserve("distinct-fail-fuse").expect("reserve");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        for _ in 0..4 {
            db.create_node(Vec::new(), PropMap::new()).expect("create");
        }
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let examined = Cell::new(0);
        let pred: Predicate<'_> = Box::new(|_frame| {
            examined.set(examined.get() + 1);
            if examined.get() == 3 {
                return Err(TraverseError::Dangling("test"));
            }
            Ok(true)
        });
        let scan = AllNodesScan::new(SRC, &view, 0);
        let filter = Filter::new(OpId(2), Box::new(scan), pred);
        let mut distinct = Distinct::new(DISTINCT, Box::new(filter), vec![0]);
        let mut frame = Frame::new(1, 0);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert!(gov.in_use_by(MemoryOwner::Query) > 0);
        let err = distinct
            .next(&mut frame, &ctx)
            .expect_err("predicate error");
        assert!(matches!(err, TraverseError::Dangling("test")), "{err:?}");
        assert_eq!(live_cursors(), 0, "the input is dropped on the error");
        assert_eq!(gov.in_use(), 0);
        assert!(!distinct.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(examined.get(), 3);
    }

    fn wrapped(levels: usize) -> EvalCell {
        (0..levels).fold(int(1), |c, _| EvalCell::List(vec![c]))
    }

    #[test]
    fn deep_keys_are_refused() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);

        let (src, _) = scripted(column(vec![int(0), wrapped(65)]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        let err = distinct.next(&mut frame, &ctx).expect_err("too deep");
        assert!(
            matches!(err, TraverseError::Cap("max_result_nesting_depth")),
            "{err:?}"
        );
        assert_eq!(gov.in_use(), 0);

        let (src, _) = scripted(column(vec![wrapped(64)]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        assert!(distinct.next(&mut frame, &ctx).expect("64 levels"));
    }

    #[test]
    fn the_frame_is_cleared_when_the_input_ends() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let big = EvalCell::List(vec![int(1); 1000]);
        let (rows, _) = scripted(column(vec![big]));
        // `Limit` ends without pulling `Eager` again, so `Eager` never clears the frame itself.
        let eager = Eager::new(SRC, Box::new(rows));
        let limit = Limit::new(SRC, Box::new(eager), 1);
        let mut distinct = Distinct::new(DISTINCT, Box::new(limit), vec![0]);
        let mut frame = Frame::new(1, 0);
        assert!(distinct.next(&mut frame, &ctx).expect("row"));
        assert!(matches!(frame.get(0), EvalCell::List(_)));
        assert!(!distinct.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!(
            matches!(frame.get(0), EvalCell::Empty),
            "the row is not left in the frame uncharged"
        );
        frame.set_slot(0, int(7));
        assert!(!distinct.next(&mut frame, &ctx).expect("past the end"));
        assert!(matches!(frame.get(0), EvalCell::Value(Value::Int(7))));
    }

    #[test]
    fn a_key_is_charged_as_it_is_built() {
        const LONG: usize = 70 << 10;
        // Room for the key's first copy of the value and not for its second.
        let first = 3 * size_of::<KeyCell>() + LONG;
        let cap = first + LONG - 1;
        let gov = MemoryGovernor::new(cap);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (src, _) = scripted(column(vec![v(Value::Str("k".repeat(LONG)))]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0, 0, 0]);
        let mut frame = Frame::new(1, 0);
        let got = Operator::<CollectProfile>::next(&mut distinct, &mut frame, &ctx);
        assert_err(&got, &refused(LONG, cap));
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn a_duplicate_row_s_key_is_charged_too() {
        const LONG: usize = 70 << 10;
        // Room for the key that is kept, and not for the same one made again.
        let kept = size_of::<KeyCell>() + LONG;
        let cap = 2 * kept - 1;
        let gov = MemoryGovernor::new(cap);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let long = v(Value::Str("k".repeat(LONG)));
        let (src, _) = scripted(column(vec![long.clone(), long]));
        let mut distinct = Distinct::new(DISTINCT, Box::new(src), vec![0]);
        let mut frame = Frame::new(1, 0);
        let mut next = || Operator::<CollectProfile>::next(&mut distinct, &mut frame, &ctx);
        assert!(next().expect("the first row"));
        assert_err(&next(), &refused(kept, cap));
        assert_eq!(gov.in_use(), 0);
    }
}
