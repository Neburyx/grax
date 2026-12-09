//! `REMOVE`: applies each input row's items through the statement's write transaction, in written
//! order, and yields the row unchanged.

use grax_core::{LabelId, PropKeyId};
use grax_storage::WriteTxn;

use crate::error::{map_write_error, TraverseError};
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;
use crate::setprop::{target_at, Target};

/// One item of a `REMOVE` clause; the slot names the entity the item writes.
pub enum RemoveItemSpec {
    /// `REMOVE x.key`: a node or relationship; an absent key stays absent.
    Property { slot: usize, key: PropKeyId },
    /// `REMOVE x:A:B`: a node; a label it does not carry is ignored.
    Label { slot: usize, labels: Vec<LabelId> },
}

/// Applies, for each input row, every item in written order, each staged before the next is
/// evaluated, and yields the row unchanged.
///
/// A property target that is not a node or relationship is `SlotNotEntity`, a label target that is
/// not a node `SlotNotNode`. Storage errors go through [`map_write_error`]. After an error whatever
/// the row already staged stays staged, and the caller must not commit.
///
/// Each row passes one control checkpoint after it is pulled and before its first item is staged.
/// Under `test` or the `control-test` feature, the live-cursor count is sampled before each staged
/// property and label.
///
/// After an error, or at the end of its input, the input is dropped and every later `next` is
/// `Ok(false)` without a pull.
pub struct Remove<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    items: Vec<RemoveItemSpec>,
    write: &'t WriteTxn<'t>,
}

impl<'t, P> Remove<'t, P> {
    /// Stages `items` through `write` per row of `input`, recording rows under `id`.
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        items: Vec<RemoveItemSpec>,
        write: &'t WriteTxn<'t>,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            items,
            write,
        }
    }

    fn apply(&self, item: &RemoveItemSpec, frame: &Frame) -> Result<(), TraverseError> {
        match item {
            RemoveItemSpec::Property { slot, key } => {
                let target = target_at(frame, *slot)?;
                #[cfg(any(test, feature = "control-test"))]
                crate::cursor::sample_at_mutation();
                let staged = match target {
                    Target::Node(id) => self.write.remove_node_prop(id, *key),
                    Target::Edge(id) => self.write.remove_edge_prop(id, *key),
                };
                staged.map_err(map_write_error)
            }
            RemoveItemSpec::Label { slot, labels } => {
                let node = frame.node_at(*slot)?;
                labels.iter().try_for_each(|label| {
                    #[cfg(any(test, feature = "control-test"))]
                    crate::cursor::sample_at_mutation();
                    self.write
                        .remove_label(node, *label)
                        .map_err(map_write_error)
                })
            }
        }
    }

    fn step(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError>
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
        for item in &self.items {
            self.apply(item, frame)?;
        }
        Ok(true)
    }
}

impl<P: ProfileSink> Operator<P> for Remove<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let step = self.step(frame, ctx);
        if let Ok(true) = step {
            ctx.profile().record_row(self.id);
        } else {
            self.input = None;
        }
        step
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{
        EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value,
    };
    use grax_storage::{Database, StorageError, WriteLimits, WriteTxn};
    use grax_testkit::OwnedTemporaryDatabase;

    use super::{Remove, RemoveItemSpec};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::profile::CollectProfile;
    use crate::test_ops::{assert_err, fresh, reopen, Probe, Trip};

    const OP: OpId = OpId(1);

    fn props(entries: &[(u32, i64)]) -> PropMap {
        entries
            .iter()
            .map(|(k, v)| (PropKeyId(*k), Value::Int(*v)))
            .collect()
    }

    /// Committed: `a` labels `[1, 2, 3]` `{0: 1, 1: 2}`, `b` label 1 `{}`, `e = a -> b`
    /// `{0: 7, 1: 8}`.
    fn seed(db: &Database) -> (NodeId, NodeId, EdgeId) {
        let labels = vec![LabelId(1), LabelId(2), LabelId(3)];
        let a = db.create_node(labels, props(&[(0, 1), (1, 2)])).expect("a");
        let b = db.create_node(vec![LabelId(1)], PropMap::new()).expect("b");
        let e = db
            .create_edge(a, b, RelTypeId(1), props(&[(0, 7), (1, 8)]))
            .expect("e");
        (a, b, e)
    }

    /// A committed node's labels and properties as `Debug` text (`Value` has no `PartialEq`).
    fn node_state(db: &Database, id: NodeId) -> String {
        let node = db.node(id).expect("read").expect("present");
        format!("{:?}", (node.labels, node.props))
    }

    fn state(labels: &[u32], entries: &[(u32, i64)]) -> String {
        let labels: Vec<LabelId> = labels.iter().map(|l| LabelId(*l)).collect();
        format!("{:?}", (labels, props(entries)))
    }

    fn edge_props(db: &Database, id: EdgeId) -> String {
        format!("{:?}", db.edge(id).expect("read").expect("present").props)
    }

    fn prop(slot: usize, key: u32) -> RemoveItemSpec {
        RemoveItemSpec::Property {
            slot,
            key: PropKeyId(key),
        }
    }

    fn label(slot: usize, labels: &[u32]) -> RemoveItemSpec {
        RemoveItemSpec::Label {
            slot,
            labels: labels.iter().map(|l| LabelId(*l)).collect(),
        }
    }

    /// Drives `Remove` over `rows` (cells into slots `0..`) to its terminal: the slot-0 cell of
    /// each yielded row, and the terminal (`Ok` at the end of input). Checks the fuse and
    /// attribution.
    fn remove_over(
        write: &WriteTxn<'_>,
        rows: Vec<Vec<EvalCell>>,
        trip: Trip,
        items: Vec<RemoveItemSpec>,
    ) -> (Vec<EvalCell>, Result<(), TraverseError>) {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (probe, seen) = Probe::new(rows, trip);
        let mut op = Remove::new(OP, Box::new(probe), items, write);
        let mut frame = Frame::new(2, 0);
        let mut yielded = Vec::new();
        let end = loop {
            match op.next(&mut frame, &ctx) {
                Ok(true) => yielded.push(frame.get(0).clone()),
                Ok(false) => break Ok(()),
                Err(e) => break Err(e),
            }
        };
        let pulls = seen.pulls.get();
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(seen.pulls.get(), pulls, "not pulled again");
        assert_eq!(profile.rows_for(OP), yielded.len() as u64);
        assert_eq!(profile.work_for(OP), 0);
        (yielded, end)
    }

    #[test]
    fn removes_a_node_property() {
        let (authority, owned) = fresh("remove-node-prop", WriteLimits::default());
        let (a, b, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a)]];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![prop(0, 1)]);
        end.expect("removed");
        assert_eq!(
            format!("{yielded:?}"),
            format!("{:?}", [EvalCell::NodeRef(a)])
        );
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_state(db, a), state(&[1, 2, 3], &[(0, 1)]));
        assert_eq!(node_state(db, b), state(&[1], &[]), "b untouched");
    }

    #[test]
    fn removes_an_edge_property() {
        let (authority, owned) = fresh("remove-edge-prop", WriteLimits::default());
        let (a, _, e) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a), EvalCell::EdgeRef(e)]];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![prop(1, 0)]);
        end.expect("removed");
        assert_eq!(yielded.len(), 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(edge_props(db, e), format!("{:?}", props(&[(1, 8)])));
        assert_eq!(node_state(db, a), state(&[1, 2, 3], &[(0, 1), (1, 2)]));
    }

    #[test]
    fn an_absent_key_is_a_no_op() {
        let (authority, owned) = fresh("remove-absent-key", WriteLimits::default());
        let (a, _, e) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a), EvalCell::EdgeRef(e)]];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![prop(0, 9), prop(1, 9)]);
        end.expect("absent keys are not an error");
        assert_eq!(yielded.len(), 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_state(db, a), state(&[1, 2, 3], &[(0, 1), (1, 2)]));
        assert_eq!(edge_props(db, e), format!("{:?}", props(&[(0, 7), (1, 8)])));
    }

    #[test]
    fn removes_a_key_staged_by_the_same_write() {
        let (authority, owned) = fresh("remove-pending-key", WriteLimits::default());
        let (a, _, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        write
            .set_node_prop(a, PropKeyId(5), Value::Int(5))
            .expect("pending");
        let rows = vec![vec![EvalCell::NodeRef(a)]];
        let (_, end) = remove_over(&write, rows, Trip::Never, vec![prop(0, 5)]);
        end.expect("removed");
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        assert_eq!(
            node_state(owned.handle(), a),
            state(&[1, 2, 3], &[(0, 1), (1, 2)]),
            "the pending key is gone"
        );
    }

    #[test]
    fn removes_every_listed_label() {
        let (authority, owned) = fresh("remove-labels", WriteLimits::default());
        let (a, b, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a)]];
        let (_, end) = remove_over(&write, rows, Trip::Never, vec![label(0, &[1, 3])]);
        end.expect("removed");
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_state(db, a), state(&[2], &[(0, 1), (1, 2)]));
        assert_eq!(node_state(db, b), state(&[1], &[]), "b untouched");
    }

    #[test]
    fn an_absent_label_is_a_no_op() {
        let (_authority, owned) = fresh("remove-absent-label", WriteLimits::default());
        let (a, _, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a)]];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![label(0, &[7])]);
        end.expect("an absent label is not an error");
        assert_eq!(yielded.len(), 1);
        assert_eq!(write.mutation_progress().0, 0, "nothing staged");
        write.commit().expect("commit");
        assert_eq!(
            node_state(owned.handle(), a),
            state(&[1, 2, 3], &[(0, 1), (1, 2)])
        );
    }

    /// Slot 1 holds each non-entity cell in turn; every item is refused with its slot before
    /// anything is staged.
    fn refuse_each(
        tag: &str,
        cells: Vec<EvalCell>,
        item: fn() -> RemoveItemSpec,
        want: TraverseError,
    ) {
        let (_authority, owned) = fresh(tag, WriteLimits::default());
        let (a, _, _) = seed(owned.handle());
        for cell in cells {
            let write = owned.handle().begin_write().expect("write");
            let rows = vec![vec![EvalCell::NodeRef(a), cell]];
            let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![item()]);
            assert!(yielded.is_empty());
            assert_err(&end, &want);
            assert_eq!(write.mutation_progress().0, 0, "nothing staged");
            assert!(!write.is_poisoned());
            write.rollback();
        }
    }

    #[test]
    fn non_entity_property_targets_are_slot_not_entity() {
        let cells = vec![
            EvalCell::Value(Value::Int(1)),
            EvalCell::Value(Value::Null),
            EvalCell::Empty,
        ];
        let item = || prop(1, 0);
        refuse_each(
            "remove-not-entity",
            cells,
            item,
            TraverseError::SlotNotEntity(1),
        );
    }

    #[test]
    fn non_node_label_targets_are_slot_not_node() {
        let cells = vec![EvalCell::EdgeRef(EdgeId(0)), EvalCell::Value(Value::Int(1))];
        let item = || label(1, &[1]);
        refuse_each(
            "remove-not-node",
            cells,
            item,
            TraverseError::SlotNotNode(1),
        );
    }

    #[test]
    fn a_type_error_keeps_the_staged_prefix_unpoisoned() {
        let (authority, owned) = fresh("remove-prefix", WriteLimits::default());
        let (a, _, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a), EvalCell::Value(Value::Int(1))]];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, vec![prop(0, 0), prop(1, 0)]);
        assert!(yielded.is_empty());
        assert_err(&end, &TraverseError::SlotNotEntity(1));
        assert_eq!(
            write.mutation_progress().0,
            1,
            "the first item was staged first"
        );
        assert!(!write.is_poisoned());
        write
            .commit()
            .expect("not poisoned, so the staged prefix commits");
        let owned = reopen(&authority, owned);
        assert_eq!(node_state(owned.handle(), a), state(&[1, 2, 3], &[(1, 2)]));
    }

    #[test]
    fn each_row_is_applied() {
        let (authority, owned) = fresh("remove-rows", WriteLimits::default());
        let (a, b, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![
            vec![EvalCell::NodeRef(a)],
            vec![EvalCell::NodeRef(b)],
            vec![EvalCell::NodeRef(a)],
        ];
        let items = vec![prop(0, 0), label(0, &[1])];
        let (yielded, end) = remove_over(&write, rows, Trip::Never, items);
        end.expect("removed");
        let want = [a, b, a].map(EvalCell::NodeRef);
        assert_eq!(
            format!("{yielded:?}"),
            format!("{want:?}"),
            "rows unchanged"
        );
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_state(db, a), state(&[2, 3], &[(1, 2)]));
        assert_eq!(node_state(db, b), state(&[], &[]));
    }

    #[test]
    fn an_input_error_is_returned_unchanged_and_fuses() {
        let (_authority, owned) = fresh("remove-input-error", WriteLimits::default());
        let (a, b, _) = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(a)], vec![EvalCell::NodeRef(b)]];
        let (yielded, end) = remove_over(&write, rows, Trip::Fail(2), vec![prop(0, 0)]);
        assert_eq!(yielded.len(), 1, "the first row, then the error");
        assert_err(&end, &TraverseError::Dangling("test"));
        write.rollback();
    }

    #[test]
    fn storage_refusals_go_through_map_write_error() {
        let (authority, owned) = fresh("remove-too-large", WriteLimits::default());
        let (a, _, _) = seed(owned.handle());
        drop(owned);
        let limits = WriteLimits {
            max_write_mutations: 1,
            ..WriteLimits::default()
        };
        let owned =
            OwnedTemporaryDatabase::create(&authority, |p| Database::open_with_limits(p, limits))
                .expect("reopen under the cap");
        // The second mutation of each write crosses the cap: a property, then a label.
        for items in [vec![prop(0, 0), prop(0, 1)], vec![label(0, &[1, 2])]] {
            let write = owned.handle().begin_write().expect("write");
            let rows = vec![vec![EvalCell::NodeRef(a)]];
            let (yielded, end) = remove_over(&write, rows, Trip::Never, items);
            assert!(yielded.is_empty());
            match end {
                Err(TraverseError::WriteTooLarge(reason)) => {
                    assert!(reason.contains("exceeds cap"), "{reason}")
                }
                end => panic!("expected WriteTooLarge, got {end:?}"),
            }
            assert!(write.is_poisoned());
            assert!(matches!(
                write.commit(),
                Err(StorageError::WriteTooLarge { .. })
            ));
        }
        let owned = reopen(&authority, owned);
        assert_eq!(
            node_state(owned.handle(), a),
            state(&[1, 2, 3], &[(0, 1), (1, 2)])
        );
    }
}
