//! Source operators that bind one node per row.

use std::mem::size_of;
use std::ops::RangeInclusive;

use grax_core::{DatabaseId, LabelId, MemoryOwner, NodeId, Reservation, Value};
use grax_storage::{QueryReadProduct, RangeTally, ScannedNodes, SnapshotRead, StorageError};

use crate::cell::EvalCell;
use crate::cursor::{self, Counted};
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// A node-id cursor opened on the first pull and dropped, with its counter and storage charge, at
/// the end of input or on the first error; fused after either.
enum NodeStream<C> {
    Unopened,
    Open(C),
    Done,
}

impl<C: Iterator<Item = Result<u64, StorageError>>> NodeStream<C> {
    /// Binds the next node into `slot`. Each entry examined is one unit of work (ADR-064's
    /// "db-hit"), so a full scan's storage cost is symmetric with an index seek's candidate count.
    fn pull<P: ProfileSink>(
        &mut self,
        open: impl FnOnce() -> Result<C, StorageError>,
        id: OpId,
        slot: usize,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<bool, TraverseError> {
        if let NodeStream::Unopened = self {
            match open() {
                Ok(cursor) => *self = NodeStream::Open(cursor),
                Err(e) => {
                    *self = NodeStream::Done;
                    return Err(e.into());
                }
            }
        }
        let NodeStream::Open(cursor) = self else {
            return Ok(false);
        };
        match cursor.next() {
            Some(Ok(raw)) => {
                frame.set_slot(slot, EvalCell::NodeRef(NodeId(raw)));
                ctx.profile().record_work(id, 1);
                ctx.profile().record_row(id);
                Ok(true)
            }
            Some(Err(e)) => {
                *self = NodeStream::Done;
                Err(e.into())
            }
            None => {
                *self = NodeStream::Done;
                Ok(false)
            }
        }
    }
}

/// Binds the nodes of a label whose ids are in a range into `slot`, in id order.
pub struct LabelRangeScan<'t> {
    id: OpId,
    read: &'t SnapshotRead,
    label: LabelId,
    ids: RangeInclusive<u64>,
    tally: &'t RangeTally,
    slot: usize,
    stream: NodeStream<Counted<ScannedNodes<'t>>>,
}

impl<'t> LabelRangeScan<'t> {
    pub fn new(
        id: OpId,
        read: &'t SnapshotRead,
        label: LabelId,
        ids: RangeInclusive<u64>,
        tally: &'t RangeTally,
        slot: usize,
    ) -> Self {
        Self {
            id,
            read,
            label,
            ids,
            tally,
            slot,
            stream: NodeStream::Unopened,
        }
    }
}

impl<P: ProfileSink> Operator<P> for LabelRangeScan<'_> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let open = || {
            let governor = Some(ctx.governor);
            self.read
                .scan_cursor_between(self.label.get(), self.ids.clone(), self.tally, governor)
                .map(Counted::new)
        };
        let more = self.stream.pull(open, self.id, self.slot, frame, ctx);
        if let Ok(false) = more {
            self.read.scan_ended();
        }
        more
    }
}

/// Binds every live node into `slot`, in storage order. The cursor is opened lazily, against the
/// statement's governor, so building a plan opens nothing.
pub struct AllNodesScan<'t, R: QueryReadProduct> {
    id: OpId,
    read: &'t R,
    slot: usize,
    stream: NodeStream<Counted<R::NodeCursor<'t>>>,
}

impl<'t, R: QueryReadProduct> AllNodesScan<'t, R> {
    pub fn new(id: OpId, read: &'t R, slot: usize) -> Self {
        Self {
            id,
            read,
            slot,
            stream: NodeStream::Unopened,
        }
    }
}

impl<P: ProfileSink, R: QueryReadProduct> Operator<P> for AllNodesScan<'_, R> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let read = self.read;
        let more = self.stream.pull(
            || cursor::all_nodes(read, Some(ctx.governor)),
            self.id,
            self.slot,
            frame,
            ctx,
        );
        if let Ok(false) = more {
            read.scan_ended();
        }
        more
    }
}

/// Binds every node carrying `label` into `slot`, in storage order; opened lazily, as
/// [`AllNodesScan`].
pub struct LabelScan<'t, R: QueryReadProduct> {
    id: OpId,
    read: &'t R,
    label: LabelId,
    slot: usize,
    stream: NodeStream<Counted<R::ScanCursor<'t>>>,
}

impl<'t, R: QueryReadProduct> LabelScan<'t, R> {
    pub fn new(id: OpId, read: &'t R, label: LabelId, slot: usize) -> Self {
        Self {
            id,
            read,
            label,
            slot,
            stream: NodeStream::Unopened,
        }
    }
}

impl<P: ProfileSink, R: QueryReadProduct> Operator<P> for LabelScan<'_, R> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let (read, label) = (self.read, self.label);
        let more = self.stream.pull(
            || cursor::scan(read, label, Some(ctx.governor)),
            self.id,
            self.slot,
            frame,
            ctx,
        );
        if let Ok(false) = more {
            read.scan_ended();
        }
        more
    }
}

/// The candidates of one index seek, in the index's order.
pub type SeekCandidates<'t> = Box<dyn Iterator<Item = Result<NodeId, TraverseError>> + 't>;

/// Opens an index seek's cursor when the plan first pulls it.
pub type SeekOpenFn<'t, P> =
    Box<dyn FnOnce(&ExecCtx<'_, P>) -> Result<SeekCandidates<'t>, TraverseError> + 't>;

enum SeekStream<'t, P> {
    Unopened(SeekOpenFn<'t, P>),
    Open(Counted<SeekCandidates<'t>>),
    Done,
}

/// Binds each candidate of an index seek into `slot`. The candidates are read one per pull and never
/// collected. The cursor is opened on the first pull and dropped at the end of input or on the first
/// error; the operator is fused after either.
pub struct IndexSeek<'t, P> {
    id: OpId,
    slot: usize,
    stream: SeekStream<'t, P>,
    pace: Pace,
}

impl<'t, P> IndexSeek<'t, P> {
    pub fn new(id: OpId, slot: usize, open: SeekOpenFn<'t, P>) -> Self {
        Self {
            id,
            slot,
            stream: SeekStream::Unopened(open),
            pace: Pace::default(),
        }
    }
}

impl<P: ProfileSink> Operator<P> for IndexSeek<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // `Done` is what stays behind on every early return below.
        let mut cursor = match std::mem::replace(&mut self.stream, SeekStream::Done) {
            SeekStream::Unopened(open) => {
                ctx.check_control()?;
                Counted::new(open(ctx)?)
            }
            SeekStream::Open(cursor) => cursor,
            SeekStream::Done => return Ok(false),
        };
        self.pace.turn(ctx)?;
        let Some(node) = cursor.next().transpose()? else {
            return Ok(false);
        };
        self.stream = SeekStream::Open(cursor);
        frame.set_slot(self.slot, EvalCell::NodeRef(node));
        ctx.profile().record_work(self.id, 1);
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

/// Binds each given node into `slot`, in the given order. It records rows only.
pub struct NodesByIds {
    id: OpId,
    ids: std::vec::IntoIter<NodeId>,
    slot: usize,
}

impl NodesByIds {
    pub fn new(id: OpId, ids: Vec<NodeId>, slot: usize) -> Self {
        Self {
            id,
            ids: ids.into_iter(),
            slot,
        }
    }
}

impl<P: ProfileSink> Operator<P> for NodesByIds {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let Some(node) = self.ids.next() else {
            return Ok(false);
        };
        frame.set_slot(self.slot, EvalCell::NodeRef(node));
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

/// One condition on a node's id, holding the values the id is compared with.
pub enum IdCondition<'t> {
    /// `id(n) = value`
    Equals(&'t Value),
    /// `id(n) IN value`; a value that is not a list allows no node.
    In(&'t Value),
    /// `id(n) IN [..]`, a written list, one item at a time.
    AnyOf(Box<dyn ExactSizeIterator<Item = &'t Value> + 't>),
}

/// How many list items are read between two checks for cancel and the deadline.
const ITEMS_PER_CHECK: usize = 1024;

/// Node ids and the memory charged for them. The list is first, so it is freed before its charge.
type IdList = (std::vec::IntoIter<NodeId>, Reservation);

/// The id of the node whose `id()` equals `value` in the sense of `grax_core::cmp::pred_eq`.
pub fn node_id_equal_to(value: &Value) -> Option<NodeId> {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    let shown = match *value {
        Value::Int(i) => i,
        Value::Float(f) if f.fract() == 0.0 && (-TWO_63..TWO_63).contains(&f) => f as i64,
        _ => return None,
    };
    // `id()` shows the stored id as a signed number; this turns it back.
    Some(NodeId(shown as u64))
}

/// The ids `values` name, ascending and each once. Memory is charged before it is taken.
fn id_list<'v, P>(
    values: impl ExactSizeIterator<Item = &'v Value>,
    ctx: &ExecCtx<'_, P>,
) -> Result<(Vec<NodeId>, Reservation), TraverseError> {
    let len = values.len();
    let bytes = len.saturating_mul(size_of::<NodeId>());
    let charge = ctx.governor.try_reserve(MemoryOwner::Query, bytes)?;
    let mut ids = Vec::with_capacity(len);
    for (i, value) in values.enumerate() {
        if i % ITEMS_PER_CHECK == 0 {
            ctx.check_control()?;
        }
        ids.extend(node_id_equal_to(value));
    }
    ids.sort_unstable();
    ids.dedup();
    Ok((ids, charge))
}

/// The ids that every condition allows; `None` when there is no condition.
fn allowed_ids<P>(
    conditions: Vec<IdCondition<'_>>,
    ctx: &ExecCtx<'_, P>,
) -> Result<Option<IdList>, TraverseError> {
    let mut allowed: Option<(Vec<NodeId>, Reservation)> = None;
    for condition in conditions {
        let (named, charge) = match condition {
            IdCondition::Equals(value) => id_list(std::iter::once(value), ctx)?,
            IdCondition::In(Value::List(items)) => id_list(items.iter(), ctx)?,
            IdCondition::In(_) => id_list(std::iter::empty(), ctx)?,
            IdCondition::AnyOf(values) => id_list(values, ctx)?,
        };
        match &mut allowed {
            None => allowed = Some((named, charge)),
            Some((ids, _)) => ids.retain(|id| named.binary_search(id).is_ok()),
        }
        // A short list, or an empty intersection, would otherwise end without any check.
        ctx.check_control()?;
    }
    Ok(allowed.map(|(ids, charge)| (ids.into_iter(), charge)))
}

enum IdStream<'t> {
    Unread(Vec<IdCondition<'t>>),
    Probing(IdList),
    Done,
}

/// Binds into `slot` each existing node whose id every condition allows, in ascending id order and
/// once each. The values are read on the first pull, and each later step looks up one id through
/// `read`, so a transaction finds its own changes. It records one unit of work for each id looked
/// up, found or not.
pub struct NodeByIdSeek<'t, R> {
    id: OpId,
    read: &'t R,
    db: DatabaseId,
    slot: usize,
    stream: IdStream<'t>,
}

impl<'t, R: QueryReadProduct> NodeByIdSeek<'t, R> {
    /// The planner always gives at least one condition; with none, no node is bound.
    pub fn new(
        id: OpId,
        read: &'t R,
        db: DatabaseId,
        conditions: Vec<IdCondition<'t>>,
        slot: usize,
    ) -> Self {
        Self {
            id,
            read,
            db,
            slot,
            stream: IdStream::Unread(conditions),
        }
    }
}

impl<P: ProfileSink, R: QueryReadProduct> Operator<P> for NodeByIdSeek<'_, R> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // `Done` is what stays behind at the end of the ids and on an error.
        let list = match std::mem::replace(&mut self.stream, IdStream::Done) {
            IdStream::Unread(conditions) => allowed_ids(conditions, ctx)?,
            IdStream::Probing(list) => Some(list),
            IdStream::Done => None,
        };
        let Some((mut ids, charge)) = list else {
            return Ok(false);
        };
        while let Some(node) = ids.next() {
            ctx.checkpoint()?;
            let found = self.read.peek_node_extra_bytes(node, self.db)?.is_some();
            ctx.profile().record_work(self.id, 1);
            if found {
                self.stream = IdStream::Probing((ids, charge));
                frame.set_slot(self.slot, EvalCell::NodeRef(node));
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::time::Duration;

    use grax_core::cmp::{pred_eq, Trilean};
    use grax_core::{
        CancellationToken, Deadline, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropMap, Value,
    };
    use grax_storage::{Database, StorageError};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::{
        node_id_equal_to, AllNodesScan, IdCondition, IndexSeek, LabelScan, NodeByIdSeek,
        NodeStream, NodesByIds, SeekCandidates,
    };
    use crate::cell::EvalCell;
    use crate::control_test::{set_deadline_forced, set_on_mutation, ResetGuard};
    use crate::cursor::{live_cursors, Counted};
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::pipe::Limit;
    use crate::profile::{CollectProfile, NoProfile};

    fn temp_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
        let authority = TemporaryCleanupAuthority::new(target);
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database")
    }

    fn create_nodes(db: &Database, n: usize) -> Vec<NodeId> {
        (0..n)
            .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("create"))
            .collect()
    }

    /// Drains `op`, collecting the node bound in slot 0 of each row.
    fn drain(
        op: &mut dyn Operator<CollectProfile>,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> Vec<NodeId> {
        let mut frame = Frame::new(1, 0);
        let mut seen = Vec::new();
        while op.next(&mut frame, ctx).expect("pull") {
            seen.push(frame.node_at(0).expect("a node row"));
        }
        seen
    }

    #[test]
    fn all_nodes_scan_yields_live_nodes_in_storage_order() {
        let owned = temp_db("scan-order");
        let db = owned.handle();
        let ids = create_nodes(db, 3);
        db.delete_node(ids[1]).expect("delete");
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = AllNodesScan::new(OpId(1), &view, 0);
        assert_eq!(drain(&mut scan, &ctx), [ids[0], ids[2]]);
        assert_eq!(profile.rows_for(OpId(1)), 2);
        assert_eq!(profile.work_for(OpId(1)), 2);
        let mut frame = Frame::new(1, 0);
        for _ in 0..3 {
            assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        }
    }

    #[test]
    fn all_nodes_scan_counts_its_cursor_only_while_live() {
        let owned = temp_db("scan-count");
        let db = owned.handle();
        create_nodes(db, 2);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = AllNodesScan::new(OpId(0), &view, 0);
        let mut frame = Frame::new(1, 0);
        assert_eq!(live_cursors(), 0, "building the scan opens nothing");
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(live_cursors(), 1);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(live_cursors(), 1);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(
            live_cursors(),
            0,
            "released at the end, before the scan is dropped"
        );
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    #[test]
    fn dropping_a_mid_stream_scan_releases_its_cursor() {
        let owned = temp_db("scan-drop");
        let db = owned.handle();
        create_nodes(db, 2);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = AllNodesScan::new(OpId(0), &view, 0);
        let mut frame = Frame::new(1, 0);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(live_cursors(), 1);
        assert!(
            gov.in_use_by(MemoryOwner::Query) > 0,
            "the cursor is charged to the statement's governor"
        );
        drop(scan);
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    #[test]
    fn a_refused_open_is_a_storage_error_and_counts_nothing() {
        let owned = temp_db("scan-refused");
        let db = owned.handle();
        create_nodes(db, 1);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1024);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = AllNodesScan::new(OpId(0), &view, 0);
        let mut frame = Frame::new(1, 0);
        assert!(matches!(
            scan.next(&mut frame, &ctx),
            Err(TraverseError::Storage(StorageError::Resource(_)))
        ));
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(profile.rows_for(OpId(0)), 0);
    }

    #[test]
    fn a_mid_stream_storage_error_releases_and_fuses() {
        let entries = vec![
            Ok(1),
            Err(StorageError::Corrupt("planted".to_owned())),
            Ok(3),
        ];
        let mut cursor = Some(Counted::new(entries.into_iter()));
        let mut stream = NodeStream::Unopened;
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);
        let mut pull = |stream: &mut NodeStream<_>, frame: &mut Frame| {
            stream.pull(
                || Ok(cursor.take().expect("opened once")),
                OpId(0),
                0,
                frame,
                &ctx,
            )
        };

        assert!(matches!(pull(&mut stream, &mut frame), Ok(true)));
        assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(1))));
        assert_eq!(live_cursors(), 1);
        assert!(matches!(
            pull(&mut stream, &mut frame),
            Err(TraverseError::Storage(StorageError::Corrupt(_)))
        ));
        assert_eq!(live_cursors(), 0, "the error drops the cursor");
        assert!(matches!(pull(&mut stream, &mut frame), Ok(false)));
        assert_eq!(profile.rows_for(OpId(0)), 1);
    }

    fn labelled(db: &Database, labels: &[u32]) -> NodeId {
        let labels = labels.iter().map(|l| LabelId(*l)).collect();
        db.create_node(labels, PropMap::new()).expect("create")
    }

    #[test]
    fn label_scan_yields_only_that_label_in_storage_order() {
        let owned = temp_db("label-order");
        let db = owned.handle();
        let a = labelled(db, &[1]);
        labelled(db, &[2]);
        let c = labelled(db, &[1, 2]);
        labelled(db, &[]);
        let e = labelled(db, &[1]);
        db.delete_node(e).expect("delete");
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = LabelScan::new(OpId(0), &view, LabelId(1), 0);
        assert_eq!(drain(&mut scan, &ctx), [a, c]);
        assert_eq!(profile.rows_for(OpId(0)), 2);
        assert_eq!(profile.work_for(OpId(0)), 2);
        let mut frame = Frame::new(1, 0);
        for _ in 0..3 {
            assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        }
    }

    #[test]
    fn label_scan_of_an_unknown_label_yields_nothing() {
        let owned = temp_db("label-unknown");
        let db = owned.handle();
        labelled(db, &[1]);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut scan = LabelScan::new(OpId(0), &view, LabelId(99), 0);
        let mut frame = Frame::new(1, 0);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(live_cursors(), 0);
        assert_eq!(profile.rows_for(OpId(0)), 0);
        assert_eq!(profile.work_for(OpId(0)), 0);
    }

    #[test]
    fn label_scan_counts_its_cursor_only_while_live() {
        let owned = temp_db("label-count");
        let db = owned.handle();
        labelled(db, &[1]);
        labelled(db, &[1]);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let mut scan = LabelScan::new(OpId(0), &view, LabelId(1), 0);
        let mut frame = Frame::new(1, 0);
        assert_eq!(live_cursors(), 0, "building the scan opens nothing");
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(live_cursors(), 1);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    #[test]
    fn dropping_a_mid_stream_label_scan_releases_its_cursor() {
        let owned = temp_db("label-drop");
        let db = owned.handle();
        labelled(db, &[1]);
        labelled(db, &[1]);
        let view = db.snapshot_read().expect("snapshot");

        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let mut scan = LabelScan::new(OpId(0), &view, LabelId(1), 0);
        let mut frame = Frame::new(1, 0);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(live_cursors(), 1);
        assert!(gov.in_use_by(MemoryOwner::Query) > 0);
        drop(scan);
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    #[test]
    fn nodes_by_ids_yields_given_order_with_rows_only() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let ids = vec![NodeId(5), NodeId(2), NodeId(9)];
        let mut op = NodesByIds::new(OpId(0), ids.clone(), 0);
        assert_eq!(drain(&mut op, &ctx), ids);
        assert_eq!(profile.rows_for(OpId(0)), 3);
        assert_eq!(profile.work_for(OpId(0)), 0);
        let mut frame = Frame::new(1, 0);
        for _ in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        }
    }

    #[test]
    fn nodes_by_ids_over_no_ids_yields_nothing() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);
        let mut op = NodesByIds::new(OpId(0), Vec::new(), 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(profile.rows_for(OpId(0)), 0);
    }

    /// A seek over `total` candidates that runs `at_tenth` while its tenth is read, and counts
    /// its opens and reads.
    fn seek<'t>(
        total: u64,
        opens: &'t Cell<u32>,
        reads: &'t Cell<u64>,
        at_tenth: impl Fn() + 't,
    ) -> IndexSeek<'t, CollectProfile> {
        IndexSeek::new(
            OpId(1),
            0,
            Box::new(move |_: &ExecCtx<'_, CollectProfile>| {
                opens.set(opens.get() + 1);
                let candidates = (0..total).map(move |i| {
                    reads.set(reads.get() + 1);
                    if i == 9 {
                        at_tenth();
                    }
                    Ok(NodeId(i))
                });
                Ok(Box::new(candidates) as SeekCandidates<'t>)
            }),
        )
    }

    /// Pulls `scan` to its end or first error.
    fn run(
        scan: &mut IndexSeek<'_, CollectProfile>,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> Result<(), TraverseError> {
        let mut frame = Frame::new(1, 0);
        while scan.next(&mut frame, ctx)? {}
        Ok(())
    }

    #[test]
    fn a_cancel_or_deadline_inside_a_long_seek_ends_it() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);

        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (opens, reads) = (Cell::new(0), Cell::new(0));
        let mut scan = seek(10_000, &opens, &reads, || token.cancel());
        assert!(matches!(
            run(&mut scan, &ctx),
            Err(TraverseError::Cancelled)
        ));
        assert!(reads.get() < 600, "read {}", reads.get());
        assert_eq!(live_cursors(), 0);
        assert!(matches!(run(&mut scan, &ctx), Ok(())), "fused");

        // Far enough that only the forced expiry, inside the tenth read, can end the seek.
        let _reset = ResetGuard::new();
        let deadline = Deadline::after(Duration::from_secs(3600));
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_deadline(deadline);
        let (opens, reads) = (Cell::new(0), Cell::new(0));
        let mut scan = seek(10_000, &opens, &reads, || set_deadline_forced(true));
        assert!(matches!(
            run(&mut scan, &ctx),
            Err(TraverseError::DeadlineExceeded)
        ));
        assert_eq!(opens.get(), 1);
        assert!((10..600).contains(&reads.get()), "read {}", reads.get());
        assert_eq!(live_cursors(), 0);
    }

    /// Sets its flag when dropped.
    struct Dropped<'a>(&'a Cell<bool>);

    impl Drop for Dropped<'_> {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    /// A seek over `step(1)`, `step(2)` and so on, holding `probe` as long as its cursor lives.
    fn scripted<'t>(
        probe: Dropped<'t>,
        mut step: impl FnMut() -> Result<NodeId, TraverseError> + 't,
    ) -> IndexSeek<'t, CollectProfile> {
        IndexSeek::new(
            OpId(1),
            0,
            Box::new(move |_: &ExecCtx<'_, CollectProfile>| {
                let candidates = std::iter::from_fn(move || {
                    let _held = &probe;
                    Some(step())
                });
                Ok(Box::new(candidates) as SeekCandidates<'t>)
            }),
        )
    }

    #[test]
    fn a_failed_read_is_its_error_and_ends_the_seek() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (dropped, reads) = (Cell::new(false), Cell::new(0));
        // A row, a failure, and a row that must never be read.
        let mut scan = scripted(Dropped(&dropped), || {
            reads.set(reads.get() + 1);
            match reads.get() {
                2 => Err(TraverseError::Storage(StorageError::Io("planted".into()))),
                n => Ok(NodeId(n)),
            }
        });
        let mut frame = Frame::new(1, 0);
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(true)));
        assert_eq!((dropped.get(), live_cursors()), (false, 1));
        assert!(matches!(
            scan.next(&mut frame, &ctx),
            Err(TraverseError::Storage(StorageError::Io(_)))
        ));
        assert_eq!((dropped.get(), live_cursors()), (true, 0));
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(reads.get(), 2);
    }

    #[test]
    fn a_panic_in_a_read_releases_the_cursor() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let dropped = Cell::new(false);
        let mut scan = scripted(Dropped(&dropped), || panic!("planted"));
        let mut frame = Frame::new(1, 0);
        let pulled = catch_unwind(AssertUnwindSafe(|| scan.next(&mut frame, &ctx)));
        assert!(pulled.is_err());
        assert_eq!((dropped.get(), live_cursors()), (true, 0));
        assert!(matches!(scan.next(&mut frame, &ctx), Ok(false)));
    }

    #[test]
    fn a_limit_reads_no_candidate_past_its_last_row() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        for (limit, opened) in [(3, 1), (0, 0)] {
            let (opens, reads) = (Cell::new(0), Cell::new(0));
            let scan = seek(10, &opens, &reads, || {});
            let mut limited = Limit::new(OpId(2), Box::new(scan), limit);
            let mut frame = Frame::new(1, 0);
            while limited.next(&mut frame, &ctx).expect("pull") {}
            assert_eq!((opens.get(), reads.get()), (opened, limit), "LIMIT {limit}");
        }
    }

    #[test]
    fn a_cancel_before_the_first_pull_opens_no_cursor() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let token = CancellationToken::new();
        token.cancel();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token);
        let (opens, reads) = (Cell::new(0), Cell::new(0));
        let mut scan = seek(10, &opens, &reads, || {});
        assert!(matches!(
            run(&mut scan, &ctx),
            Err(TraverseError::Cancelled)
        ));
        assert_eq!((opens.get(), reads.get()), (0, 0));
    }

    #[test]
    fn a_value_names_the_id_that_pred_eq_accepts() {
        let two_53 = 9_007_199_254_740_992_i64;
        let two_63 = 9_223_372_036_854_775_808.0_f64;
        let values = [
            Value::Int(0),
            Value::Int(7),
            Value::Int(-1),
            Value::Int(i64::MAX),
            Value::Int(i64::MIN),
            Value::Int(two_53 + 1),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(7.0),
            Value::Float(7.5),
            Value::Float(-1.0),
            Value::Float(two_53 as f64),
            Value::Float(two_63),
            Value::Float(-two_63),
            Value::Float(two_63 - 1024.0),
            Value::Float(1e300),
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Null,
            Value::Bool(true),
            Value::Str("7".into()),
            Value::Bytes(vec![7]),
            Value::List(vec![Value::Int(7)]),
            Value::List(vec![Value::List(Vec::new())]),
            Value::Map([("id".to_owned(), Value::Int(7))].into()),
        ];
        let ids = [
            0,
            1,
            7,
            two_53 as u64,
            two_53 as u64 + 1,
            i64::MAX as u64 - 1023,
            i64::MAX as u64,
            1 << 63,
            u64::MAX,
        ];
        for value in &values {
            let accepted: Vec<NodeId> = ids
                .into_iter()
                .filter(|&id| pred_eq(&Value::Int(id as i64), value) == Trilean::True)
                .map(NodeId)
                .collect();
            let named: Vec<NodeId> = node_id_equal_to(value).into_iter().collect();
            assert_eq!(named, accepted, "{value:?}");
        }
    }

    fn ints(items: impl IntoIterator<Item = u64>) -> Value {
        Value::List(items.into_iter().map(|i| Value::Int(i as i64)).collect())
    }

    fn written<'t>(items: &'t [Value]) -> IdCondition<'t> {
        IdCondition::AnyOf(Box::new(items.iter()))
    }

    #[test]
    fn a_lookup_binds_the_live_nodes_every_condition_allows_once_in_id_order() {
        let owned = temp_db("by-id");
        let db = owned.handle();
        let n = create_nodes(db, 10);
        db.delete_node(n[3]).expect("delete");
        let view = db.snapshot_read().expect("snapshot");
        let id = |k: usize| Value::Int(n[k].get() as i64);
        let float = |k: usize| Value::Float(n[k].get() as f64);

        let (seven, seven_float, null) = (id(7), float(7), Value::Null);
        let wrapped = Value::List(vec![id(7)]);
        let empty = Value::List(Vec::new());
        let mixed = Value::List(vec![
            id(9),
            id(2),
            float(7),
            id(2),
            Value::Str("x".into()),
            Value::Null,
            id(3),
            Value::Int(1_000),
            Value::Int(-1),
        ]);
        let items = [id(5), Value::List(vec![id(6)]), id(1), float(5)];
        let four = ints([1, 2, 5, 7].map(|k: usize| n[k].get()));
        let three = [id(7), id(5), id(9)];
        let other = [id(2)];

        // The conditions, the nodes bound and the ids looked up.
        type Case<'t> = (Vec<IdCondition<'t>>, Vec<usize>, u64);
        let cases: Vec<Case<'_>> = vec![
            (vec![IdCondition::Equals(&seven)], vec![7], 1),
            (vec![IdCondition::Equals(&seven_float)], vec![7], 1),
            (vec![IdCondition::Equals(&null)], vec![], 0),
            (vec![IdCondition::Equals(&wrapped)], vec![], 0),
            (vec![IdCondition::In(&mixed)], vec![2, 7, 9], 6),
            (vec![IdCondition::In(&null)], vec![], 0),
            (vec![IdCondition::In(&seven)], vec![], 0),
            (vec![IdCondition::In(&empty)], vec![], 0),
            (vec![written(&items)], vec![1, 5], 2),
            (vec![IdCondition::In(&four), written(&three)], vec![5, 7], 2),
            (
                vec![
                    written(&three),
                    IdCondition::In(&four),
                    IdCondition::Equals(&seven),
                ],
                vec![7],
                1,
            ),
            (vec![IdCondition::In(&four), written(&other)], vec![2], 1),
            (vec![written(&three), written(&other)], vec![], 0),
            (vec![], vec![], 0),
        ];
        let gov = MemoryGovernor::new(1 << 20);
        for (case, (conditions, nodes, looked_up)) in cases.into_iter().enumerate() {
            let profile = CollectProfile::new(1);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut seek = NodeByIdSeek::new(OpId(0), &view, db.database_id(), conditions, 0);
            let want: Vec<NodeId> = nodes.iter().map(|&k| n[k]).collect();
            assert_eq!(drain(&mut seek, &ctx), want, "case {case}");
            assert_eq!(profile.rows_for(OpId(0)), want.len() as u64, "case {case}");
            assert_eq!(profile.work_for(OpId(0)), looked_up, "case {case}");
            assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "case {case}");
            let mut frame = Frame::new(1, 0);
            assert!(matches!(seek.next(&mut frame, &ctx), Ok(false)), "fused");
        }
    }

    /// A written list of `len` items that all are `value`; `read` counts the items taken, and
    /// `at_item` runs as each is taken.
    fn counted<'t>(
        value: &'t Value,
        len: usize,
        read: &'t Cell<usize>,
        at_item: impl Fn(usize) + 't,
    ) -> IdCondition<'t> {
        IdCondition::AnyOf(Box::new((0..len).map(move |i| {
            read.set(read.get() + 1);
            at_item(i);
            value
        })))
    }

    #[test]
    fn a_list_is_read_and_charged_only_from_the_first_pull() {
        let owned = temp_db("by-id-lazy");
        let db = owned.handle();
        let n = create_nodes(db, 3);
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (value, read) = (Value::Int(n[1].get() as i64), Cell::new(0));
        let all = ints(n.iter().map(|id| id.get()));

        let conditions = vec![counted(&value, 100, &read, |_| {}), IdCondition::In(&all)];
        let mut seek = NodeByIdSeek::new(OpId(0), &view, db.database_id(), conditions, 0);
        assert_eq!((read.get(), gov.in_use_by(MemoryOwner::Query)), (0, 0));
        assert_eq!(profile.work_for(OpId(0)), 0);
        let mut frame = Frame::new(1, 0);
        assert!(matches!(seek.next(&mut frame, &ctx), Ok(true)));
        assert_eq!(read.get(), 100);
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            800,
            "only the first buffer is kept"
        );
        drop(seek);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    #[test]
    fn a_refused_list_is_not_read_and_nothing_is_looked_up() {
        let owned = temp_db("by-id-refused");
        let db = owned.handle();
        let view = db.snapshot_read().expect("snapshot");
        let value = Value::Int(1);
        // The first is too long for any buffer, so taking one before the charge would panic.
        for (cap, lens) in [(1 << 20, vec![1 << 60]), (64, vec![4, 100])] {
            let gov = MemoryGovernor::new(cap);
            let profile = CollectProfile::new(1);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let read = Cell::new(0);
            let conditions: Vec<_> = lens
                .iter()
                .map(|&len| counted(&value, len, &read, |_| {}))
                .collect();
            let mut seek = NodeByIdSeek::new(OpId(0), &view, db.database_id(), conditions, 0);
            let mut frame = Frame::new(1, 0);
            assert!(matches!(
                seek.next(&mut frame, &ctx),
                Err(TraverseError::Resource(limit)) if limit.owner == MemoryOwner::Query
            ));
            assert_eq!(read.get(), if lens.len() == 1 { 0 } else { 4 });
            assert_eq!(profile.work_for(OpId(0)), 0);
            assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
            assert!(matches!(seek.next(&mut frame, &ctx), Ok(false)));
        }
    }

    #[test]
    fn a_cancel_or_deadline_ends_a_long_list_and_a_long_run_of_misses() {
        let owned = temp_db("by-id-control");
        let db = owned.handle();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let value = Value::Int(1);
        let missing = ints(1_000..2_000);
        let _reset = ResetGuard::new();

        for by_deadline in [false, true] {
            // `in_list` stops the run at the tenth item read; otherwise at the fifth lookup.
            for in_list in [true, false] {
                set_deadline_forced(false);
                let token = CancellationToken::new();
                let profile = CollectProfile::new(1);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default())
                    .with_cancel(token.clone())
                    .with_deadline(Deadline::after(Duration::from_secs(3600)));
                let stop = move || {
                    if by_deadline {
                        set_deadline_forced(true);
                    } else {
                        token.cancel();
                    }
                };
                let read = Cell::new(0);
                let condition = if in_list {
                    let stop = stop.clone();
                    counted(&value, 10_000, &read, move |i| {
                        if i == 9 {
                            stop();
                        }
                    })
                } else {
                    let mut lookups = 0;
                    set_on_mutation(Some(Box::new(move || {
                        lookups += 1;
                        if lookups == 5 {
                            stop();
                        }
                    })));
                    IdCondition::In(&missing)
                };
                let mut seek =
                    NodeByIdSeek::new(OpId(0), &view, db.database_id(), vec![condition], 0);
                let mut frame = Frame::new(1, 0);
                let ended = seek.next(&mut frame, &ctx);
                set_on_mutation(None);
                if by_deadline {
                    assert!(matches!(ended, Err(TraverseError::DeadlineExceeded)));
                } else {
                    assert!(matches!(ended, Err(TraverseError::Cancelled)));
                }
                assert!(read.get() <= 1_025, "read {}", read.get());
                assert_eq!(profile.work_for(OpId(0)), if in_list { 0 } else { 4 });
                assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
                assert!(matches!(seek.next(&mut frame, &ctx), Ok(false)));
            }

            // Stopped at the end of a second list that leaves no id to look up.
            set_deadline_forced(false);
            let token = CancellationToken::new();
            let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default())
                .with_cancel(token.clone())
                .with_deadline(Deadline::after(Duration::from_secs(3600)));
            let read = Cell::new(0);
            let conditions = vec![
                IdCondition::Equals(&value),
                counted(&missing, 3, &read, move |i| match i {
                    2 if by_deadline => set_deadline_forced(true),
                    2 => token.cancel(),
                    _ => {}
                }),
            ];
            let mut seek = NodeByIdSeek::new(OpId(0), &view, db.database_id(), conditions, 0);
            let ended = seek.next(&mut Frame::new(1, 0), &ctx);
            if by_deadline {
                assert!(matches!(ended, Err(TraverseError::DeadlineExceeded)));
            } else {
                assert!(matches!(ended, Err(TraverseError::Cancelled)));
            }
        }
    }
}
