//! `ORDER BY`: a breaker that buffers its whole input and emits it in the total order of its keys.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::mem::size_of;
use std::slice;

use grax_core::{DatabaseId, MemoryOwner, Reservation, ResultCell, RowBatch};

use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{cell_size, Frame, FrameSnapshot};
use crate::held::Staged;
use crate::order::into_order_key;
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// One ordering key: `key`'s value per row, in ascending order unless `descending`. `NULL` is the
/// global maximum, so it comes last ascending and first descending.
pub struct SortColumn<'t> {
    pub key: ProjectFn<'t>,
    pub descending: bool,
}

/// One buffered row: its converted keys, its frame and the bytes charged for it.
struct Entry {
    keys: Vec<ResultCell>,
    snapshot: FrameSnapshot,
    bytes: usize,
    /// The part of `bytes` that `keys` holds, released as the row leaves.
    key_bytes: usize,
}

/// Emits its input's rows ordered by the `SortColumn` keys: all of them, or with
/// [`Sort::keeping`] only the first so many, holding no more than twice that, or that and
/// 16 rows where 16 is more than the count.
///
/// Keys compare under the total order of `resultcell-semantics.md` §3 (the order `min`/`max` use),
/// lexicographically across the columns, each in its own direction. The sort is stable: rows with
/// equal keys keep their arrival order in either direction. The whole input is drained on the first
/// `next` and then dropped; each key is converted once, as its row is buffered, so a key nested
/// past `MAX_RESULT_NESTING_DEPTH` fails the drain. Each emitted row is its input row's frame as
/// buffered (slots, trail and scope base).
///
/// Each row is charged to `MemoryOwner::Query` before it is buffered. Its keys are released as it
/// is emitted, the rest at the pull after; the pull that finds no more rows clears the frame's
/// slots before releasing the last. The sort's scratch space is charged, as an upper bound, while
/// the sort runs. The drain
/// checks cancel and deadline before every input pull, the first included. Any error releases the
/// input and the buffer, and every later `next` returns `Ok(false)`.
pub struct Sort<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    columns: Vec<SortColumn<'t>>,
    db: DatabaseId,
    pending: VecDeque<Entry>,
    /// The rows wanted, from the start of the order.
    keep: usize,
    reservation: Option<Reservation>,
    /// The bytes still charged for the row in the frame.
    emitted: usize,
}

impl<'t, P> Sort<'t, P> {
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        columns: Vec<SortColumn<'t>>,
        db: DatabaseId,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            columns,
            db,
            pending: VecDeque::new(),
            keep: usize::MAX,
            reservation: None,
            emitted: 0,
        }
    }

    /// Emit only the first `rows` of the order: what a `LIMIT` over the sort can take.
    pub fn keeping(mut self, rows: u64) -> Self {
        self.keep = usize::try_from(rows).unwrap_or(usize::MAX);
        self
    }
}

/// The fewest rows gathered past those kept before the buffer is cut again.
const LEAST_SLACK: usize = 16;

impl<P: ProfileSink> Sort<'_, P> {
    /// Per row: control is checked before the pull; each key is evaluated and converted (the depth
    /// check) before the next, a large one charged as it goes; the keys and the frame are measured,
    /// the bytes reserved, and only then the frame snapshotted and buffered.
    fn drain(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::Query, 0)?;
        let mut buffered: Vec<Entry> = Vec::new();
        let full = self.keep.saturating_add(self.keep.max(LEAST_SLACK));
        // Once the buffer has been cut, its row at `keep - 1` is the one to beat.
        let mut cut = false;
        loop {
            ctx.check_control()?;
            if !input.next(frame, ctx)? {
                break;
            }
            // Each key is charged as it is made, also for a row that is then dropped.
            let mut held = Staged::new(ctx.governor, MemoryOwner::Query);
            held.add(self.columns.len() * size_of::<ResultCell>())?;
            let keys = self
                .columns
                .iter()
                .map(|col| {
                    let cell = (col.key)(&*frame)?;
                    held.add(cell_size(&cell))?;
                    into_order_key(cell, self.db, &mut held)
                })
                .collect::<Result<Vec<_>, TraverseError>>()?;
            // A later row loses a tie, so it has to come strictly before.
            let beaten = cut
                && self
                    .keep
                    .checked_sub(1)
                    .is_none_or(|last| compare(&self.columns, &keys, &buffered[last].keys).is_ge());
            if beaten {
                continue;
            }
            admit(frame, keys, held, &mut reservation, &mut buffered)?;
            if buffered.len() >= full {
                self.order(&mut buffered, &mut reservation)?;
                cut = true;
            }
        }
        drop(input);
        self.order(&mut buffered, &mut reservation)?;
        self.pending = buffered.into();
        self.reservation = Some(reservation);
        Ok(())
    }

    /// Sorts the buffer and releases the rows past those kept.
    fn order(
        &self,
        buffered: &mut Vec<Entry>,
        reservation: &mut Reservation,
    ) -> Result<(), TraverseError> {
        // The stable sort's scratch is charged, as an upper bound, for the span of the sort. On the
        // pinned 1.100.1 toolchain driftsort allocates `max(max(n - n / 2, min(n, 8 MB /
        // size_of::<Entry>())), 48)` entries (`core/src/slice/sort/stable/mod.rs:114-117`; the 48
        // is `SMALL_SORT_GENERAL_SCRATCH_LEN`, `shared/smallsort.rs:188`), and none for n <= 20.
        let scratch = buffered.len().max(48).saturating_mul(size_of::<Entry>());
        reservation.try_grow(scratch)?;
        buffered.sort_by(|a, b| compare(&self.columns, &a.keys, &b.keys));
        reservation.shrink(scratch);
        let dropped = buffered.iter().skip(self.keep).map(|entry| entry.bytes);
        reservation.shrink(dropped.sum());
        buffered.truncate(self.keep);
        Ok(())
    }

    fn advance(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.drain(frame, ctx)?;
        let Some(entry) = self.pending.pop_front() else {
            return Ok(false);
        };
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(self.emitted);
        }
        frame.restore(entry.snapshot);
        // The keys are dropped with the entry, so only the row stays charged.
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(entry.key_bytes);
        }
        self.emitted = entry.bytes.saturating_sub(entry.key_bytes);
        ctx.profile().record_row(self.id);
        Ok(true)
    }

    /// Releases the input's cursors, the buffer and its charge, and fuses the operator.
    fn finish(&mut self) {
        self.input = None;
        self.pending = VecDeque::new();
        self.reservation = None;
    }
}

/// Buffers `frame` with its converted `keys`, reserving the row's bytes before the snapshot is taken.
fn admit(
    frame: &Frame,
    keys: Vec<ResultCell>,
    mut held: Staged<'_>,
    reservation: &mut Reservation,
    buffered: &mut Vec<Entry>,
) -> Result<(), TraverseError> {
    let key_bytes = RowBatch::accounted_bytes_for(slice::from_ref(&keys))
        .saturating_sub(size_of::<Vec<ResultCell>>());
    let bytes = frame
        .measured_bytes()?
        .saturating_add(key_bytes)
        .saturating_add(size_of::<Entry>());
    held.keep(reservation, bytes)?;
    buffered.push(Entry {
        keys,
        snapshot: frame.snapshot(),
        bytes,
        key_bytes,
    });
    Ok(())
}

/// The first key that differs decides, in its column's direction; equal keys tie, so the stable
/// sort keeps the arrival order.
fn compare(columns: &[SortColumn<'_>], a: &[ResultCell], b: &[ResultCell]) -> Ordering {
    for ((col, x), y) in columns.iter().zip(a).zip(b) {
        let ord = x.total_cmp(y);
        let ord = if col.descending { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

impl<P: ProfileSink> Operator<P> for Sort<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let result = self.advance(frame, ctx);
        if matches!(result, Ok(false)) && self.reservation.is_some() {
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
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use grax_core::{
        CancellationToken, DatabaseId, EdgeId, MemoryGovernor, MemoryOwner, NodeId, ResultCell,
        Value,
    };
    use grax_storage::SnapshotRead;

    use super::{admit, Entry, Sort, SortColumn};
    use crate::cell::EvalCell;
    use crate::cursor::live_cursors;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::{Frame, TrailEdge};
    use crate::held::Staged;
    use crate::order::tests::{depth_shapes, is_depth_cap};
    use crate::pipe::ProjectFn;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::{
        assert_err, assert_fused, assert_panicked_with, boom, governed, over_nodes, refused,
        stopped, Probe, Probed, Trip, BASE,
    };

    const SORT: OpId = OpId(1);
    const DB: DatabaseId = DatabaseId(0);

    fn int(x: i64) -> EvalCell {
        EvalCell::Value(Value::Int(x))
    }
    fn flt(x: f64) -> EvalCell {
        EvalCell::Value(Value::Float(x))
    }
    fn s(x: &str) -> EvalCell {
        EvalCell::Value(Value::Str(x.into()))
    }
    fn null() -> EvalCell {
        EvalCell::Value(Value::Null)
    }
    fn node(id: u64) -> EvalCell {
        EvalCell::NodeRef(NodeId(id))
    }
    fn path(nodes: &[u64], edge: u64) -> EvalCell {
        EvalCell::PathRef {
            nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
            edges: vec![EdgeId(edge)],
        }
    }
    fn stored(xs: &[i64]) -> EvalCell {
        EvalCell::Value(Value::List(xs.iter().map(|&x| Value::Int(x)).collect()))
    }

    /// Writes each row's cells into slots `0..`; with `trails`, row `k` also replaces the previous
    /// row's edges with its own `k + 1` and sets the scope base to `k`. Counts its pulls; `_alive`
    /// witnesses its drop.
    struct Scripted {
        rows: VecDeque<Vec<EvalCell>>,
        trails: bool,
        k: usize,
        pulls: Rc<Cell<usize>>,
        _alive: Rc<()>,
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
            for (slot, cell) in row.into_iter().enumerate() {
                frame.set_slot(slot, cell);
            }
            if self.trails {
                for _ in 0..self.k {
                    frame.pop_edge();
                }
                for e in 0..=self.k {
                    frame.push_edge(EdgeId((self.k * 10 + e) as u64), 0);
                }
                frame.set_scope_base(self.k);
            }
            self.k += 1;
            Ok(true)
        }
    }

    /// The sort, its input's pull count and its input's drop witness (count 1 once dropped).
    type Sorted = (Sort<'static, CollectProfile>, Rc<Cell<usize>>, Rc<()>);

    fn sort_of(
        rows: Vec<Vec<EvalCell>>,
        trails: bool,
        columns: Vec<SortColumn<'static>>,
    ) -> Sorted {
        let pulls = Rc::new(Cell::new(0));
        let alive = Rc::new(());
        let src = Scripted {
            rows: rows.into(),
            trails,
            k: 0,
            pulls: Rc::clone(&pulls),
            _alive: Rc::clone(&alive),
        };
        (Sort::new(SORT, Box::new(src), columns, DB), pulls, alive)
    }

    fn slot(i: usize) -> ProjectFn<'static> {
        Box::new(move |frame| Ok(frame.get(i).clone()))
    }

    fn by(i: usize, descending: bool) -> SortColumn<'static> {
        SortColumn {
            key: slot(i),
            descending,
        }
    }

    fn column(cells: &[EvalCell]) -> Vec<Vec<EvalCell>> {
        cells.iter().map(|c| vec![c.clone()]).collect()
    }

    /// Slot `out` of each emitted row, as Debug text, until the end.
    fn emitted(
        op: &mut Sort<'_, CollectProfile>,
        ctx: &ExecCtx<'_, CollectProfile>,
        out: usize,
    ) -> Vec<String> {
        let mut frame = Frame::new(4, 16);
        let mut rows = Vec::new();
        while op.next(&mut frame, ctx).expect("pull") {
            rows.push(format!("{:?}", frame.get(out)));
        }
        rows
    }

    fn texts<'a>(cells: impl IntoIterator<Item = &'a EvalCell>) -> Vec<String> {
        cells.into_iter().map(|c| format!("{c:?}")).collect()
    }

    fn picked(cells: &[EvalCell], order: &[usize]) -> Vec<String> {
        texts(order.iter().map(|&i| &cells[i]))
    }

    fn markers(order: &[i64]) -> Vec<String> {
        texts(&order.iter().map(|&i| int(i)).collect::<Vec<_>>())
    }

    #[test]
    fn one_key_follows_the_total_order_both_ways() {
        let cells = [
            null(),
            s("b"),
            int(3),
            EvalCell::Empty,
            flt(f64::NAN),
            EvalCell::Value(Value::Bool(true)),
            node(2),
            int(-1),
            EvalCell::EdgeRef(EdgeId(1)),
            stored(&[1]),
            flt(2.5),
            s("a"),
            node(1),
            path(&[1, 2], 1),
        ];
        let ascending = [5, 7, 10, 2, 4, 11, 1, 9, 12, 6, 8, 13, 0, 3];
        let descending = [0, 3, 13, 8, 6, 12, 9, 1, 11, 4, 2, 10, 7, 5];
        for (descend, order) in [(false, ascending), (true, descending)] {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, _, _) = sort_of(column(&cells), false, vec![by(0, descend)]);
            assert_eq!(emitted(&mut op, &ctx, 0), picked(&cells, &order));
            assert_eq!(profile.rows_for(SORT), cells.len() as u64);
            assert_eq!(profile.work_for(SORT), 0);
            assert_eq!(gov.in_use(), 0);
        }
    }

    #[test]
    fn entities_order_by_id_and_paths_by_structure() {
        let cells = [
            node(3),
            path(&[2], 1),
            node(1),
            path(&[1, 3], 1),
            path(&[1, 2], 9),
            node(2),
            path(&[1, 2], 1),
        ];
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut op, _, _) = sort_of(column(&cells), false, vec![by(0, false)]);
        let order = [2, 5, 0, 6, 4, 3, 1];
        assert_eq!(emitted(&mut op, &ctx, 0), picked(&cells, &order));
    }

    #[test]
    fn a_kept_count_gives_the_start_of_the_full_order() {
        let keys = [null(), int(2), flt(f64::NAN), int(1), flt(2.0), s("a")];
        let rows: Vec<Vec<EvalCell>> = (0..200)
            .map(|i| {
                vec![
                    keys[i * 7 % 6].clone(),
                    keys[i * 5 / 3 % 6].clone(),
                    int(i as i64),
                ]
            })
            .collect();
        let run = |keep: Option<u64>, descending: bool, cap: usize| {
            let gov = MemoryGovernor::new(cap);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let columns = vec![by(0, descending), by(1, !descending)];
            let (mut op, _, _) = sort_of(rows.clone(), false, columns);
            if let Some(keep) = keep {
                op = op.keeping(keep);
            }
            let out = emitted(&mut op, &ctx, 2);
            assert_eq!(gov.in_use(), 0);
            (out, gov.peak())
        };
        for descending in [false, true] {
            let (all, whole) = run(None, descending, 1 << 20);
            for keep in [0, 1, 3, 17, 100, 199, 200, 201, u64::MAX] {
                let (kept, _) = run(Some(keep), descending, 1 << 20);
                let wanted = usize::try_from(keep).unwrap().min(all.len());
                assert_eq!(kept, all[..wanted], "{keep} {descending}");
            }
            // Few rows kept, little memory held.
            let (kept, peak) = run(Some(3), descending, whole / 4);
            assert_eq!(kept, all[..3]);
            assert!(peak < whole / 4);
        }
    }

    #[test]
    fn several_keys_order_lexicographically_per_column() {
        // (a, b, c, marker): ties on (a, b) are r2/r4 and r1/r5, and `c` reverses both.
        let rows: Vec<Vec<EvalCell>> = [
            (1, 1, 9),
            (2, 1, 5),
            (1, 2, 7),
            (2, 2, 3),
            (1, 2, 1),
            (2, 1, 0),
        ]
        .iter()
        .enumerate()
        .map(|(i, &(a, b, c))| vec![int(a), int(b), int(c), int(i as i64)])
        .collect();
        let cases: [(Vec<SortColumn<'static>>, [i64; 6]); 3] = [
            (vec![by(0, false), by(1, true)], [2, 4, 0, 3, 1, 5]),
            (vec![by(0, true), by(1, false)], [1, 5, 3, 0, 2, 4]),
            (
                vec![by(0, false), by(1, true), by(2, false)],
                [4, 2, 0, 3, 5, 1],
            ),
        ];
        for (columns, order) in cases {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, _, _) = sort_of(rows.clone(), false, columns);
            assert_eq!(emitted(&mut op, &ctx, 3), markers(&order));
        }
    }

    #[test]
    fn equal_keys_keep_arrival_order_both_ways() {
        // 96 numeric keys in three classes (`k` and `k.0` alternate, so `1 ≡ 1.0` ties), then equal
        // stored and runtime lists, which sort above every number.
        let class = |i: i64| if i < 96 { i % 3 } else { 3 };
        let rows: Vec<Vec<EvalCell>> = (0..104)
            .map(|i| {
                let key = match (i < 96, i % 2 == 0) {
                    (true, true) => int(class(i)),
                    (true, false) => flt(class(i) as f64),
                    (false, true) => stored(&[7]),
                    (false, false) => EvalCell::List(vec![int(7)]),
                };
                vec![key, int(i)]
            })
            .collect();
        for descend in [false, true] {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, _, _) = sort_of(rows.clone(), false, vec![by(0, descend)]);
            let mut order: Vec<i64> = (0..104).collect();
            order.sort_by_key(|&i| if descend { -class(i) } else { class(i) });
            assert_eq!(
                emitted(&mut op, &ctx, 1),
                markers(&order),
                "descending: {descend}"
            );
        }
    }

    #[test]
    fn the_sequence_does_not_depend_on_arrival_order() {
        let cells = [int(5), s("x"), node(4), flt(-0.5), stored(&[2]), null()];
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut sequences = Vec::new();
        for order in [[0, 1, 2, 3, 4, 5], [5, 3, 1, 4, 0, 2]] {
            let rows = order.iter().map(|&i| vec![cells[i].clone()]).collect();
            let (mut op, _, _) = sort_of(rows, false, vec![by(0, true)]);
            sequences.push(emitted(&mut op, &ctx, 0));
        }
        assert_eq!(sequences[0], picked(&cells, &[5, 2, 4, 1, 0, 3]));
        assert_eq!(sequences[0], sequences[1]);
    }

    #[test]
    fn a_too_deep_key_fails_the_drain_before_any_row() {
        for levels in [65, 64] {
            for deep in depth_shapes(levels) {
                let gov = MemoryGovernor::new(1 << 20);
                let profile = CollectProfile::new(2);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default());
                // The key of the second row is `deep`; the frame itself stays shallow.
                let key: ProjectFn<'static> = Box::new(move |frame| {
                    Ok(match frame.get(0) {
                        EvalCell::Value(Value::Int(1)) => deep.clone(),
                        other => other.clone(),
                    })
                });
                let columns = vec![SortColumn {
                    key,
                    descending: false,
                }];
                let (mut op, pulls, _) = sort_of(column(&[int(0), int(1), int(2)]), false, columns);
                let mut frame = Frame::new(1, 0);
                let first = op.next(&mut frame, &ctx);
                if levels == 65 {
                    assert!(is_depth_cap(&first), "{first:?}");
                    assert_eq!(pulls.get(), 2, "the drain stops at the deep key");
                    assert_eq!(profile.rows_for(SORT), 0);
                } else {
                    assert!(first.expect("64 levels are ordered"));
                    assert_eq!(emitted(&mut op, &ctx, 0).len(), 2);
                }
                assert_eq!(gov.in_use(), 0);
            }
        }
    }

    #[test]
    fn each_row_replays_its_buffered_frame() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = (0..4).map(|k| vec![int(k), s(&format!("m{k}"))]).collect();
        let (mut op, pulls, alive) = sort_of(rows, true, vec![by(0, true)]);
        let mut frame = Frame::new(2, 8);
        for k in (0..4usize).rev() {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(pulls.get(), 5, "drained before the first row");
            assert_eq!(
                Rc::strong_count(&alive),
                1,
                "the input is dropped before the first row"
            );
            let marker = format!("m{k}");
            assert_eq!(
                texts([frame.get(0), frame.get(1)]),
                texts(&[int(k as i64), s(&marker)])
            );
            let trail: Vec<EdgeId> = (0..=k).map(|e| EdgeId((k * 10 + e) as u64)).collect();
            assert_eq!(frame.trail(), trail.as_slice());
            assert_eq!(frame.scope_base(), k);
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
    }

    #[test]
    fn an_empty_input_emits_nothing() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut op, pulls, alive) = sort_of(Vec::new(), false, vec![by(0, false)]);
        let mut frame = Frame::new(1, 0);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(pulls.get(), 1);
        assert_eq!(Rc::strong_count(&alive), 1, "the input is dropped");
        assert!(!op.next(&mut frame, &ctx).expect("still the end"));
        assert_eq!(pulls.get(), 1);
        assert_eq!(gov.in_use(), 0);
        assert_eq!(profile.rows_for(SORT), 0);
    }

    /// Three rows of two slots (a string and an entity key) with trails, sorted by both slots, and
    /// the bytes each is charged in arrival order: the entry, two slots and two keys, the key text
    /// twice (slot and key), the path's ids twice, and its `k + 1` trail edges.
    fn charged_rows() -> (Vec<Vec<EvalCell>>, [usize; 3], [usize; 3]) {
        let rows = vec![
            vec![s("ccc"), node(1)],
            vec![s("a"), node(2)],
            vec![s("bb"), path(&[1, 2], 5)],
        ];
        let path_ids = 2 * size_of::<NodeId>() + size_of::<EdgeId>();
        let row = |k: usize, text: &str, path: usize| {
            size_of::<Entry>()
                + 2 * size_of::<EvalCell>()
                + 2 * size_of::<ResultCell>()
                + 2 * text.len()
                + 2 * path
                + (k + 1) * size_of::<TrailEdge>()
        };
        // What of a row's charge is its two keys, which go as it leaves.
        let keys = |text: &str, path: usize| 2 * size_of::<ResultCell>() + text.len() + path;
        (
            rows,
            [row(0, "ccc", 0), row(1, "a", 0), row(2, "bb", path_ids)],
            [keys("ccc", 0), keys("a", 0), keys("bb", path_ids)],
        )
    }

    #[test]
    fn the_charge_covers_the_buffer() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (rows, [r0, r1, r2], [k0, k1, k2]) = charged_rows();
        let (mut op, _, _) = sort_of(rows, true, vec![by(0, false), by(1, false)]);
        let mut frame = Frame::new(2, 8);
        // Emitted "a" (r1), "bb" (r2), "ccc" (r0); a row's keys are released as it leaves, the rest
        // of it at the next pull.
        for left in [r0 + r1 + r2 - k1, r2 + r0 - k2, r0 - k0] {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(gov.in_use_by(MemoryOwner::Query), left);
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert_eq!(profile.rows_for(SORT), 3);
        assert_eq!(profile.work_for(SORT), 0);
    }

    #[test]
    fn the_sort_scratch_is_charged_while_it_sorts() {
        // At the peak the buffer and the scratch bound (`n.max(48)` entries) are held together: a
        // cap of exactly that admits the sort, one byte less refuses the scratch after every row
        // fitted. Three rows pin the 48 floor; 97 one-slot integer rows (no trail) pin the `n` term.
        let (three, [r0, r1, r2], [_, k1, _]) = charged_rows();
        let int_row = size_of::<Entry>() + size_of::<EvalCell>() + size_of::<ResultCell>();
        let ints: Vec<_> = (0..97).map(|x| vec![int(x)]).collect();
        let cases = [
            (three, true, r0 + r1 + r2, k1, 48),
            (ints, false, 97 * int_row, size_of::<ResultCell>(), 97),
        ];
        for (rows, trails, held, first_keys, entries) in cases {
            let scratch = entries * size_of::<Entry>();
            let peak = held + scratch;
            let (n, width) = (rows.len(), rows[0].len());
            for cap in [peak, peak - 1] {
                let gov = MemoryGovernor::new(cap);
                let profile = CollectProfile::new(2);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default());
                let columns = (0..width).map(|i| by(i, false)).collect();
                let (mut op, pulls, _) = sort_of(rows.clone(), trails, columns);
                let mut frame = Frame::new(width, 8);
                match op.next(&mut frame, &ctx) {
                    Ok(true) if cap == peak => {
                        let held_after = gov.in_use_by(MemoryOwner::Query);
                        assert_eq!(held_after, held - first_keys, "scratch released");
                    }
                    Err(TraverseError::Resource(limit)) if cap < peak => {
                        assert_eq!(limit.owner, MemoryOwner::Query);
                        assert_eq!(limit.requested, scratch);
                        assert_eq!(pulls.get(), n + 1, "refused after the drain, at the sort");
                        assert_eq!(gov.in_use(), 0);
                    }
                    other => panic!("n {n}, cap {cap} of peak {peak}: {other:?}"),
                }
            }
        }
    }

    fn probed(
        rows: Vec<Vec<EvalCell>>,
        trip: Trip,
        columns: Vec<SortColumn<'static>>,
    ) -> (Sort<'static, CollectProfile>, Rc<Probed>) {
        let (src, seen) = Probe::new(rows, trip);
        (Sort::new(SORT, Box::new(src), columns, DB), seen)
    }

    /// A one-slot row holding `text`, with no key: the entry, the slot and the text.
    fn bare(text: &str) -> usize {
        size_of::<Entry>() + size_of::<EvalCell>() + text.len()
    }

    /// The same row keyed on its slot: the converted key and its text too.
    fn keyed(text: &str) -> usize {
        bare(text) + size_of::<ResultCell>() + text.len()
    }

    const TEXTS: [&str; 3] = ["ccc", "a", "bb"];

    fn texts_rows() -> Vec<Vec<EvalCell>> {
        TEXTS.iter().map(|t| vec![s(t)]).collect()
    }

    #[test]
    fn the_charge_is_exact_mid_drain_and_released_per_row() {
        // One ascending key emits "a", "bb", "ccc"; no column keeps the arrival order and charges
        // no key.
        for (with_key, order) in [(true, [1, 2, 0]), (false, [0, 1, 2])] {
            let columns = if with_key {
                vec![by(0, false)]
            } else {
                Vec::new()
            };
            let row: fn(&str) -> usize = if with_key { keyed } else { bare };
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, seen) = probed(texts_rows(), Trip::Never, columns);
            let mut frame = Frame::new(1, 0);
            let mut held = BASE;
            let mut expected = vec![held];
            for text in TEXTS {
                held += row(text);
                expected.push(held);
            }
            let mut out = Vec::new();
            while op.next(&mut frame, &ctx).expect("row") {
                if out.is_empty() {
                    assert_eq!(*seen.charged.borrow(), expected, "sampled at each pull");
                } else {
                    held -= row(TEXTS[order[out.len() - 1]]);
                }
                let keys = row(TEXTS[order[out.len()]]) - bare(TEXTS[order[out.len()]]);
                assert_eq!(gov.in_use(), held - keys, "released at the next pull");
                out.push(format!("{:?}", frame.get(0)));
            }
            assert_eq!(out, picked(&TEXTS.map(s), &order));
            assert_eq!(gov.in_use(), BASE);
        }
    }

    #[test]
    fn every_error_fuses_and_releases() {
        let [r0, r1, r2] = TEXTS.map(keyed);
        let scratch = 48 * size_of::<Entry>();
        let full = BASE + r0 + r1 + r2 + scratch;
        let mixed = |second: EvalCell| vec![vec![s("a")], vec![second], vec![s("c")]];
        let boom_key = || SortColumn {
            key: boom(0),
            descending: false,
        };
        // (rows, trip, column, cap, pulls, error)
        let cases = [
            (
                texts_rows(),
                Trip::Fail(3),
                by(0, false),
                1 << 20,
                3,
                TraverseError::Dangling("test"),
            ),
            (
                mixed(s("boom")),
                Trip::Never,
                boom_key(),
                1 << 20,
                2,
                TraverseError::Dangling("boom"),
            ),
            (
                mixed(depth_shapes(65)[0].clone()),
                Trip::Never,
                by(0, false),
                1 << 20,
                2,
                TraverseError::Cap("max_result_nesting_depth"),
            ),
            (
                texts_rows(),
                Trip::Never,
                by(0, false),
                BASE + r0 - 1,
                1,
                refused(r0, BASE + r0 - 1),
            ),
            (
                texts_rows(),
                Trip::Never,
                by(0, false),
                BASE + r0 + r1 - 1,
                2,
                refused(r1, BASE + r0 + r1 - 1),
            ),
            (
                texts_rows(),
                Trip::Never,
                by(0, false),
                full - 1,
                4,
                refused(scratch, full - 1),
            ),
        ];
        for (rows, trip, column, cap, pulls, want) in cases {
            let (gov, _held) = governed(cap);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, seen) = probed(rows, trip, vec![column]);
            let mut frame = Frame::new(1, 0);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(seen.pulls.get(), pulls, "{want:?}");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
            assert_eq!(profile.rows_for(SORT), 0);
        }
    }

    #[test]
    fn a_refused_row_is_not_buffered() {
        // The R1-3 analogue: the row is reserved before it is snapshotted and buffered.
        let mut frame = Frame::new(1, 0);
        frame.set_slot(0, s("a"));
        let keys = vec![ResultCell::Value(Value::Str("a".into()))];
        let mut buffered = Vec::new();
        let gov = MemoryGovernor::new(keyed("a") - 1);
        let mut refusing = gov.try_reserve(MemoryOwner::Query, 0).expect("reserve");
        let held = Staged::new(&gov, MemoryOwner::Query);
        let got = admit(&frame, keys.clone(), held, &mut refusing, &mut buffered);
        assert_err(&got, &refused(keyed("a"), keyed("a") - 1));
        assert!(buffered.is_empty(), "nothing buffered");
        let gov = MemoryGovernor::new(keyed("a"));
        let mut admitting = gov.try_reserve(MemoryOwner::Query, 0).expect("reserve");
        let held = Staged::new(&gov, MemoryOwner::Query);
        admit(&frame, keys, held, &mut admitting, &mut buffered).expect("admitted");
        assert_eq!(buffered.len(), 1);
        assert_eq!((buffered[0].bytes, gov.in_use()), (keyed("a"), keyed("a")));
    }

    #[test]
    fn control_is_checked_before_every_pull() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(1, 0);
        for (ctx, want) in stopped(&profile, &gov) {
            let (mut op, seen) = probed(texts_rows(), Trip::Never, vec![by(0, false)]);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(seen.pulls.get(), 0, "not pulled");
            assert_fused(&mut op, &mut frame, &ctx, &seen);
        }
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let trip = Trip::Cancel(2, token);
        let (mut op, seen) = probed(texts_rows(), trip, vec![by(0, false)]);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        assert_eq!(seen.pulls.get(), 2, "seen before the third pull");
        assert_fused(&mut op, &mut frame, &ctx, &seen);
    }

    #[test]
    fn an_unwind_or_a_drop_releases_the_charge() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);

        let (mut op, seen) = probed(texts_rows(), Trip::Panic(3), vec![by(0, false)]);
        let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
        assert!(unwound.is_err(), "the panic propagates");
        assert!(
            seen.charged.borrow()[2] > BASE,
            "two rows held when it unwound"
        );
        assert_eq!(gov.in_use(), BASE, "released by the unwind");
        drop(op);
        assert_eq!(gov.in_use(), BASE);

        let (mut op, _) = probed(texts_rows(), Trip::Never, vec![by(0, false)]);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        assert!(gov.in_use() > BASE, "two rows are still held");
        drop(op);
        assert_eq!(gov.in_use(), BASE, "released on a drop mid-emission");
    }

    /// Reads slot 0, failing (or panicking) on the second row with the scan's cursor open below.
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

    fn sort_scan<'t>(view: &'t SnapshotRead, key: ProjectFn<'t>) -> Sort<'t, CollectProfile> {
        let scan = AllNodesScan::new(OpId(0), view, 0);
        let column = SortColumn {
            key,
            descending: true,
        };
        Sort::new(SORT, Box::new(scan), vec![column], DB)
    }

    #[test]
    fn a_real_scan_releases_its_cursor_on_every_exit() {
        over_nodes("sort-cursors", 3, |view| {
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut frame = Frame::new(1, 0);
            let released = || (live_cursors(), gov.in_use());

            let mut op = sort_scan(view, slot(0));
            assert!(op.next(&mut frame, &ctx).expect("first row"));
            assert_eq!(
                live_cursors(),
                0,
                "the scan is dropped before the first row"
            );
            drop(op);
            assert_eq!(released(), (0, BASE));

            let mut op = sort_scan(view, second_fails(false));
            assert_err(&op.next(&mut frame, &ctx), &TraverseError::Dangling("key"));
            assert_eq!(released(), (0, BASE));
            assert!(!op.next(&mut frame, &ctx).expect("fused"));

            let mut op = sort_scan(view, second_fails(true));
            let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
            assert_panicked_with(unwound, "the key panics on the second row");
            assert_eq!(released(), (0, BASE));
            drop(op);
            assert_eq!(released(), (0, BASE));
        });
    }

    #[test]
    fn an_emitted_row_stays_charged_until_the_next_pull() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let held = || gov.in_use_by(MemoryOwner::Query);
        let big = |n| EvalCell::List(vec![int(1); n]);
        let (mut op, _, _) = sort_of(vec![vec![big(1000)], vec![big(500)]], false, Vec::new());
        let mut frame = Frame::new(1, 0);

        assert!(op.next(&mut frame, &ctx).expect("first"));
        let first = frame.measured_bytes().expect("measure") + size_of::<Entry>();
        let both = held();
        assert!(op.next(&mut frame, &ctx).expect("second"));
        let second = frame.measured_bytes().expect("measure") + size_of::<Entry>();
        assert_eq!(both, first + second, "the emitted row is still charged");
        assert_eq!(held(), second, "the first row left at this pull");

        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!(matches!(frame.get(0), EvalCell::Empty));
        frame.set_slot(0, node(7));
        for _ in 0..2 {
            assert!(!op.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(7))));
        }
    }

    #[test]
    fn the_keys_of_an_emitted_row_are_not_charged() {
        let gov = MemoryGovernor::new(1 << 24);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let big = "k".repeat(100_000);
        let (mut op, _, _) = sort_of(vec![vec![s(&big)]], false, vec![by(0, false)]);
        let mut frame = Frame::new(1, 0);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            frame.measured_bytes().expect("measure") + size_of::<Entry>(),
            "the converted key was dropped as the row left"
        );
    }

    #[test]
    fn each_key_is_charged_before_the_next_is_evaluated() {
        const LONG: usize = 70 << 10;
        const ITEMS: usize = 3_000;
        // A string moves into its key; a list is made again, and only the new one stays counted.
        let text = s(&"k".repeat(LONG));
        let list = EvalCell::List(vec![int(1); ITEMS]);
        let listed = ITEMS * size_of::<ResultCell>();
        for (cell, least, rows) in [(text, LONG, 20), (list, listed, 1)] {
            let gov = MemoryGovernor::new(1 << 23);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let seen = std::cell::RefCell::new(Vec::new());
            let sampled = |from: usize| SortColumn {
                key: Box::new({
                    let (seen, gov) = (&seen, &gov);
                    move |frame: &Frame| {
                        seen.borrow_mut().push(gov.in_use());
                        Ok(frame.get(from).clone())
                    }
                }),
                descending: false,
            };
            let src = Scripted {
                rows: vec![vec![cell, int(1)]; rows].into(),
                trails: false,
                k: 0,
                pulls: Rc::new(Cell::new(0)),
                _alive: Rc::new(()),
            };
            let columns = vec![sampled(0), sampled(1)];
            // With 20 rows and one kept, the last ones lose to it and are dropped.
            let mut op = Sort::new(SORT, Box::new(src), columns, DB).keeping(1);
            let mut frame = Frame::new(4, 16);
            assert!(Operator::<CollectProfile>::next(&mut op, &mut frame, &ctx).expect("row"));
            let seen = seen.borrow();
            assert_eq!(seen.len(), 2 * rows);
            for row in seen.chunks(2) {
                // The places of both keys, and the first key.
                let held = 2 * size_of::<ResultCell>() + least;
                assert_eq!(row[1] - row[0], held, "{seen:?}");
            }
        }
    }
}
