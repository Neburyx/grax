//! Grouping rows by the node their keys are read from, before any key is read. Four steps, with a
//! boundary between each so that rows can later be folded in parts:
//!
//! 1. [`Partials::fold`] folds a row into its node's partial group, kept in first-seen order.
//! 2. [`Accumulator::merge`] takes one partial fold into another.
//! 3. [`Aggregate::read_piece`] reads each node's keys once, in id order within a piece of the
//!    table; a large enough budget makes one piece of all of it.
//! 4. [`Aggregate::merge_partials`] puts the partial groups of equal keys together, in first-seen
//!    order, which keeps the groups, their order and their first-seen keys those of a fold by key.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::mem::size_of;

use grax_core::{DatabaseId, MemoryGovernor, MemoryOwner, NodeId, Reservation, Value};

use super::parts::{taking_in, GROUPS_PER_CHECK};
use super::{ranks_before, Accumulator, AggKind, Aggregate, Group, State};
use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::ExecCtx;
use crate::frame::{cell_bytes, Frame};
use crate::groupkey::GroupKey;
use crate::held::{Staged, UNCHARGED_BYTES};
use crate::order;
use crate::profile::ProfileSink;

/// The rows after which grouping by node is given up if nearly every one had a node of its own.
pub(super) const SAMPLE_ROWS: u64 = 16_384;
const MOST_NEW_PERCENT: u64 = 95;
/// The fewest nodes whose keys are read ahead together.
const FEWEST_AHEAD: usize = 1 << 16;
/// What one node's keys are taken to be charged, to size a piece by.
const KEYS_GUESS: usize = 64;

/// The nodes to read ahead where the table has `room`, which grows as groups leave it: as many
/// as it is likely to hold.
fn piece_nodes(room: usize) -> usize {
    #[cfg(test)]
    if let Some(nodes) = tests::PIECE.get() {
        return nodes;
    }
    (room / KEYS_GUESS).max(FEWEST_AHEAD)
}

/// Node ids are the engine's own, so they need no defence against chosen keys.
#[derive(Default)]
pub(super) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.write_u64(u64::from(*byte) ^ self.0);
        }
    }

    fn write_u64(&mut self, id: u64) {
        self.0 = id.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(26);
    }
}

/// One node's rows, folded. No node is the rows whose node is null.
struct Partial {
    node: Option<NodeId>,
    accs: Vec<Accumulator>,
    /// For each `min`/`max`, the row that set what it holds; empty if there is neither.
    since: Vec<u64>,
}

/// The partial groups of one run of rows, in first-seen order.
pub(super) struct Partials {
    index: HashMap<u64, usize, BuildHasherDefault<IdHasher>>,
    table: Vec<Partial>,
    charge: Reservation,
    /// The most the table takes: half of what was free, so that putting it into the groups by
    /// key, which are charged while it still is, has room.
    limit: usize,
    rows: u64,
    sample: u64,
}

impl Partials {
    pub(super) fn new(governor: &MemoryGovernor, sample: u64) -> Result<Self, TraverseError> {
        Ok(Self {
            index: HashMap::default(),
            table: Vec::new(),
            charge: governor.try_reserve(MemoryOwner::Query, 0)?,
            limit: governor.cap().saturating_sub(governor.in_use()) / 2,
            rows: 0,
            sample,
        })
    }

    /// The partial table of one part of the rows, which takes at most `limit` bytes and never
    /// gives up for grouping nothing.
    pub(super) fn part(governor: &MemoryGovernor, limit: usize) -> Result<Self, TraverseError> {
        Ok(Self {
            limit,
            ..Self::new(governor, u64::MAX)?
        })
    }

    pub(super) fn limit(&self) -> usize {
        self.limit
    }

    /// Takes in `other`, the fold of the rows that follow these: its new nodes go behind these,
    /// and what it counted as its rows counts on from these. `false` when the memory is refused.
    pub(super) fn absorb<P>(
        &mut self,
        mut other: Partials,
        db: DatabaseId,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<bool, TraverseError> {
        // Its pairs are charged in the entries that move over, as new ones here.
        drop(std::mem::take(&mut other.index));
        for (nth, mut partial) in other.table.into_iter().enumerate() {
            if nth % GROUPS_PER_CHECK == 0 {
                ctx.check_control()?;
            }
            for since in &mut partial.since {
                *since += self.rows;
            }
            let id = partial.node.map_or(u64::MAX, |node| node.0);
            let mut held = 0;
            for acc in &partial.accs {
                held += acc.held_bytes()?;
            }
            let Some(&at) = self.index.get(&id) else {
                // Handed over, not released and charged again: the threads are charging meanwhile.
                let bytes = entry_bytes(partial.accs.len()).saturating_add(held);
                if self.charge.bytes().saturating_add(bytes) > self.limit {
                    return Ok(false);
                }
                other.charge.hand_over(&mut self.charge, bytes);
                taking_in(ctx.governor);
                self.index.insert(id, self.table.len());
                self.table.push(partial);
                continue;
            };
            // The values' charge comes to this side; the rest goes with `other`.
            if held > 0 {
                other.charge.hand_over(&mut self.charge, held);
            }
            taking_in(ctx.governor);
            let mine = &mut self.table[at];
            for (i, (acc, theirs)) in mine.accs.iter_mut().zip(partial.accs).enumerate() {
                if acc.merge(theirs, false, db, &mut self.charge)? {
                    mine.since[i] = partial.since[i];
                }
            }
            // As `fold`, whose longer values count against the limit like new nodes.
            if self.charge.bytes() > self.limit {
                return Ok(false);
            }
        }
        self.rows += other.rows;
        Ok(true)
    }

    /// Folds one row's arguments, emptying `cells`. `false` when the memory is refused: nothing
    /// has then changed and `cells` still holds the row.
    pub(super) fn fold(
        &mut self,
        node: Option<NodeId>,
        cells: &mut Vec<EvalCell>,
        held: &mut Staged<'_>,
        kinds: impl Iterator<Item = AggKind> + Clone,
        db: DatabaseId,
    ) -> Result<bool, TraverseError> {
        let id = node.map_or(u64::MAX, |node| node.0);
        let found = self.index.get(&id).copied();
        let mut bytes = 0usize;
        let mut released = 0usize;
        let fresh = match found {
            Some(_) => None,
            None => {
                let accs: Vec<_> = kinds.clone().map(Accumulator::new).collect();
                let extremes = kinds
                    .clone()
                    .any(|k| matches!(k, AggKind::Min | AggKind::Max));
                let since = vec![0; if extremes { accs.len() } else { 0 }];
                bytes = entry_bytes(accs.len());
                Some(Partial { node, accs, since })
            }
        };
        let accs = match (&fresh, found) {
            (Some(partial), _) => &partial.accs,
            (None, at) => &self.table[at.unwrap_or_default()].accs,
        };
        for (acc, cell) in accs.iter().zip(cells.iter()) {
            if acc.stores(cell, db)? {
                let (added, old) = acc.store_delta(cell)?;
                bytes = bytes.saturating_add(added);
                released += old;
            }
        }
        if bytes > 0 && !self.grow(bytes, held) {
            return Ok(false);
        }
        let at = found.unwrap_or(self.table.len());
        if let Some(partial) = fresh {
            self.table.push(partial);
            self.index.insert(id, at);
        }
        let partial = &mut self.table[at];
        for (i, (acc, cell)) in partial.accs.iter_mut().zip(cells.drain(..)).enumerate() {
            let stores = acc.stores(&cell, db)?;
            if stores {
                if let Some(since) = partial.since.get_mut(i) {
                    *since = self.rows;
                }
            }
            acc.commit(cell, stores)?;
        }
        self.charge.shrink(released);
        self.rows += 1;
        Ok(true)
    }

    fn grow(&mut self, bytes: usize, held: &mut Staged<'_>) -> bool {
        self.charge.bytes().saturating_add(bytes) <= self.limit
            && held.keep(&mut self.charge, bytes).is_ok()
    }

    /// Whether, at the sample, the rows share too few nodes for this to be worth going on with.
    pub(super) fn groups_nothing(&self) -> bool {
        self.rows == self.sample && self.table.len() as u64 * 100 > self.rows * MOST_NEW_PERCENT
    }
}

/// The groups by key that partial groups are put into.
pub(super) struct ByKey<'a> {
    pub index: &'a mut HashMap<GroupKey, usize>,
    pub table: &'a mut Vec<Group>,
    pub reservation: &'a mut Reservation,
    /// The key whose value, when not `null`, is that of one node's group alone. Only where no
    /// row comes after, so that nothing looks for the group.
    pub unique_key: Option<usize>,
}

/// What a partial group of `aggs` aggregates costs, its place in the id order included.
fn entry_bytes(aggs: usize) -> usize {
    size_of::<Partial>()
        + size_of::<(u64, usize)>()
        + size_of::<usize>()
        + aggs * (size_of::<Accumulator>() + size_of::<u64>())
        + merge_bytes(aggs)
}

/// The part of [`entry_bytes`] that lasts until the merge ends: the node's place in the list of
/// keys and in the table of the rows that set each `min`/`max`.
fn merge_bytes(aggs: usize) -> usize {
    size_of::<Vec<EvalCell>>() + size_of::<Vec<u64>>() + aggs * size_of::<u64>()
}

fn keys_bytes(keys: &[EvalCell]) -> Result<usize, TraverseError> {
    keys.iter().try_fold(0usize, |bytes, cell| {
        Ok(bytes.saturating_add(size_of::<EvalCell>() + cell_bytes(cell, 0)?))
    })
}

impl Accumulator {
    /// What the values this one holds are charged.
    pub(super) fn held_bytes(&self) -> Result<usize, TraverseError> {
        Ok(match &self.state {
            State::Extreme(Some(cell)) => cell_bytes(cell, 0)?,
            State::Collect(items) => items.iter().try_fold(0usize, |bytes, item| {
                let item = cell_bytes(item, 0)? + size_of::<EvalCell>();
                Ok::<_, TraverseError>(bytes.saturating_add(item))
            })?,
            _ => 0,
        })
    }

    /// Takes in `other`, a fold of other rows of the same group, whose values `reservation` is
    /// charged for already: what the merge drops is released. `earlier` says that what `other`
    /// holds as its `min`/`max` arrived before what this one holds, which decides a tie as one fold
    /// over all the rows would. Returns whether this one now holds `other`'s.
    pub(super) fn merge(
        &mut self,
        other: Accumulator,
        earlier: bool,
        db: DatabaseId,
        reservation: &mut Reservation,
    ) -> Result<bool, TraverseError> {
        match (&mut self.state, other.state) {
            (State::Count(n), State::Count(more)) => {
                *n = n
                    .checked_add(more)
                    .ok_or(TraverseError::Arithmetic("count"))?;
            }
            (
                State::Sum {
                    int,
                    float,
                    saw_float,
                },
                State::Sum {
                    int: more_int,
                    float: more_float,
                    saw_float: more_saw,
                },
            ) => {
                *int = int.saturating_add(more_int);
                *float += more_float;
                *saw_float |= more_saw;
            }
            (
                State::Avg { sum, count },
                State::Avg {
                    sum: more_sum,
                    count: more,
                },
            ) => {
                *sum += more_sum;
                *count = count
                    .checked_add(more)
                    .ok_or(TraverseError::Arithmetic("avg"))?;
            }
            (State::Extreme(best), State::Extreme(Some(theirs))) => {
                let takes = match best {
                    None => true,
                    Some(mine) => {
                        let wanted = if self.kind == AggKind::Min {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        };
                        let ord = order::total_cmp(&theirs, mine, db)?;
                        ord == wanted
                            || (ord.is_eq()
                                && (ranks_before(&theirs, mine)
                                    || (earlier && !ranks_before(mine, &theirs))))
                    }
                };
                if takes {
                    if let Some(old) = best.replace(theirs) {
                        reservation.shrink(cell_bytes(&old, 0)?);
                    }
                } else {
                    reservation.shrink(cell_bytes(&theirs, 0)?);
                }
                return Ok(takes);
            }
            (State::Collect(items), State::Collect(more)) => items.extend(more),
            _ => {}
        }
        Ok(false)
    }
}

impl<P: ProfileSink> Aggregate<'_, P> {
    /// The keys of the rows of `node`, read through the slot the key columns take it from.
    fn keys_of(
        &self,
        slot: usize,
        node: Option<NodeId>,
        frame: &mut Frame,
        held: &mut Staged<'_>,
    ) -> Result<Vec<EvalCell>, TraverseError> {
        let cell = node.map_or(EvalCell::Value(Value::Null), EvalCell::NodeRef);
        frame.set_slot(slot, cell);
        self.keys(frame, held)
    }

    /// The keys of `piece`, in its order, read in node id order. Where the memory for one is
    /// refused, it and those after it in id order stay empty. Returns what was charged.
    fn read_piece(
        &self,
        slot: usize,
        piece: &[Partial],
        charge: &mut Reservation,
        limit: usize,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<(Vec<Vec<EvalCell>>, usize), TraverseError> {
        ctx.check_control()?;
        let mut by_id: Vec<usize> = (0..piece.len()).collect();
        by_id.sort_unstable_by_key(|&at| piece[at].node);
        let mut keys = vec![Vec::new(); piece.len()];
        let mut held = 0;
        for at in by_id {
            ctx.check_control()?;
            let mut row = Staged::new(ctx.governor, MemoryOwner::Query);
            let cells = match self.keys_of(slot, piece[at].node, frame, &mut row) {
                Err(TraverseError::Resource(_)) => break,
                cells => cells?,
            };
            let bytes = keys_bytes(&cells)?;
            if charge.bytes().saturating_add(bytes) > limit || row.keep(charge, bytes).is_err() {
                break;
            }
            held += bytes;
            keys[at] = cells;
        }
        Ok((keys, held))
    }

    /// Puts each partial group into the group of its keys, releasing its charge as it goes. The
    /// keys are read ahead a piece of the table at a time; one that was not is read as its turn
    /// comes.
    fn merge_partials(
        &self,
        slot: usize,
        partials: Partials,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
        by_key: ByKey<'_>,
    ) -> Result<(), TraverseError> {
        let ByKey {
            index,
            table,
            reservation,
            unique_key,
        } = by_key;
        let (mut charge, limit) = (partials.charge, partials.limit);
        // Nothing looks a node up from here on, and its pairs are released with the entries.
        drop(partials.index);
        let mut entries = partials.table.into_iter();
        // The keys read ahead, one for each of the next entries, and what they are charged.
        let (mut keys, mut held) = (Vec::new().into_iter(), 0);
        let mut ahead = true;
        // For each group, the row that set each of its `min`/`max` values.
        let mut since: Vec<Vec<u64>> = Vec::new();
        loop {
            ctx.check_control()?;
            if ahead && keys.len() == 0 {
                let piece = piece_nodes(limit.saturating_sub(charge.bytes()));
                let next = &entries.as_slice()[..entries.len().min(piece)];
                let (read, bytes) = self.read_piece(slot, next, &mut charge, limit, frame, ctx)?;
                (keys, held) = (read.into_iter(), bytes);
            }
            let Some(partial) = entries.next() else {
                return Ok(());
            };
            let mut cells: Vec<EvalCell> = keys.next().unwrap_or_default();
            let read_ahead = !cells.is_empty();
            let mut values = 0;
            for acc in &partial.accs {
                values += acc.held_bytes()?;
            }
            let mut bytes = entry_bytes(partial.accs.len()) - merge_bytes(partial.accs.len());
            // Keys read ahead are the row's from here. The charge of large ones goes with them;
            // small ones are released, as a row's are not charged, but the row still counts them.
            let (mut own, mut small) = (0, 0);
            if read_ahead {
                own = keys_bytes(&cells)?;
                held -= own;
            }
            if own <= UNCHARGED_BYTES {
                small = std::mem::take(&mut own);
                bytes += small;
            }
            charge.shrink(bytes);
            // A group refused while keys are held takes their room and is tried again.
            let group = loop {
                let mut row = Staged::new(ctx.governor, MemoryOwner::Query);
                if own > 0 {
                    row.take(&mut charge, std::mem::take(&mut own))?;
                }
                row.add(std::mem::take(&mut small))?;
                if cells.is_empty() {
                    match self.keys_of(slot, partial.node, frame, &mut row) {
                        Err(TraverseError::Resource(_)) if held > 0 => {
                            keys = Vec::new().into_iter();
                            charge.shrink(held);
                            (held, ahead) = (0, false);
                            continue;
                        }
                        read => cells = read?,
                    }
                }
                let alone = unique_key
                    .and_then(|key| cells.get(key))
                    .is_some_and(|cell| !matches!(cell, EvalCell::Value(Value::Null)));
                #[cfg(test)]
                tests::at_open(ctx.governor);
                let cells = std::mem::take(&mut cells);
                let opened = if alone {
                    self.push(cells, 0, Some(&mut row), table, reservation)
                } else {
                    self.open(cells, Some(&mut row), index, table, reservation)
                };
                match opened {
                    Err(TraverseError::Resource(_)) if held > 0 => {
                        keys = Vec::new().into_iter();
                        charge.shrink(held);
                        (held, ahead) = (0, false);
                    }
                    opened => {
                        #[cfg(any(test, feature = "control-test"))]
                        crate::control_test::count_group_opening(alone);
                        break opened?;
                    }
                }
            };
            // The values move over with their charge, so merging them needs no new room; only
            // opening the group did.
            charge.hand_over(reservation, values);
            if since.len() <= group {
                since.resize_with(group + 1, || vec![u64::MAX; partial.since.len()]);
            }
            for (i, other) in partial.accs.into_iter().enumerate() {
                let row = partial.since.get(i).copied().unwrap_or_default();
                let held = since[group].get(i).copied().unwrap_or_default();
                let acc = &mut table[group].accs[i];
                if acc.merge(other, row < held, self.db, reservation)? {
                    since[group][i] = row;
                }
            }
        }
    }

    /// Steps 3 and 4: the partial groups become the groups of a fold by key.
    pub(super) fn flush(
        &self,
        slot: usize,
        partials: Partials,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
        by_key: ByKey<'_>,
    ) -> Result<(), TraverseError> {
        let row_node = frame.get(slot).clone();
        self.merge_partials(slot, partials, frame, ctx, by_key)?;
        frame.set_slot(slot, row_node);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::mem::size_of;
    use std::rc::Rc;

    use grax_core::{
        CancellationToken, DatabaseId, MemoryGovernor, MemoryOwner, NodeId, Reservation, Value,
    };

    use super::{Aggregate, SAMPLE_ROWS};
    use crate::aggregate::{AggColumn, AggKind, Folded, GroupColumn, Parts};
    use crate::cell::EvalCell;
    use crate::control_test::take_group_openings;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::groupkey::KeyCell;
    use crate::held::Staged;
    use crate::profile::{NoProfile, ProfileSink};

    thread_local! {
        /// The nodes this thread's folds read ahead together, in place of what room allows.
        pub(super) static PIECE: Cell<Option<usize>> = const { Cell::new(None) };
    }

    thread_local! {
        /// The bytes to be left free when this thread next opens a group.
        static LEFT_AT_OPEN: Cell<Option<usize>> = const { Cell::new(None) };
        static TAKEN: RefCell<Option<Reservation>> = const { RefCell::new(None) };
    }

    /// Another statement taking room just before a group is opened.
    pub(super) fn at_open(governor: &MemoryGovernor) {
        if let Some(left) = LEFT_AT_OPEN.take() {
            let take = governor.cap() - governor.in_use() - left;
            let taken = governor.try_reserve(MemoryOwner::Query, take).unwrap();
            TAKEN.set(Some(taken));
        }
    }

    /// `run` with keys read ahead `nodes` at a time.
    fn in_pieces<T>(nodes: usize, run: impl FnOnce() -> T) -> T {
        PIECE.set(Some(nodes));
        let out = run();
        PIECE.set(None);
        out
    }

    type Row = (Option<u64>, EvalCell);

    struct Rows<'r>(std::slice::Iter<'r, Row>);

    impl<P: ProfileSink> Operator<P> for Rows<'_> {
        fn next(&mut self, frame: &mut Frame, _: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            let Some((node, value)) = self.0.next() else {
                return Ok(false);
            };
            let node = node.map_or(EvalCell::Value(Value::Null), |n| {
                EvalCell::NodeRef(NodeId(n))
            });
            frame.set_slot(0, node);
            frame.set_slot(1, value.clone());
            Ok(true)
        }
    }

    const EVERY: [AggKind; 7] = [
        AggKind::CountStar,
        AggKind::Count,
        AggKind::Sum,
        AggKind::Avg,
        AggKind::Min,
        AggKind::Max,
        AggKind::Collect,
    ];

    /// The groups of `rows`, keyed by their node's number modulo 5, under `kinds`.
    fn groups(
        rows: &[Row],
        kinds: &[AggKind],
        by_node: Option<u64>,
        cap: usize,
    ) -> Result<Vec<String>, TraverseError> {
        run(rows, kinds, by_node, cap, Watch::default())
    }

    /// What a test sees of a run, or does to it.
    #[derive(Default)]
    struct Watch {
        /// Set when the rows go over to folding by key.
        told: Rc<Cell<bool>>,
        /// Cancelled by the first key read.
        cancel: Option<CancellationToken>,
        /// Fold the rows before this one and those from it on apart, then take the one in.
        split: Option<usize>,
        /// The second part's table may take this much; the parts give up if that is refused.
        part_limit: Option<usize>,
        /// Set when they did.
        declined: Rc<Cell<bool>>,
        /// What befalls the statement between folding the second part and taking it in.
        then: Then,
        /// Two keys in place of one: the node's number, `null` from node 30 on, and its number
        /// modulo 3. With `true`, the first is said to be unique.
        two_keys: Option<bool>,
        /// Nodes from this id on have a key of their own, this long; those below share one.
        long_keys: Option<(u64, usize)>,
        /// The long keys are lists of integers, not strings.
        listed: bool,
        /// What is charged when the first group comes out.
        charged: Rc<Cell<usize>>,
        /// The nodes whose first key was read, in that order.
        read: Rc<RefCell<Vec<u64>>>,
    }

    #[derive(Clone, Copy, Default, PartialEq)]
    enum Then {
        #[default]
        Nothing,
        /// Nothing is left of the governor.
        Full,
        Cancelled,
    }

    /// Folds `rows` in two parts, as the threads of a split fold do.
    struct Halves<'r> {
        rows: &'r [Row],
        at: usize,
        part_limit: Option<usize>,
        declined: Rc<Cell<bool>>,
        then: Then,
    }

    impl Parts<NoProfile> for Halves<'_> {
        fn fold(
            &mut self,
            aggregate: &Aggregate<'_, NoProfile>,
            ctx: &ExecCtx<'_, NoProfile>,
        ) -> Result<Option<Folded>, TraverseError> {
            let (before, after) = self.rows.split_at(self.at);
            let mut frame = Frame::new(16, 0);
            let first = aggregate.start_fold(ctx.governor)?;
            let mut first = aggregate
                .fold(first, &mut Rows(before.iter()), &mut frame, ctx)?
                .expect("the first fold");
            let limit = self.part_limit.unwrap_or(first.limit());
            let by_node = first.by_node().then_some(limit);
            let second = aggregate.start_part(ctx.governor, by_node)?;
            let Some(second) = aggregate.fold(second, &mut Rows(after.iter()), &mut frame, ctx)?
            else {
                self.declined.set(true);
                return Ok(None);
            };
            let free = ctx.governor.cap() - ctx.governor.in_use();
            let _rest = (self.then == Then::Full)
                .then(|| ctx.governor.try_reserve(MemoryOwner::Query, free))
                .transpose()?;
            let token = CancellationToken::new();
            let ctx = ExecCtx::new(&NoProfile, ctx.governor, Caps::default());
            let ctx = ctx.with_cancel(token.clone());
            if self.then == Then::Cancelled {
                token.cancel();
            }
            assert!(aggregate.absorb(&mut first, second, &ctx)?);
            Ok(Some(first))
        }
    }

    fn run(
        rows: &[Row],
        kinds: &[AggKind],
        by_node: Option<u64>,
        cap: usize,
        watch: Watch,
    ) -> Result<Vec<String>, TraverseError> {
        let cancel = watch.cancel.clone();
        let read = Rc::clone(&watch.read);
        let (long, listed) = (watch.long_keys, watch.listed);
        let key = GroupColumn {
            key: Box::new(move |frame: &Frame| {
                if let Some(cancel) = &cancel {
                    cancel.cancel();
                }
                if let EvalCell::NodeRef(id) = frame.get(0) {
                    read.borrow_mut().push(id.0);
                }
                Ok(match frame.get(0) {
                    EvalCell::NodeRef(id) => match long {
                        Some((from, len)) if id.0 >= from && listed => {
                            let items = vec![Value::Int(id.0 as i64); len];
                            EvalCell::Value(Value::List(items))
                        }
                        Some((from, len)) if id.0 >= from => {
                            // Longer than a format width goes.
                            let id = id.0.to_string();
                            let zeros = "0".repeat(len.saturating_sub(id.len()));
                            EvalCell::Value(Value::Str(zeros + &id))
                        }
                        Some(_) => EvalCell::Value(Value::Int(0)),
                        None => EvalCell::Value(Value::Int((id.0 % 5) as i64)),
                    },
                    _ => EvalCell::Value(Value::Null),
                })
            }),
            out_slot: 2,
        };
        let two_keys = watch.two_keys;
        let keys = match two_keys {
            None => vec![key],
            Some(_) => {
                let number = |of: fn(u64) -> Option<u64>, out_slot| GroupColumn {
                    key: Box::new(move |frame: &Frame| {
                        let n = match frame.get(0) {
                            EvalCell::NodeRef(id) => of(id.0),
                            _ => None,
                        };
                        let value = n.map_or(Value::Null, |n| Value::Int(n as i64));
                        Ok(EvalCell::Value(value))
                    }),
                    out_slot,
                };
                vec![
                    number(|n| (n < 30).then_some(n), 2),
                    number(|n| Some(n % 3), 3),
                ]
            }
        };
        let width = keys.len();
        let aggs = kinds
            .iter()
            .enumerate()
            .map(|(i, &kind)| AggColumn {
                kind,
                arg: (kind != AggKind::CountStar).then(|| {
                    Box::new(|frame: &Frame| Ok(frame.get(1).clone()))
                        as crate::pipe::ProjectFn<'static>
                }),
                out_slot: 2 + width + i,
            })
            .collect();
        let input = Box::new(Rows(rows.iter()));
        let mut op: Aggregate<'_, NoProfile> =
            Aggregate::new(OpId(0), input, keys, aggs, DatabaseId(0));
        if two_keys == Some(true) {
            op = op.with_unique_key(0);
        }
        if let Some(sample) = by_node {
            op = op.grouping_by_node(0).telling_when_by_key(watch.told);
            op.sample = sample;
        }
        if let Some(at) = watch.split {
            op = op.folding_in_parts(Box::new(Halves {
                rows,
                at,
                part_limit: watch.part_limit,
                declined: watch.declined,
                then: watch.then,
            }));
        }
        let governor = MemoryGovernor::new(cap);
        let profile = NoProfile;
        let mut ctx = ExecCtx::new(&profile, &governor, Caps::default());
        if let Some(cancel) = watch.cancel {
            ctx = ctx.with_cancel(cancel);
        }
        let mut frame = Frame::new(2 + width + kinds.len(), 0);
        let mut out = Vec::new();
        let result = loop {
            match op.next(&mut frame, &ctx) {
                Ok(true) => {
                    if out.is_empty() {
                        watch.charged.set(governor.in_use());
                    }
                    out.push(format!(
                        "{:?}",
                        (2..2 + width + kinds.len())
                            .map(|slot| frame.get(slot))
                            .collect::<Vec<_>>()
                    ));
                }
                Ok(false) => break Ok(out),
                Err(error) => break Err(error),
            }
        };
        drop(op);
        TAKEN.take();
        assert_eq!(governor.in_use(), 0);
        result
    }

    /// Rows over 40 nodes and the null node, each node met many times and out of id order, with
    /// values that tie without being the same.
    fn rows() -> Vec<Row> {
        let list = |x: Value| EvalCell::List(vec![EvalCell::Value(x)]);
        let values = [
            EvalCell::Value(Value::Int(1)),
            EvalCell::Value(Value::Float(1.0)),
            EvalCell::Value(Value::Float(0.5)),
            EvalCell::Value(Value::Float(-0.0)),
            EvalCell::Value(Value::Int(0)),
            EvalCell::Value(Value::Null),
            EvalCell::Value(Value::Str("a".into())),
            list(Value::Int(1)),
            list(Value::Float(1.0)),
            EvalCell::Value(Value::Int(7)),
        ];
        (0..600usize)
            .map(|i| {
                let node = (i % 41 != 3).then_some((i * 17 % 40) as u64);
                (node, values[(i * 7 + i / 11) % values.len()].clone())
            })
            .collect()
    }

    /// `collect` takes its items node by node, so it is compared only where no row moves.
    fn ordered(kinds: &[AggKind]) -> Vec<AggKind> {
        kinds
            .iter()
            .copied()
            .filter(|k| *k != AggKind::Collect)
            .collect()
    }

    #[test]
    fn folding_by_node_gives_the_groups_of_folding_by_key() {
        let rows = rows();
        for skip in [0, 1, 7, 8, 9, 400] {
            let rows = &rows[skip..];
            let kinds = ordered(&EVERY);
            let by_key = groups(rows, &kinds, None, 1 << 24).unwrap();
            let by_node = groups(rows, &kinds, Some(SAMPLE_ROWS), 1 << 24).unwrap();
            assert_eq!(by_node, by_key);
            for kind in kinds {
                let by_key = groups(rows, &[kind], None, 1 << 24).unwrap();
                let by_node = groups(rows, &[kind], Some(SAMPLE_ROWS), 1 << 24).unwrap();
                assert_eq!(by_node, by_key, "{kind:?}");
            }
        }
        assert!(groups(&[], &EVERY, Some(SAMPLE_ROWS), 1 << 24)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn keys_read_in_pieces_give_the_same_groups() {
        let rows = rows();
        let kinds = ordered(&EVERY);
        let by_key = groups(&rows, &kinds, None, 1 << 24).unwrap();
        // 41 nodes, the null node included.
        for nodes in [0, 1, 7, 8, 40, 41] {
            let found = in_pieces(nodes, || groups(&rows, &kinds, Some(SAMPLE_ROWS), 1 << 24));
            assert_eq!(found.unwrap(), by_key, "{nodes}");
            let parts = in_pieces(nodes, || split(&rows, &kinds, Some(SAMPLE_ROWS), 300));
            assert_eq!(parts, by_key, "{nodes}");
            let watch = Watch {
                cancel: Some(CancellationToken::new()),
                ..Watch::default()
            };
            let cancelled = in_pieces(nodes, || {
                run(&rows, &kinds, Some(SAMPLE_ROWS), 1 << 24, watch)
            });
            assert!(
                matches!(cancelled, Err(TraverseError::Cancelled)),
                "{nodes}"
            );
        }
    }

    #[test]
    fn a_piece_is_read_in_node_id_order_before_the_next() {
        // Nodes first seen from the highest id down.
        let rows: Vec<Row> = (0..10)
            .rev()
            .map(|n| (Some(n), EvalCell::Value(Value::Int(1))))
            .collect();
        let read = Rc::new(RefCell::new(Vec::new()));
        let watch = Watch {
            read: Rc::clone(&read),
            ..Watch::default()
        };
        in_pieces(4, || {
            run(&rows, &[AggKind::Sum], Some(SAMPLE_ROWS), 1 << 24, watch).unwrap()
        });
        assert_eq!(*read.borrow(), [6, 7, 8, 9, 2, 3, 4, 5, 0, 1]);
    }

    /// Nodes `from` 1000 on, then those below it, each met twice.
    fn long_then_short(long: u64, short: u64) -> Vec<Row> {
        let nodes = (1000..1000 + long).chain(0..short);
        nodes
            .clone()
            .chain(nodes)
            .map(|n| (Some(n), EvalCell::Value(Value::Int(1))))
            .collect()
    }

    /// `rows` summed by node with long keys, at `cap`, reading ahead `ahead` nodes at a time.
    fn long_keys(
        rows: &[Row],
        (len, listed): (usize, bool),
        cap: usize,
        ahead: usize,
        read: &Rc<RefCell<Vec<u64>>>,
    ) -> Result<Vec<String>, TraverseError> {
        let watch = Watch {
            long_keys: Some((1000, len)),
            listed,
            read: Rc::clone(read),
            ..Watch::default()
        };
        in_pieces(ahead, || {
            run(rows, &[AggKind::Sum], Some(SAMPLE_ROWS), cap, watch)
        })
    }

    #[test]
    fn reading_keys_ahead_refuses_no_statement_that_fits_without() {
        // The nodes seen first need a large group each, a list taking more as a key than as a
        // value; those after them, read ahead before them by id, share one.
        let read = Rc::default();
        for (long, short, key) in [(10, 200, (10_000, false)), (1, 600, (5_000, true))] {
            let rows = long_then_short(long, short);
            let mut fitted = 0;
            for cap in (60_000..600_000).step_by(1499) {
                let Ok(without) = long_keys(&rows, key, cap, 0, &read) else {
                    continue;
                };
                fitted += 1;
                for ahead in [8, 1000] {
                    let found = long_keys(&rows, key, cap, ahead, &read);
                    assert_eq!(found.unwrap(), without, "cap {cap}, {ahead}, {key:?}");
                }
            }
            assert!(fitted > 0);
        }
    }

    #[test]
    fn room_taken_by_another_is_made_up_from_the_keys_read_ahead() {
        let rows = long_then_short(1, 200);
        let read = Rc::default();
        let expected = long_keys(&rows, (2_000, false), 1 << 20, 0, &read).unwrap();
        LEFT_AT_OPEN.set(Some(100));
        let found = long_keys(&rows, (2_000, false), 1 << 20, 1000, &read);
        assert_eq!(found.unwrap(), expected);
    }

    #[test]
    fn a_large_key_that_fits_costs_no_second_read_of_the_others() {
        let rows = long_then_short(1, 50);
        let read = Rc::default();
        long_keys(&rows, (60_000, false), 170_000, 1000, &read).unwrap();
        assert_eq!(read.borrow().len(), 51);
    }

    #[test]
    fn merged_groups_are_charged_what_folding_by_key_charges() {
        let rows = rows();
        let charged = |by_node: Option<u64>, kinds: &[AggKind], ahead| {
            let watch = Watch::default();
            let charged = Rc::clone(&watch.charged);
            in_pieces(ahead, || {
                run(&rows, kinds, by_node, 1 << 24, watch).unwrap()
            });
            charged.get()
        };
        let kinds = ordered(&EVERY);
        let by_key = charged(None, &kinds, 0);
        for ahead in [0, 8, 41] {
            assert_eq!(charged(Some(SAMPLE_ROWS), &kinds, ahead), by_key, "{ahead}");
        }
    }

    #[test]
    fn taking_a_part_in_charges_no_value_twice_and_can_be_cancelled() {
        let rows = rows();
        for (by_node, kinds) in [(None, EVERY.to_vec()), (Some(SAMPLE_ROWS), ordered(&EVERY))] {
            let taken = |then| {
                let watch = Watch {
                    split: Some(300),
                    then,
                    ..Watch::default()
                };
                run(&rows, &kinds, by_node, 1 << 24, watch)
            };
            let whole = groups(&rows, &kinds, by_node, 1 << 24).unwrap();
            assert_eq!(taken(Then::Full).unwrap(), whole);
            let cancelled = taken(Then::Cancelled);
            assert!(matches!(cancelled, Err(TraverseError::Cancelled)));
        }
    }

    #[test]
    fn a_part_refused_its_table_leaves_the_fold_to_the_operator() {
        let rows = rows();
        let kinds = ordered(&EVERY);
        let whole = groups(&rows, &kinds, Some(SAMPLE_ROWS), 1 << 24).unwrap();
        let watch = Watch {
            split: Some(300),
            part_limit: Some(0),
            ..Watch::default()
        };
        let declined = watch.declined.clone();
        let found = run(&rows, &kinds, Some(SAMPLE_ROWS), 1 << 24, watch).unwrap();
        assert!(declined.get());
        assert_eq!(found, whole);
    }

    #[test]
    fn a_unique_key_gives_the_same_groups_without_looking_for_them() {
        let rows = rows();
        let kinds = ordered(&EVERY);
        let two = |unique, by_node| {
            let watch = Watch {
                two_keys: Some(unique),
                ..Watch::default()
            };
            run(&rows, &kinds, by_node, 1 << 24, watch).unwrap()
        };
        let by_key = two(false, None);
        // Nodes 0 to 29 alone, and one group each for the three remainders and the null node.
        assert_eq!(by_key.len(), 34);
        for sample in [1, 64, SAMPLE_ROWS] {
            assert_eq!(two(true, Some(sample)), by_key, "sample {sample}");
        }
        take_group_openings();
        two(true, Some(SAMPLE_ROWS));
        // Thirty nodes have the unique key; the ten others and the null node are looked for.
        assert_eq!(take_group_openings(), (30, 11));
        two(false, Some(SAMPLE_ROWS));
        assert_eq!(take_group_openings(), (0, 41));
    }

    #[test]
    fn collect_merges_to_the_same_items_node_by_node() {
        let rows: Vec<Row> = (0..30)
            .map(|i| (Some(i / 3), EvalCell::Value(Value::Int(i as i64))))
            .collect();
        let by_key = groups(&rows, &[AggKind::Collect], None, 1 << 24).unwrap();
        let by_node = groups(&rows, &[AggKind::Collect], Some(SAMPLE_ROWS), 1 << 24).unwrap();
        assert_eq!(by_node, by_key);
    }

    #[test]
    fn rows_that_share_no_node_are_folded_by_key_after_the_sample() {
        let mut rows = rows();
        for (i, row) in rows.iter_mut().enumerate().take(100) {
            row.0 = Some(i as u64);
        }
        let kinds = ordered(&EVERY);
        let by_key = groups(&rows, &kinds, None, 1 << 24).unwrap();
        for sample in [1, 2, 64, 600, 601] {
            assert_eq!(
                groups(&rows, &kinds, Some(sample), 1 << 24).unwrap(),
                by_key
            );
            let count = groups(&rows, &[], Some(sample), 1 << 24).unwrap();
            assert_eq!(count, groups(&rows, &[], None, 1 << 24).unwrap());
        }
    }

    #[test]
    fn the_sample_gives_up_only_where_nearly_every_row_has_its_own_node() {
        let gave_up = |nodes: u64, sample: u64| {
            let rows: Vec<Row> = (0..200)
                .map(|i| (Some(i % nodes), EvalCell::Value(Value::Int(1))))
                .collect();
            let watch = Watch::default();
            let told = Rc::clone(&watch.told);
            run(&rows, &[AggKind::Sum], Some(sample), 1 << 24, watch).unwrap();
            told.get()
        };
        assert!(gave_up(200, 100));
        assert!(gave_up(96, 100));
        assert!(!gave_up(95, 100));
        assert!(!gave_up(200, 201));
    }

    #[test]
    fn a_cancel_while_the_keys_are_read_ends_the_statement() {
        let watch = Watch {
            cancel: Some(CancellationToken::new()),
            ..Watch::default()
        };
        let result = run(
            &rows(),
            &[AggKind::Count],
            Some(SAMPLE_ROWS),
            1 << 24,
            watch,
        );
        assert!(matches!(result, Err(TraverseError::Cancelled)));
    }

    /// The groups of `rows` folded in two parts, split before row `at`.
    fn split(rows: &[Row], kinds: &[AggKind], by_node: Option<u64>, at: usize) -> Vec<String> {
        let watch = Watch {
            split: Some(at),
            ..Watch::default()
        };
        run(rows, kinds, by_node, 1 << 24, watch).unwrap()
    }

    #[test]
    fn two_parts_taken_together_give_the_groups_of_one_fold() {
        let rows = rows();
        let rows = &rows[..90];
        // `collect` lists its items in row order, which only a fold by key keeps.
        let by_key = groups(rows, &EVERY, None, 1 << 24).unwrap();
        let by_node = ordered(&EVERY);
        let without_collect = groups(rows, &by_node, None, 1 << 24).unwrap();
        for at in 0..=rows.len() {
            assert_eq!(split(rows, &EVERY, None, at), by_key, "by key at {at}");
            let parts = split(rows, &by_node, Some(SAMPLE_ROWS), at);
            assert_eq!(parts, without_collect, "by node at {at}");
            // The first part gives grouping by node up, so the second folds by key.
            let parts = split(rows, &by_node, Some(1), at);
            assert_eq!(parts, without_collect, "given up at {at}");
        }
    }

    #[test]
    fn a_refused_partial_table_gives_way_to_folding_by_key() {
        let rows = rows();
        let kinds = ordered(&EVERY);
        let expected = groups(&rows, &kinds, None, 1 << 24).unwrap();
        let (mut both, mut only_key, mut only_node) = (0, 0, 0);
        let mut worst = 0;
        for cap in (500..40_000).step_by(97) {
            let by_key = groups(&rows, &kinds, None, cap);
            match (groups(&rows, &kinds, Some(SAMPLE_ROWS), cap), by_key) {
                (Ok(got), by_key) => {
                    assert_eq!(got, expected, "cap {cap}");
                    if by_key.is_ok() {
                        both += 1;
                    } else {
                        only_node += 1;
                    }
                }
                (Err(_), Ok(_)) => {
                    only_key += 1;
                    worst = cap;
                }
                (Err(_), Err(_)) => {}
            }
        }
        // Folding by node first refuses nothing that folding by key answers.
        assert!(
            both > 300 && only_key == 0,
            "both {both} only_key {only_key} only_node {only_node} worst {worst}"
        );
    }

    #[test]
    fn a_longer_extreme_of_a_known_node_counts_against_the_limit() {
        let governor = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());
        let db = DatabaseId(0);
        let part = |name: &str, limit| {
            let mut part = super::Partials::part(&governor, limit).unwrap();
            let mut cells = vec![EvalCell::Value(Value::Str(name.into()))];
            let kinds = [AggKind::Max].into_iter();
            let mut none = Staged::new(&governor, MemoryOwner::Query);
            let fitted = part.fold(Some(NodeId(1)), &mut cells, &mut none, kinds, db);
            assert!(fitted.unwrap());
            part
        };
        let mut mine = part("a", 4_000);
        assert!(mine.absorb(part("b", 4_000), db, &ctx).unwrap());
        let long = part(&"c".repeat(3_900), 8_000);
        assert!(!mine.absorb(long, db, &ctx).unwrap());
    }

    #[test]
    fn each_argument_is_charged_before_the_next_is_evaluated() {
        const LONG: usize = 70 << 10;
        let governor = MemoryGovernor::new(1 << 22);
        let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());
        let text = |c: &str| EvalCell::Value(Value::Str(c.repeat(LONG)));
        // The second row's value is the lower one, which `max` drops.
        let rows = [(Some(1), text("b")), (Some(1), text("a"))];
        let seen = RefCell::new(Vec::new());
        let sampled = || AggColumn {
            kind: AggKind::Max,
            arg: Some(Box::new(|frame: &Frame| {
                seen.borrow_mut().push(governor.in_use());
                Ok(frame.get(1).clone())
            })),
            out_slot: 3,
        };
        let key = GroupColumn {
            key: Box::new(|frame: &Frame| Ok(frame.get(0).clone())),
            out_slot: 2,
        };
        let input = Box::new(Rows(rows.iter()));
        let aggs = vec![sampled(), sampled()];
        let db = DatabaseId(0);
        let mut op = Aggregate::new(OpId(1), input, vec![key], aggs, db).grouping_by_node(0);
        let mut frame = Frame::new(4, 0);
        assert!(Operator::<NoProfile>::next(&mut op, &mut frame, &ctx).unwrap());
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
        drop(op);
        assert_eq!(governor.in_use(), 0);
    }

    #[test]
    fn a_long_key_read_ahead_stays_charged_until_its_group_takes_it() {
        const LONG: usize = 70 << 10;
        // Free as the group opens: the copy that looks it up and the group's own few bytes, and
        // not the key a second time.
        LEFT_AT_OPEN.set(Some(LONG + 2_000));
        let rows = [(Some(1), EvalCell::Value(Value::Int(1)))];
        let watch = Watch {
            long_keys: Some((0, LONG)),
            ..Watch::default()
        };
        let got = run(
            &rows,
            &[AggKind::CountStar],
            Some(SAMPLE_ROWS),
            1 << 22,
            watch,
        );
        assert_eq!(got.expect("the group opens").len(), 1);
    }

    #[test]
    fn a_key_read_ahead_counts_with_the_copy_that_looks_it_up() {
        // Neither is charged by itself; the two are.
        const LONG: usize = 40 << 10;
        LEFT_AT_OPEN.set(Some(LONG + 2_000));
        let rows = [(Some(1), EvalCell::Value(Value::Int(1)))];
        let watch = Watch {
            long_keys: Some((0, LONG)),
            ..Watch::default()
        };
        let got = run(
            &rows,
            &[AggKind::CountStar],
            Some(SAMPLE_ROWS),
            1 << 22,
            watch,
        );
        let both = size_of::<EvalCell>() + size_of::<KeyCell>() + 2 * LONG;
        assert!(
            matches!(&got, Err(TraverseError::Resource(limit)) if limit.requested == both),
            "{got:?}"
        );
    }
}
