//! The nodes of a label for a scan operator. A scan starts on the label index. Where the records of
//! the scanned nodes are read and the label fills its range of ids, it goes on through the node
//! records in one pass: one iterator step for a node instead of one in the label index and one for
//! the record. The record it read is kept for the property reads that follow.
//!
//! A scan that took the pass and runs to its end compares the nodes it gave with the label's stored
//! count. That reports a label entry without its record only for the part read from the records:
//! the nodes given from the label index before and after the pass are not looked up, and a scan
//! that stops early compares nothing.
//!
//! A scan of one range of ids takes the pass where one scan of the whole label would, and adds
//! what it gives to a [`RangeTally`], so that whoever cuts the label into ranges can make the
//! comparison over all of them.

use std::cell::Cell;
use std::ops::RangeInclusive;

use grax_core::{LabelId, MemoryGovernor, Reservation};

use crate::{
    decode_node_entry,
    kv::{
        codec::LogicalValue,
        family::CfId,
        traversal::{
            OwnedTraversal, SnapshotTraversal, TraversalBound, TraversalBounds, TraversalEntry,
        },
    },
    record, reserve_cursor, snapshot_label_cursor, LabelCursor, SnapshotLease, SnapshotRead,
    StorageError, NEIGHBOR_CURSOR_BYTES,
};

/// The scan turns to the records once this many of its nodes have had their record read.
const READS: u32 = 16;
/// The nodes scanned during which those reads are looked for.
const WATCHED: u64 = 256;
/// After this many records of other nodes in a row the pass asks the label index where to go on, so
/// that one node is never more than this far from the next: a statement is cancelled between nodes.
const GAP: u32 = 1024;
/// The label index serves the rest of a scan once the pass has met this many records too long to be
/// kept, and they are a quarter of the nodes given: each would be read a second time.
const LONG: u64 = 16;
/// The share of the ids from its first node to its last that a label must fill, in percent, for
/// the pass over all their records to be taken. Measured on records of nine properties spread
/// evenly: the pass was no slower down to a tenth, and longer records make stepping dearer.
const MIN_PERCENT: u64 = 25;
/// Below this many nodes the pass saves less than finding its end costs, which counts where a
/// statement opens the same scan many times.
const MIN_NODES: u64 = 1024;

type NodeRecords = <SnapshotLease as SnapshotTraversal>::Cursor;

enum Source {
    Index(LabelCursor),
    /// The pass, which ends at the label's last id, `end`.
    Records {
        cursor: Box<NodeRecords>,
        end: u64,
        _charge: Option<Reservation>,
    },
    Done,
}

/// What scans of ranges of one label's ids have given.
#[derive(Debug, Default)]
pub struct RangeTally {
    yielded: Cell<u64>,
    passed: Cell<bool>,
    /// Whether a range has been read from the records, so that the next starts on them.
    turned: Cell<bool>,
}

impl RangeTally {
    /// The tally of ranges that follow one already read from the records.
    pub fn after_a_pass() -> Self {
        let tally = Self::default();
        tally.turned.set(true);
        tally
    }

    /// The nodes given since the last call, and whether one of the scans took the pass; then
    /// starts again.
    pub fn take(&self) -> (u64, bool) {
        (self.yielded.take(), self.passed.take())
    }
}

/// The ids of a label's nodes, ascending.
pub struct ScannedNodes<'a> {
    read: &'a SnapshotRead,
    label: u32,
    /// The ids the scan is of.
    ids: RangeInclusive<u64>,
    /// Given for a scan of one range.
    tally: Option<&'a RangeTally>,
    source: Source,
    governor: Option<MemoryGovernor>,
    /// The first and last ids yielded.
    first: u64,
    last: u64,
    yielded: u64,
    /// The label's stored count, once the scan has taken the pass.
    expected: Option<u64>,
    long: u64,
    watching: bool,
    reads: u32,
    /// Whether the record of the last node was kept before the scan gave it, so that finding it
    /// kept says nothing about this scan.
    stale: bool,
}

/// What the pass came to.
enum Step {
    /// A node of the label, and whether its record was kept.
    Node(u64, bool),
    /// Nothing for [`GAP`] records, the last of them this one.
    Gap(u64),
    End,
}

impl SnapshotRead {
    /// The nodes of `label` for a scan operator, ascending.
    pub(crate) fn scan_nodes(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<ScannedNodes<'_>, StorageError> {
        self.scan_of(label, 0..=u64::MAX, None, governor)
    }

    /// The nodes of `label` with ids in `ids`, for a scan operator that has one range of a
    /// label cut into several, ascending. `tally` takes what it gives.
    pub fn scan_cursor_between<'a>(
        &'a self,
        label: u32,
        ids: RangeInclusive<u64>,
        tally: &'a RangeTally,
        governor: Option<&MemoryGovernor>,
    ) -> Result<ScannedNodes<'a>, StorageError> {
        self.scan_of(label, ids, Some(tally), governor)
    }

    fn scan_of<'a>(
        &'a self,
        label: u32,
        ids: RangeInclusive<u64>,
        tally: Option<&'a RangeTally>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<ScannedNodes<'a>, StorageError> {
        Ok(ScannedNodes {
            read: self,
            label,
            source: Source::Index(snapshot_label_cursor(
                self.lease(),
                label,
                ids.clone(),
                governor,
            )?),
            ids,
            tally,
            governor: governor.cloned(),
            first: 0,
            last: 0,
            yielded: 0,
            expected: None,
            long: 0,
            watching: true,
            reads: 0,
            stale: false,
        })
    }

    /// A pass over the node records that gives those of `label` with ids in `ids`, and keeps the
    /// record of each.
    fn label_records(
        &self,
        ids: RangeInclusive<u64>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<(NodeRecords, Option<Reservation>), StorageError> {
        let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
        let bounds = TraversalBounds {
            start: TraversalBound::Included(LogicalValue::U64(*ids.start())),
            end: TraversalBound::Included(LogicalValue::U64(*ids.end())),
        };
        Ok((self.lease().traverse(CfId::Nodes, bounds)?, charge))
    }

    /// The lowest id from `from` up in the label index of `label`, through a cursor of its own.
    fn next_of(
        &self,
        label: u32,
        from: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Option<u64>, StorageError> {
        let next = snapshot_label_cursor(self.lease(), label, from..=u64::MAX, governor)?.next();
        next.transpose()
    }

    /// The highest id in the label index of `label`, which holds `first`; `None` when it is
    /// above `limit`.
    fn last_of(
        &self,
        label: u32,
        first: u64,
        limit: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Option<u64>, StorageError> {
        let from = |id| self.next_of(label, id, governor);
        if limit < u64::MAX && from(limit + 1)?.is_some() {
            return Ok(None);
        }
        self.highest_to(label, first, limit, governor).map(Some)
    }

    /// The highest id up to `limit` in the label index of `label`, which holds `first`.
    fn highest_to(
        &self,
        label: u32,
        first: u64,
        limit: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<u64, StorageError> {
        let from = |id| self.next_of(label, id, governor);
        let (mut low, mut high) = (first, limit);
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            match from(middle)? {
                Some(found) if found < middle => {
                    return Err(StorageError::Codec(
                        "a key out of the order of node ids".to_owned(),
                    ));
                }
                Some(found) if found <= limit => low = found,
                _ => high = middle - 1,
            }
        }
        Ok(low)
    }
}

/// Reads the records from where `cursor` is to the next node of `label`.
fn step(cursor: &mut NodeRecords, read: &SnapshotRead, label: u32) -> Result<Step, StorageError> {
    let mut others = 0;
    while let Some(entry) = cursor.next_entry()? {
        let id = decode_node_entry(TraversalEntry::new(entry.key(), &[]))?;
        if record::node_record_has_label(entry.value(), LabelId(label))? {
            return Ok(Step::Node(id, read.keep_node(id, entry.value())));
        }
        others += 1;
        if others == GAP {
            return Ok(Step::Gap(id));
        }
    }
    Ok(Step::End)
}

impl ScannedNodes<'_> {
    /// Starts on the records, without watching the reads anew, as an earlier range did. So a
    /// node without its label is mostly left out, as by one scan; that check is not promised.
    fn start_on_records(&mut self) -> Result<(), StorageError> {
        // Once, also when the range has no node of the label.
        self.watching = false;
        // One cursor at a time under the statement's budget.
        self.source = Source::Done;
        let from = *self.ids.start();
        let next = self
            .read
            .next_of(self.label, from, self.governor.as_ref())?;
        match next.filter(|id| self.ids.contains(id)) {
            Some(first) => {
                self.first = first;
                self.turn_to_records(first)
            }
            None => Ok(()),
        }
    }

    /// Turns to the records, from `from` on, if the label is dense enough. Asked once.
    fn turn_to_records(&mut self, from: u64) -> Result<(), StorageError> {
        self.watching = false;
        let count = self.read.label_cardinality(LabelId(self.label))?;
        if count < MIN_NODES {
            return match self.source {
                Source::Done => self.open_index_from(from),
                _ => Ok(()),
            };
        }
        // The widest span of ids this many nodes may be spread over.
        let span = count.saturating_mul(100) / MIN_PERCENT;
        // One cursor at a time under the statement's budget.
        self.source = Source::Done;
        match self.pass_end(span)? {
            Some(end) if end >= from => {
                match self.tally {
                    Some(tally) => {
                        tally.passed.set(true);
                        tally.turned.set(true);
                    }
                    None => self.expected = Some(count),
                }
                self.open_records(from, end)
            }
            _ => self.open_index_from(from),
        }
    }

    /// Where the pass ends, if the label's nodes are within `span` ids. A scan of one range
    /// asks that of the whole label, as one scan of all of it does.
    fn pass_end(&self, span: u64) -> Result<Option<u64>, StorageError> {
        let (read, label, governor) = (self.read, self.label, self.governor.as_ref());
        if self.tally.is_none() {
            let limit = self.first.saturating_add(span - 1);
            return read.last_of(label, self.first, limit, governor);
        }
        let Some(lowest) = read.next_of(label, 0, governor)? else {
            return Ok(None);
        };
        let limit = lowest.saturating_add(span - 1);
        if limit < u64::MAX && read.next_of(label, limit + 1, governor)?.is_some() {
            return Ok(None);
        }
        let limit = limit.min(*self.ids.end());
        read.highest_to(label, self.first, limit, governor)
            .map(Some)
    }

    fn open_records(&mut self, from: u64, end: u64) -> Result<(), StorageError> {
        let governor = self.governor.as_ref();
        let (cursor, _charge) = self.read.label_records(from..=end, governor)?;
        let cursor = Box::new(cursor);
        self.source = Source::Records {
            cursor,
            end,
            _charge,
        };
        Ok(())
    }

    fn open_index_after(&mut self, after: u64) -> Result<(), StorageError> {
        self.source = Source::Done;
        match after.checked_add(1) {
            Some(from) => self.open_index_from(from),
            None => Ok(()),
        }
    }

    fn open_index_from(&mut self, from: u64) -> Result<(), StorageError> {
        self.source = Source::Done;
        let to = *self.ids.end();
        if from <= to {
            let governor = self.governor.as_ref();
            let cursor = snapshot_label_cursor(self.read.lease(), self.label, from..=to, governor)?;
            self.source = Source::Index(cursor);
        }
        Ok(())
    }

    /// Goes on in the pass after `examined`, at the next node the label index holds.
    fn cross_gap(&mut self, examined: u64, end: u64) -> Result<(), StorageError> {
        self.source = Source::Done;
        let Some(from) = examined.checked_add(1) else {
            return Ok(());
        };
        let governor = self.governor.as_ref();
        match self.read.next_of(self.label, from, governor)? {
            Some(next) if next <= end => self.open_records(next, end),
            _ => Ok(()),
        }
    }

    /// Counts the reads of the records of the nodes given, and turns once there are enough.
    fn watch(&mut self) -> Result<(), StorageError> {
        if !self.stale && self.read.holds_node(self.last) {
            self.reads += 1;
        }
        if self.reads >= READS {
            if let Some(from) = self.last.checked_add(1) {
                self.turn_to_records(from)?;
            }
        } else if self.yielded >= WATCHED {
            self.watching = false;
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<u64>, StorageError> {
        let turned = self.tally.is_some_and(|tally| tally.turned.get());
        if self.watching && self.yielded == 0 && turned {
            self.start_on_records()?;
        }
        if self.watching && self.yielded > 0 {
            self.watch()?;
        }
        loop {
            match &mut self.source {
                Source::Index(cursor) => match cursor.next().transpose()? {
                    Some(id) => return Ok(Some(id)),
                    None => self.source = Source::Done,
                },
                Source::Records { cursor, end, .. } => {
                    let end = *end;
                    match step(cursor, self.read, self.label)? {
                        Step::Node(id, kept) => {
                            self.long += u64::from(!kept);
                            if self.long >= LONG && self.long * 4 > self.yielded {
                                self.open_index_after(id)?;
                            }
                            return Ok(Some(id));
                        }
                        Step::Gap(examined) => self.cross_gap(examined, end)?,
                        Step::End => self.source = Source::Done,
                    }
                }
                // A node the pass did not meet, or met without its label, is damage.
                Source::Done => {
                    return match self.expected.take() {
                        Some(expected) if expected != self.yielded => {
                            Err(StorageError::Codec(format!(
                                "label {} has {} node records, {expected} are counted",
                                self.label, self.yielded
                            )))
                        }
                        _ => Ok(None),
                    };
                }
            }
        }
    }
}

impl Iterator for ScannedNodes<'_> {
    type Item = Result<u64, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        let found = self.advance().transpose();
        match found {
            Some(Ok(id)) => {
                if self.watching {
                    self.stale = self.read.holds_node(id);
                }
                if self.yielded == 0 {
                    self.first = id;
                }
                self.last = id;
                self.yielded += 1;
                if let Some(tally) = self.tally {
                    tally.yielded.set(tally.yielded.get() + 1);
                }
            }
            // The end of the scan, or an error, after which there is nothing to compare.
            _ => {
                self.source = Source::Done;
                self.expected = None;
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{MemoryOwner, NodeId, PropKeyId, PropMap, Value};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::*;
    use crate::{tables, Database, IndexReadProduct, QueryReadProduct, TraversalScanProduct};

    const LABEL: LabelId = LabelId(0);

    /// `count` nodes, node `at` with the label where `labelled(at)`, all with one property. Then
    /// `after` is given the store's path while it is closed.
    fn store(
        count: u64,
        labelled: impl Fn(u64) -> bool,
        after: impl FnOnce(&std::path::Path, &[NodeId]),
    ) -> OwnedTemporaryDatabase<Database> {
        let target = TemporaryDatabaseTarget::reserve("scan-nodes").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let write = db.begin_write()?;
            assert_eq!(write.intern_label("L")?, LABEL);
            let key = write.intern_propkey("p")?;
            let mut kept = Vec::new();
            for at in 0..count {
                let labels = if labelled(at) { vec![LABEL] } else { vec![] };
                let id = write.create_node(labels, PropMap::new())?;
                // Its own id, so that another node's record is seen for what it is.
                write.set_node_prop(id, key, Value::Int(id.0 as i64))?;
                if labelled(at) {
                    kept.push(id);
                }
            }
            write.commit()?;
            drop(db);
            after(path, &kept);
            Database::open(path)
        })
        .unwrap()
    }

    /// Reads the property of a node, which is its own id.
    fn read_own(read: &SnapshotRead, id: u64) -> Result<(), StorageError> {
        let value = QueryReadProduct::node_property(read, NodeId(id), PropKeyId(0))?;
        assert!(
            matches!(value, Some(Some(Value::Int(at))) if at == id as i64),
            "{id}"
        );
        Ok(())
    }

    /// Scans the label, reading a property of each node from the `from`th on. Gives the ids, and
    /// the records the engine was asked for one by one.
    fn scan(db: &Database, from: usize) -> (Result<Vec<u64>, StorageError>, u64) {
        let read = db.snapshot_read().unwrap();
        let before = read.node_reads_for_test();
        let mut ids = Vec::new();
        let found = read
            .scan_cursor(LABEL.get(), None)
            .unwrap()
            .try_for_each(|id| {
                let id = id?;
                if ids.len() >= from {
                    read_own(&read, id)?;
                }
                ids.push(id);
                Ok::<_, StorageError>(())
            });
        (found.map(|()| ids), read.node_reads_for_test() - before)
    }

    fn label_index(db: &Database) -> Vec<u64> {
        let read = db.snapshot_read().unwrap();
        let cursor = read.label_cursor(LABEL.get(), None).unwrap();
        cursor.map(Result::unwrap).collect()
    }

    #[test]
    fn a_dense_label_is_read_from_the_records() {
        // One node in ten is without the label, and nodes of no label follow the last.
        let db = store(1700, |at| at % 10 != 3 && at < 1500, |_, _| {});
        let db = db.handle();
        let expected = label_index(db);
        assert_eq!(expected.len(), 1350);
        for from in [0, 9, 200] {
            let (ids, reads) = scan(db, from);
            assert_eq!(ids.unwrap(), expected, "{from}");
            assert_eq!(reads, u64::from(READS), "{from}");
        }
    }

    #[test]
    fn a_sparse_or_small_label_or_one_read_late_stays_on_the_label_index() {
        let db = store(9000, |at| at % 8 == 0, |_, _| {});
        let (ids, reads) = scan(db.handle(), 0);
        assert_eq!(ids.unwrap(), label_index(db.handle()));
        assert_eq!(reads, 1125);

        let db = store(600, |_| true, |_, _| {});
        assert_eq!(scan(db.handle(), 0).1, 600);

        let db = store(1200, |_| true, |_, _| {});
        let (ids, reads) = scan(db.handle(), 300);
        assert_eq!(ids.unwrap(), label_index(db.handle()));
        assert_eq!(reads, 900);
    }

    #[test]
    fn a_label_entry_without_its_record_is_reported_at_the_end() {
        for gone in [700, 1199] {
            let db = store(
                1200,
                |_| true,
                |path, ids| {
                    let key = ids[gone].0.to_be_bytes();
                    crate::kv::remove_row_for_test(path, CfId::Nodes, &key);
                },
            );
            let read = db.handle().snapshot_read().unwrap();
            let mut cursor = read.scan_cursor(LABEL.get(), None).unwrap();
            for _ in 0..READS {
                read_own(&read, cursor.next().unwrap().unwrap()).unwrap();
            }
            let rest: Vec<_> = cursor.collect();
            let (last, found) = rest.split_last().unwrap();
            assert!(found.iter().all(Result::is_ok), "{gone}");
            assert_eq!(found.len(), 1199 - READS as usize, "{gone}");
            assert!(matches!(last, Err(StorageError::Codec(_))), "{last:?}");
        }
    }

    #[test]
    fn a_damaged_node_key_on_the_way_is_reported() {
        let db = store(
            1200,
            |_| true,
            |path, ids| {
                let key = [&ids[600].0.to_be_bytes()[..], &[1]].concat();
                crate::kv::plant_rows_for_test(path, &[(CfId::Nodes, key, Vec::new())]);
            },
        );
        let read = db.handle().snapshot_read().unwrap();
        let mut cursor = read.scan_cursor(LABEL.get(), None).unwrap();
        for _ in 0..READS {
            read_own(&read, cursor.next().unwrap().unwrap()).unwrap();
        }
        let error = cursor.by_ref().find_map(Result::err);
        assert!(matches!(error, Some(StorageError::Codec(_))), "{error:?}");
        // Nothing follows the error, not even the count.
        assert!(cursor.next().is_none());
    }

    #[test]
    fn the_last_id_of_a_label_is_found_up_to_a_limit() {
        for id in [1, 1 << 40, u64::MAX - 1, u64::MAX] {
            let db = store(
                2,
                |_| true,
                |path, _| {
                    let key = tables::k_label(0, id).to_vec();
                    crate::kv::plant_rows_for_test(path, &[(CfId::LabelIndex, key, Vec::new())]);
                },
            );
            let read = db.handle().snapshot_read().unwrap();
            let highest = id.max(label_index(db.handle())[1]);
            assert_eq!(read.last_of(0, 0, u64::MAX, None).unwrap(), Some(highest));
            assert_eq!(read.last_of(0, 0, highest, None).unwrap(), Some(highest));
            assert_eq!(read.last_of(0, 0, highest - 1, None).unwrap(), None);
        }
    }

    /// A node key no write makes, just above `id`: a pass that reads there reports it.
    fn damage_after(path: &std::path::Path, id: NodeId) {
        let key = [&id.0.to_be_bytes()[..], &[1]].concat();
        crate::kv::plant_rows_for_test(path, &[(CfId::Nodes, key, Vec::new())]);
    }

    #[test]
    fn a_long_run_of_other_nodes_is_crossed_and_not_read() {
        let mut ids = Vec::new();
        // 1200 of the label, 3000 others, 1200 of the label. All of the others have no label, and
        // the damaged key lies far inside them.
        let db = store(
            5400,
            |at| !(1200..4200).contains(&at),
            |path, kept| {
                ids = kept.to_vec();
                damage_after(path, NodeId(kept[1199].0 + 2000));
            },
        );
        let (found, reads) = scan(db.handle(), 0);
        let found = found.unwrap();
        assert_eq!(found, ids.iter().map(|id| id.0).collect::<Vec<_>>());
        assert_eq!(reads, u64::from(READS));

        // An entry without its record right after the run is still reported.
        let db = store(
            5400,
            |at| !(1200..4200).contains(&at),
            |path, kept| {
                let key = kept[1200].0.to_be_bytes();
                crate::kv::remove_row_for_test(path, CfId::Nodes, &key);
            },
        );
        let read = db.handle().snapshot_read().unwrap();
        let mut cursor = read.scan_cursor(LABEL.get(), None).unwrap();
        for _ in 0..READS {
            read_own(&read, cursor.next().unwrap().unwrap()).unwrap();
        }
        let rest: Vec<_> = cursor.collect();
        assert!(matches!(rest.last(), Some(Err(StorageError::Codec(_)))));
        assert_eq!(rest.len(), 2400 - READS as usize);
    }

    #[test]
    fn one_cursor_at_a_time_is_held_under_the_budget() {
        let db = store(1200, |_| true, |_, _| {});
        let read = db.handle().snapshot_read().unwrap();
        // Room for one cursor, so two held at once would be refused.
        let governor = MemoryGovernor::new(NEIGHBOR_CURSOR_BYTES);
        let cursor = read.scan_cursor(LABEL.get(), Some(&governor)).unwrap();
        let mut given = 0;
        for id in cursor {
            read_own(&read, id.unwrap()).unwrap();
            given += 1;
        }
        assert_eq!(given, 1200);
    }

    #[test]
    fn scans_in_turn_and_inside_one_another_give_every_node() {
        let db = store(1200, |_| true, |_, _| {});
        let expected = label_index(db.handle());
        let read = db.handle().snapshot_read().unwrap();
        let all = || {
            let cursor = read.scan_cursor(LABEL.get(), None).unwrap();
            cursor
                .map(|id| {
                    let id = id.unwrap();
                    read_own(&read, id).unwrap();
                    id
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(all(), expected);
        assert_eq!(all(), expected);
        let mut outer = Vec::new();
        for id in read.scan_cursor(LABEL.get(), None).unwrap() {
            let id = id.unwrap();
            read_own(&read, id).unwrap();
            if outer.len() % 400 == 30 {
                assert_eq!(all(), expected);
                read_own(&read, id).unwrap();
            }
            outer.push(id);
        }
        assert_eq!(outer, expected);
    }

    #[test]
    fn long_records_send_the_rest_of_the_scan_back_to_the_label_index() {
        // The first hundred records are short, the rest too long to be kept; a damaged key lies
        // among the long ones, where the pass would report it.
        let db = store(
            1200,
            |_| true,
            |path, ids| {
                let db = Database::open(path).unwrap();
                let write = db.begin_write().unwrap();
                let key = write.intern_propkey("long").unwrap();
                for id in &ids[100..] {
                    let text = Value::Str("x".repeat(3000));
                    write.set_node_prop(*id, key, text).unwrap();
                }
                write.commit().unwrap();
                drop(db);
                damage_after(path, ids[900]);
            },
        );
        let (ids, _) = scan(db.handle(), 0);
        assert_eq!(ids.unwrap(), label_index(db.handle()));
    }

    /// The label's ids scanned range by range, its property read for each, and what was tallied.
    fn scan_ranges(db: &Database) -> (Vec<u64>, u64, u64, bool) {
        let read = db.snapshot_read().unwrap();
        let before = read.node_reads_for_test();
        let tally = RangeTally::default();
        let mut found = Vec::new();
        let ranges = read.label_ranges(LABEL.get()).unwrap();
        for part in ranges.chunks(ranges.len().div_ceil(4)) {
            let ids = *part[0].start()..=*part[part.len() - 1].end();
            let cursor = read
                .scan_cursor_between(LABEL.get(), ids.clone(), &tally, None)
                .unwrap();
            for id in cursor {
                let id = id.unwrap();
                assert!(ids.contains(&id), "{id} {ids:?}");
                read_own(&read, id).unwrap();
                found.push(id);
            }
        }
        let (yielded, passed) = tally.take();
        assert_eq!(tally.take(), (0, false));
        (found, read.node_reads_for_test() - before, yielded, passed)
    }

    #[test]
    fn scans_of_ranges_take_the_pass_where_one_scan_would() {
        let db = store(1700, |at| at % 10 != 3 && at < 1500, |_, _| {});
        let expected = label_index(db.handle());
        let (ids, reads, yielded, passed) = scan_ranges(db.handle());
        assert_eq!(ids, expected);
        // Only the first range watches the reads; the others start on the records.
        assert_eq!((reads, yielded, passed), (u64::from(READS), 1350, true));

        // Dense at its start and sparse as a whole, so one scan of it stays on the index.
        let db = store(20_000, |at| at < 1100 || at % 1000 == 0, |_, _| {});
        let (ids, reads, yielded, passed) = scan_ranges(db.handle());
        assert_eq!(ids, label_index(db.handle()));
        assert_eq!((reads, yielded, passed), (1118, 1118, false));
    }

    #[test]
    fn a_node_without_its_record_is_missing_from_the_tally() {
        let db = store(
            1200,
            |_| true,
            |path, ids| {
                crate::kv::remove_row_for_test(path, CfId::Nodes, &ids[700].0.to_be_bytes());
            },
        );
        let (ids, _, yielded, passed) = scan_ranges(db.handle());
        assert_eq!((ids.len(), yielded, passed), (1199, 1199, true));
    }

    #[test]
    fn a_scan_that_stops_early_has_given_the_first_nodes() {
        let db = store(1200, |_| true, |_, _| {});
        let expected = label_index(db.handle());
        for limit in [2, 100] {
            let read = db.handle().snapshot_read().unwrap();
            let before = read.node_reads_for_test();
            let cursor = read.scan_cursor(LABEL.get(), None).unwrap();
            let ids: Vec<u64> = cursor
                .take(limit)
                .map(|id| {
                    let id = id.unwrap();
                    read_own(&read, id).unwrap();
                    id
                })
                .collect();
            assert_eq!(ids, expected[..limit]);
            let reads = read.node_reads_for_test() - before;
            assert_eq!(reads, limit.min(READS as usize) as u64);
        }
    }

    #[test]
    fn a_range_after_a_pass_starts_on_the_records() {
        // Dense, then sparse, which stays on the label index.
        for (every, passes) in [(1, true), (8, false)] {
            let db = store(9000, |at| at % every == 0, |_, _| {});
            let read = db.handle().snapshot_read().unwrap();
            let all = label_index(db.handle());
            let tally = RangeTally::after_a_pass();
            let ids = all[500]..=all[900];
            let cursor = read.scan_cursor_between(LABEL.get(), ids, &tally, None);
            let ids: Vec<u64> = cursor.unwrap().map(Result::unwrap).collect();
            assert_eq!(ids, all[500..=900]);
            assert_eq!(tally.take(), (401, passes), "one in {every}");

            // Past its end a range does not seek again, so it needs no budget there.
            let governor = MemoryGovernor::new(1 << 20);
            let beyond = all[all.len() - 1] + 1..=u64::MAX;
            let mut none = read
                .scan_cursor_between(LABEL.get(), beyond, &tally, Some(&governor))
                .unwrap();
            assert!(none.next().is_none());
            let rest = governor.try_reserve(MemoryOwner::Query, (1 << 20) - governor.in_use());
            assert!(rest.is_ok() && none.next().is_none(), "one in {every}");
        }
    }
}
