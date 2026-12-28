//! The nodes of a label for a scan operator. A scan starts on the label index. Where the records of
//! the scanned nodes are read and the label fills its range of ids, it goes on through the node
//! records in one pass: one iterator step for a node instead of one in the label index and one for
//! the record. The record it read is kept for the property reads that follow.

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

/// The nodes scanned during which a read of a record turns the scan to the records.
const WATCHED: u64 = 64;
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
    Records {
        cursor: Box<NodeRecords>,
        _charge: Option<Reservation>,
    },
    Done,
}

/// The ids of a label's nodes, ascending.
pub struct ScannedNodes<'a> {
    read: &'a SnapshotRead,
    label: u32,
    source: Source,
    governor: Option<MemoryGovernor>,
    /// The first and last ids yielded.
    first: u64,
    last: u64,
    yielded: u64,
    /// The label's stored count, read when the scan turns to the records.
    expected: u64,
    watching: bool,
}

impl SnapshotRead {
    /// The nodes of `label` for a scan operator, ascending.
    pub(crate) fn scan_nodes(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<ScannedNodes<'_>, StorageError> {
        Ok(ScannedNodes {
            read: self,
            label,
            source: Source::Index(snapshot_label_cursor(self.lease(), label, 0, governor)?),
            governor: governor.cloned(),
            first: 0,
            last: 0,
            yielded: 0,
            expected: 0,
            watching: true,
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

    /// The highest id in the label index of `label`, which holds `first`; `None` when it is
    /// above `limit`.
    fn last_of(&self, label: u32, first: u64, limit: u64) -> Result<Option<u64>, StorageError> {
        let from = |id| {
            let next = snapshot_label_cursor(self.lease(), label, id, None)?.next();
            next.transpose()
        };
        if limit < u64::MAX && from(limit + 1)?.is_some() {
            return Ok(None);
        }
        let (mut low, mut high) = (first, limit);
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            match from(middle)? {
                Some(found) if found < middle => {
                    return Err(StorageError::Codec(
                        "a key out of the order of node ids".to_owned(),
                    ));
                }
                Some(found) => low = found,
                None => high = middle - 1,
            }
        }
        Ok(Some(low))
    }
}

impl ScannedNodes<'_> {
    /// Turns to the records if the label is dense enough. Asked once.
    fn turn_to_records(&mut self) -> Result<(), StorageError> {
        self.watching = false;
        let count = self.read.label_cardinality(LabelId(self.label))?;
        if count < MIN_NODES {
            return Ok(());
        }
        // The widest span of ids this many nodes may be spread over.
        let span = count.saturating_mul(100) / MIN_PERCENT;
        let limit = self.first.saturating_add(span - 1);
        let Some(last) = self.read.last_of(self.label, self.first, limit)? else {
            return Ok(());
        };
        if last <= self.last {
            return Ok(());
        }
        let governor = self.governor.as_ref();
        // Released before the next is charged.
        self.source = Source::Done;
        let (cursor, _charge) = self.read.label_records(self.last + 1..=last, governor)?;
        self.expected = count;
        let cursor = Box::new(cursor);
        self.source = Source::Records { cursor, _charge };
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<u64>, StorageError> {
        if self.watching && self.yielded > 0 {
            if self.read.holds_node(self.last) {
                self.turn_to_records()?;
            } else if self.yielded >= WATCHED {
                self.watching = false;
            }
        }
        match &mut self.source {
            Source::Index(cursor) => cursor.next().transpose(),
            Source::Records { cursor, .. } => {
                while let Some(entry) = cursor.next_entry()? {
                    let id = decode_node_entry(TraversalEntry::new(entry.key(), &[]))?;
                    if record::node_record_has_label(entry.value(), LabelId(self.label))? {
                        self.read.keep_node(id, entry.value());
                        return Ok(Some(id));
                    }
                }
                // A node the pass did not meet, or met without its label, is damage.
                if self.yielded != self.expected {
                    return Err(StorageError::Codec(format!(
                        "label {} has {} node records, {} are counted",
                        self.label, self.yielded, self.expected
                    )));
                }
                Ok(None)
            }
            Source::Done => Ok(None),
        }
    }
}

impl Iterator for ScannedNodes<'_> {
    type Item = Result<u64, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        let found = self.advance().transpose();
        match found {
            Some(Ok(id)) => {
                if self.yielded == 0 {
                    self.first = id;
                }
                self.last = id;
                self.yielded += 1;
            }
            _ => self.source = Source::Done,
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{NodeId, PropKeyId, PropMap, Value};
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
                let props = PropMap::from([(key, Value::Int(at as i64))]);
                let id = write.create_node(labels, props)?;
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
                    let value = QueryReadProduct::node_property(&read, NodeId(id), PropKeyId(0))?;
                    assert!(matches!(value, Some(Some(Value::Int(_)))), "{value:?}");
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
        for from in [0, 9, 63] {
            let (ids, reads) = scan(db, from);
            assert_eq!(ids.unwrap(), expected, "{from}");
            assert_eq!(reads, 1, "{from}");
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
        let (ids, reads) = scan(db.handle(), 100);
        assert_eq!(ids.unwrap(), label_index(db.handle()));
        assert_eq!(reads, 1100);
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
            let first = cursor.next().unwrap().unwrap();
            QueryReadProduct::node_property(&read, NodeId(first), PropKeyId(0)).unwrap();
            let rest: Vec<_> = cursor.collect();
            let (last, found) = rest.split_last().unwrap();
            assert!(found.iter().all(Result::is_ok), "{gone}");
            assert_eq!(found.len(), 1198, "{gone}");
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
        let (ids, _) = scan(db.handle(), 0);
        assert!(matches!(ids, Err(StorageError::Codec(_))), "{ids:?}");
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
            assert_eq!(read.last_of(0, 0, u64::MAX).unwrap(), Some(highest));
            assert_eq!(read.last_of(0, 0, highest).unwrap(), Some(highest));
            assert_eq!(read.last_of(0, 0, highest - 1).unwrap(), None);
        }
    }
}
