//! One snapshot's scan cut into ranges of node ids, and the cursors over one range. The ranges
//! depend on the snapshot only, so whatever is computed range by range comes out the same however
//! many threads do it. They are node ids, so they bound a scan of node records as well as one of
//! the label index.

use std::ops::RangeInclusive;

use grax_core::MemoryGovernor;

use crate::{
    decode_label_entry, decode_node_entry,
    kv::{
        codec::LogicalValue,
        family::CfId,
        traversal::{TraversalBound, TraversalBounds, TraversalEntry},
    },
    snapshot_all_nodes_cursor, snapshot_label_cursor, tables, LabelCursor, NodeCursor,
    SnapshotLease, SnapshotRead, StorageError,
};

/// The equal intervals the ids are first cut into.
const PARTS: u64 = 1024;
/// With fewer ranges than this left, the ids are bunched up, and each range is cut again.
const FEW: usize = 64;

impl SnapshotRead {
    /// The ranges of ids, ascending and apart, that together hold every node of `label` once, none
    /// of them empty of such nodes: at most 1024, and fewer than 64 only when each is one id.
    pub fn label_ranges(&self, label: u32) -> Result<Vec<RangeInclusive<u64>>, StorageError> {
        let end = tables::k_label(label, u64::MAX);
        ranges(
            self.lease(),
            CfId::LabelIndex,
            &label.to_be_bytes(),
            TraversalBound::Included(LogicalValue::Bytes(&end)),
            decode_label_entry,
        )
    }

    /// As [`Self::label_ranges`], for all nodes.
    pub fn node_ranges(&self) -> Result<Vec<RangeInclusive<u64>>, StorageError> {
        ranges(
            self.lease(),
            CfId::Nodes,
            &[],
            // Every key of the family is a node's, as the cursor over all of them holds.
            TraversalBound::Unbounded,
            decode_node_entry,
        )
    }

    /// The nodes of `label` with ids in `ids`.
    pub fn label_cursor_between(
        &self,
        label: u32,
        ids: RangeInclusive<u64>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<LabelCursor, StorageError> {
        snapshot_label_cursor(self.lease(), label, ids, governor)
    }

    /// The nodes with ids in `ids`.
    pub fn node_cursor_between(
        &self,
        ids: RangeInclusive<u64>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<NodeCursor, StorageError> {
        let start = LogicalValue::U64(*ids.start());
        // An exhausted range still has its endpoints.
        let end = if ids.is_empty() {
            TraversalBound::Excluded(start)
        } else {
            TraversalBound::Included(LogicalValue::U64(*ids.end()))
        };
        let bounds = TraversalBounds {
            start: TraversalBound::Included(start),
            end,
        };
        snapshot_all_nodes_cursor(self.lease(), bounds, governor)
    }
}

/// The ranges for the keys of `family` that are `prefix` and then a node id, up to `end`. A key
/// met on the way that is not of that form is damage, as it is to a cursor.
fn ranges(
    lease: &SnapshotLease,
    family: CfId,
    prefix: &[u8],
    end: TraversalBound<'_>,
    decode: fn(TraversalEntry<'_>) -> Result<u64, StorageError>,
) -> Result<Vec<RangeInclusive<u64>>, StorageError> {
    let key = |id: u64| [prefix, &id.to_be_bytes()].concat();
    let id = |key: Vec<u8>| {
        if !key.starts_with(prefix) {
            return Err(StorageError::Codec(
                "a key outside the prefix sought".to_owned(),
            ));
        }
        decode(TraversalEntry::new(&key, &[]))
    };
    // The first place after every key of a lower id, so that no damaged key is stepped over
    // between one range and the next.
    let from_id = |from: u64| match from.checked_sub(1) {
        Some(below) => [key(below), vec![0]].concat(),
        None => prefix.to_vec(),
    };
    let mut probe = lease.key_probe(family, end)?;
    let Some(first) = probe.seek(prefix)? else {
        return Ok(Vec::new());
    };
    let first = id(first)?;
    let Some(last) = probe.last()? else {
        return Ok(Vec::new());
    };
    cut(first, id(last)?, |from| {
        probe.seek(&from_id(from))?.map(id).transpose()
    })
}

/// `first..=last`, both present, cut into equal intervals of which those that hold an id are kept.
/// `next` gives the lowest id at or after its argument; one call is made for each range kept, so
/// gaps cost nothing however wide.
fn cut(
    first: u64,
    last: u64,
    mut next: impl FnMut(u64) -> Result<Option<u64>, StorageError>,
) -> Result<Vec<RangeInclusive<u64>>, StorageError> {
    let mut ranges: Vec<_> = std::iter::once(first..=last).collect();
    loop {
        let parts = PARTS / ranges.len() as u64;
        let mut finer = Vec::new();
        let mut widest = 1;
        for range in ranges {
            let (low, high) = range.into_inner();
            let width = (high - low) / parts + 1;
            widest = widest.max(width);
            let mut from = low;
            while let Some(found) = next(from)? {
                // Going on from a lower id would seek the same place without end.
                if found < from {
                    return Err(StorageError::Codec(
                        "a key out of the order of node ids".to_owned(),
                    ));
                }
                if found > high {
                    break;
                }
                let start = low + (found - low) / width * width;
                let end = start.saturating_add(width - 1).min(high);
                finer.push(start..=end);
                if end == high {
                    break;
                }
                from = end + 1;
            }
        }
        if finer.len() >= FEW || widest == 1 {
            return Ok(finer);
        }
        ranges = finer;
    }
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)] // the expected ranges
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Cuts `ids` and checks that each is in exactly one range and that no range is without one.
    fn cut_set(ids: &[u64]) -> Vec<RangeInclusive<u64>> {
        let set: BTreeSet<u64> = ids.iter().copied().collect();
        let mut calls = 0u32;
        let ranges = cut(*set.first().unwrap(), *set.last().unwrap(), |from| {
            calls += 1;
            Ok(set.range(from..).next().copied())
        })
        .unwrap();
        assert!(calls < 4_000, "{calls} seeks");
        assert!(ranges.len() as u64 <= PARTS);
        assert!(ranges.windows(2).all(|two| two[0].end() < two[1].start()));
        let mut covered = 0;
        for range in &ranges {
            let inside = set.range(range.clone()).count();
            assert!(inside > 0, "{range:?} holds no id");
            covered += inside;
        }
        assert_eq!(covered, set.len());
        ranges
    }

    #[test]
    fn every_id_is_in_exactly_one_range() {
        assert_eq!(cut_set(&[7]), [7..=7]);
        assert_eq!(cut_set(&[u64::MAX]), [u64::MAX..=u64::MAX]);
        assert_eq!(cut_set(&[0, u64::MAX]), [0..=0, u64::MAX..=u64::MAX]);
        assert_eq!(cut_set(&[3, 4, 9]), [3..=3, 4..=4, 9..=9]);
        let dense: Vec<u64> = (100..100_100).collect();
        assert_eq!(cut_set(&dense).len(), 1021);
        let gaps: Vec<u64> = (0..100_000).filter(|id| id % 9_000 < 100).collect();
        assert!(cut_set(&gaps).len() >= FEW);
    }

    #[test]
    fn a_seek_that_goes_back_is_damage_and_not_a_loop() {
        let cut = cut(5, 9_000, |_| Ok(Some(5)));
        assert!(matches!(cut, Err(StorageError::Codec(_))), "{cut:?}");
    }

    #[test]
    fn bunched_ids_are_cut_again() {
        let mut ids: Vec<u64> = (0..100_000).collect();
        ids.push(1 << 40);
        ids.push(u64::MAX);
        let ranges = cut_set(&ids);
        assert!(ranges.len() >= FEW, "{}", ranges.len());
        let widest = ranges
            .iter()
            .map(|range| ids.iter().filter(|id| range.contains(id)).count())
            .max()
            .unwrap();
        assert!(widest < 2_000, "one range holds {widest} ids");
    }
}
