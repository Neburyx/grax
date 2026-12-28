//! Label tests answered from the label's index, once a statement has made many of them.
//!
//! A test reads the node's record. After as many tests as a tenth of the label's stored count (the
//! whole count, where the node's properties are read row by row anyway), the label's index is read
//! once into one bit per node id, and a node whose bit is set passes without
//! its record. A clear bit says nothing: the record is read as before, so an absent node or a
//! damaged record is met the same way. A node the index lists is believed, as a label scan
//! believes it.
//!
//! A label has one bitmap in a statement, shared by every check of it. Counting the tests and
//! building are [`LabelBitmaps`]'s; [`LabelBits`], once built, is only read.

use std::sync::Arc;

use grax_core::{
    CancellationToken, Deadline, LabelId, MemoryGovernor, MemoryOwner, NodeId, Reservation,
};
use grax_storage::{QueryReadProduct, StorageError};
use grax_traverse::{check_control, TraverseError};

/// The label's stored count over the tests that are made before its bitmap is built.
const SHARE: u64 = 10;
/// Tests made before the label's count is even asked for.
const LEAST_TESTS: u64 = 64;
/// Index entries read between two looks at the cancel token and the deadline.
const ENTRIES_A_LOOK: usize = 1024;
/// A bitmap takes at most a word of 8 bytes for each node of the label's stored count, so that ids
/// spread far apart cannot make it large; a small label may take this many words, 64 KiB.
const LEAST_LIMIT_WORDS: usize = 8192;

/// One bit per node id, set where the label's index lists the node.
pub(crate) struct LabelBits {
    words: Vec<u64>,
    /// What `words` holds, released with it.
    _charge: Reservation,
}

impl LabelBits {
    fn contains(&self, id: NodeId) -> bool {
        usize::try_from(id.0 / 64)
            .ok()
            .and_then(|word| self.words.get(word))
            .is_some_and(|word| word & (1 << (id.0 % 64)) != 0)
    }

    /// The bits of `ids`. `None` where memory is refused or an id is past `limit` words.
    fn build(
        ids: impl Iterator<Item = Result<u64, StorageError>>,
        limit: usize,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
        deadline: Option<Deadline>,
    ) -> Result<Option<Self>, TraverseError> {
        let Ok(mut charge) = governor.try_reserve(MemoryOwner::Query, 0) else {
            return Ok(None);
        };
        let mut words: Vec<u64> = Vec::new();
        for (at, id) in ids.enumerate() {
            if at % ENTRIES_A_LOOK == ENTRIES_A_LOOK - 1 {
                check_control(cancel, deadline)?;
            }
            let id = id?;
            let word = match usize::try_from(id / 64) {
                Ok(word) if word < limit => word,
                _ => return Ok(None),
            };
            if word >= words.len() {
                if word >= words.capacity() {
                    let capacity = words.capacity().saturating_mul(2).min(limit).max(word + 1);
                    let more = (capacity - words.capacity()) * size_of::<u64>();
                    if charge.try_grow(more).is_err()
                        || words.try_reserve_exact(capacity - words.len()).is_err()
                    {
                        return Ok(None);
                    }
                }
                words.resize(word + 1, 0);
            }
            words[word] |= 1 << (id % 64);
        }
        Ok(Some(Self {
            words,
            _charge: charge,
        }))
    }
}

enum State {
    Counting {
        tests: u64,
        /// The label's stored count, once asked for.
        count: Option<u64>,
        read_anyway: bool,
    },
    Built(Arc<LabelBits>),
    Off,
}

/// The bitmaps of one statement. They are dropped with its checks, and their charge with them.
pub(crate) struct LabelBitmaps<'t, R> {
    view: &'t R,
    governor: &'t MemoryGovernor,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    /// Only where nothing the statement reads can change while it runs.
    enabled: bool,
    labels: Vec<(LabelId, State)>,
    /// Set for a part of a split fold: it uses what it was given and builds nothing.
    frozen: bool,
}

/// The finished bitmaps of one statement, for the parts of a split fold.
pub(crate) type SharedBitmaps = Vec<(LabelId, Arc<LabelBits>)>;

impl<'t, R: QueryReadProduct> LabelBitmaps<'t, R> {
    pub(crate) fn new(
        view: &'t R,
        governor: &'t MemoryGovernor,
        cancel: Option<CancellationToken>,
        deadline: Option<Deadline>,
        enabled: bool,
    ) -> Self {
        Self {
            view,
            governor,
            cancel,
            deadline,
            enabled,
            labels: Vec::new(),
            frozen: false,
        }
    }

    /// The bitmaps `shared`, and no others.
    pub(crate) fn frozen(
        view: &'t R,
        governor: &'t MemoryGovernor,
        shared: &SharedBitmaps,
    ) -> Self {
        let labels = shared
            .iter()
            .map(|(label, bits)| (*label, State::Built(Arc::clone(bits))))
            .collect();
        Self {
            labels,
            frozen: true,
            ..Self::new(view, governor, None, None, true)
        }
    }

    /// The bitmaps for the parts that fold the rest of the rows, `done` of `whole` of which have
    /// been folded: those built, and those the tests of the whole would have built.
    pub(crate) fn share(&mut self, done: u64, whole: u64) -> Result<SharedBitmaps, TraverseError> {
        for at in 0..self.labels.len() {
            let (label, state) = &self.labels[at];
            let label = *label;
            if let State::Counting {
                tests, read_anyway, ..
            } = *state
            {
                let count = self.view.label_cardinality(label)?;
                let wait = if read_anyway { count } else { count / SHARE };
                if tests.saturating_mul(whole) / done.max(1) > wait.max(LEAST_TESTS) {
                    self.labels[at].1 = self.build(label, count)?;
                }
            }
        }
        Ok(self
            .labels
            .iter()
            .filter_map(|(label, state)| match state {
                State::Built(bits) => Some((*label, Arc::clone(bits))),
                _ => None,
            })
            .collect())
    }

    /// Counts one test of `label`, and says whether `id` is known to have it without its record.
    ///
    /// `read_anyway` says that the node's properties are read row by row too. A hit then saves
    /// little, so the bitmap waits for as many tests as the label's whole count.
    pub(crate) fn lists(
        &mut self,
        label: LabelId,
        id: NodeId,
        read_anyway: bool,
    ) -> Result<bool, TraverseError> {
        if !self.enabled {
            return Ok(false);
        }
        let at = match self.labels.iter().position(|(l, _)| *l == label) {
            Some(at) => at,
            None if self.frozen => return Ok(false),
            None => {
                let counting = State::Counting {
                    tests: 0,
                    count: None,
                    read_anyway,
                };
                self.labels.push((label, counting));
                self.labels.len() - 1
            }
        };
        if let State::Counting { tests, count, .. } = &mut self.labels[at].1 {
            *tests += 1;
            if *tests <= LEAST_TESTS {
                return Ok(false);
            }
            let count = match *count {
                Some(count) => count,
                None => *count.insert(self.view.label_cardinality(label)?),
            };
            let wait = if read_anyway { count } else { count / SHARE };
            if count > 0 && *tests <= wait {
                return Ok(false);
            }
            self.labels[at].1 = self.build(label, count)?;
        }
        Ok(match &self.labels[at].1 {
            State::Built(bits) => bits.contains(id),
            _ => false,
        })
    }

    /// The bitmap of `label`, or `Off` where the label counts no node, where the memory for the
    /// bitmap or for its cursor is refused, or where its ids are too far apart.
    fn build(&self, label: LabelId, count: u64) -> Result<State, TraverseError> {
        if count == 0 {
            return Ok(State::Off);
        }
        check_control(self.cancel.as_ref(), self.deadline)?;
        #[cfg(test)]
        tests::CURSORS_OPENED.with(|opened| opened.set(opened.get() + 1));
        let cursor = match self.view.label_cursor(label.get(), Some(self.governor)) {
            Ok(cursor) => cursor,
            Err(StorageError::Resource(_)) => return Ok(State::Off),
            Err(error) => return Err(error.into()),
        };
        let limit = usize::try_from(count)
            .unwrap_or(usize::MAX)
            .max(LEAST_LIMIT_WORDS);
        let cancel = self.cancel.as_ref();
        let bits = LabelBits::build(cursor, limit, self.governor, cancel, self.deadline)?;
        Ok(bits.map_or(State::Off, |bits| State::Built(Arc::new(bits))))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::HashMap;

    use grax_core::{CancellationToken, MemoryGovernor, NodeId, PropMap};
    use grax_storage::{Database, RefCatalog, SnapshotRead};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::StoreProductTopology;
    use grax_traverse::TraverseError;

    use crate::{execute, parse_statement, prepare_statement, Caps};

    use super::{LabelBitmaps, LabelBits, State, LEAST_TESTS, SHARE};

    thread_local! {
        /// The label cursors this thread's bitmaps have asked for.
        pub(super) static CURSORS_OPENED: Cell<usize> = const { Cell::new(0) };
    }

    #[test]
    fn the_checks_of_two_segments_share_one_bitmap() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("one-bitmap").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let a = write.intern_label("A").unwrap();
        let b = write.intern_label("B").unwrap();
        let r = write.intern_reltype("R").unwrap();
        for i in 0..300 {
            let to = write.create_node(vec![b], PropMap::new()).unwrap();
            if i < 200 {
                let from = write.create_node(vec![a], PropMap::new()).unwrap();
                write.create_edge(from, to, r, PropMap::new()).unwrap();
            }
        }
        write.commit().unwrap();
        let src = "MATCH (x:A)-[:R]->(y:B) WITH x MATCH (x)-[:R]->(z:B) RETURN count(*)";
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let prepared = prepare_statement(&parse_statement(src).unwrap(), topology.read()).unwrap();
        let catalog = RefCatalog::new(topology.read());
        let governor = MemoryGovernor::new(1 << 24);
        CURSORS_OPENED.set(0);
        execute(
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &governor,
            Caps::default(),
        )
        .unwrap();
        assert_eq!(CURSORS_OPENED.get(), 1);
    }

    /// Runs `body` over `nodes` nodes of one label.
    fn over_label(nodes: usize, body: impl FnOnce(&SnapshotRead, grax_core::LabelId, &[NodeId])) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("label-bitmap").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let label = write.intern_label("P").unwrap();
        let ids: Vec<_> = (0..nodes)
            .map(|_| write.create_node(vec![label], PropMap::new()).unwrap())
            .collect();
        write.commit().unwrap();
        body(&db.snapshot_read().unwrap(), label, &ids);
    }

    fn bits_of(
        ids: &[u64],
        limit: usize,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
    ) -> Result<Option<LabelBits>, TraverseError> {
        LabelBits::build(ids.iter().map(|&id| Ok(id)), limit, governor, cancel, None)
    }

    #[test]
    fn the_bitmap_is_built_at_a_tenth_of_the_count_and_charged_while_it_lives() {
        over_label(3000, |read, label, ids| {
            let governor = MemoryGovernor::new(1 << 20);
            let mut bitmaps = LabelBitmaps::new(read, &governor, None, None, true);
            for _ in 0..3000 / SHARE {
                assert!(!bitmaps.lists(label, ids[0], false).unwrap());
            }
            assert_eq!(governor.in_use(), 0);
            assert!(bitmaps.lists(label, ids[2999], false).unwrap());
            let Some((_, State::Built(bits))) = bitmaps.labels.first() else {
                panic!("built");
            };
            assert_eq!(governor.in_use(), bits.words.capacity() * 8);
            assert_eq!(bits._charge.bytes(), bits.words.capacity() * 8);
            drop(bitmaps);
            assert_eq!(governor.in_use(), 0);
        });
    }

    #[test]
    fn a_node_read_anyway_waits_for_the_whole_count() {
        over_label(3000, |read, label, ids| {
            let governor = MemoryGovernor::new(1 << 20);
            let mut bitmaps = LabelBitmaps::new(read, &governor, None, None, true);
            for _ in 0..3000 {
                assert!(!bitmaps.lists(label, ids[0], true).unwrap());
            }
            assert_eq!(governor.in_use(), 0);
            assert!(bitmaps.lists(label, ids[0], true).unwrap());
        });
    }

    #[test]
    fn memory_refused_while_it_grows_leaves_the_record_to_be_read() {
        let ids: Vec<u64> = (0..10_000).collect();
        let governor = MemoryGovernor::new(256);
        assert!(bits_of(&ids, 8192, &governor, None).unwrap().is_none());
        assert_eq!(governor.in_use(), 0);
        over_label(100, |read, label, ids| {
            // Too little even for the cursor.
            let governor = MemoryGovernor::new(4);
            let mut bitmaps = LabelBitmaps::new(read, &governor, None, None, true);
            for _ in 0..=LEAST_TESTS {
                assert!(!bitmaps.lists(label, ids[0], false).unwrap());
            }
            assert!(matches!(bitmaps.labels.first(), Some((_, State::Off))));
        });
    }

    #[test]
    fn ids_far_apart_build_no_bitmap() {
        let governor = MemoryGovernor::new(1 << 30);
        assert!(bits_of(&[1, 1 << 39], 8192, &governor, None)
            .unwrap()
            .is_none());
        assert_eq!(governor.in_use(), 0);
        let edge = 8192 * 64;
        let bits = bits_of(&[0, edge - 1], 8192, &governor, None)
            .unwrap()
            .unwrap();
        assert!(bits.contains(NodeId(edge - 1)) && !bits.contains(NodeId(1)));
        assert!(!bits.contains(NodeId(edge)));
        assert_eq!(governor.in_use(), bits.words.capacity() * 8);
        assert!(bits_of(&[edge], 8192, &governor, None).unwrap().is_none());
    }

    #[test]
    fn a_cancelled_statement_builds_nothing() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let ids: Vec<u64> = (0..2000).collect();
        let governor = MemoryGovernor::new(1 << 20);
        let built = bits_of(&ids, 8192, &governor, Some(&cancel));
        assert!(matches!(built, Err(TraverseError::Cancelled)));
        assert_eq!(governor.in_use(), 0);
        over_label(100, |read, label, ids| {
            let mut bitmaps = LabelBitmaps::new(read, &governor, Some(cancel.clone()), None, true);
            let last = (0..=LEAST_TESTS)
                .map(|_| bitmaps.lists(label, ids[0], false))
                .last();
            assert!(matches!(last, Some(Err(TraverseError::Cancelled))));
        });
    }

    #[test]
    fn no_bitmap_where_it_is_not_enabled() {
        over_label(100, |read, label, ids| {
            let governor = MemoryGovernor::new(1 << 20);
            let mut bitmaps = LabelBitmaps::new(read, &governor, None, None, false);
            for _ in 0..=LEAST_TESTS {
                assert!(!bitmaps.lists(label, ids[0], false).unwrap());
            }
        });
    }
}
