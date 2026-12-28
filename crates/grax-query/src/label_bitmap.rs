//! Label tests answered from the label's index, once a statement has made many of them.
//!
//! A test reads the node's record. After as many tests as a tenth of the label's stored count, the
//! label's index is read once, and a node it lists passes without its record. A node it does not
//! list says nothing: the record is read as before, so an absent node or a damaged record is met
//! the same way. A node the index lists is believed, as a label scan
//! believes it. Where the node's properties are read for every row that passes the test, the record
//! is read in any case, so those tests are not counted and no bitmap is built for them.
//!
//! A label has one bitmap in a statement, shared by every check of it. Counting the tests and
//! building are [`LabelBitmaps`]'s; a set of ids, once built, is only read.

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
/// A bitmap, which starts at the label's first id, takes at most a word of 8 bytes for each node
/// of the label's stored count, so that ids spread far apart cannot make it large; a small label
/// may take this many words, 64 KiB.
const LEAST_LIMIT_WORDS: usize = 8192;
/// The most nodes a label counts for its ids to be kept as they are where its bitmap would be too
/// large: no more than 64 KiB either.
const MOST_LISTED: usize = 8192;

/// Which of the ids the label's index lists.
enum Members {
    /// One bit per id, from the id `64 * from` on.
    Bits { from: u64, words: Vec<u64> },
    /// The ids, ascending.
    Ids(Vec<u64>),
}

pub(crate) struct LabelSet {
    members: Members,
    /// What the members take, released with them.
    _charge: Reservation,
}

/// Makes room in `held` for `len` words, charged, `false` where either is refused.
fn room(held: &mut Vec<u64>, len: usize, most: usize, charge: &mut Reservation) -> bool {
    if len <= held.capacity() {
        return true;
    }
    let capacity = held.capacity().saturating_mul(2).min(most).max(len);
    let more = (capacity - held.capacity()) * size_of::<u64>();
    charge.try_grow(more).is_ok() && held.try_reserve_exact(capacity - held.len()).is_ok()
}

impl LabelSet {
    fn contains(&self, id: NodeId) -> bool {
        match &self.members {
            Members::Bits { from, words } => (id.0 / 64)
                .checked_sub(*from)
                .and_then(|word| usize::try_from(word).ok())
                .and_then(|word| words.get(word))
                .is_some_and(|word| word & (1 << (id.0 % 64)) != 0),
            Members::Ids(ids) => ids.binary_search(&id.0).is_ok(),
        }
    }

    /// The set of `ids`, which come in ascending order: a bitmap from the first of them, or, where
    /// that would be past `limit` words and `listable` says the label is small, the ids. `None`
    /// where neither will do or memory is refused.
    fn build(
        ids: impl Iterator<Item = Result<u64, StorageError>>,
        limit: usize,
        listable: bool,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
        deadline: Option<Deadline>,
    ) -> Result<Option<Self>, TraverseError> {
        let Ok(mut charge) = governor.try_reserve(MemoryOwner::Query, 0) else {
            return Ok(None);
        };
        let mut from = 0;
        let mut words: Vec<u64> = Vec::new();
        // Taken over from the bitmap once that is too wide.
        let mut listed: Option<Vec<u64>> = None;
        for (at, id) in ids.enumerate() {
            if at % ENTRIES_A_LOOK == ENTRIES_A_LOOK - 1 {
                check_control(cancel, deadline)?;
            }
            let id = id?;
            if at == 0 {
                from = id / 64;
            }
            if listed.is_none() {
                let word = (id / 64)
                    .checked_sub(from)
                    .and_then(|word| usize::try_from(word).ok())
                    .filter(|word| *word < limit);
                if let Some(word) = word {
                    if word >= words.len() {
                        if !room(&mut words, word + 1, limit, &mut charge) {
                            return Ok(None);
                        }
                        words.resize(word + 1, 0);
                    }
                    words[word] |= 1 << (id % 64);
                    continue;
                }
                if !listable {
                    return Ok(None);
                }
                let mut held = Vec::new();
                let set = (0..).zip(&words).flat_map(|(word, &bits)| {
                    let first = (from + word) * 64;
                    (0..64)
                        .filter(move |bit| bits & (1 << bit) != 0)
                        .map(move |bit| first + bit)
                });
                for id in set {
                    let len = held.len() + 1;
                    if len > MOST_LISTED || !room(&mut held, len, MOST_LISTED, &mut charge) {
                        return Ok(None);
                    }
                    held.push(id);
                }
                charge.shrink(words.capacity() * size_of::<u64>());
                words = Vec::new();
                listed = Some(held);
            }
            if let Some(held) = &mut listed {
                let len = held.len() + 1;
                if len > MOST_LISTED || !room(held, len, MOST_LISTED, &mut charge) {
                    return Ok(None);
                }
                held.push(id);
            }
        }
        let members = match listed {
            Some(ids) => Members::Ids(ids),
            None => Members::Bits { from, words },
        };
        Ok(Some(Self {
            members,
            _charge: charge,
        }))
    }
}

enum State {
    Counting {
        tests: u64,
        /// The label's stored count, once asked for.
        count: Option<u64>,
    },
    Built(Arc<LabelSet>),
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
pub(crate) type SharedBitmaps = Vec<(LabelId, Arc<LabelSet>)>;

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
            .map(|(label, set)| (*label, State::Built(Arc::clone(set))))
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
            if let State::Counting { tests, .. } = *state {
                let count = self.view.label_cardinality(label)?;
                let wait = (count / SHARE).max(LEAST_TESTS);
                if tests.saturating_mul(whole) / done.max(1) > wait {
                    self.labels[at].1 = self.build(label, count)?;
                }
            }
        }
        Ok(self
            .labels
            .iter()
            .filter_map(|(label, state)| match state {
                State::Built(set) => Some((*label, Arc::clone(set))),
                _ => None,
            })
            .collect())
    }

    /// Counts one test of `label`, and says whether `id` is known to have it without its record.
    ///
    /// `read_anyway` says that the node's properties are read row by row too. A hit then saves
    /// nothing, so the test does not count towards building; a bitmap already built answers it.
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
                };
                self.labels.push((label, counting));
                self.labels.len() - 1
            }
        };
        if let State::Counting { tests, count } = &mut self.labels[at].1 {
            if read_anyway {
                return Ok(false);
            }
            *tests += 1;
            if *tests <= LEAST_TESTS {
                return Ok(false);
            }
            let count = match *count {
                Some(count) => count,
                None => *count.insert(self.view.label_cardinality(label)?),
            };
            if count > 0 && *tests <= count / SHARE {
                return Ok(false);
            }
            self.labels[at].1 = self.build(label, count)?;
        }
        Ok(match &self.labels[at].1 {
            State::Built(set) => set.contains(id),
            _ => false,
        })
    }

    /// The set of `label`, or `Off` where the label counts no node, where the memory for the set
    /// or for its cursor is refused, or where many ids are too far apart.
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
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        let limit = count.max(LEAST_LIMIT_WORDS);
        let listable = count <= MOST_LISTED;
        let (cancel, deadline) = (self.cancel.as_ref(), self.deadline);
        let set = LabelSet::build(cursor, limit, listable, self.governor, cancel, deadline)?;
        Ok(set.map_or(State::Off, |set| State::Built(Arc::new(set))))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::HashMap;

    use grax_core::{CancellationToken, MemoryGovernor, NodeId, PropMap, Value};
    use grax_storage::{Database, RefCatalog, SnapshotRead};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::StoreProductTopology;
    use grax_traverse::TraverseError;

    use crate::{execute, parse_statement, prepare_statement, Caps};

    use super::{LabelBitmaps, LabelSet, Members, State, LEAST_TESTS, MOST_LISTED, SHARE};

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

    #[test]
    fn a_filter_between_the_label_test_and_the_read_leaves_the_bitmap_wanted() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("filtered-bitmap").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let a = write.intern_label("A").unwrap();
        let b = write.intern_label("B").unwrap();
        let r = write.intern_reltype("R").unwrap();
        let keep = write.intern_propkey("keep").unwrap();
        write.intern_propkey("x").unwrap();
        for i in 0..300 {
            let to = write.create_node(vec![b], PropMap::new()).unwrap();
            if i < 200 {
                let from = write.create_node(vec![a], PropMap::new()).unwrap();
                let props = PropMap::from([(keep, Value::Bool(i % 10 == 0))]);
                write.create_edge(from, to, r, props).unwrap();
            }
        }
        write.commit().unwrap();
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = RefCatalog::new(topology.read());
        let opened = |src: &str| {
            let parsed = parse_statement(src).unwrap();
            let prepared = prepare_statement(&parsed, topology.read()).unwrap();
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
            CURSORS_OPENED.get()
        };
        let pattern = "MATCH (a:A)-[r:R]->(b:B)";
        // Every row that passes the label test reads `b`.
        assert_eq!(opened(&format!("{pattern} RETURN b.x")), 0);
        for filtered in [
            format!("{pattern} WHERE r.keep = true RETURN b.x"),
            format!("{pattern} WHERE r.keep = true OR a.x = 1 RETURN b.x"),
            format!("{pattern} WITH b RETURN b.x"),
        ] {
            assert_eq!(opened(&filtered), 1, "{filtered}");
        }
    }

    #[test]
    fn sorting_an_aggregation_by_its_key_leaves_the_bitmap_wanted() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("sorted-bitmap").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let a = write.intern_label("A").unwrap();
        let b = write.intern_label("B").unwrap();
        let r = write.intern_reltype("R").unwrap();
        let x = write.intern_propkey("x").unwrap();
        let ends: Vec<_> = (0..300)
            .map(|i| {
                let props = PropMap::from([(x, Value::Int(i))]);
                write.create_node(vec![b], props).unwrap()
            })
            .collect();
        for i in 0..200 {
            let from = write.create_node(vec![a], PropMap::new()).unwrap();
            write
                .create_edge(from, ends[i % 5], r, PropMap::new())
                .unwrap();
        }
        write.commit().unwrap();
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = RefCatalog::new(topology.read());
        let pattern = "MATCH (a:A)-[:R]->(b:B)";
        for returned in [
            "b.x, count(a)",
            "b.x, count(a) ORDER BY b.x",
            "b.x AS k, count(a) ORDER BY k",
            "b.x AS k, count(a) ORDER BY b.x",
        ] {
            let src = format!("{pattern} RETURN {returned}");
            let parsed = parse_statement(&src).unwrap();
            let prepared = prepare_statement(&parsed, topology.read()).unwrap();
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
            assert_eq!(CURSORS_OPENED.get(), 1, "{src}");
        }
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

    fn set_of(
        ids: &[u64],
        listable: bool,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
    ) -> Result<Option<LabelSet>, TraverseError> {
        let ids = ids.iter().map(|&id| Ok(id));
        LabelSet::build(ids, 8192, listable, governor, cancel, None)
    }

    /// The set of `ids`, which holds each of them and nothing near them, and is charged.
    fn holds(ids: &[u64], listable: bool) -> LabelSet {
        let governor = MemoryGovernor::new(1 << 30);
        let set = set_of(ids, listable, &governor, None).unwrap().unwrap();
        for &id in ids {
            assert!(set.contains(NodeId(id)), "{id}");
            for near in [id.saturating_sub(1), id.saturating_add(1)] {
                assert_eq!(set.contains(NodeId(near)), ids.contains(&near), "{near}");
            }
        }
        assert!(!set.contains(NodeId(0)) || ids.contains(&0));
        let held = match &set.members {
            Members::Bits { words, .. } => words.capacity(),
            Members::Ids(ids) => ids.capacity(),
        };
        assert_eq!(governor.in_use(), held * 8);
        set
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
            let Some((_, State::Built(set))) = bitmaps.labels.first() else {
                panic!("built");
            };
            let Members::Bits { words, .. } = &set.members else {
                panic!("a bitmap");
            };
            assert_eq!(governor.in_use(), words.capacity() * 8);
            assert_eq!(set._charge.bytes(), words.capacity() * 8);
            drop(bitmaps);
            assert_eq!(governor.in_use(), 0);
        });
    }

    #[test]
    fn a_node_read_anyway_builds_no_bitmap() {
        over_label(3000, |read, label, ids| {
            let governor = MemoryGovernor::new(1 << 20);
            let mut bitmaps = LabelBitmaps::new(read, &governor, None, None, true);
            for _ in 0..=3000 {
                assert!(!bitmaps.lists(label, ids[0], true).unwrap());
            }
            assert_eq!(governor.in_use(), 0);
            // Built for tests that need no record, it answers the others too.
            for _ in 0..=3000 / SHARE {
                bitmaps.lists(label, ids[0], false).unwrap();
            }
            assert!(bitmaps.lists(label, ids[0], true).unwrap());
        });
    }

    #[test]
    fn memory_refused_while_it_grows_leaves_the_record_to_be_read() {
        let ids: Vec<u64> = (0..10_000).collect();
        let governor = MemoryGovernor::new(256);
        assert!(set_of(&ids, true, &governor, None).unwrap().is_none());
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
    fn the_bitmap_starts_at_the_first_id() {
        let ids = [524_300, 524_301, 524_363, 524_364, 600_000];
        let set = holds(&ids, false);
        assert!(matches!(set.members, Members::Bits { from: 8192, .. }));
        // Below the first word, and past the last.
        for id in [0, 524_200, 600_100, u64::MAX] {
            assert!(!set.contains(NodeId(id)), "{id}");
        }
        let edge = 1_000_000 + 8191 * 64;
        let set = holds(&[1_000_000, edge], false);
        assert!(matches!(set.members, Members::Bits { .. }));
        holds(&[u64::MAX - 70, u64::MAX], false);
    }

    #[test]
    fn a_small_label_spread_far_apart_is_listed() {
        for ids in [
            vec![0, 1 << 39, u64::MAX],
            vec![3, 4, 100, 9_000_000],
            (0..MOST_LISTED as u64).map(|i| i * 1000).collect(),
        ] {
            assert!(matches!(holds(&ids, true).members, Members::Ids(_)));
        }
    }

    #[test]
    fn a_large_label_spread_far_apart_builds_nothing() {
        let governor = MemoryGovernor::new(1 << 30);
        let apart = [1, 1 << 39];
        assert!(set_of(&apart, false, &governor, None).unwrap().is_none());
        // More ids than a list takes, whatever the stored count said.
        let many: Vec<u64> = (0..=MOST_LISTED as u64).map(|i| i * 1000).collect();
        assert!(set_of(&many, true, &governor, None).unwrap().is_none());
        assert_eq!(governor.in_use(), 0);
    }

    #[test]
    fn a_cancelled_statement_builds_nothing() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let ids: Vec<u64> = (0..2000).collect();
        let governor = MemoryGovernor::new(1 << 20);
        let built = set_of(&ids, true, &governor, Some(&cancel));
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
