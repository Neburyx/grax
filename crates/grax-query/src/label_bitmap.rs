//! Label tests answered from the label's index, once a statement has made many of them.
//!
//! A test reads the node's record. After as many tests as a tenth of the label's stored count, the
//! label's index is read once into one bit per node id, and a node whose bit is set passes without
//! its record. A clear bit says nothing: the record is read as before, so an absent node or a
//! damaged record is met the same way. A node the index lists is believed, as a label scan
//! believes it; the database check finds an entry that disagrees with its record.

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

enum State {
    Counting {
        tests: u64,
        build_after: u64,
    },
    Built {
        words: Vec<u64>,
        _charge: Reservation,
    },
    Off,
}

/// The bitmaps of one set of checks. They are dropped with it, and their charge with them.
pub(crate) struct LabelBitmaps<'t, R> {
    view: &'t R,
    governor: &'t MemoryGovernor,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    /// Only where nothing the statement reads can change while it runs.
    enabled: bool,
    labels: Vec<(LabelId, State)>,
}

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
        }
    }

    /// Counts one test of `label`, and says whether `id` is known to have it without its record.
    pub(crate) fn lists(&mut self, label: LabelId, id: NodeId) -> Result<bool, TraverseError> {
        if !self.enabled {
            return Ok(false);
        }
        let at = match self.labels.iter().position(|(l, _)| *l == label) {
            Some(at) => at,
            None => {
                let counting = State::Counting {
                    tests: 0,
                    build_after: LEAST_TESTS,
                };
                self.labels.push((label, counting));
                self.labels.len() - 1
            }
        };
        if let State::Counting { tests, build_after } = &mut self.labels[at].1 {
            *tests += 1;
            if *tests <= *build_after {
                return Ok(false);
            }
            if *build_after == LEAST_TESTS {
                let share = self.view.label_cardinality(label)? / SHARE;
                if *tests <= share {
                    *build_after = share;
                    return Ok(false);
                }
            }
            self.labels[at].1 = self.build(label)?;
        }
        Ok(match &self.labels[at].1 {
            State::Built { words, .. } => usize::try_from(id.0 / 64)
                .ok()
                .and_then(|word| words.get(word))
                .is_some_and(|word| word & (1 << (id.0 % 64)) != 0),
            _ => false,
        })
    }

    /// The bitmap of `label`, or `Off` where the memory for it or for its cursor is refused.
    fn build(&self, label: LabelId) -> Result<State, TraverseError> {
        check_control(self.cancel.as_ref(), self.deadline)?;
        let cursor = match self.view.label_cursor(label.get(), Some(self.governor)) {
            Ok(cursor) => cursor,
            Err(StorageError::Resource(_)) => return Ok(State::Off),
            Err(error) => return Err(error.into()),
        };
        let Ok(mut charge) = self.governor.try_reserve(MemoryOwner::Query, 0) else {
            return Ok(State::Off);
        };
        let mut words: Vec<u64> = Vec::new();
        for (at, id) in cursor.enumerate() {
            if at % ENTRIES_A_LOOK == ENTRIES_A_LOOK - 1 {
                check_control(self.cancel.as_ref(), self.deadline)?;
            }
            let id = id?;
            let Ok(word) = usize::try_from(id / 64) else {
                return Ok(State::Off);
            };
            if word >= words.len() {
                let more = (word + 1 - words.len()).saturating_mul(size_of::<u64>());
                if charge.try_grow(more).is_err()
                    || words.try_reserve(word + 1 - words.len()).is_err()
                {
                    return Ok(State::Off);
                }
                words.resize(word + 1, 0);
            }
            words[word] |= 1 << (id % 64);
        }
        Ok(State::Built {
            words,
            _charge: charge,
        })
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{CancellationToken, MemoryGovernor, PropMap};
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_traverse::TraverseError;

    use super::{LabelBitmaps, State, LEAST_TESTS};

    /// The answers to `LEAST_TESTS` tests and then one that builds, over 100 nodes of one label.
    fn after_the_tests(
        governor: &MemoryGovernor,
        cancel: Option<CancellationToken>,
        enabled: bool,
    ) -> (Result<bool, TraverseError>, bool) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("label-bitmap").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let label = write.intern_label("P").unwrap();
        let nodes: Vec<_> = (0..100)
            .map(|_| write.create_node(vec![label], PropMap::new()).unwrap())
            .collect();
        write.commit().unwrap();
        let read = db.snapshot_read().unwrap();
        let mut bitmaps = LabelBitmaps::new(&read, governor, cancel, None, enabled);
        for node in nodes.iter().take(LEAST_TESTS as usize) {
            assert!(!bitmaps.lists(label, *node).unwrap());
        }
        let last = bitmaps.lists(label, nodes[99]);
        let refused = matches!(bitmaps.labels.first(), Some((_, State::Off)));
        (last, refused)
    }

    #[test]
    fn a_bitmap_is_built_after_the_tests_and_charged_while_it_lives() {
        let governor = MemoryGovernor::new(1 << 20);
        let (listed, off) = after_the_tests(&governor, None, true);
        assert!(listed.unwrap());
        assert!(!off);
        assert_eq!(governor.in_use(), 0, "the charge goes with the bitmap");
    }

    #[test]
    fn a_refused_bitmap_leaves_the_record_to_be_read() {
        let (listed, off) = after_the_tests(&MemoryGovernor::new(4), None, true);
        assert!(!listed.unwrap());
        assert!(off);
    }

    #[test]
    fn a_cancelled_statement_builds_nothing() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let (listed, _) = after_the_tests(&MemoryGovernor::new(1 << 20), Some(cancel), true);
        assert!(matches!(listed, Err(TraverseError::Cancelled)));
    }

    #[test]
    fn no_bitmap_where_it_is_not_enabled() {
        let (listed, _) = after_the_tests(&MemoryGovernor::new(1 << 20), None, false);
        assert!(!listed.unwrap());
    }
}
