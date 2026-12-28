//! The snapshot lease: one native snapshot co-owned by a parent and any number of owned cursors,
//! the registry that counts leases, and the order in which a cursor lets go of what it holds.
//!
//! Whoever drops last, on whatever thread, releases the native snapshot; the parent's own drop
//! only gives up its share. A leaked share keeps the snapshot held.

use std::{
    cell::Cell,
    marker::PhantomData,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use ouroboros::self_referencing;
use rocksdb::{
    BoundColumnFamily, DBRawIteratorWithThreadMode, ReadOptions, SnapshotWithThreadMode,
};

use crate::{
    kv::{
        family::CfId,
        latch::{Apart, ReaderLatch, WriteLatch},
        traversal::TraversalEntry,
    },
    StorageError,
};

use super::{bound_family, definitions::NativeDb, status::Site, traversal::Scan};

#[cfg(test)]
fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Counts the leases alive on one owner. This is the lease count; the engine's own snapshot
/// property also counts snapshots taken by anyone else, so it is never used as one.
#[derive(Default)]
pub(super) struct LeaseRegistry {
    live: AtomicUsize,
    /// Leases ever opened, released or not.
    #[cfg(any(test, feature = "fault-injection"))]
    opened: AtomicUsize,
    /// Leased snapshot iterators ever requested, whether or not the open succeeded. Transaction-local
    /// iterators are not counted.
    #[cfg(test)]
    iterators: AtomicUsize,
    #[cfg(test)]
    pub(super) trace: Trace,
}

impl LeaseRegistry {
    pub(super) fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(super) fn iterators(&self) -> usize {
        self.iterators.load(Ordering::SeqCst)
    }
}

/// One counted lease: counted in on creation, counted out when dropped.
pub(super) struct Registration {
    registry: Arc<LeaseRegistry>,
}

impl Registration {
    fn new(registry: &Arc<LeaseRegistry>) -> Self {
        registry.live.fetch_add(1, Ordering::SeqCst);
        #[cfg(any(test, feature = "fault-injection"))]
        registry.opened.fetch_add(1, Ordering::SeqCst);
        Self {
            registry: Arc::clone(registry),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        #[cfg(test)]
        self.registry.trace.released();
        self.registry.live.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The database share and the native snapshot taken on it. The snapshot is dropped first. The
/// lease's `Send` and `Sync` rest on the binding's declarations for the database and the snapshot,
/// so threads that share a lease build their read options from it without waiting for each other.
#[self_referencing]
struct LeaseCore {
    db: Arc<NativeDb>,
    #[borrows(db)]
    #[not_covariant]
    snapshot: SnapshotWithThreadMode<'this, NativeDb>,
}

/// The one native snapshot and the registration that counts it. The snapshot goes first, then the
/// database share, then the registration, so the count reads zero only after the engine has
/// released the snapshot.
struct Lease {
    core: LeaseCore,
    /// The owner's latch: a lease reads the engine after the owner may be gone.
    latch: Arc<WriteLatch>,
    _registration: Registration,
}

impl Lease {
    fn register(
        db: Arc<NativeDb>,
        registry: &Arc<LeaseRegistry>,
        latch: Arc<WriteLatch>,
    ) -> Arc<Self> {
        // Counted before the snapshot exists, so the count is never zero while one is held.
        let registration = Registration::new(registry);
        Arc::new(Self {
            core: LeaseCoreBuilder {
                db,
                snapshot_builder: |db: &Arc<NativeDb>| db.snapshot(),
            }
            .build(),
            latch,
            _registration: registration,
        })
    }

    fn db(&self) -> &Arc<NativeDb> {
        self.core.borrow_db()
    }

    /// Read options that read at this lease's snapshot. They hold a raw pointer to it with no
    /// lifetime, so they must not outlive the lease that built them.
    fn read_options(&self) -> ReadOptions {
        self.core.with_snapshot(|snapshot| {
            let mut options = ReadOptions::default();
            options.set_snapshot(snapshot);
            options
        })
    }
}

/// What one reader of a lease counts its cursors on, apart from the lease's other readers. A
/// cursor takes a share of the reader and of its latch, and none of the lease itself.
struct Reader {
    lease: Arc<Lease>,
    latch: ReaderLatch,
}

impl Reader {
    fn new(lease: Arc<Lease>) -> Arc<Apart<Self>> {
        let latch = Arc::new(Apart(Arc::clone(&lease.latch)));
        Arc::new(Apart(Self { lease, latch }))
    }
}

/// One share of a lease. Dropping it gives up that share only. It is what the owner's
/// `begin_read` registers, and what `into_txn` hands from a probe snapshot to the snapshot that
/// carries the real retention token. Exclusive to one owner at a time: it is not `Clone` and not
/// `Sync`.
pub(crate) struct RocksSnapshotHandle {
    reader: Arc<Apart<Reader>>,
    _exclusive: PhantomData<Cell<()>>,
}

impl RocksSnapshotHandle {
    /// Takes one native snapshot of `db` and counts it.
    pub(super) fn register(
        db: &Arc<NativeDb>,
        registry: &Arc<LeaseRegistry>,
        latch: &Arc<WriteLatch>,
    ) -> Self {
        Self {
            reader: Reader::new(Lease::register(Arc::clone(db), registry, Arc::clone(latch))),
            _exclusive: PhantomData,
        }
    }

    /// Another share of the same lease, for the same reader.
    pub(super) fn share(&self) -> Self {
        Self {
            reader: Arc::clone(&self.reader),
            _exclusive: PhantomData,
        }
    }

    /// Another share of the same lease, for another reader.
    pub(super) fn fork(&self) -> Self {
        Self {
            reader: Reader::new(Arc::clone(&self.reader.0.lease)),
            _exclusive: PhantomData,
        }
    }

    pub(super) fn db(&self) -> &NativeDb {
        self.reader.0.lease.db()
    }

    pub(super) fn latch(&self) -> &ReaderLatch {
        &self.reader.0.latch
    }

    /// The value stored under `key` in `family` at this lease's snapshot. The read options that
    /// carry the snapshot (a raw pointer with no lifetime) never leave this file: each is built,
    /// used and dropped inside an operation that borrows the handle.
    pub(super) fn get(&self, family: CfId, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.reader.0.lease.latch.forced_read()?;
        let db = self.db();
        let family_handle = bound_family(db, family)?;
        db.get_cf_opt(&family_handle, key, &self.reader.0.lease.read_options())
            .map_err(|error| self.reader.0.lease.latch.engine_status(&error, Site::Read))
    }

    /// As [`Self::get`], but lends the engine-pinned bytes to `inspect` instead of copying them.
    pub(super) fn inspect<T>(
        &self,
        family: CfId,
        key: &[u8],
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        self.reader.0.lease.latch.forced_read()?;
        let db = self.db();
        let family_handle = bound_family(db, family)?;
        let value = db
            .get_pinned_cf_opt(&family_handle, key, &self.reader.0.lease.read_options())
            .map_err(|error| self.reader.0.lease.latch.engine_status(&error, Site::Read))?;
        inspect(value.as_deref())
    }

    /// The number of rows in `family` at this lease's snapshot, by iterating them.
    pub(super) fn count(&self, family: CfId) -> Result<u64, StorageError> {
        self.reader.0.lease.latch.forced_read()?;
        let db = self.db();
        let family_handle = bound_family(db, family)?;
        let mut iter = db.raw_iterator_cf_opt(&family_handle, self.reader.0.lease.read_options());
        iter.seek_to_first();
        let mut count = 0u64;
        while iter.valid() {
            count += 1;
            iter.next();
        }
        iter.status()
            .map_err(|error| self.reader.0.lease.latch.engine_status(&error, Site::Read))?;
        Ok(count)
    }
}

/// The lease share, database share, column-family handle and iterator one cursor owns.
#[self_referencing]
struct CursorInner {
    lease: Arc<Lease>,
    db: Arc<NativeDb>,
    #[borrows(db)]
    #[covariant]
    cf: Arc<BoundColumnFamily<'this>>,
    #[borrows(db, cf)]
    #[not_covariant]
    iter: DBRawIteratorWithThreadMode<'this, NativeDb>,
}

/// An owned raw iterator over one family at a lease's snapshot. `Send` and `'static`: it borrows
/// nothing from the owner that created the lease.
pub(super) struct LeasedIter {
    /// `Some` until `drop`, which takes it so that the teardown order is explicit.
    inner: Option<CursorInner>,
    _exclusive: PhantomData<Cell<()>>,
}

impl LeasedIter {
    /// The iterator takes over the end of `scan`, which is the only scan to drive it with.
    pub(super) fn open(
        handle: &RocksSnapshotHandle,
        family: CfId,
        scan: &mut Scan,
    ) -> Result<Self, StorageError> {
        let lease = Arc::clone(&handle.reader.0.lease);
        #[cfg(test)]
        lease
            ._registration
            .registry
            .iterators
            .fetch_add(1, Ordering::SeqCst);
        let db = Arc::clone(lease.db());
        let mut read_options = lease.read_options();
        scan.bound_engine(&mut read_options);
        let inner = CursorInnerTryBuilder {
            lease,
            db,
            cf_builder: |db: &Arc<NativeDb>| bound_family(db, family),
            iter_builder: |db: &Arc<NativeDb>, cf: &Arc<BoundColumnFamily<'_>>| {
                Ok::<_, StorageError>(db.raw_iterator_cf_opt(cf, read_options))
            },
        }
        .try_build()?;
        Ok(Self {
            inner: Some(inner),
            _exclusive: PhantomData,
        })
    }

    /// Whether this iterator reads at `handle`'s snapshot.
    pub(super) fn reads(&self, handle: &RocksSnapshotHandle) -> bool {
        let inner = self.inner.as_ref();
        let inner = inner.expect("the iterator is present until drop");
        Arc::ptr_eq(inner.borrow_lease(), &handle.reader.0.lease)
    }

    pub(super) fn advance(&mut self, scan: &mut Scan) -> Result<bool, StorageError> {
        self.inner
            .as_mut()
            .expect("the iterator is present until drop")
            .with_iter_mut(|iter| scan.advance(iter))
    }

    /// Drives the iterator directly, for a caller that keeps its own place.
    pub(super) fn with_iter<T>(
        &mut self,
        drive: impl FnOnce(&mut DBRawIteratorWithThreadMode<'_, NativeDb>) -> T,
    ) -> T {
        self.inner
            .as_mut()
            .expect("the iterator is present until drop")
            .with_iter_mut(drive)
    }

    pub(super) fn current<'a>(&'a mut self, scan: &Scan) -> TraversalEntry<'a> {
        self.inner
            .as_mut()
            .expect("the iterator is present until drop")
            .with_iter_mut(|iter| scan.current(iter))
    }
}

impl Drop for LeasedIter {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            // `into_heads` drops the iterator and then the column-family handle before it
            // returns the database and lease shares, so the lease can release the native snapshot
            // only after both are gone, whatever order the fields are declared in.
            let heads = inner.into_heads();
            #[cfg(test)]
            heads.lease._registration.registry.trace.iterator_gone();
            drop(heads.db);
            drop(heads.lease);
        }
    }
}

/// What tests observe of release and teardown order, using only drop hooks.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Trace {
    clock: AtomicUsize,
    watched: std::sync::Mutex<Option<Arc<NativeDb>>>,
    releases: std::sync::Mutex<Vec<Release>>,
    iterators_gone: std::sync::Mutex<Vec<usize>>,
}

/// One lease release: when, and how many native snapshots the engine still counted at that moment.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Release {
    pub(super) stamp: usize,
    pub(super) native_snapshots: Option<u64>,
}

#[cfg(test)]
impl Trace {
    /// Reads the engine's snapshot count on `db` at every later release.
    pub(super) fn watch(&self, db: Arc<NativeDb>) {
        *lock(&self.watched) = Some(db);
    }

    pub(super) fn releases(&self) -> Vec<Release> {
        lock(&self.releases).clone()
    }

    /// Everything recorded since the last call: the releases and the iterator-gone stamps.
    pub(super) fn take(&self) -> (Vec<Release>, Vec<usize>) {
        (
            std::mem::take(&mut *lock(&self.releases)),
            std::mem::take(&mut *lock(&self.iterators_gone)),
        )
    }

    fn tick(&self) -> usize {
        self.clock.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn released(&self) {
        let native_snapshots = lock(&self.watched).as_ref().and_then(|db| {
            db.property_int_value(rocksdb::properties::NUM_SNAPSHOTS.as_c_str())
                .ok()
                .flatten()
        });
        let stamp = self.tick();
        lock(&self.releases).push(Release {
            stamp,
            native_snapshots,
        });
    }

    fn iterator_gone(&self) {
        let stamp = self.tick();
        lock(&self.iterators_gone).push(stamp);
    }
}

#[cfg(test)]
mod tests {
    use crate::kv::owner::DatabaseOwner;
    use std::sync::Barrier;

    use rocksdb::{BoundColumnFamily, DBRawIteratorWithThreadMode, SnapshotWithThreadMode};

    use crate::{
        kv::{
            codec::LogicalValue,
            point::{PointRead, ValueGuard},
            traversal::{OwnedTraversal, SnapshotTraversal, TraversalBound, TraversalBounds},
        },
        tables,
    };

    use super::super::{
        fixtures::{
            assert_codec, assert_not_impl, catalog_row, collect_owned, commit_changes,
            damaged_nodes_store, edge_record, expect_err, fresh_owner, job_record,
            native_snapshots, reopen, resolve, samples, watched_owner, write_all_samples, Owned,
        },
        scratch::ScratchDir,
        snapshot::{RocksSnapshot, RocksTraversal},
        RocksDatabaseOwner,
    };
    use crate::prop_index::{CatalogRow, JobRecord};

    use super::*;

    enum Holder {
        Parent(RocksSnapshot<()>),
        Cursor(Box<RocksTraversal<()>>),
    }

    fn permutations(n: usize) -> Vec<Vec<usize>> {
        fn extend(rest: &mut Vec<usize>, chosen: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            if rest.is_empty() {
                out.push(chosen.clone());
                return;
            }
            for position in 0..rest.len() {
                let item = rest.remove(position);
                chosen.push(item);
                extend(rest, chosen, out);
                chosen.pop();
                rest.insert(position, item);
            }
        }
        let mut out = Vec::new();
        extend(&mut (0..n).collect(), &mut Vec::new(), &mut out);
        out
    }

    fn sample_row(family: CfId) -> (Vec<u8>, Vec<u8>) {
        let sample = samples()
            .into_iter()
            .find(|sample| sample.family == family)
            .unwrap();
        (sample.raw_key, sample.raw_value)
    }

    /// One release, recorded after the engine already counted zero snapshots, and every iterator
    /// destroyed before it.
    fn assert_released_once_after_every_iterator(owner: &RocksDatabaseOwner, cursors: usize) {
        let (releases, gone) = owner.leases.trace.take();
        assert_eq!(releases.len(), 1, "the snapshot is released exactly once");
        assert_eq!(releases[0].native_snapshots, Some(0));
        assert_eq!(gone.len(), cursors);
        assert!(
            gone.iter().all(|stamp| *stamp < releases[0].stamp),
            "an iterator outlived the release: {gone:?} against {releases:?}"
        );
    }

    #[test]
    fn every_drop_order_of_the_parent_and_three_cursors_releases_once_after_the_last_owner() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let orders = permutations(4);
        assert_eq!(orders.len(), 24);
        for order in orders {
            let parent = owner.begin_read().unwrap();
            let mut holders: Vec<Option<Holder>> = [CfId::Nodes, CfId::OutAdj, CfId::LabelIndex]
                .into_iter()
                .map(|family| {
                    Some(Holder::Cursor(Box::new(
                        parent.traverse(family, TraversalBounds::UNBOUNDED).unwrap(),
                    )))
                })
                .collect();
            holders.push(Some(Holder::Parent(parent)));
            for (step, index) in order.iter().enumerate() {
                assert_eq!(owner.leases.live(), 1, "order {order:?} step {step}");
                assert_eq!(
                    native_snapshots(&owner),
                    Some(1),
                    "order {order:?} step {step}"
                );
                assert!(owner.leases.trace.releases().is_empty());
                match holders[*index].take().unwrap() {
                    Holder::Parent(parent) => drop(parent),
                    Holder::Cursor(mut cursor) => {
                        if *index == 0 {
                            assert!(cursor.next_entry().unwrap().is_some());
                        }
                        drop(cursor);
                    }
                }
            }
            assert_eq!(owner.leases.live(), 0, "order {order:?}");
            assert_eq!(native_snapshots(&owner), Some(0), "order {order:?}");
            assert_released_once_after_every_iterator(&owner, 3);
        }
    }

    #[test]
    fn dropping_the_parent_first_leaves_the_snapshot_to_the_cursors() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let mut nodes = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let mut out_adj = parent
            .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(parent);

        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.releases().is_empty());
        assert_eq!(collect_owned(&mut nodes), vec![sample_row(CfId::Nodes)]);
        assert_eq!(owner.leases.live(), 1);
        assert!(owner.leases.trace.releases().is_empty());
        drop(nodes);
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(collect_owned(&mut out_adj), vec![sample_row(CfId::OutAdj)]);
        assert_eq!(owner.leases.live(), 0, "draining the last cursor releases");
        assert_eq!(native_snapshots(&owner), Some(0));
        assert_released_once_after_every_iterator(&owner, 2);
        drop(out_adj);
        let (releases, gone) = owner.leases.trace.take();
        assert!(
            releases.is_empty() && gone.is_empty(),
            "dropping adds nothing"
        );
    }

    #[test]
    fn the_last_cursor_dropped_on_another_thread_releases_the_snapshot_there() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let here = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let there = parent
            .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(parent);
        drop(here);
        assert_eq!(owner.leases.live(), 1);
        std::thread::spawn(move || drop(there)).join().unwrap();
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
        assert_released_once_after_every_iterator(&owner, 2);
    }

    #[test]
    fn seven_cursors_each_on_its_own_thread_read_one_snapshot() {
        let families = [
            CfId::OutAdj,
            CfId::InAdj,
            CfId::LabelIndex,
            CfId::Nodes,
            CfId::PropIndex,
            CfId::OutPair,
            CfId::Degree,
        ];
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let cursors: Vec<_> = families
            .iter()
            .map(|family| {
                parent
                    .traverse(*family, TraversalBounds::UNBOUNDED)
                    .unwrap()
            })
            .collect();
        drop(parent);
        assert_eq!(owner.leases.live(), 1);

        let barrier = Arc::new(Barrier::new(families.len()));
        let registry = Arc::clone(&owner.leases);
        let threads: Vec<_> = cursors
            .into_iter()
            .map(|mut cursor| {
                let barrier = Arc::clone(&barrier);
                let registry = Arc::clone(&registry);
                std::thread::spawn(move || {
                    barrier.wait();
                    let live = registry.live();
                    barrier.wait();
                    assert_eq!(live, 1, "N cursors share one lease");
                    collect_owned(&mut cursor)
                })
            })
            .collect();
        for (family, thread) in families.into_iter().zip(threads) {
            assert_eq!(
                thread.join().unwrap(),
                vec![sample_row(family)],
                "{family:?}"
            );
        }
        assert_eq!(owner.leases.live(), 0);
        assert_released_once_after_every_iterator(&owner, 7);
    }

    #[test]
    fn owned_types_are_send_and_static_and_not_sync_and_binding_declarations_are_recorded() {
        fn assert_send_static<T: Send + 'static>() {}
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_static::<RocksSnapshot<std::sync::Arc<u8>>>();
        assert_send_static::<RocksTraversal<std::sync::Arc<u8>>>();
        assert_send_static::<RocksSnapshotHandle>();
        assert_send_static::<<RocksSnapshot<std::sync::Arc<u8>> as SnapshotTraversal>::Cursor>();
        assert_send_sync::<Lease>();

        assert_not_impl!(RocksSnapshot<()>: Sync);
        assert_not_impl!(RocksTraversal<()>: Sync);
        assert_not_impl!(RocksSnapshotHandle: Sync);
        assert_not_impl!(RocksSnapshot<()>: Clone);
        assert_not_impl!(RocksTraversal<()>: Clone);
        assert_not_impl!(RocksSnapshotHandle: Clone);

        // The binding's own declarations that the lease and the cursor rely on; Grax adds none.
        // A binding change that drops one fails here.
        assert_send_sync::<NativeDb>();
        assert_send_sync::<BoundColumnFamily<'static>>();
        assert_send_sync::<SnapshotWithThreadMode<'static, NativeDb>>();
        assert_send_sync::<DBRawIteratorWithThreadMode<'static, NativeDb>>();
    }

    #[test]
    fn a_forgotten_cursor_keeps_the_snapshot_held() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        std::mem::forget(cursor);
        drop(parent);
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.releases().is_empty());
    }

    #[test]
    fn a_forgotten_parent_keeps_the_snapshot_held() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        std::mem::forget(parent);
        drop(cursor);
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.releases().is_empty());
    }

    /// Polls a finished cursor and expects nothing further, and then no change on drop.
    fn assert_finished_and_inert(owner: &RocksDatabaseOwner, mut cursor: RocksTraversal<()>) {
        for _ in 0..3 {
            assert!(cursor.next_entry().unwrap().is_none());
        }
        assert_eq!(owner.leases.live(), 0);
        drop(cursor);
        let (releases, gone) = owner.leases.trace.take();
        assert!(releases.is_empty() && gone.is_empty(), "drop adds nothing");
    }

    #[test]
    fn a_drained_cursor_releases_the_snapshot_before_it_is_dropped() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let mut cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(parent);

        assert!(cursor.next_entry().unwrap().is_some());
        assert_eq!(owner.leases.live(), 1, "an unfinished cursor holds");
        assert!(cursor.next_entry().unwrap().is_none());
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
        assert_released_once_after_every_iterator(&owner, 1);
        assert_finished_and_inert(&owner, cursor);
    }

    #[test]
    fn an_empty_cursor_releases_at_its_first_poll() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let mut cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(parent);
        assert_eq!(owner.leases.live(), 1);
        assert!(cursor.next_entry().unwrap().is_none());
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
        let (releases, gone) = owner.leases.trace.take();
        assert_eq!((releases.len(), gone.len()), (1, 1));
        assert_finished_and_inert(&owner, cursor);
    }

    #[test]
    fn a_drained_cursor_leaves_its_parent_and_siblings_holding() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let mut drained = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let sibling = parent
            .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
            .unwrap();
        collect_owned(&mut drained);
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.releases().is_empty());
        drop(parent);
        assert_eq!(owner.leases.live(), 1);
        std::thread::spawn(move || drop(sibling)).join().unwrap();
        assert_eq!(owner.leases.live(), 0);
        assert_released_once_after_every_iterator(&owner, 2);
    }

    #[test]
    fn an_advanced_cursor_dropped_on_another_thread_releases_there() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();
        let mut cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(parent);
        assert!(cursor.next_entry().unwrap().is_some());
        std::thread::spawn(move || drop(cursor)).join().unwrap();
        assert_eq!(owner.leases.live(), 0);
        assert_released_once_after_every_iterator(&owner, 1);
    }

    #[test]
    fn the_first_engine_error_releases_and_later_polls_are_empty() {
        let dir = ScratchDir::new();
        let owner = damaged_nodes_store(&dir);
        owner.leases.trace.watch(Arc::clone(&owner.inner));
        let token = Arc::new(());
        let handle = owner.begin_read().unwrap().into_txn();
        let snapshot = RocksSnapshot::new(handle, Arc::clone(&token));
        let mut cursor = snapshot
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(snapshot);
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(Arc::strong_count(&token), 2);
        assert!(matches!(
            cursor.next_entry(),
            Err(crate::StorageError::Corrupt(_))
        ));
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
        assert_eq!(
            Arc::strong_count(&token),
            1,
            "the token went with the error"
        );
        assert_released_once_after_every_iterator(&owner, 1);
        for _ in 0..3 {
            assert!(cursor.next_entry().unwrap().is_none());
        }
        drop(cursor);
        let (releases, gone) = owner.leases.trace.take();
        assert!(releases.is_empty() && gone.is_empty(), "drop adds nothing");
    }

    /// The families no public cursor reads.
    const INTERNAL_FAMILIES: [CfId; 12] = [
        CfId::Degree,
        CfId::OutPair,
        CfId::Meta,
        CfId::Edges,
        CfId::SelfLoopDegree,
        CfId::IndexCatalog,
        CfId::IndexJobs,
        CfId::LabelRev,
        CfId::ReltypeRev,
        CfId::PropkeyRev,
        CfId::StatReltypeCount,
        CfId::IndexByDefinition,
    ];

    /// A well-formed key of the same kind `step` rows after `key`.
    fn after(key: &Owned, step: u8) -> Owned {
        match key {
            Owned::U32(value) => Owned::U32(value + u32::from(step)),
            Owned::U64(value) => Owned::U64(value + u64::from(step)),
            Owned::Utf8(_) => Owned::Utf8(
                ["blob0", "blob1", "blob2", "blob3", "blob4", "blob5"][usize::from(step)],
            ),
            Owned::Bytes(bytes) => {
                let mut bytes = bytes.clone();
                *bytes.last_mut().unwrap() += step;
                Owned::Bytes(bytes)
            }
            Owned::Unit => Owned::Unit,
        }
    }

    /// A different well-formed value for `family`; a unit value has none. The postcard families
    /// are re-encoded from a changed record so the bytes stay decodable.
    fn changed(family: CfId, value: &Owned) -> Owned {
        let record = |bytes: Result<Vec<u8>, crate::StorageError>| Owned::Bytes(bytes.unwrap());
        match (family, value) {
            (CfId::Edges, _) => record(crate::record::encode(&crate::record::EdgeRecord {
                ty: grax_core::RelTypeId(5),
                ..edge_record()
            })),
            (CfId::IndexCatalog, _) => record(crate::record::encode(&CatalogRow {
                watermark: Some(10),
                ..catalog_row()
            })),
            (CfId::IndexJobs, _) => record(crate::record::encode(&JobRecord {
                progress: Some(8),
                ..job_record()
            })),
            (_, Owned::U32(value)) => Owned::U32(value + 1),
            (_, Owned::U64(value)) => Owned::U64(value + 1),
            (_, Owned::Utf8(_)) => Owned::Utf8("other"),
            (_, Owned::Bytes(bytes)) => {
                let mut bytes = bytes.clone();
                *bytes.last_mut().unwrap() ^= 0xFF;
                Owned::Bytes(bytes)
            }
            (_, Owned::Unit) => Owned::Unit,
        }
    }

    fn sample_of(family: CfId) -> (Owned, Owned) {
        let sample = samples()
            .into_iter()
            .find(|sample| sample.family == family)
            .unwrap();
        (sample.key, sample.value)
    }

    /// Empty and then non-empty exhaustion with the finished cursor still held.
    #[test]
    fn internal_cursors_release_when_drained_empty_or_not_while_still_held() {
        for family in INTERNAL_FAMILIES {
            let dir = ScratchDir::new();
            let owner = watched_owner(&dir);
            let (key, _) = sample_of(family);
            let absent = key.missing();
            for (bounds, rows) in [
                (
                    TraversalBounds {
                        start: TraversalBound::Included(absent.logical()),
                        end: TraversalBound::Included(absent.logical()),
                    },
                    0,
                ),
                (TraversalBounds::UNBOUNDED, 1),
            ] {
                let parent = owner.begin_read().unwrap();
                let mut cursor = parent.traverse(family, bounds).unwrap();
                drop(parent);
                assert_eq!(owner.leases.live(), 1, "{family:?}");
                assert_eq!(native_snapshots(&owner), Some(1), "{family:?}");
                let drained = collect_owned(&mut cursor);
                assert!(drained.len() >= rows, "{family:?}");
                assert_eq!(drained.is_empty(), rows == 0, "{family:?}");
                assert_eq!(owner.leases.live(), 0, "{family:?}");
                assert_eq!(native_snapshots(&owner), Some(0), "{family:?}");
                assert_released_once_after_every_iterator(&owner, 1);
                assert_finished_and_inert(&owner, cursor);
            }
        }
    }

    #[test]
    fn internal_cursors_keep_reading_their_snapshot_across_later_commits() {
        for family in INTERNAL_FAMILIES {
            for read_before_commit in [0usize, 2] {
                let dir = ScratchDir::new();
                let owner = watched_owner(&dir);
                let (key, value) = sample_of(family);
                let seeded: Vec<_> = (1..=4)
                    .map(|step| (family, after(&key, step), value.clone()))
                    .collect();
                commit_changes(&owner, &seeded, &[]);

                let parent = owner.begin_read().unwrap();
                let opened = owner.leases.opened();
                let mut old_rows = parent.traverse(family, TraversalBounds::UNBOUNDED).unwrap();
                let mut cursor = parent.traverse(family, TraversalBounds::UNBOUNDED).unwrap();
                drop(parent);
                let old = collect_owned(&mut old_rows);
                drop(old_rows);
                assert!(old.len() >= 5, "{family:?}");
                let (releases, gone) = owner.leases.trace.take();
                assert!(releases.is_empty() && gone.len() == 1, "{family:?}");

                let mut seen = Vec::new();
                for _ in 0..read_before_commit {
                    let entry = cursor.next_entry().unwrap().unwrap();
                    seen.push((entry.key().to_vec(), entry.value().to_vec()));
                }
                let updated = (family, after(&key, 3), changed(family, &value));
                let inserted = (family, after(&key, 5), value.clone());
                let mut expected: std::collections::BTreeMap<_, _> = old.iter().cloned().collect();
                if value.expected_bytes().is_empty() {
                    commit_changes(
                        &owner,
                        std::slice::from_ref(&inserted),
                        &[(family, after(&key, 3))],
                    );
                    expected.remove(&after(&key, 3).expected_bytes());
                } else {
                    commit_changes(&owner, &[updated.clone(), inserted.clone()], &[]);
                    expected.insert(updated.1.expected_bytes(), updated.2.expected_bytes());
                }
                expected.insert(inserted.1.expected_bytes(), inserted.2.expected_bytes());

                if family == CfId::Meta {
                    // Every commit advances the stored commit sequence.
                    let row = expected.get_mut(tables::M_COMMIT_SEQ.as_bytes()).unwrap();
                    *row = (u64::from_be_bytes(row.as_slice().try_into().unwrap()) + 1)
                        .to_be_bytes()
                        .to_vec();
                }
                seen.extend(collect_owned(&mut cursor));
                assert_eq!(seen, old, "{family:?} read {read_before_commit}");
                assert_eq!(owner.leases.opened(), opened, "{family:?}");
                assert_eq!(owner.leases.live(), 0, "{family:?}");
                assert_eq!(native_snapshots(&owner), Some(0), "{family:?}");
                assert_released_once_after_every_iterator(&owner, 1);

                let fresh = owner.begin_read().unwrap();
                let now =
                    collect_owned(&mut fresh.traverse(family, TraversalBounds::UNBOUNDED).unwrap());
                assert_eq!(owner.leases.opened(), opened + 1, "{family:?}");
                assert_eq!(now, expected.into_iter().collect::<Vec<_>>(), "{family:?}");
                drop(fresh);
                drop(cursor);
                assert_eq!(owner.leases.live(), 0, "{family:?}");
            }
        }
    }

    #[test]
    fn the_lease_count_is_the_registry_not_the_engine_property() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        assert_eq!(owner.leases.live(), 0);

        let foreign = owner.inner.snapshot();
        let lease = owner.begin_read().unwrap();
        assert_eq!(owner.leases.live(), 1);
        assert_eq!(
            native_snapshots(&owner),
            Some(2),
            "the engine also counts a snapshot nobody leased"
        );
        let second = owner.begin_read().unwrap();
        assert_eq!(owner.leases.live(), 2);
        assert_eq!(native_snapshots(&owner), Some(3));
        drop(foreign);
        assert_eq!(owner.leases.live(), 2);
        assert_eq!(native_snapshots(&owner), Some(2));
        drop((lease, second));
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
    }

    #[test]
    fn a_failed_cursor_derivation_leaves_no_trace_and_no_extra_lease() {
        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);
        let parent = owner.begin_read().unwrap();

        assert_codec(
            parent.traverse(CfId::LabelFwd, TraversalBounds::UNBOUNDED),
            "snapshot traversal is unsupported for family label_fwd",
        );
        let wrong_kind = TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Utf8("not an id")),
            end: TraversalBound::Unbounded,
        };
        let error = parent.traverse(CfId::Nodes, wrong_kind).err().unwrap();
        assert!(matches!(error, crate::StorageError::Codec(text) if text.starts_with("WrongKind")));

        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.take().1.is_empty());
        drop(parent);
        assert_released_once_after_every_iterator(&owner, 0);
    }

    #[test]
    fn hand_off_keeps_one_lease_and_the_token_outlives_the_last_release() {
        #[derive(Clone)]
        struct Token(Arc<TokenInner>);
        struct TokenInner {
            registry: Arc<LeaseRegistry>,
            leases_at_drop: Arc<AtomicUsize>,
        }
        impl Drop for TokenInner {
            fn drop(&mut self) {
                self.leases_at_drop
                    .store(self.registry.live(), Ordering::SeqCst);
            }
        }

        let dir = ScratchDir::new();
        let owner = watched_owner(&dir);

        let probe = owner.begin_read().unwrap();
        let commit_seq = probe
            .point_get(CfId::Meta, LogicalValue::Utf8(tables::M_COMMIT_SEQ))
            .unwrap()
            .unwrap();
        assert_eq!(commit_seq.as_bytes(), 1u64.to_be_bytes());
        let handle = probe.into_txn();
        assert_eq!(owner.leases.live(), 1, "the hand-off releases nothing");
        assert_eq!(native_snapshots(&owner), Some(1));
        assert!(owner.leases.trace.releases().is_empty());

        let leases_at_drop = Arc::new(AtomicUsize::new(usize::MAX));
        let token = Token(Arc::new(TokenInner {
            registry: Arc::clone(&owner.leases),
            leases_at_drop: Arc::clone(&leases_at_drop),
        }));
        let witness = Arc::downgrade(&token.0);
        let snapshot = RocksSnapshot::new(handle, token);
        assert_eq!(owner.leases.live(), 1);
        let mut first = snapshot
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let second = snapshot
            .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(witness.strong_count(), 1, "the reader holds the token once");
        assert_eq!(
            snapshot.token_holders(),
            3,
            "the parent and each cursor share that hold"
        );
        assert_eq!(collect_owned(&mut first), vec![sample_row(CfId::Nodes)]);
        assert_eq!(
            snapshot.token_holders(),
            2,
            "a drained cursor gives up its share"
        );

        drop(snapshot);
        assert_eq!(witness.strong_count(), 1);
        drop(first);
        assert_eq!(
            witness.strong_count(),
            1,
            "the token lives as long as an unfinished cursor"
        );
        assert_eq!(owner.leases.live(), 1);
        drop(second);
        assert_eq!(witness.strong_count(), 0);
        assert_eq!(
            leases_at_drop.load(Ordering::SeqCst),
            0,
            "the token went after the lease was released"
        );
        assert_released_once_after_every_iterator(&owner, 2);
    }

    #[test]
    fn the_database_handle_is_shared_and_released_with_the_last_owner() {
        let busy = |dir: &ScratchDir| {
            let error = expect_err(RocksDatabaseOwner::open(&resolve(&dir.store()), 0));
            assert!(
                matches!(error, crate::StorageError::DatabaseBusy { .. }),
                "{error:?}"
            );
        };
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let parent = owner.begin_read().unwrap();
        let mut cursor = parent
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        drop(owner);
        busy(&dir);

        assert_eq!(collect_owned(&mut cursor), vec![sample_row(CfId::Nodes)]);
        let nodes = samples()
            .into_iter()
            .find(|sample| sample.family == CfId::Nodes)
            .unwrap();
        let hit = parent
            .point_get(CfId::Nodes, nodes.key.logical())
            .unwrap()
            .unwrap();
        assert_eq!(hit.as_bytes(), nodes.raw_value);
        drop(cursor);
        busy(&dir);
        drop(parent);
        drop(reopen(&dir));
    }
}
