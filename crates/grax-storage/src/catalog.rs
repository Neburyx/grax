//! Dictionary interning (label/reltype/propkey name ↔ id) and the shared, bounded,
//! **non-authoritative** read cache (ADR-041/048).
//!
//! Two safety directions:
//! - **the cache never gets ahead of durable state**: interning during a `WriteTxn` writes the
//!   authoritative durable dictionary tables directly (so an unwritten/rolled-back mapping rolls
//!   back with the rest of the txn), and only records a **transaction-local overlay** of what was
//!   touched; the overlay is merged into the shared cache **after** `commit()` returns `Ok`
//!   (`db.rs`'s `WriteTxn::commit`) — a rollback/abort/panic simply drops the overlay untouched.
//! - **the cache never becomes authoritative the other way**: every lookup path falls back to the
//!   durable tables on a cache miss ([`StoreCatalog`]), and a skipped/failed cache publish (budget
//!   pressure, a poisoned shard, or — in test builds only — an injected panic) can never turn a
//!   successful commit into a reported failure. [`DictCache::publish`] never returns an error and
//!   never lets a panic escape (Slice 04c): it is called from `WriteTxn::commit` **after** the write
//!   transaction has durably committed and **before** the one post-commit scheduler wake, so an
//!   escaping panic would both suppress that wake and deny the caller the committed result
//!   (ADR-041/048). Instead it isolates any panic around the narrow map insert, invalidates the
//!   affected forward+reverse entry, and rolls its reserved budget back, leaving the cache safely
//!   *behind* durable state; every lookup then recovers a poisoned shard and falls back to the
//!   durable tables.
//!
//! **What the cache means for snapshots.** The cache is a best-effort fast path for mappings that
//! were durably committed. It can be ahead of a snapshot opened earlier, and it can lack a name
//! that was committed (a publication skipped under budget pressure), so it guarantees neither a
//! complete latest state nor snapshot consistency. A [`StoreCatalog`] held across a later commit
//! therefore answers a lookup from the cache when the cache has the name and from its own snapshot
//! otherwise: neither that snapshot's state nor one latest state. That is acceptable for a write
//! view and never a snapshot-faithful source. A caller that needs one coherent state reads through
//! [`RefCatalog`] over a held read product, which never consults the cache. "Durably committed"
//! holds for every pair the shared cache returns and for a snapshot-backed owning catalog; a
//! transaction-local [`StoreCatalog`] can also return its own uncommitted interning through the
//! durable fallback, and applies the ingest policy before any cache hit.

use crate::{Catalog, LocalRead, QueryReadProduct, SnapshotRead, StorageError};
use grax_core::resource::{MemoryGovernor, MemoryOwner, Reservation};
use grax_core::{LabelId, PropKeyId, RelTypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

fn io<E: std::fmt::Display>(e: E) -> StorageError {
    StorageError::Io(e.to_string())
}

/// Which dictionary a name/id belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DictKind {
    Label,
    RelType,
    PropKey,
}

#[derive(Default)]
struct CacheMaps {
    fwd: HashMap<String, u32>,
    rev: HashMap<u32, String>,
}

/// Lock a cache shard, recovering from poisoning. The cache is non-authoritative (ADR-041/048): a
/// panic that poisoned a shard (a partial [`DictCache::publish`], including the crate-only test fault
/// seam) left at most a single entry that `publish` then invalidates, so recovering the inner maps
/// and continuing is always correct — a poisoned shard must never make a lookup panic and thereby
/// skip durable fallback (Slice 04c).
fn lock_maps(m: &Mutex<CacheMaps>) -> MutexGuard<'_, CacheMaps> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The shared, bounded, non-authoritative dictionary read cache. Owned per `Database`.
pub struct DictCache {
    /// Fixed `MemoryOwner::Dictionaries` budget reservation held for the cache's lifetime.
    _reservation: Reservation,
    budget_bytes: usize,
    used_bytes: AtomicUsize,
    labels: Mutex<CacheMaps>,
    reltypes: Mutex<CacheMaps>,
    propkeys: Mutex<CacheMaps>,
    /// **Crate-only, test-build-only** one-shot fault seam (Slice 04c): when armed, the next
    /// [`DictCache::publish`] panics *after* inserting the forward entry but *before* the reverse
    /// entry, to exercise partial-publication cleanup and mutex-poison recovery on the post-durable
    /// boundary. `#[cfg(test)]` so it is compiled only into `grax-storage`'s own unit-test build —
    /// never a dependency or production build, and unreachable from integration tests (which link the
    /// non-`cfg(test)` library). Armed/observed only by focused unit tests; no public API.
    #[cfg(test)]
    fail_next_publish: std::sync::atomic::AtomicBool,
    /// Every name handed to [`DictCache::publish`], in the order of the calls.
    #[cfg(test)]
    published: Mutex<Vec<(DictKind, String)>>,
}

impl DictCache {
    pub fn new(governor: &MemoryGovernor, budget_bytes: usize) -> Result<Self, StorageError> {
        let reservation = governor
            .try_reserve(MemoryOwner::Dictionaries, budget_bytes)
            .map_err(io)?;
        Ok(DictCache {
            _reservation: reservation,
            budget_bytes,
            used_bytes: AtomicUsize::new(0),
            labels: Mutex::new(CacheMaps::default()),
            reltypes: Mutex::new(CacheMaps::default()),
            propkeys: Mutex::new(CacheMaps::default()),
            #[cfg(test)]
            fail_next_publish: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            published: Mutex::default(),
        })
    }

    fn maps(&self, kind: DictKind) -> &Mutex<CacheMaps> {
        match kind {
            DictKind::Label => &self.labels,
            DictKind::RelType => &self.reltypes,
            DictKind::PropKey => &self.propkeys,
        }
    }

    /// Cache-only lookup (never touches the durable tables). `None` means "unknown to the cache",
    /// not "does not exist" — callers (`StoreCatalog`) must fall back to the durable tables.
    /// Poison-tolerant: a shard poisoned by a failed publish still serves lookups (recovered), so it
    /// never panics before the durable fallback (Slice 04c).
    pub fn get_id(&self, kind: DictKind, name: &str) -> Option<u32> {
        lock_maps(self.maps(kind)).fwd.get(name).copied()
    }
    pub fn get_name(&self, kind: DictKind, id: u32) -> Option<String> {
        lock_maps(self.maps(kind)).rev.get(&id).cloned()
    }

    /// Try to reserve `approx` cache bytes against the fixed budget; `false` under budget pressure
    /// (the caller then skips the publish). Lock-free CAS so concurrent publishers stay bounded.
    fn reserve(&self, approx: usize) -> bool {
        loop {
            let cur = self.used_bytes.load(Ordering::Acquire);
            let next = match cur.checked_add(approx) {
                Some(n) if n <= self.budget_bytes => n,
                _ => return false, // pressure: skip, never blocks/fails the commit
            };
            if self
                .used_bytes
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Release `approx` previously-reserved cache bytes, saturating at zero so a failed/partial
    /// publish can never underflow the accounting or leave it permitting over-budget growth.
    fn release(&self, approx: usize) {
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(approx);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => cur = observed,
            }
        }
    }

    /// Best-effort publish (ADR-041/048). **Never fails and never panics out.** On budget pressure it
    /// silently skips. Otherwise it reserves budget and inserts both directions, isolating any panic
    /// from that narrow map insert — a poisoned shard, or the crate-only test fault seam — with
    /// [`std::panic::catch_unwind`]; on panic it invalidates the affected forward+reverse entry and
    /// rolls the reserved budget back, leaving the cache safely *behind* durable state. This runs in
    /// `WriteTxn::commit` after the write transaction has durably committed and before the single
    /// post-commit scheduler wake, so an escaping panic would suppress that wake and deny the caller
    /// its committed result (Slice 04c) — hence the isolation lives here, in the one narrow
    /// publication operation, never around the durable commit / effects / the wake.
    pub fn publish(&self, kind: DictKind, name: &str, id: u32) {
        #[cfg(test)]
        self.published.lock().unwrap().push((kind, name.to_owned()));
        // Another transaction may have published it: an entry is charged once.
        if lock_maps(self.maps(kind)).fwd.contains_key(name) {
            return;
        }
        let approx = name.len() + 24; // name bytes + a small per-entry bookkeeping estimate
        if !self.reserve(approx) {
            return; // pressure: durable tables remain correct and are the fallback
        }
        let inserted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut m = lock_maps(self.maps(kind));
            m.fwd.insert(name.to_string(), id);
            // Crate-only test seam: fire between the forward and reverse inserts (while the shard lock
            // is held, so the unwind also poisons the shard) to exercise both partial-publication
            // cleanup and poison recovery. Compiled out of every non-test build.
            #[cfg(test)]
            self.maybe_fail_publish();
            m.rev.insert(id, name.to_string());
        }))
        .is_ok();
        if !inserted {
            // Partial/failed publish: drop any half-written mapping (so a lookup can never resolve a
            // name to an id the reverse map disagrees with) and give the reserved budget back.
            let mut m = lock_maps(self.maps(kind));
            m.fwd.remove(name);
            m.rev.remove(&id);
            drop(m);
            self.release(approx);
        }
    }

    /// The fixed dictionary-cache byte budget — the actual `MemoryOwner::Dictionaries` reservation
    /// held for the cache's lifetime (ADR-041). This is the non-`store_cache` fixed memory floor the
    /// facade capacity snapshot reports (Phase 5 Slice 09a): reservation-backed, never a re-derived
    /// constant. Crate-private (surfaced to the facade only through `Database::fixed_floor_bytes`).
    pub(crate) fn budget_bytes(&self) -> usize {
        self.budget_bytes
    }

    /// Arm the crate-only one-shot publication-panic seam (test builds only; see `fail_next_publish`).
    #[cfg(test)]
    pub(crate) fn arm_publish_panic_for_test(&self) {
        self.fail_next_publish
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Fire the one-shot seam if armed (consuming it). Uses a static payload; no `unsafe`.
    #[cfg(test)]
    fn maybe_fail_publish(&self) {
        if self
            .fail_next_publish
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            panic!("injected cache-publication panic (test)");
        }
    }

    /// The names published so far, in order.
    #[cfg(test)]
    pub(crate) fn published_for_test(&self) -> Vec<(DictKind, String)> {
        self.published.lock().unwrap().clone()
    }

    /// Current reserved cache bytes (test-only accounting observer; see the injected-panic unit test).
    #[cfg(test)]
    pub(crate) fn used_bytes_for_test(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    /// The fixed cache byte budget (test-only, to assert accounting stays bounded).
    #[cfg(test)]
    pub(crate) fn budget_bytes_for_test(&self) -> usize {
        self.budget_bytes
    }
}

/// A [`Catalog`] implementation reading through an explicit snapshot or local product with the
/// shared [`DictCache`] as a fast path (ADR-041): a cache hit avoids the durable table read; a miss
/// falls back to the durable dictionary tables, so the cache can never become authoritative.
///
/// The cache is a best-effort fast path for durably committed mappings, so a catalog held across a
/// later commit can resolve a name committed after its snapshot opened, or miss one the cache
/// skipped: acceptable for the write view, never a snapshot-faithful source. Use [`RefCatalog`] over
/// a held product when one coherent state matters.
pub struct StoreCatalog<'a, 't> {
    cache: &'a DictCache,
    source: CatalogSource<'t>,
}

enum CatalogSource<'t> {
    Snapshot(SnapshotRead),
    Local(LocalRead<'t>),
}

impl<'a, 't> StoreCatalog<'a, 't> {
    pub(crate) fn from_snapshot(
        cache: &'a DictCache,
        read: SnapshotRead,
    ) -> StoreCatalog<'a, 'static> {
        StoreCatalog {
            cache,
            source: CatalogSource::Snapshot(read),
        }
    }

    pub(crate) fn from_local(cache: &'a DictCache, read: LocalRead<'t>) -> Self {
        StoreCatalog {
            cache,
            source: CatalogSource::Local(read),
        }
    }

    fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError> {
        match &self.source {
            CatalogSource::Snapshot(read) => read.dict_id_raw(kind, name),
            CatalogSource::Local(read) => read.dict_id_raw(kind, name),
        }
    }

    fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError> {
        match &self.source {
            CatalogSource::Snapshot(read) => read.dict_name_raw(kind, id),
            CatalogSource::Local(read) => read.dict_name_raw(kind, id),
        }
    }

    /// Refuse with the typed, documented policy error while the wrapped transaction-local product
    /// is actively bulk-ingesting or permanently poisoned for a counter-related reason —
    /// delegates to the already-guarded [`LocalRead::check_ingest_policy`] for
    /// `CatalogSource::Local`; a no-op for `CatalogSource::Snapshot`, which retains its existing
    /// semantics unconditionally. Checked *before* the cache fast path below: a cache hit is not
    /// permission to evade the active policy.
    fn check_ingest_policy(&self) -> Result<(), StorageError> {
        match &self.source {
            CatalogSource::Snapshot(_) => Ok(()),
            CatalogSource::Local(read) => read.check_ingest_policy(),
        }
    }
}

impl Catalog for StoreCatalog<'_, '_> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(id) = self.cache.get_id(DictKind::Label, name) {
            return Ok(Some(LabelId(id)));
        }
        Ok(self.dict_id_raw(DictKind::Label, name)?.map(LabelId))
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(n) = self.cache.get_name(DictKind::Label, id.get()) {
            return Ok(Some(n));
        }
        self.dict_name_raw(DictKind::Label, id.get())
    }
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(id) = self.cache.get_id(DictKind::RelType, name) {
            return Ok(Some(RelTypeId(id)));
        }
        Ok(self.dict_id_raw(DictKind::RelType, name)?.map(RelTypeId))
    }
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(n) = self.cache.get_name(DictKind::RelType, id.get()) {
            return Ok(Some(n));
        }
        self.dict_name_raw(DictKind::RelType, id.get())
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(id) = self.cache.get_id(DictKind::PropKey, name) {
            return Ok(Some(PropKeyId(id)));
        }
        Ok(self.dict_id_raw(DictKind::PropKey, name)?.map(PropKeyId))
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        self.check_ingest_policy()?;
        if let Some(n) = self.cache.get_name(DictKind::PropKey, id.get()) {
            return Ok(Some(n));
        }
        self.dict_name_raw(DictKind::PropKey, id.get())
    }
}

/// A [`Catalog`] that **borrows** an explicit read product (never owning/moving it), so a caller can
/// share the *one* product it already selected across the catalog, [`crate::StoreGraphStats`], and
/// `grax-index`'s `PropIndex` — the same borrowing shape those two already use. Unlike the owning
/// [`StoreCatalog`], `RefCatalog::new` takes a borrowed view and mints no snapshot, clones no lease,
/// and manufactures no second view: every lookup is faithful to exactly the selected view's visible
/// commit sequence (including a [`LocalRead`]'s uncommitted own-view interning).
///
/// **It deliberately does not consult the shared [`DictCache`].** The cache carries no per-entry
/// proof that an entry belongs to a given snapshot's visible `commit_seq` (ADR-041: it is published
/// only *after* a commit and is a latest-state fast path), so a cache hit could hand a historical
/// snapshot a mapping interned *after* that snapshot opened — silently breaking snapshot isolation.
/// Reading the selected view's durable dictionary tables directly is the only lookup that stays
/// snapshot-faithful for both products; the durable read itself is shared with [`StoreCatalog`] via
/// [`QueryReadProduct`], so only the cache policy differs. See [`StoreCatalog`] for the cache's
/// meaning for snapshots.
pub struct RefCatalog<'a, R: QueryReadProduct> {
    view: &'a R,
}

impl<'a, R: QueryReadProduct> RefCatalog<'a, R> {
    /// Borrow `view`; does not open, move, clone, or manufacture any view/snapshot/lease.
    pub fn new(view: &'a R) -> Self {
        RefCatalog { view }
    }
}

impl<R: QueryReadProduct> Catalog for RefCatalog<'_, R> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        Ok(QueryReadProduct::dict_id_raw(self.view, DictKind::Label, name)?.map(LabelId))
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        QueryReadProduct::dict_name_raw(self.view, DictKind::Label, id.get())
    }
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        Ok(self
            .view
            .dict_id_raw(DictKind::RelType, name)?
            .map(RelTypeId))
    }
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        QueryReadProduct::dict_name_raw(self.view, DictKind::RelType, id.get())
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        Ok(self
            .view
            .dict_id_raw(DictKind::PropKey, name)?
            .map(PropKeyId))
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        QueryReadProduct::dict_name_raw(self.view, DictKind::PropKey, id.get())
    }
}
