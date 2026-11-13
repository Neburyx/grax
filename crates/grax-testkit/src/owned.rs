//! Generic owned and borrowed database lifetime forms layered onto
//! [`crate::TemporaryCleanupAuthority`].

use std::fmt;
use std::path::{Path, PathBuf};

use grax_storage::StorageError;

use crate::temporary::TemporaryLease;
use crate::TemporaryCleanupAuthority;

/// An owned generic database handle `H` bound to a reserved temporary target's cleanup authority.
///
/// `handle` is declared before `authority` so default field-order drop glue always releases the
/// handle (running `H`'s own `Drop`, e.g. closing a file lock) strictly before `authority` is
/// dropped. No custom `Drop` impl is needed: dropping `lease` (releasing this value's hold on
/// `authority`) and then `authority` (which, if it happens to be the last remaining clone, runs
/// 7e's existing non-panicking best-effort cleanup) both fall out of ordinary field-order drop
/// glue, exactly as if this type never existed.
#[derive(Debug)]
#[must_use = "an owned temporary database must be retained or explicitly closed"]
pub struct OwnedTemporaryDatabase<H> {
    handle: Option<H>,
    lease: TemporaryLease,
    authority: TemporaryCleanupAuthority,
}

impl<H> OwnedTemporaryDatabase<H> {
    /// Construct `H` at the exact path `authority` still reserves.
    ///
    /// `constructor` is never called if `authority` was already consumed. On success, this value
    /// registers a lease on `authority` (see [`TemporaryCleanupAuthority::checked_cleanup`]), so an
    /// independently held clone cannot destroy the target while this owned value — or any borrow
    /// derived from it — is alive; only an explicit [`Self::close`] (which releases the lease
    /// first) or a later cleanup after every leaseholder has released can proceed. On failure, the
    /// returned [`TemporaryConstructionError::ConstructorFailed`] embeds its own clone of
    /// `authority` declared *after* `source` — so a caller who simply drops the whole error (via
    /// `?`, propagation, or ordinary scope end, with no manual choreography) still releases
    /// whatever resource `source` may retain strictly before that embedded authority clone can run
    /// 7e's fallback, satisfying the required "error dropped before authority fallback" ordering
    /// automatically rather than relying on caller discipline.
    ///
    /// The reserved path is read and the lease is acquired as one atomic operation
    /// ([`TemporaryCleanupAuthority::try_acquire_lease`]), before `constructor` runs — not merely
    /// after it succeeds. This closes two gaps: a window where a concurrent `checked_cleanup` could
    /// consume the token between reading the path and acquiring the lease (leaving `constructor`
    /// running against a stale path), and a reentrant gap where `constructor` itself might hold and
    /// use a separate clone of the same `authority` (e.g. calling `checked_cleanup` on it) during
    /// construction. The lease is released immediately if `constructor` fails or panics, or
    /// transferred into the returned `Self` on success.
    pub fn create<E>(
        authority: &TemporaryCleanupAuthority,
        constructor: impl FnOnce(&Path) -> Result<H, E>,
    ) -> Result<Self, TemporaryConstructionError<E>> {
        let Some((path, lease)) = authority.try_acquire_lease() else {
            return Err(TemporaryConstructionError::AuthorityConsumed);
        };
        match constructor(&path) {
            Ok(handle) => Ok(Self {
                handle: Some(handle),
                lease,
                authority: authority.clone(),
            }),
            Err(source) => {
                // Release the lease here (construction failed) rather than leaving it embedded
                // anywhere the error might retain it indefinitely.
                drop(lease);
                Err(TemporaryConstructionError::ConstructorFailed {
                    path,
                    source,
                    authority: authority.clone(),
                })
            }
        }
    }

    /// The live handle.
    pub fn handle(&self) -> &H {
        self.handle
            .as_ref()
            .expect("owned handle is present for the lifetime of this value")
    }

    /// The live handle, mutably.
    pub fn handle_mut(&mut self) -> &mut H {
        self.handle
            .as_mut()
            .expect("owned handle is present for the lifetime of this value")
    }

    /// A live, refusal-only borrowed view. Cleanup can never be attempted through it; see
    /// [`BorrowedTemporaryDatabase`]. No separate lease is registered here: this value borrows
    /// `&self`, and `self`'s own lease already spans the entire borrow's lifetime. A clone of
    /// `authority` is carried privately so [`BorrowedTemporaryDatabase::retain`] can acquire its
    /// own independent lease for a retained product.
    pub fn borrow(&self) -> BorrowedTemporaryDatabase<'_, H> {
        BorrowedTemporaryDatabase {
            handle: self.handle(),
            path: self
                .authority
                .path()
                .expect("authority remains reserved while an owned value exists"),
            authority: self.authority.clone(),
        }
    }

    /// Derive a retained product (a clone, snapshot, cursor, or similar) structurally from the live
    /// handle. The returned [`RetainedTemporaryProduct`] holds its own lease, independent of this
    /// value's own — closing or dropping this owned value does not affect a product retained from
    /// it, and vice versa; cleanup remains refused until every leaseholder has released.
    pub fn retain<P>(&self, derive: impl FnOnce(&H) -> P) -> RetainedTemporaryProduct<P> {
        let (_, lease) = self.authority.try_acquire_lease().expect(
            "this owned value's own live lease guarantees the authority is still available",
        );
        RetainedTemporaryProduct {
            product: derive(self.handle()),
            lease,
        }
    }

    /// Explicitly close: drop the handle first, release this value's own lease, then run checked
    /// cleanup.
    ///
    /// The lease must be released before `checked_cleanup` runs, or this value's own lease would
    /// cause it to refuse itself. On success, returns the now-consumed authority. On failure,
    /// returns a [`TemporaryCloseError`] carrying the still-available authority so the caller can
    /// retry after correcting the cause. Implemented by destructuring `self` (legal because this
    /// type has no custom `Drop`) rather than cloning, so the authority handed back is the same one
    /// this value held, not a redundant extra clone.
    pub fn close(mut self) -> Result<TemporaryCleanupAuthority, TemporaryCloseError> {
        drop(self.handle.take());
        let Self {
            lease, authority, ..
        } = self;
        drop(lease);
        match authority.checked_cleanup() {
            Ok(()) => Ok(authority),
            Err(source) => Err(TemporaryCloseError { authority, source }),
        }
    }
}

/// Failure constructing a handle over a reserved temporary target.
///
/// `ConstructorFailed` declares `source` before `authority`: dropping this whole error as one
/// value (no manual choreography required) always releases whatever `source` may retain before
/// the embedded authority clone can attempt 7e's fallback.
#[derive(Debug)]
pub enum TemporaryConstructionError<E> {
    /// The supplied authority's token was already consumed before construction was attempted.
    AuthorityConsumed,
    /// `constructor` itself failed at `path`; `authority` is a clone still available for an
    /// explicit, checked retry regardless of when this error itself eventually drops.
    ConstructorFailed {
        path: PathBuf,
        source: E,
        authority: TemporaryCleanupAuthority,
    },
}

impl<E> TemporaryConstructionError<E> {
    /// The still-available authority clone, if construction failed after a path was reserved.
    pub fn authority(&self) -> Option<&TemporaryCleanupAuthority> {
        match self {
            Self::AuthorityConsumed => None,
            Self::ConstructorFailed { authority, .. } => Some(authority),
        }
    }
}

impl<E: fmt::Display> fmt::Display for TemporaryConstructionError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AuthorityConsumed => {
                write!(
                    f,
                    "temporary database construction: authority already consumed"
                )
            }
            Self::ConstructorFailed { path, source, .. } => {
                write!(
                    f,
                    "temporary database construction failed at {}: {source}",
                    path.display()
                )
            }
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for TemporaryConstructionError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AuthorityConsumed => None,
            Self::ConstructorFailed { source, .. } => Some(source),
        }
    }
}

/// A live, borrowed view over an [`OwnedTemporaryDatabase`].
///
/// A borrow structurally never carries destructive authority — it holds only a plain reference to
/// the handle, a snapshot of the reserved path for diagnostics, and a private clone of `authority`
/// used only by [`Self::retain`] to acquire an independent lease (never to attempt cleanup; see
/// [`Self::checked_cleanup`], which always refuses rather than optimistically attempting
/// destruction). Rust's borrow checker is the real enforcement mechanism for the borrow itself: the
/// lifetime `'a` ties this value to `&'a OwnedTemporaryDatabase<H>`, so
/// [`OwnedTemporaryDatabase::close`] (which requires full, unborrowed ownership) cannot run while
/// any borrow derived from it is still alive. Retry becomes possible only once every such borrow
/// ends and the owner is then explicitly closed.
pub struct BorrowedTemporaryDatabase<'a, H> {
    handle: &'a H,
    path: PathBuf,
    authority: TemporaryCleanupAuthority,
}

impl<'a, H> BorrowedTemporaryDatabase<'a, H> {
    /// The borrowed handle.
    pub fn handle(&self) -> &H {
        self.handle
    }

    /// The reserved path, as observed at borrow time.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Derive a retained product structurally from the borrowed handle, exactly like
    /// [`OwnedTemporaryDatabase::retain`]. The returned value holds its own independent lease and
    /// may outlive this borrow (and even the owner it was borrowed from, once closed) without
    /// losing cleanup refusal.
    pub fn retain<P>(&self, derive: impl FnOnce(&H) -> P) -> RetainedTemporaryProduct<P> {
        let (_, lease) = self.authority.try_acquire_lease().expect(
            "the owner's own live lease guarantees the authority is still available while borrowed",
        );
        RetainedTemporaryProduct {
            product: derive(self.handle),
            lease,
        }
    }

    /// Always refused: see the type-level documentation for why a borrow never holds destructive
    /// authority to attempt cleanup with in the first place.
    pub fn checked_cleanup(&self) -> Result<(), BorrowedTemporaryCleanupRefused> {
        Err(BorrowedTemporaryCleanupRefused {
            path: self.path.clone(),
        })
    }
}

/// Typed refusal returned by [`BorrowedTemporaryDatabase::checked_cleanup`].
#[derive(Debug)]
pub struct BorrowedTemporaryCleanupRefused {
    path: PathBuf,
}

impl BorrowedTemporaryCleanupRefused {
    /// The path cleanup was refused for.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl fmt::Display for BorrowedTemporaryCleanupRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "temporary database cleanup refused while borrowed: {}",
            self.path.display()
        )
    }
}

impl std::error::Error for BorrowedTemporaryCleanupRefused {}

/// Failure explicitly closing an [`OwnedTemporaryDatabase`].
///
/// Carries the still-available authority so the caller can retry after correcting the cause,
/// rather than consuming it permanently on a failed attempt. `source` is declared before
/// `authority` for the same drop-order reason as [`TemporaryConstructionError`], even though
/// `StorageError` itself retains no resource today.
#[derive(Debug)]
pub struct TemporaryCloseError {
    source: StorageError,
    authority: TemporaryCleanupAuthority,
}

impl TemporaryCloseError {
    /// Recover the still-available authority for a retry.
    pub fn into_authority(self) -> TemporaryCleanupAuthority {
        self.authority
    }

    /// The underlying cleanup failure.
    pub fn source(&self) -> &StorageError {
        &self.source
    }
}

impl fmt::Display for TemporaryCloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "temporary database checked close failed: {}",
            self.source
        )
    }
}

impl std::error::Error for TemporaryCloseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// A product (a clone, snapshot, cursor, or similar) derived structurally from a live
/// [`OwnedTemporaryDatabase`] or [`BorrowedTemporaryDatabase`] via their respective `retain`
/// methods — the only two constructors, so `P` can never be paired with a forged or unrelated
/// lease.
///
/// `product` is declared before `lease` so default field-order drop glue always releases the
/// product (running its own `Drop`, e.g. closing a cloned handle or cursor) before releasing this
/// value's lease. This ordering matters: if this value's lease happens to be the last surviving
/// reference to the shared authority state, releasing it is what runs 7e's automatic fallback
/// cleanup, and that must only happen after `product` (which may itself hold the real database
/// lock, e.g. a cloned `Database`) has already released — otherwise the fallback would observe a
/// still-busy target, fail silently, and there would be no surviving
/// [`crate::TemporaryCleanupAuthority`] handle left to retry with. There is deliberately no
/// `into_inner`-style method that hands back `product` while separately dropping `lease` first: doing
/// so could trigger exactly that scenario (dropping the lease, and therefore possibly running the
/// fallback, while the still-alive `product` keeps the target busy) and permanently strand the
/// target. The lease is independent of whatever owned or borrowed value `product` was derived from:
/// this value may outlive that value entirely, and cleanup remains refused until it — along with
/// every other leaseholder — has released, in the field order above.
#[derive(Debug)]
#[must_use = "a retained product must be retained until it is safe to let it drop"]
pub struct RetainedTemporaryProduct<P> {
    product: P,
    // Held only for its `Drop` side effect (releasing this value's lease in the correct order
    // relative to `product`, above); never read directly, by design — see the type documentation.
    #[allow(dead_code)]
    lease: TemporaryLease,
}

impl<P> RetainedTemporaryProduct<P> {
    /// The retained product.
    ///
    /// Deliberately no `get_mut` and no `into_inner`: an `&mut P` would let a caller `mem::replace`
    /// the product with an unrelated value while keeping this value's original lease (the same
    /// kind of forged pairing the private-field construction restriction, see the `trybuild`
    /// compile-fail proof, already exists to prevent), and separately handing back `product` while
    /// dropping `lease` first would risk the fallback-ordering hazard documented on the type itself.
    pub fn get(&self) -> &P {
        &self.product
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TemporaryDatabaseTarget;
    use grax_core::PropMap;
    use grax_storage::Database;

    fn authority(tag: &str) -> TemporaryCleanupAuthority {
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
    }

    #[test]
    fn create_success_produces_a_usable_handle_at_the_reserved_path() {
        let authority = authority("owned-create-success");
        let path = authority.path().unwrap();
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let node = owned.handle().create_node(vec![], PropMap::new()).unwrap();
        assert!(owned.handle().node(node).unwrap().is_some());
        let closed = owned.close().unwrap();
        assert!(!closed.is_available());
        assert!(!path.exists());
    }

    #[test]
    fn create_failure_leaves_authority_untouched_for_a_later_success() {
        let authority = authority("owned-create-fail-then-succeed");
        let failed = OwnedTemporaryDatabase::<Database>::create(&authority, |_path| {
            Err::<Database, _>(StorageError::Corrupt(
                "deliberate constructor failure".into(),
            ))
        });
        let Err(error) = failed else {
            panic!("expected constructor failure to propagate");
        };
        assert!(matches!(
            error,
            TemporaryConstructionError::ConstructorFailed { .. }
        ));
        assert!(error.authority().is_some());
        assert!(authority.is_available());

        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        owned.close().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn create_refuses_once_authority_is_already_consumed() {
        let authority = authority("owned-create-consumed");
        authority.checked_cleanup().unwrap();
        let error =
            OwnedTemporaryDatabase::<()>::create(&authority, |_path| -> Result<(), StorageError> {
                unreachable!("constructor must not run once authority is already consumed")
            })
            .unwrap_err();
        assert!(matches!(
            error,
            TemporaryConstructionError::AuthorityConsumed
        ));
        assert!(error.authority().is_none());
    }

    #[test]
    fn construction_error_retaining_a_resource_must_drop_before_authority_fallback_runs() {
        let authority = authority("owned-construct-ordering");
        let database_path = authority.path().unwrap();
        // A real, live database at the reserved path stands in for a constructor error that
        // retains a resource: it keeps the path genuinely busy for as long as it is alive.
        let retaining = Database::create(&database_path).unwrap();

        let error =
            OwnedTemporaryDatabase::<()>::create(&authority, |_path| Err(retaining)).unwrap_err();

        // While the error still retains the live database, cleanup is refused as busy.
        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        // Dropping the error releases the retained resource; only then does cleanup succeed.
        drop(error);
        authority.checked_cleanup().unwrap();
        assert!(!database_path.exists());
    }

    #[test]
    fn construction_error_embeds_authority_so_ordinary_drop_orders_release_before_fallback() {
        // No manual "drop the error, then separately trigger cleanup" choreography here: `attempt`
        // returns only the error and a path, so the caller-local `authority` clone used to call
        // `create` drops naturally at the end of `attempt`, before the caller ever sees `error`.
        fn attempt(tag: &str) -> (TemporaryConstructionError<Database>, PathBuf) {
            let authority = authority(tag);
            let sandbox = authority
                .path()
                .unwrap()
                .parent()
                .expect("reserved database path always has its sandbox parent")
                .to_path_buf();
            let database_path = authority.path().unwrap();
            let retaining = Database::create(&database_path).unwrap();
            let error = OwnedTemporaryDatabase::<()>::create(&authority, |_path| Err(retaining))
                .unwrap_err();
            (error, sandbox)
        }

        let (error, sandbox) = attempt("owned-construct-natural-order");
        assert!(sandbox.is_dir());
        // A single ordinary `drop` of the whole error — not two separately ordered steps — still
        // releases `source` (the retaining `Database`) before the embedded authority clone (now
        // the last surviving clone) runs 7e's fallback, because `ConstructorFailed` declares
        // `source` before `authority`.
        drop(error);
        assert!(!sandbox.exists());
    }

    #[test]
    fn retained_authority_survives_early_return_from_owned_construction() {
        fn fail_early(authority: &TemporaryCleanupAuthority) -> Result<(), &'static str> {
            let _owned =
                OwnedTemporaryDatabase::create(authority, |path| Database::create(path)).unwrap();
            Err("primary error")
        }

        let authority = authority("owned-early-return");
        assert_eq!(fail_early(&authority), Err("primary error"));
        // `_owned`'s internal clone was released when the helper returned, but the caller's own
        // clone still holds the token: forgotten cleanup inside the helper never abandons
        // authority the caller retained. The caller can still clean up explicitly.
        assert!(authority.is_available());
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn retained_authority_survives_unwind_through_owned_construction() {
        let authority = authority("owned-unwind");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            panic!("deliberate panic while the owned database is live");
        }));
        assert!(panicked.is_err());
        // `_owned`'s clone was released during unwinding, but the caller's own `authority` (only
        // ever borrowed by the panicking closure, never moved into it) still holds the token.
        assert!(authority.is_available());
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn close_failure_returns_retryable_authority() {
        let authority = authority("owned-close-busy");
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        // A clone shares the same underlying `PathLock`, so it keeps the target busy even after
        // `close` drops `owned`'s own copy of the handle.
        let keep_alive = owned.handle().clone();

        let error = owned.close().unwrap_err();
        assert!(matches!(error.source(), StorageError::DatabaseBusy { .. }));
        let authority = error.into_authority();
        assert!(authority.is_available());

        drop(keep_alive);
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn forgotten_close_falls_back_once_every_clone_releases() {
        let target = TemporaryDatabaseTarget::reserve("owned-forgotten-close").unwrap();
        let sandbox = target
            .path()
            .parent()
            .expect("reserved database path always has its sandbox parent")
            .to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        drop(owned);
        // Dropping `owned` alone released only its own clone; the caller's clone still holds the
        // token, so forgotten close never abandons authority prematurely.
        assert!(authority.is_available());
        drop(authority);
        assert!(!sandbox.exists());
    }

    #[test]
    fn borrowed_cleanup_is_always_refused() {
        let authority = authority("owned-borrow-refused");
        let path = authority.path().unwrap();
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();

        let borrowed = owned.borrow();
        let refusal = borrowed.checked_cleanup().unwrap_err();
        assert_eq!(refusal.path(), path);
        assert!(authority.is_available());

        drop(owned);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn retry_succeeds_once_the_borrow_ends_and_the_owner_is_closed() {
        let authority = authority("owned-borrow-then-retry");
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();

        {
            let borrowed = owned.borrow();
            assert!(borrowed.checked_cleanup().is_err());
        }

        let authority = owned.close().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn external_clone_cannot_destroy_the_target_while_an_owned_value_is_alive() {
        let authority = authority("owned-lease-external-refusal");
        // `H = ()` deliberately does not self-lock like `Database` does: this proves the lease,
        // not incidental handle behavior, is what refuses the independently held clone below.
        let owned =
            OwnedTemporaryDatabase::<()>::create(&authority, |_path| Ok::<(), StorageError>(()))
                .unwrap();

        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        drop(owned);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn external_clone_cannot_destroy_the_target_while_borrowed() {
        let authority = authority("owned-lease-external-refusal-borrowed");
        let owned =
            OwnedTemporaryDatabase::<()>::create(&authority, |_path| Ok::<(), StorageError>(()))
                .unwrap();
        let borrowed = owned.borrow();

        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        drop(borrowed);
        // Still leased: the owner itself, not merely the now-ended borrow, holds the lease.
        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        drop(owned);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn close_releases_its_own_lease_before_running_cleanup() {
        let authority = authority("owned-lease-close-self-release");
        let owned =
            OwnedTemporaryDatabase::<()>::create(&authority, |_path| Ok::<(), StorageError>(()))
                .unwrap();
        // Regression proof: `close` must release its own lease before attempting cleanup, or it
        // would refuse itself.
        owned.close().unwrap();
    }

    #[test]
    fn checked_cleanup_is_refused_by_an_external_clone_during_construction_itself() {
        let authority = authority("owned-lease-reentrant-construction");
        let outer = authority.clone();
        // The lease is acquired before `constructor` runs, so an independently held clone that
        // reenters `checked_cleanup` from *inside* the constructor closure is refused too, not
        // merely once construction has already succeeded.
        let owned = OwnedTemporaryDatabase::<()>::create(&authority, move |_path| {
            assert!(matches!(
                outer.checked_cleanup(),
                Err(StorageError::DatabaseBusy { .. })
            ));
            Ok::<(), StorageError>(())
        })
        .unwrap();

        drop(owned);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn retained_product_from_owned_outlives_the_owner_and_refuses_cleanup() {
        let authority = authority("retained-outlives-owner");
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let node = owned.handle().create_node(vec![], PropMap::new()).unwrap();

        let retained: RetainedTemporaryProduct<Database> =
            owned.retain(|database| database.clone());

        // Closing the owner does not release the retained product's independent lease.
        let error = owned.close().unwrap_err();
        assert!(matches!(error.source(), StorageError::DatabaseBusy { .. }));
        let authority = error.into_authority();
        assert!(authority.is_available());
        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        // The retained clone is still perfectly usable.
        assert!(retained.get().node(node).unwrap().is_some());

        drop(retained);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn retained_product_from_borrowed_refuses_cleanup_independently_of_the_borrow() {
        let authority = authority("retained-from-borrowed");
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();

        let retained = {
            let borrowed = owned.borrow();
            borrowed.retain(|database| database.clone())
        };
        // The borrow itself has already ended; the retained product's own lease persists.

        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        drop(owned);
        assert!(matches!(
            authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ));

        drop(retained);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn retained_product_drop_order_prevents_a_busy_fallback_when_it_is_the_last_leaseholder() {
        let target = TemporaryDatabaseTarget::reserve("retained-last-leaseholder").unwrap();
        let sandbox = target
            .path()
            .parent()
            .expect("reserved database path always has its sandbox parent")
            .to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let retained = owned.retain(|database| database.clone());

        // `close` fails (busy, due to `retained`'s independent lease) but still hands back a live
        // authority; discard it and the original `authority` handle without retrying, so
        // `retained`'s lease becomes the sole surviving reference to the shared authority state.
        drop(owned.close().unwrap_err());
        drop(authority);

        // Dropping `retained` now — via ordinary `Drop`, never a hypothetical "release the lease
        // first" accessor — releases `product` (closing the cloned `Database`, and with it the
        // real file lock) before releasing `lease`. If this lease is indeed the last surviving
        // reference, the automatic fallback it triggers therefore observes an already-closed
        // target and succeeds, instead of failing busy and stranding the sandbox with no
        // surviving authority left to retry with.
        drop(retained);
        assert!(!sandbox.exists());
    }
}
