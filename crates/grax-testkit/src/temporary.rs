//! Portable ownership of temporary database targets used by Grax tests.

use std::fs::DirBuilder;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use grax_storage::{destroy_database, StorageError};

#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;

const MAX_RESERVATION_ATTEMPTS: usize = 128;
const DATABASE_CHILD_NAME: &str = "database.graxdb";

static NEXT_RESERVATION: AtomicU64 = AtomicU64::new(0);
static PROCESS_NONCE: OnceLock<[u8; 16]> = OnceLock::new();

/// Authority over one freshly reserved temporary database target.
///
/// Construction atomically creates a private sandbox. The database target is an absent child of
/// that sandbox; existing paths are never adopted as authority.
#[derive(Debug)]
#[must_use = "temporary target authority must be retained for later cleanup"]
pub struct TemporaryDatabaseTarget {
    database_path: PathBuf,
}

impl TemporaryDatabaseTarget {
    /// Reserve a new temporary database target with `tag` included only for diagnostics.
    pub fn reserve(tag: &str) -> io::Result<Self> {
        let parent = std::env::temp_dir().canonicalize()?;
        let nonce = process_nonce()?;
        reserve_with(
            &parent,
            tag,
            std::process::id(),
            nonce,
            next_reservation,
            MAX_RESERVATION_ATTEMPTS,
        )
    }

    /// The absent child path reserved for the database.
    pub fn path(&self) -> &Path {
        assert!(
            !self.database_path.as_os_str().is_empty(),
            "temporary database target was already cleaned"
        );
        &self.database_path
    }

    /// Destroy the selected database target and then its exact empty sandbox.
    ///
    /// An error retains authority so the caller may correct the cause and retry.
    pub fn cleanup(&mut self) -> Result<(), StorageError> {
        if self.database_path.as_os_str().is_empty() {
            return Ok(());
        }
        let database_path = &self.database_path;
        destroy_database(database_path)?;
        let sandbox = database_path
            .parent()
            .expect("reserved database path always has its sandbox parent");
        std::fs::remove_dir(sandbox).map_err(|error| StorageError::Io(error.to_string()))?;
        self.database_path.clear();
        Ok(())
    }

    #[cfg(test)]
    fn sandbox(&self) -> &Path {
        assert!(
            !self.database_path.as_os_str().is_empty(),
            "temporary database target was already cleaned"
        );
        self.database_path
            .parent()
            .expect("reserved database path always has its sandbox parent")
    }
}

impl Drop for TemporaryDatabaseTarget {
    fn drop(&mut self) {
        run_isolated(|| {
            let _ = self.cleanup();
        });
    }
}

/// Shared, cloneable authority over one reserved [`TemporaryDatabaseTarget`]'s cleanup.
///
/// Cloning this handle shares one interior token; the token itself is never cloned and never
/// handed out by value. Every operation runs through [`Self::transition`], which removes the token
/// from the shared cell for the duration of the operation and restores it — via an RAII guard whose
/// `Drop` runs even during a panic — unless the operation explicitly signals that it consumed the
/// token. A poisoned mutex from an unrelated panic is recovered rather than propagated, so no other
/// clone is permanently denied cleanup.
///
/// A `leases` count lives in the *same* mutex-guarded state as the token, not a separate atomic:
/// checking it and transitioning the token must be one linearizable operation, or a lease could be
/// acquired between an independent load and a later transition (TOCTOU). An owned database value
/// (see `crate::owned::OwnedTemporaryDatabase`) holds a lease for its own lifetime, and a retained
/// product derived from an owned or borrowed value (`crate::owned::RetainedTemporaryProduct`) holds
/// an independent lease of its own, which may outlive the value it was derived from. A borrowed
/// view itself registers no lease of its own: it can only exist for as long as its owner does, and
/// the owner's own lease already spans that entire lifetime. [`Self::checked_cleanup`] refuses
/// while any lease is outstanding, so an independently held clone cannot destroy a target out from
/// under an owner, a live borrow of one, or any retained product derived from either; only the
/// owner itself (via an explicit checked close, which releases its own lease first) or, once every
/// leaseholder has released, any surviving clone may proceed.
#[derive(Clone, Debug)]
pub struct TemporaryCleanupAuthority {
    state: Arc<Mutex<AuthorityState>>,
}

/// The token plus its active-lease count, guarded by one mutex so every check-then-act sequence is
/// atomic with respect to lease acquisition and release.
#[derive(Debug)]
struct AuthorityState {
    token: Option<TemporaryDatabaseTarget>,
    leases: usize,
}

impl TemporaryCleanupAuthority {
    /// Become the sole cleanup authority for an already-reserved `target`.
    pub fn new(target: TemporaryDatabaseTarget) -> Self {
        Self {
            state: Arc::new(Mutex::new(AuthorityState {
                token: Some(target),
                leases: 0,
            })),
        }
    }

    /// The still-reserved database path, or `None` once cleanup has consumed the token.
    pub fn path(&self) -> Option<PathBuf> {
        self.lock_state()
            .token
            .as_ref()
            .map(|target| target.path().to_path_buf())
    }

    /// Atomically read the still-reserved path and register one active leaseholder as a single
    /// operation under one lock — so no cleanup can be observed to happen (via a concurrent
    /// `checked_cleanup` call) in the window between reading the path and taking the lease. Returns
    /// `None` without acquiring anything if the token was already consumed.
    ///
    /// This exists because [`Self::path`] followed separately by a hypothetical unlocked-in-between
    /// lease acquisition would leave exactly that window open: another clone's `checked_cleanup`
    /// could consume the token between the two locks, letting a caller proceed with a stale path
    /// and a lease over nothing.
    pub(crate) fn try_acquire_lease(&self) -> Option<(PathBuf, TemporaryLease)> {
        let mut guard = self.lock_state();
        let path = guard.token.as_ref()?.path().to_path_buf();
        guard.leases += 1;
        Some((
            path,
            TemporaryLease {
                state: Arc::clone(&self.state),
            },
        ))
    }

    /// Whether the cell still holds a live, uncleaned token.
    pub fn is_available(&self) -> bool {
        self.lock_state().token.is_some()
    }

    /// Destroy the owned target through 7e's checked terminal.
    ///
    /// Refused with [`StorageError::DatabaseBusy`] while any owned value or retained product
    /// currently leases this authority (see [`Self::try_acquire_lease`]) — an independently held
    /// clone cannot destroy a target still owned, borrowed from an owner, or held by a retained
    /// product derived from either, elsewhere (a borrowed view holds no lease of its own; the
    /// owner's lease already covers its entire lifetime, including any live borrow of it). The
    /// lease check and the destructive transition happen under one continuously held lock (via
    /// [`Self::transition`]), so no lease can be acquired in the window between checking and
    /// acting. Otherwise idempotent once already consumed. An error leaves the token exactly as
    /// [`TemporaryDatabaseTarget::cleanup`] left it, so a retry through this or any cloned handle
    /// can succeed once the cause is corrected. A panic during the underlying filesystem work
    /// leaves the token recoverable rather than lost.
    pub fn checked_cleanup(&self) -> Result<(), StorageError> {
        self.transition(|target| {
            let outcome = target.cleanup();
            let consumed = outcome.is_ok();
            (consumed, outcome)
        })
    }

    /// If no lease is outstanding, remove the token from the shared state for the duration of
    /// `operation`, restoring it afterward unless `operation`'s first return value (`consumed`) is
    /// `true`; otherwise refuse with [`StorageError::DatabaseBusy`]. Both the lease check and the
    /// take/restore happen while `guard` (below) is held continuously, making the whole sequence one
    /// atomic operation with respect to [`Self::try_acquire_lease`] and [`TemporaryLease::drop`].
    ///
    /// `operation` receives the token by exclusive reference, never by value, so it cannot smuggle
    /// the token out of this call. A `Restore` guard holds the token in its own field (not yet
    /// written back into `guard.token`, which is `None` for the duration) while `operation` runs;
    /// if `operation` panics, `Restore`'s `Drop` still executes during unwinding and writes the
    /// token straight back into the shared state before the `MutexGuard` unlocks (and poisons)
    /// beneath it. A subsequent call recovers that poison and observes the token exactly as
    /// `operation` left it — restored on panic or error, cleared only when `operation` reports
    /// `consumed`.
    ///
    /// Returns `Ok(())` without invoking `operation` if the state has already been consumed.
    fn transition(
        &self,
        operation: impl FnOnce(&mut TemporaryDatabaseTarget) -> (bool, Result<(), StorageError>),
    ) -> Result<(), StorageError> {
        let mut guard = self.lock_state();
        if guard.leases > 0 {
            return match guard.token.as_ref() {
                Some(target) => Err(StorageError::DatabaseBusy {
                    path: target.path().to_path_buf(),
                }),
                None => Ok(()),
            };
        }
        let Some(taken) = guard.token.take() else {
            return Ok(());
        };

        struct Restore<'a> {
            slot: &'a mut Option<TemporaryDatabaseTarget>,
            token: Option<TemporaryDatabaseTarget>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                *self.slot = self.token.take();
            }
        }

        let mut restore = Restore {
            slot: &mut guard.token,
            token: Some(taken),
        };
        let (consumed, result) = operation(
            restore
                .token
                .as_mut()
                .expect("token was just inserted above"),
        );
        if consumed {
            restore.token = None;
        }
        result
    }

    fn lock_state(&self) -> MutexGuard<'_, AuthorityState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// An active leaseholder registered via [`TemporaryCleanupAuthority::try_acquire_lease`]. Releases
/// its lease when dropped, regardless of success, error, or panic — the same lock used for lease
/// checks and transitions makes release atomic with respect to both.
#[derive(Debug)]
pub(crate) struct TemporaryLease {
    state: Arc<Mutex<AuthorityState>>,
}

impl Drop for TemporaryLease {
    fn drop(&mut self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.leases = guard.leases.saturating_sub(1);
    }
}

/// Run `operation`, isolating any panic it raises (and disposing of that panic's payload behind
/// its own nested `catch_unwind`, so disposal cannot itself introduce a double-panic abort) rather
/// than letting it propagate. Shared with `crate::process`'s own `Drop`-time fallback termination,
/// which needs the exact same panic-isolated best-effort semantics `TemporaryDatabaseTarget::drop`
/// already established here.
pub(crate) fn run_isolated(operation: impl FnOnce()) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation)) {
        if let Err(doomed) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            drop(payload);
        })) {
            std::mem::forget(doomed);
        }
    }
}

fn next_reservation() -> io::Result<u64> {
    NEXT_RESERVATION
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .map_err(|_| io::Error::other("temporary target reservation sequence exhausted"))
}

fn process_nonce() -> io::Result<[u8; 16]> {
    if let Some(nonce) = PROCESS_NONCE.get() {
        return Ok(*nonce);
    }

    let mut generated = [0_u8; 16];
    getrandom::getrandom(&mut generated)
        .map_err(|error| io::Error::other(format!("temporary target OS randomness: {error}")))?;
    let _ = PROCESS_NONCE.set(generated);
    Ok(*PROCESS_NONCE
        .get()
        .expect("process nonce is initialized before it is read"))
}

fn reserve_with(
    parent: &Path,
    tag: &str,
    process_id: u32,
    nonce: [u8; 16],
    mut next_sequence: impl FnMut() -> io::Result<u64>,
    max_attempts: usize,
) -> io::Result<TemporaryDatabaseTarget> {
    let parent = parent.canonicalize()?;
    let tag = diagnostic_tag(tag);
    let nonce = nonce_hex(nonce);
    let mut last_collision = None;

    for _ in 0..max_attempts {
        let sequence = next_sequence()?;
        let sandbox = parent.join(format!("grax-{tag}-{process_id}-{nonce}-{sequence:016x}"));
        match create_private_directory(&sandbox) {
            Ok(()) => {
                let canonical = match sandbox.canonicalize() {
                    Ok(canonical) => canonical,
                    Err(error) => {
                        let _ = std::fs::remove_dir(&sandbox);
                        return Err(error);
                    }
                };
                let database_path = canonical.join(DATABASE_CHILD_NAME);
                return Ok(TemporaryDatabaseTarget { database_path });
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                last_collision = Some(sandbox);
            }
            Err(error) => return Err(error),
        }
    }

    let collision = last_collision.unwrap_or_else(|| parent.join("grax-reservation"));
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!(
            "temporary target reservation exhausted after {max_attempts} collisions; last candidate: {}",
            collision.display()
        ),
    ))
}

fn diagnostic_tag(tag: &str) -> String {
    let mut sanitized = String::with_capacity(tag.len().min(48));
    for character in tag.chars().take(48) {
        if character.is_ascii_alphanumeric() || matches!(character, '-' | '_') {
            sanitized.push(character);
        } else {
            sanitized.push('-');
        }
    }
    if sanitized.is_empty() {
        sanitized.push_str("database");
    }
    sanitized
}

fn nonce_hex(nonce: [u8; 16]) -> String {
    let mut encoded = String::with_capacity(32);
    for byte in nonce {
        use std::fmt::Write as _;
        write!(encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

#[cfg(unix)]
fn create_private_directory(path: &Path) -> io::Result<()> {
    let mut builder = DirBuilder::new();
    builder.mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_private_directory(path: &Path) -> io::Result<()> {
    DirBuilder::new().create(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_storage::Database;
    use std::collections::HashSet;
    use std::process::Command;
    use std::sync::{Arc, Barrier};

    const CHILD_OUTPUT: &str = "GRAX_TESTKIT_RESERVATION_CHILD_OUTPUT";

    fn release_empty(mut authority: TemporaryDatabaseTarget) {
        assert!(!authority.path().exists());
        authority.cleanup().unwrap();
    }

    fn deterministic_parent(tag: &str) -> TemporaryDatabaseTarget {
        TemporaryDatabaseTarget::reserve(tag).unwrap()
    }

    #[test]
    fn reserved_child_is_absent_and_confined() {
        let authority = TemporaryDatabaseTarget::reserve("confined").unwrap();
        assert!(!authority.path().exists());
        assert_eq!(
            authority.path().file_name(),
            Some(std::ffi::OsStr::new("database.graxdb"))
        );
        assert_eq!(authority.path().parent(), Some(authority.sandbox()));
        assert!(authority.sandbox().is_dir());
        release_empty(authority);
    }

    #[test]
    fn checked_cleanup_removes_absent_target_and_is_idempotent() {
        let mut authority = TemporaryDatabaseTarget::reserve("cleanup-absent").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        authority.cleanup().unwrap();
        assert!(!sandbox.exists());
        authority.cleanup().unwrap();
    }

    #[test]
    fn checked_cleanup_destroys_closed_selected_database() {
        let mut authority = TemporaryDatabaseTarget::reserve("cleanup-closed").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let database_path = authority.path().to_path_buf();
        let database = Database::create(&database_path).unwrap();
        drop(database);

        authority.cleanup().unwrap();

        assert!(!database_path.exists());
        assert!(!sandbox.exists());
    }

    #[test]
    fn wrong_kind_refusal_retains_exact_authority() {
        let mut authority = TemporaryDatabaseTarget::reserve("cleanup-wrong-kind").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let database_path = authority.path().to_path_buf();
        std::fs::create_dir(&database_path).unwrap();

        assert!(authority.cleanup().is_err());
        assert!(database_path.is_dir());
        assert!(sandbox.is_dir());

        std::fs::remove_dir(&database_path).unwrap();
        authority.cleanup().unwrap();
        assert!(!sandbox.exists());
    }

    #[cfg_attr(
        feature = "backend-rocksdb",
        ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
    )]
    #[test]
    fn live_owner_refusal_retains_authority_for_retry() {
        let mut authority = TemporaryDatabaseTarget::reserve("cleanup-busy").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let database_path = authority.path().to_path_buf();
        let database = Database::create(&database_path).unwrap();

        let error = authority.cleanup().unwrap_err();
        assert!(matches!(error, StorageError::DatabaseBusy { .. }));
        assert!(database_path.is_file());
        assert!(sandbox.is_dir());

        drop(database);
        authority.cleanup().unwrap();
        assert!(!database_path.exists());
        assert!(!sandbox.exists());
    }

    #[test]
    fn sandbox_obstruction_retains_authority_for_retry() {
        let mut authority = TemporaryDatabaseTarget::reserve("cleanup-obstructed").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let database_path = authority.path().to_path_buf();
        let database = Database::create(&database_path).unwrap();
        drop(database);
        let obstruction = sandbox.join("companion");
        std::fs::write(&obstruction, b"keep").unwrap();

        assert!(authority.cleanup().is_err());
        assert!(!database_path.exists());
        assert_eq!(std::fs::read(&obstruction).unwrap(), b"keep");

        std::fs::remove_file(obstruction).unwrap();
        authority.cleanup().unwrap();
        assert!(!sandbox.exists());
    }

    #[test]
    fn sandbox_failure_preserves_an_outside_canary() {
        let mut control = TemporaryDatabaseTarget::reserve("outside-control").unwrap();
        let canary = control.sandbox().join("outside-canary");
        std::fs::write(&canary, b"outside").unwrap();
        let mut authority = TemporaryDatabaseTarget::reserve("outside-target").unwrap();
        let obstruction = authority.sandbox().join("inside-obstruction");
        std::fs::write(&obstruction, b"inside").unwrap();

        assert!(authority.cleanup().is_err());
        assert_eq!(std::fs::read(&canary).unwrap(), b"outside");

        std::fs::remove_file(obstruction).unwrap();
        authority.cleanup().unwrap();
        std::fs::remove_file(canary).unwrap();
        control.cleanup().unwrap();
    }

    #[test]
    fn retained_authority_survives_early_return() {
        fn fail_early(authority: &mut TemporaryDatabaseTarget) -> Result<(), &'static str> {
            assert!(!authority.path().exists());
            Err("primary error")
        }

        let mut authority = TemporaryDatabaseTarget::reserve("early-return").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        assert_eq!(fail_early(&mut authority), Err("primary error"));
        authority.cleanup().unwrap();
        assert!(!sandbox.exists());
    }

    #[test]
    fn retained_authority_survives_caught_unwind() {
        let mut authority = TemporaryDatabaseTarget::reserve("caught-unwind").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert!(!authority.path().exists());
            panic!("primary panic");
        }));
        assert!(panic.is_err());
        authority.cleanup().unwrap();
        assert!(!sandbox.exists());
    }

    #[test]
    fn forgotten_cleanup_runs_on_normal_drop() {
        let authority = TemporaryDatabaseTarget::reserve("drop-normal").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        drop(authority);
        assert!(!sandbox.exists());
    }

    #[test]
    fn forgotten_cleanup_runs_when_owned_authority_returns_early() {
        fn return_early(_authority: TemporaryDatabaseTarget) -> Result<(), &'static str> {
            Err("primary error")
        }

        let authority = TemporaryDatabaseTarget::reserve("drop-early-return").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        assert_eq!(return_early(authority), Err("primary error"));
        assert!(!sandbox.exists());
    }

    #[test]
    fn fallback_contains_a_panic_payload_with_panicking_drop() {
        struct PanickingDropPayload;

        impl Drop for PanickingDropPayload {
            fn drop(&mut self) {
                panic!("payload drop panic");
            }
        }

        let result = std::panic::catch_unwind(|| {
            run_isolated(|| std::panic::panic_any(PanickingDropPayload));
        });
        assert!(result.is_ok());
    }

    #[cfg_attr(
        feature = "backend-rocksdb",
        ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
    )]
    #[test]
    fn busy_fallback_refuses_live_database_without_panicking() {
        let authority = TemporaryDatabaseTarget::reserve("drop-busy").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let database_path = authority.path().to_path_buf();
        let database = Database::create(&database_path).unwrap();

        drop(authority);
        assert!(database_path.is_file());
        assert!(sandbox.is_dir());

        drop(database);
        destroy_database(&database_path).unwrap();
        std::fs::remove_dir(sandbox).unwrap();
    }

    #[test]
    fn occupied_sandbox_fallback_is_non_recursive() {
        let authority = TemporaryDatabaseTarget::reserve("drop-occupied").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let companion = sandbox.join("companion");
        std::fs::write(&companion, b"keep").unwrap();

        drop(authority);
        assert_eq!(std::fs::read(&companion).unwrap(), b"keep");

        std::fs::remove_file(companion).unwrap();
        std::fs::remove_dir(sandbox).unwrap();
    }

    #[test]
    fn fallback_cleans_during_unwind_without_replacing_panic() {
        let authority = TemporaryDatabaseTarget::reserve("drop-unwind").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _authority = authority;
            panic!("primary panic");
        }));
        let payload = panic.unwrap_err();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"primary panic"));
        assert!(!sandbox.exists());
    }

    #[test]
    fn failing_fallback_does_not_double_panic() {
        let authority = TemporaryDatabaseTarget::reserve("drop-unwind-failure").unwrap();
        let sandbox = authority.sandbox().to_path_buf();
        let companion = sandbox.join("companion");
        std::fs::write(&companion, b"keep").unwrap();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _authority = authority;
            panic!("primary panic");
        }));
        let payload = panic.unwrap_err();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"primary panic"));
        assert_eq!(std::fs::read(&companion).unwrap(), b"keep");
        std::fs::remove_file(companion).unwrap();
        std::fs::remove_dir(sandbox).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn sandbox_is_private_at_creation() {
        use std::os::unix::fs::PermissionsExt;

        let authority = TemporaryDatabaseTarget::reserve("permissions").unwrap();
        let mode = authority.sandbox().metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        release_empty(authority);
    }

    #[test]
    fn collision_retry_preserves_stale_candidate() {
        let parent_authority = deterministic_parent("collision-parent");
        let parent = parent_authority.sandbox().to_path_buf();
        let nonce = [7_u8; 16];
        let stale = parent.join(format!(
            "grax-collision-41-{}-0000000000000001",
            nonce_hex(nonce)
        ));
        std::fs::create_dir(&stale).unwrap();
        std::fs::write(stale.join("keep"), b"stale").unwrap();
        let mut sequences = [1_u64, 2].into_iter();

        let authority = reserve_with(
            &parent,
            "collision",
            41,
            nonce,
            || Ok(sequences.next().unwrap()),
            2,
        )
        .unwrap();

        assert!(stale.join("keep").is_file());
        assert_ne!(authority.sandbox(), stale);
        release_empty(authority);
        std::fs::remove_file(stale.join("keep")).unwrap();
        std::fs::remove_dir(stale).unwrap();
        release_empty(parent_authority);
    }

    #[test]
    fn collision_exhaustion_fails_without_adoption() {
        let parent_authority = deterministic_parent("exhaust-parent");
        let parent = parent_authority.sandbox().to_path_buf();
        let nonce = [9_u8; 16];
        for sequence in [3_u64, 4] {
            let path = parent.join(format!(
                "grax-exhaust-52-{}-{sequence:016x}",
                nonce_hex(nonce)
            ));
            std::fs::create_dir(path).unwrap();
        }
        let mut sequences = [3_u64, 4].into_iter();

        let error = reserve_with(
            &parent,
            "exhaust",
            52,
            nonce,
            || Ok(sequences.next().unwrap()),
            2,
        )
        .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 2);
        for entry in std::fs::read_dir(&parent).unwrap() {
            std::fs::remove_dir(entry.unwrap().path()).unwrap();
        }
        release_empty(parent_authority);
    }

    #[test]
    fn reused_process_id_is_separated_by_process_nonce() {
        let parent_authority = deterministic_parent("pid-parent");
        let parent = parent_authority.sandbox().to_path_buf();
        let first = reserve_with(&parent, "reuse", 77, [1; 16], || Ok(5), 1).unwrap();
        let second = reserve_with(&parent, "reuse", 77, [2; 16], || Ok(5), 1).unwrap();
        assert_ne!(first.sandbox(), second.sandbox());
        release_empty(first);
        release_empty(second);
        release_empty(parent_authority);
    }

    #[test]
    fn diagnostic_tag_cannot_escape_the_temp_parent() {
        let authority = TemporaryDatabaseTarget::reserve("../../outside/path").unwrap();
        assert_eq!(authority.path().parent(), Some(authority.sandbox()));
        assert_eq!(
            authority.sandbox().parent(),
            std::env::temp_dir().canonicalize().ok().as_deref()
        );
        release_empty(authority);
    }

    #[test]
    fn thread_reservations_have_distinct_canonical_paths() {
        let count = 12;
        let barrier = Arc::new(Barrier::new(count));
        let handles: Vec<_> = (0..count)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    TemporaryDatabaseTarget::reserve("threaded").unwrap()
                })
            })
            .collect();
        let authorities: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let paths: HashSet<_> = authorities
            .iter()
            .map(|authority| authority.path().to_path_buf())
            .collect();
        assert_eq!(paths.len(), count);
        for authority in authorities {
            release_empty(authority);
        }
    }

    #[test]
    fn reservation_child_process() {
        let Ok(output) = std::env::var(CHILD_OUTPUT) else {
            return;
        };
        let authority = TemporaryDatabaseTarget::reserve("process-uniqueness").unwrap();
        let sandbox_name = authority
            .sandbox()
            .file_name()
            .and_then(|name| name.to_str())
            .expect("generated sandbox name is ASCII");
        std::fs::write(output, sandbox_name.as_bytes()).unwrap();
        release_empty(authority);
    }

    #[test]
    fn process_reservations_have_distinct_canonical_paths() {
        let control = TemporaryDatabaseTarget::reserve("process-control").unwrap();
        let output = control.sandbox().join("child-output");
        let parent = TemporaryDatabaseTarget::reserve("process-uniqueness").unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "temporary::tests::reservation_child_process",
                "--nocapture",
            ])
            .env(CHILD_OUTPUT, &output)
            .status()
            .unwrap();
        assert!(status.success());
        let child_name = String::from_utf8(std::fs::read(&output).unwrap()).unwrap();
        let parent_name = parent
            .sandbox()
            .file_name()
            .and_then(|name| name.to_str())
            .expect("generated sandbox name is ASCII");
        assert_ne!(child_name, parent_name);
        std::fs::remove_file(output).unwrap();
        release_empty(parent);
        release_empty(control);
    }

    #[test]
    fn cloned_authority_shares_one_token() {
        let target = TemporaryDatabaseTarget::reserve("authority-share").unwrap();
        let path = target.path().to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);
        let clone = authority.clone();

        assert!(authority.is_available());
        assert!(clone.is_available());
        assert_eq!(authority.path(), Some(path));

        clone.checked_cleanup().unwrap();

        assert!(!authority.is_available());
        assert!(!clone.is_available());
        assert_eq!(authority.path(), None);
    }

    #[test]
    fn checked_cleanup_is_idempotent_once_consumed() {
        let target = TemporaryDatabaseTarget::reserve("authority-idempotent").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        authority.checked_cleanup().unwrap();
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn checked_cleanup_failure_retains_token_for_retry() {
        let target = TemporaryDatabaseTarget::reserve("authority-busy-retry").unwrap();
        let database_path = target.path().to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);
        let database = Database::create(&database_path).unwrap();

        let error = authority.checked_cleanup().unwrap_err();
        assert!(matches!(error, StorageError::DatabaseBusy { .. }));
        assert!(authority.is_available());
        assert_eq!(authority.path(), Some(database_path.clone()));

        drop(database);
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn poisoned_authority_recovers_the_live_token() {
        let target = TemporaryDatabaseTarget::reserve("authority-poison").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        let poisoning = authority.clone();

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = poisoning.state.lock().unwrap();
            panic!("deliberate poison while holding the authority lock");
        }));
        assert!(panicked.is_err());
        assert!(poisoning.state.is_poisoned());

        // A subsequent call recovers the poisoned mutex and observes the still-live token rather
        // than panicking or hanging.
        assert!(authority.is_available());
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn transition_restores_the_removed_token_after_a_panic() {
        let target = TemporaryDatabaseTarget::reserve("authority-transition-panic").unwrap();
        let path = target.path().to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = authority.transition(|_taken_token| {
                // The token has already been removed from the shared cell at this point (it lives
                // in the `Restore` guard's local field, borrowed here). Panicking proves the guard
                // still writes it back into the cell during unwinding rather than losing it.
                panic!("deliberate panic while the token is removed from the shared cell");
            });
        }));
        assert!(panicked.is_err());
        assert!(authority.state.is_poisoned());

        // The token was restored by `Restore::drop` before the poisoned `MutexGuard` unlocked, so
        // recovery observes it live and cleanable rather than lost.
        assert!(authority.is_available());
        assert_eq!(authority.path(), Some(path));
        authority.checked_cleanup().unwrap();
        assert!(!authority.is_available());
    }

    #[test]
    fn dropping_every_clone_falls_back_to_cleanup() {
        let target = TemporaryDatabaseTarget::reserve("authority-fallback").unwrap();
        let sandbox = target.sandbox().to_path_buf();
        let authority = TemporaryCleanupAuthority::new(target);
        let clone = authority.clone();

        drop(authority);
        assert!(sandbox.is_dir());
        drop(clone);
        assert!(!sandbox.exists());
    }
}
