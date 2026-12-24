//! Process-local path-ownership registry + advisory lock (durability.md §4).
//!
//! This is legitimately **process-global** (unlike the per-`Database` memory governor): the
//! engine's own lock file inside the database directory already refuses a second open of the same
//! store, from this process or another. So this registry is **not** re-locking what the engine
//! already locks — it adds three things the engine does not provide:
//!
//! 1. a clean [`crate::StorageError::DatabaseBusy`] instead of the backend's raw lock-acquisition
//!    error;
//! 2. same-process tracking, so an independent `Database::open`/`create` call in *this* process on
//!    a path already owned by a live `Database` handle is rejected before even touching the
//!    backend;
//! 3. one authoritative path identity for the whole Grax `Database` lifetime. Maintenance
//!    keeps the selected owner and this lock together in the same live database core across success,
//!    error, and unwind; it does not introduce an engine close/reopen gap.
#![forbid(unsafe_code)]

use crate::kv::lifecycle::DatabaseTarget;
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle};
use crate::StorageError;
use std::collections::HashMap;
#[cfg(any(test, feature = "fault-injection"))]
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

struct RegistryEntry {
    #[allow(dead_code)] // introspection only for now; P7 reads this for maintenance telemetry
    opened_at: Instant,
}

fn registry() -> &'static Mutex<HashMap<PathBuf, RegistryEntry>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, RegistryEntry>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// RAII guard: releases the path in [`Drop`] — on every exit path (normal return, an early `?`
/// return, or a panic unwinding through it) exactly once.
pub struct PathLock {
    canonical: PathBuf,
}

/// Provisional ownership between target resolution and successful database assembly.
pub(crate) struct DatabaseAdmission {
    target: DatabaseTarget,
    path_lock: PathLock,
}

impl DatabaseAdmission {
    pub(crate) fn acquire(target: DatabaseTarget) -> Result<Self, StorageError> {
        let path_lock = PathLock::acquire(&target)?;
        Ok(Self { target, path_lock })
    }

    pub(crate) fn target(&self) -> &DatabaseTarget {
        &self.target
    }

    pub(crate) fn into_path_lock(self) -> PathLock {
        self.path_lock
    }
}

impl PathLock {
    /// Claim the lifecycle-resolved target identity for this process.
    pub(crate) fn acquire(target: &DatabaseTarget) -> Result<Self, StorageError> {
        let canonical = target.lock_identity().to_path_buf();
        let mut map = registry().lock().unwrap();
        if map.contains_key(&canonical) {
            return Err(StorageError::DatabaseBusy { path: canonical });
        }
        map.insert(
            canonical.clone(),
            RegistryEntry {
                opened_at: Instant::now(),
            },
        );
        Ok(PathLock { canonical })
    }
}

/// Whether a live database of this process holds `path`, resolved as an open resolves it. It takes
/// no claim and touches nothing under the path.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub fn path_is_claimed_for_test(path: &Path) -> Result<bool, StorageError> {
    let target = SelectedDatabaseLifecycle::resolve_target(path)?;
    let claimed = registry()
        .lock()
        .unwrap()
        .contains_key(target.lock_identity());
    Ok(claimed)
}

impl Drop for PathLock {
    fn drop(&mut self) {
        registry().lock().unwrap().remove(&self.canonical);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "grax-r7a-lock-{}-{tag}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn second_acquire_on_same_path_is_busy() {
        let path = temp_path("file");
        std::fs::write(&path, b"").unwrap();
        let target = SelectedDatabaseLifecycle::resolve_target(&path).unwrap();
        let a = PathLock::acquire(&target).unwrap();
        let b = PathLock::acquire(&target);
        assert!(matches!(b, Err(StorageError::DatabaseBusy { .. })));
        drop(a);
        let c = PathLock::acquire(&target); // released, now available again
        assert!(c.is_ok());
        drop(c);
        let _ = std::fs::remove_file(&path);
    }

    #[cfg(unix)]
    #[test]
    fn a_claim_is_reported_under_every_name_of_the_path_and_taken_by_none() {
        use std::os::unix::fs::symlink;

        let parent = temp_path("claimed-parent");
        let alias_parent = temp_path("claimed-parent-alias");
        std::fs::create_dir(&parent).unwrap();
        symlink(&parent, &alias_parent).unwrap();
        let path = parent.join("database.graxdb");
        let alias = alias_parent.join("database.graxdb");

        assert!(!path_is_claimed_for_test(&path).unwrap());
        assert!(!path.exists(), "asking creates nothing");
        let held =
            PathLock::acquire(&SelectedDatabaseLifecycle::resolve_target(&path).unwrap()).unwrap();
        for name in [&path, &alias] {
            assert!(path_is_claimed_for_test(name).unwrap());
        }
        drop(held);
        // Asking took no claim of its own.
        assert!(!path_is_claimed_for_test(&alias).unwrap());
        assert!(!path_is_claimed_for_test(&path).unwrap());

        std::fs::remove_file(alias_parent).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_direct_canonical_and_symlink_paths_share_one_identity() {
        use std::os::unix::fs::symlink;

        let directory = temp_path("directory");
        let alias = temp_path("directory-alias");
        std::fs::create_dir(&directory).unwrap();
        symlink(&directory, &alias).unwrap();

        let canonical = std::fs::canonicalize(&directory).unwrap();
        let direct_target = SelectedDatabaseLifecycle::resolve_target(&directory).unwrap();
        let canonical_target = SelectedDatabaseLifecycle::resolve_target(&canonical).unwrap();
        let alias_target = SelectedDatabaseLifecycle::resolve_target(&alias).unwrap();
        assert_eq!(
            direct_target.lock_identity(),
            canonical_target.lock_identity()
        );
        assert_eq!(direct_target.lock_identity(), alias_target.lock_identity());

        let held = PathLock::acquire(&direct_target).unwrap();
        for contender in [&canonical_target, &alias_target] {
            assert!(matches!(
                PathLock::acquire(contender),
                Err(StorageError::DatabaseBusy { .. })
            ));
        }
        drop(held);
        assert!(PathLock::acquire(&alias_target).is_ok());

        std::fs::remove_file(alias).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn missing_target_uses_canonical_parent_without_creating_target() {
        use std::os::unix::fs::symlink;

        let parent = temp_path("missing-parent");
        let alias_parent = temp_path("missing-parent-alias");
        std::fs::create_dir(&parent).unwrap();
        symlink(&parent, &alias_parent).unwrap();
        let missing_via_alias = alias_parent.join("database.graxdb");
        let missing_canonical = std::fs::canonicalize(&parent)
            .unwrap()
            .join("database.graxdb");

        let alias_target = SelectedDatabaseLifecycle::resolve_target(&missing_via_alias).unwrap();
        let canonical_target =
            SelectedDatabaseLifecycle::resolve_target(&missing_canonical).unwrap();
        assert_eq!(alias_target.lock_identity(), missing_canonical);
        assert_eq!(
            alias_target.lock_identity(),
            canonical_target.lock_identity()
        );
        assert_eq!(alias_target.path(), missing_via_alias);

        let held = PathLock::acquire(&alias_target).unwrap();
        assert!(matches!(
            PathLock::acquire(&canonical_target),
            Err(StorageError::DatabaseBusy { .. })
        ));
        drop(held);
        assert!(!missing_via_alias.exists());
        assert!(!missing_canonical.exists());

        std::fs::remove_file(alias_parent).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[test]
    fn unwind_releases_the_resolved_target_identity() {
        let path = temp_path("unwind");
        let target = SelectedDatabaseLifecycle::resolve_target(&path).unwrap();
        let result = std::panic::catch_unwind(|| {
            let _lock = PathLock::acquire(&target).unwrap();
            panic!("expected lock-owner unwind");
        });
        assert!(result.is_err());
        assert!(PathLock::acquire(&target).is_ok());
    }

    #[test]
    fn admission_guard_unwind_releases_the_resolved_target_identity() {
        let path = temp_path("admission-unwind");
        let target = SelectedDatabaseLifecycle::resolve_target(&path).unwrap();
        let result = std::panic::catch_unwind(|| {
            let _admission = DatabaseAdmission::acquire(target).unwrap();
            panic!("expected provisional admission unwind");
        });
        assert!(result.is_err());
        let retry = SelectedDatabaseLifecycle::resolve_target(&path).unwrap();
        assert!(DatabaseAdmission::acquire(retry).is_ok());
    }
}
