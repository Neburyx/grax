//! One open database has one serving claim: clones of the handle share it, and opening the
//! database again gives a new one.
//!
//! Every scenario runs on a thread of its own with a bound, so a close that waits for a guard
//! fails the test instead of hanging it.
#![cfg(unix)]

use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use grax_core::CoreError;
use grax_storage::{CloseLimits, Database};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);

/// Run `scenario` over a fresh target, and clean the target up, on a thread of its own.
fn bounded(tag: &'static str, scenario: impl FnOnce(&Path) + Send + 'static) {
    let (done, finished) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        scenario(&authority.path().unwrap());
        authority.checked_cleanup().unwrap();
        done.send(()).unwrap();
    });
    match finished.recv_timeout(BOUND) {
        Ok(()) => thread.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(thread.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{tag}: did not finish within {BOUND:?}"),
    }
}

#[test]
fn clones_of_one_handle_share_the_claim() {
    bounded("claim-clones", |path| {
        let database = Database::create(path).unwrap();
        let clone = database.clone();

        let guard = database.serving_claim().try_claim(1).unwrap();
        assert!(matches!(
            clone.serving_claim().try_claim(2),
            Err(CoreError::AlreadyServing)
        ));
        assert_eq!(clone.serving_claim().grants(), 1);
        assert_eq!(clone.serving_claim().fingerprint(), Some(1));

        drop(guard);
        let _second = clone.serving_claim().try_claim(2).unwrap();
        assert_eq!(database.serving_claim().grants(), 2);
    });
}

#[test]
fn a_reopened_database_has_a_new_claim_and_a_held_guard_does_not_refuse_close() {
    bounded("claim-reopen", |path| {
        let database = Database::create(path).unwrap();
        let guard = database.serving_claim().try_claim(1).unwrap();
        database.serving_claim().mark_service_started();

        database.close_with(CloseLimits::default()).unwrap();

        let reopened = Database::open(path).unwrap();
        let claim = reopened.serving_claim();
        assert!(!claim.is_active());
        assert_eq!(claim.grants(), 0);
        assert_eq!(claim.fingerprint(), None);
        assert!(!claim.has_ever_started_service());
        let _new = claim.try_claim(2).unwrap();
        // The guard of the closed database is still held here.
        drop(guard);
        assert!(claim.is_active());

        reopened.close_with(CloseLimits::default()).unwrap();
    });
}
