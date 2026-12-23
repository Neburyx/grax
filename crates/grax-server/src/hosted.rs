//! Options for a service run by a host process, which wants a bounded, reported shutdown.

use std::time::Duration;

use grax_storage::CloseLimits;

const MIN_DEADLINE: Duration = Duration::from_millis(1);
const MAX_DEADLINE: Duration = Duration::from_secs(60 * 60);

const REASON_READER_DRAIN: &str = "the reader drain deadline must be between 1 ms and 1 h";
const REASON_TRANSPORT_JOIN: &str = "the transport join deadline must be between 1 ms and 1 h";
const REASON_LOG_JOIN: &str = "the log join deadline must be between 1 ms and 1 h";

/// How long a hosted shutdown waits for each thing it may give up on. Each must be between 1 ms and
/// 1 h.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ShutdownDeadlines {
    /// The wait for in-flight reads to let go of the database. Default 30 s.
    pub reader_drain: Duration,
    /// The wait for the listeners to stop. Default 30 s.
    pub transport_join: Duration,
    /// The wait for each log writer to finish. Default 5 s.
    pub log_join: Duration,
}

impl Default for ShutdownDeadlines {
    fn default() -> Self {
        Self {
            reader_drain: Duration::from_secs(30),
            transport_join: Duration::from_secs(30),
            log_join: Duration::from_secs(5),
        }
    }
}

impl ShutdownDeadlines {
    pub(crate) fn validate(&self) -> grax::Result<()> {
        for (deadline, reason) in [
            (self.reader_drain, REASON_READER_DRAIN),
            (self.transport_join, REASON_TRANSPORT_JOIN),
            (self.log_join, REASON_LOG_JOIN),
        ] {
            if !(MIN_DEADLINE..=MAX_DEADLINE).contains(&deadline) {
                return Err(grax::Error::InvalidServerConfig(reason));
            }
        }
        Ok(())
    }
}

/// What [`ExecutionService::start_hosted`](crate::ExecutionService::start_hosted) takes besides the
/// server configuration.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct HostedOptions {
    pub deadlines: ShutdownDeadlines,
    /// The limits of the database close at the end of shutdown.
    pub close_limits: CloseLimits,
}

#[cfg(test)]
thread_local! {
    static PANIC_IN_START: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the next hosted start on this thread panic once its helpers exist.
#[cfg(test)]
pub(crate) fn arm_start_panic() {
    PANIC_IN_START.set(true);
}

#[cfg(test)]
pub(crate) fn start_panic_point() {
    if PANIC_IN_START.replace(false) {
        panic!("injected hosted start panic");
    }
}

/// Run `scenario` on its own thread, so a step that never returns fails the test instead of hanging
/// it.
#[cfg(test)]
pub(crate) fn bounded(scenario: impl FnOnce() + Send + 'static) {
    use std::sync::mpsc;

    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(Duration::from_secs(60)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::ShutdownResult;
    use crate::{ExecutionService, ServerConfig};
    use grax::Database;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn temporary(tag: &str) -> TemporaryCleanupAuthority {
        TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("hosted-{tag}"))
                .expect("reserve temporary database"),
        )
    }

    fn with(set: impl FnOnce(&mut ShutdownDeadlines)) -> HostedOptions {
        let mut options = HostedOptions::default();
        set(&mut options.deadlines);
        options
    }

    #[test]
    fn each_deadline_is_accepted_at_both_bounds_and_refused_outside() {
        type Field = fn(&mut ShutdownDeadlines) -> &mut Duration;
        let fields: [(Field, &str); 3] = [
            (|d| &mut d.reader_drain, REASON_READER_DRAIN),
            (|d| &mut d.transport_join, REASON_TRANSPORT_JOIN),
            (|d| &mut d.log_join, REASON_LOG_JOIN),
        ];
        let nanosecond = Duration::from_nanos(1);
        for (field, reason) in fields {
            for value in [Duration::from_millis(1), Duration::from_secs(3600)] {
                let options = with(|d| *field(d) = value);
                assert!(options.deadlines.validate().is_ok(), "{reason}: {value:?}");
            }
            for value in [
                Duration::ZERO,
                Duration::from_millis(1) - nanosecond,
                Duration::from_secs(3600) + nanosecond,
            ] {
                let options = with(|d| *field(d) = value);
                assert!(
                    matches!(
                        options.deadlines.validate(),
                        Err(grax::Error::InvalidServerConfig(got)) if got == reason
                    ),
                    "{reason}: {value:?}"
                );
            }
        }
    }

    #[test]
    fn a_refused_hosted_start_leaves_the_caller_the_only_owner() {
        bounded(|| {
            let cleanup = temporary("refused-start");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            let config = ServerConfig {
                max_read_concurrency: 0,
                ..ServerConfig::default()
            };
            let refused =
                ExecutionService::start_hosted(db.clone(), config, HostedOptions::default());
            assert!(matches!(refused, Err(grax::Error::InvalidServerConfig(_))));
            assert!(!db.is_serving());

            let options = with(|d| d.log_join = Duration::ZERO);
            let refused =
                ExecutionService::start_hosted(db.clone(), ServerConfig::default(), options);
            assert!(matches!(
                refused,
                Err(grax::Error::InvalidServerConfig(REASON_LOG_JOIN))
            ));
            assert!(!db.is_serving());

            drop(db);
            drop(Database::open(&path).expect("no other owner is left"));
            cleanup.checked_cleanup().expect("clean up");
        });
    }

    #[test]
    fn a_panicking_hosted_start_leaves_the_caller_the_only_owner() {
        bounded(|| {
            let cleanup = temporary("panicking-start");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            arm_start_panic();
            let started = catch_unwind(AssertUnwindSafe(|| {
                ExecutionService::start_hosted(
                    db.clone(),
                    ServerConfig::default(),
                    HostedOptions::default(),
                )
            }));
            let Err(payload) = started else {
                panic!("the armed panic did not fire");
            };
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"injected hosted start panic")
            );
            assert!(!db.is_serving(), "every share of the claim is gone");

            drop(db);
            drop(Database::open(&path).expect("no other owner is left"));
            cleanup.checked_cleanup().expect("clean up");
        });
    }

    #[test]
    fn hosted_and_embedded_services_stop_cleanly() {
        bounded(|| {
            let cleanup = temporary("ordinary");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            let options = with(|d| d.reader_drain = Duration::from_secs(7));
            let hosted =
                ExecutionService::start_hosted(db.clone(), ServerConfig::default(), options)
                    .expect("hosted start");
            assert_eq!(hosted.hosted_options(), Some(options));
            assert_eq!(hosted.shutdown(), ShutdownResult::Stopped);
            drop(hosted);
            drop(db);

            let db = Database::open(&path).expect("reopen");
            let embedded = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("embedded start");
            assert_eq!(embedded.hosted_options(), None);
            assert_eq!(embedded.shutdown(), ShutdownResult::Stopped);
            drop((embedded, db));
            cleanup.checked_cleanup().expect("clean up");
        });
    }
}
