//! A backup refuses, before it creates any file, when the free space it is given falls short of
//! its estimate, and passes at exactly the estimate and its margin. The free-space, device and
//! memtable figures are set through the probe; a second filesystem is not exercised. Platforms
//! with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use backup_support::{log_and_manifest_bytes, margin, quiet_source, Workspace};
use grax_storage::{
    database_physical_bytes, destroy_database, AttemptStep, BackupLimits, BackupProbe, BackupStep,
    Database, StorageError,
};

const MEMTABLES: u64 = 4 << 20;
const AMPLE: u64 = u64::MAX / 2;

/// The database is declared first, so it closes before the workspace that holds it is removed.
struct Fixture {
    database: Database,
    work: Workspace,
}

fn fixture(tag: &str) -> Fixture {
    let work = Workspace::new(tag);
    let database = quiet_source(&work.path("source"));
    Fixture { database, work }
}

impl Fixture {
    /// What the store holds that the estimate counts: the log and manifest files, and every file.
    fn measure(&self) -> (u64, u64) {
        let source = self.work.path("source");
        (
            log_and_manifest_bytes(&source),
            database_physical_bytes(&source).unwrap(),
        )
    }

    fn run(&self, probe: &mut BackupProbe) -> Result<(), StorageError> {
        probe.memtable_bytes.get_or_insert(Some(MEMTABLES));
        let backup = self.work.path("backup");
        let result = self
            .database
            .backup_probed(&backup, BackupLimits::default(), probe)
            .map(|_| ());
        if result.is_ok() {
            destroy_database(&backup).unwrap();
        }
        result
    }

    /// Witnesses that the check of `device` refuses at one byte below its requirement
    /// (`below`) or passes at equal to it. The store's background work changes its files at
    /// moments a test does not choose, so the requirement a call evaluated is read from the
    /// probe, and a call is accepted as the witness only when the free figure it was given is
    /// that requirement minus one (or equal to it) and the figures behind the requirement agree
    /// with the test's own, measured around the call. Any other call is repeated.
    fn witness(&self, device: &'static str, same_device: bool, below: bool) {
        for _ in 0..100 {
            let (files_before, physical_before) = self.measure();
            let counts_everything = device == "destination" && !same_device;
            let guess = MEMTABLES
                + files_before
                + if counts_everything {
                    physical_before
                } else {
                    0
                };
            let free = guess + margin(guess) - u64::from(below);
            let mut probe = BackupProbe {
                same_device: Some(same_device),
                destination_free_bytes: Some(if device == "destination" { free } else { AMPLE }),
                source_free_bytes: Some(if device == "source" { free } else { AMPLE }),
                ..Default::default()
            };
            let result = self.run(&mut probe);
            let (files_after, physical_after) = self.measure();
            let Some(check) = probe.space_checks.iter().find(|c| c.device == device) else {
                panic!("no {device} check was made: {:?}", probe.space_checks);
            };
            let low = MEMTABLES + files_before.min(files_after);
            let high = MEMTABLES + files_before.max(files_after);
            let (low, high) = match counts_everything {
                true => (
                    low + physical_before.min(physical_after),
                    high + physical_before.max(physical_after),
                ),
                false => (low, high),
            };
            // Every attempt is judged against the requirement it recorded, qualified or not.
            assert_eq!(check.free, free, "the probe's free figure was not used");
            if check.free < check.required {
                let error = result.as_ref().unwrap_err();
                assert!(
                    matches!(error, StorageError::Io(text) if text.contains(device)),
                    "{error:?}"
                );
                assert_eq!(probe.engine_calls, 0);
                // Refused before the staging directory was ever asked for.
                assert!(!probe.reached.contains(&BackupStep::Allocated));
                assert_eq!(probe.reached.last(), Some(&BackupStep::LaneHeld));
            } else {
                assert!(result.is_ok(), "{result:?}");
                assert_eq!(probe.engine_calls, 1);
            }
            assert_eq!(self.work.names(), ["source"]);
            let verified = check.free == free
                && check.required == check.estimate + margin(check.estimate)
                && (low..=high).contains(&check.estimate)
                && probe.space_checks.len() == if same_device { 1 } else { 2 };
            if !verified || check.required != free + u64::from(below) {
                continue;
            }
            assert_eq!(result.is_err(), below, "{device}: {result:?}");
            return;
        }
        panic!("no call was a witness for the {device} figure, below={below}");
    }
}

#[test]
fn the_same_device_equation_refuses_below_and_passes_at_its_boundary() {
    let fixture = fixture("preflight-same");
    fixture.witness("destination", true, true);
    fixture.witness("destination", true, false);
}

#[test]
fn each_device_is_checked_on_its_own_when_the_stores_differ() {
    let fixture = fixture("preflight-differ");
    for device in ["destination", "source"] {
        fixture.witness(device, false, true);
        fixture.witness(device, false, false);
    }
}

#[test]
fn an_unusable_estimate_is_refused_and_a_real_probe_passes() {
    let fixture = fixture("preflight-estimate");
    for (memtables, diagnostic) in [(Some(u64::MAX), "overflowed"), (None, "no memtable size")] {
        let mut probe = BackupProbe {
            memtable_bytes: Some(memtables),
            ..Default::default()
        };
        let error = fixture.run(&mut probe).unwrap_err();
        assert!(
            matches!(error, StorageError::Io(_)) && error.to_string().contains(diagnostic),
            "{error}"
        );
        assert_eq!(probe.engine_calls, 0);
        assert!(probe.space_checks.is_empty());
        assert_eq!(fixture.work.names(), ["source"]);
    }
    let mut real = BackupProbe::default();
    fixture
        .database
        .backup_probed(
            fixture.work.path("backup"),
            BackupLimits::default(),
            &mut real,
        )
        .unwrap();
    assert_eq!(real.engine_calls, 1);
}

#[test]
fn a_source_file_deleted_while_the_estimate_is_made_is_left_out() {
    let fixture = fixture("vanished");
    // Stands for a log the engine no longer needs: counted by its name, and not part of the store.
    let obsolete = fixture.work.path("source").join("999999.log");
    std::fs::write(&obsolete, b"obsolete").unwrap();
    let deleted = Arc::new(AtomicBool::new(false));
    let (path, seen) = (obsolete.clone(), deleted.clone());
    let mut probe = BackupProbe {
        at_source_file: Some(Box::new(move |file| {
            if file.file_name() == path.file_name() {
                std::fs::remove_file(file).unwrap();
                seen.store(true, Ordering::Relaxed);
            }
        })),
        ..BackupProbe::default()
    };
    fixture.run(&mut probe).unwrap();
    assert!(deleted.load(Ordering::Relaxed));
}

#[test]
fn a_shortage_is_reported_before_the_staging_directory_is_asked_for() {
    let fixture = fixture("preflight-before-allocation");
    // Were the allocation attempted first, its injected failure would be the error returned.
    let mut probe = BackupProbe {
        destination_free_bytes: Some(0),
        same_device: Some(true),
        fail_at: Some(AttemptStep::Allocate),
        ..Default::default()
    };
    let error = fixture.run(&mut probe).unwrap_err();
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("destination") && !text.contains("injected")),
        "{error:?}"
    );
    assert_eq!(fixture.work.names(), ["source"]);
}
