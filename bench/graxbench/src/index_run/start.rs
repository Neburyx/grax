use std::fs;
use std::io::Write;
use std::path::Path;

use grax_storage::{
    Database, MaintenanceEnd, MaintenanceFigure, MaintenanceLimits, MaintenanceOutcome,
    MeasurementAvailability, StorageError,
};
use serde_json::json;

use super::{check, write_line, Fixture, RunError, SEGMENT_SIZE};

pub(super) fn setup(out: &mut dyn Write, op: &str, fixture: Fixture) -> Result<(), RunError> {
    write_line(
        out,
        json!({
            "event": "setup",
            "operation": op,
            "nodes": fixture.nodes,
            "values": fixture.values.name(),
            "segment_size": SEGMENT_SIZE,
            "configuration": "default",
            "revision": option_env!("GRAXBENCH_REVISION"),
            "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "host": fs::read_to_string("/proc/sys/kernel/hostname").ok(),
            "cpus": std::thread::available_parallelism().ok().map(|cpus| cpus.get()),
        }),
    )
}

pub(super) fn settle(db: Database, at: &Path, out: &mut dyn Write) -> Result<Database, RunError> {
    until_fixed_point(out, || {
        let report = db
            .maintain_with(MaintenanceLimits::default())
            .map_err(StorageError::from)?;
        Ok((report.end, report.pending_compaction))
    })?;
    reopen(db, at, "logs-before")
}

fn until_fixed_point(
    out: &mut dyn Write,
    mut run: impl FnMut() -> Result<(MaintenanceEnd, MaintenanceFigure), RunError>,
) -> Result<(), RunError> {
    for number in 1..=4 {
        let (end, pending) = run()?;
        let pending = match pending {
            Ok(MeasurementAvailability::Available(bytes)) => json!(bytes),
            _ => json!("unread"),
        };
        write_line(
            out,
            json!({
                "event": "maintain",
                "run": number,
                "end": format!("{end:?}"),
                "pending_compaction": pending,
            }),
        )?;
        if matches!(
            end,
            MaintenanceEnd::Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
        ) {
            return Ok(());
        }
    }
    Err(check("no fixed point in four maintenance runs"))
}

/// Reopens the store, first copying its `LOG*` files, unread, to a new `<store>.<suffix>`.
pub(super) fn reopen(db: Database, store: &Path, suffix: &str) -> Result<Database, RunError> {
    drop(db);
    let to = store.with_extension(suffix);
    fs::create_dir(&to)?;
    for entry in fs::read_dir(store)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("LOG") {
            fs::copy(entry.path(), to.join(entry.file_name()))?;
        }
    }
    Ok(Database::open(store)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_point_is_sought_at_most_four_times() {
        for reached in [4, 5] {
            let (mut out, mut runs) = (Vec::new(), 0);
            let result = until_fixed_point(&mut out, || {
                runs += 1;
                let outcome = match runs == reached {
                    true => MaintenanceOutcome::AlreadyAtFixedPoint,
                    false => MaintenanceOutcome::WorkPerformed,
                };
                let pending = match runs {
                    1 => MeasurementAvailability::Unavailable,
                    _ => MeasurementAvailability::Available(7),
                };
                Ok((MaintenanceEnd::Completed(outcome), Ok(pending)))
            });
            assert_eq!((result.is_ok(), runs), (reached == 4, 4));
            let text = String::from_utf8(out).unwrap();
            assert_eq!(text.matches(r#""pending_compaction":"unread""#).count(), 1);
            assert_eq!(text.matches(r#""pending_compaction":7"#).count(), 3);
        }
    }
}
