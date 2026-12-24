use std::fs;
use std::io::Write;
use std::path::Path;

use grax_storage::Database;
use serde_json::{json, Value};

use super::mode::Admitted;
use super::readings;
use super::settings::Settings;
use super::{check, engine, space, write_line, Fixture, RunError, SEGMENT_SIZE};

pub(super) fn setup(
    out: &mut dyn Write,
    op: &str,
    fixture: Fixture,
    settings: &Settings,
    admitted: Admitted,
) -> Result<(), RunError> {
    write_line(
        out,
        json!({
            "event": "setup",
            "operation": op,
            "mode": admitted.mode,
            "repetition": admitted.repetition,
            "authorisation": admitted.authorisation,
            "nodes": fixture.nodes,
            "values": fixture.values.name(),
            "segment_size": SEGMENT_SIZE,
            "settings": engine::supplied(settings),
            "revision": option_env!("GRAXBENCH_REVISION"),
            "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "host": fs::read_to_string("/proc/sys/kernel/hostname").ok(),
            "cpus": std::thread::available_parallelism().ok().map(|cpus| cpus.get()),
        }),
    )
}

/// Maintains the store to a fixed point, then closes and reopens it. With `sized`, the closed
/// store's space is recorded under that name.
pub(super) fn settle(
    mut db: Database,
    at: &Path,
    settings: &Settings,
    out: &mut dyn Write,
    sized: Option<&str>,
) -> Result<Database, RunError> {
    if !until_fixed_point(out, || engine::maintain(&mut db))? {
        return Err(check("no fixed point in four maintenance runs"));
    }
    close(db, at, "logs-before")?;
    if let Some(name) = sized {
        space::record(out, name, at, None)?;
    }
    engine::open(at, settings)
}

/// After a cleanup: records the space it left, then the space left once the store is maintained,
/// saying whether maintenance reached a fixed point. That is reported, and fails nothing.
pub(super) fn reclaim(
    db: Database,
    at: &Path,
    settings: &Settings,
    out: &mut dyn Write,
    mut maintain: impl FnMut(&mut Database) -> Result<(String, Value, bool), RunError>,
) -> Result<Database, RunError> {
    close(db, at, "logs-after")?;
    space::record(out, "after_cleanup", at, None)?;
    let mut db = engine::open(at, settings)?;
    let fixed = until_fixed_point(out, || maintain(&mut db))?;
    readings::line(out, &db, "maintained")?;
    drop(db);
    space::record(out, "after_maintenance", at, Some(fixed))?;
    engine::open(at, settings)
}

fn until_fixed_point(
    out: &mut dyn Write,
    mut run: impl FnMut() -> Result<(String, Value, bool), RunError>,
) -> Result<bool, RunError> {
    for number in 1..=4 {
        let (end, pending, fixed) = run()?;
        write_line(
            out,
            json!({
                "event": "maintain",
                "run": number,
                "end": end,
                "pending_compaction": pending,
            }),
        )?;
        if fixed {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Closes the store, then copies its engine logs to a new `<store>.<suffix>`.
pub(super) fn close(db: Database, store: &Path, suffix: &str) -> Result<(), RunError> {
    drop(db);
    let to = store.with_extension(suffix);
    fs::create_dir(&to)?;
    Ok(engine::copy_logs(store, &to)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_point_is_sought_at_most_four_times() {
        for (reached, stops) in [(2, 2), (4, 4), (5, 4)] {
            let (mut out, mut runs) = (Vec::new(), 0);
            let result = until_fixed_point(&mut out, || {
                runs += 1;
                Ok((format!("end {runs}"), json!(7), runs == reached))
            });
            assert_eq!((result.unwrap(), runs), (reached <= 4, stops));
            let text = String::from_utf8(out).unwrap();
            assert_eq!(text.matches(r#""pending_compaction":7"#).count(), stops);
            let last = format!(r#""end":"end {stops}""#);
            assert_eq!(text.matches(&last).count(), 1);
        }
    }
}
