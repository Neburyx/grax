//! The memory readings a run keeps, so that a run that is killed leaves them behind.

use std::fs;
use std::io::Write;

use grax_storage::Database;
use serde_json::{json, Value};

use super::observe::{shown, status_bytes};
use super::{engine, write_line, RunError};

/// Resident memory by kind, governed memory, and what the engine reports.
pub(super) fn memory(db: &Database) -> Value {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    json!({
        "resident_anonymous": shown(status_bytes(&status, "RssAnon:")),
        "resident_file": shown(status_bytes(&status, "RssFile:")),
        "governed_in_use": db.governor().in_use(),
        "governed_ceiling": db.governor().cap(),
        "engine": engine::readings(db),
    })
}

pub(super) fn line(out: &mut dyn Write, db: &Database, at: &str) -> Result<(), RunError> {
    write_line(
        out,
        json!({"event": "memory", "at": at, "memory": memory(db)}),
    )
}
