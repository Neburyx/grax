//! Child-process helpers for the abort legs: the baseline file, boundary markers, the child
//! spawn, one bounded terminal wait and the exact signal check. Unix only.

use super::{Rows, FAMILIES};
use grax_storage::Database;
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryProcessWaitTimeoutError,
    TerminatedTemporaryProcess,
};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::time::Duration;

/// The longest the parent waits for a child to end on its own.
pub const BOUND: Duration = Duration::from_secs(60);
pub const SIGABRT: i32 = 6;
pub const SIGKILL: i32 = 9;
pub const BASELINE: &str = "baseline.rows";

/// The family names, then records of `(family index, key length, key, value length, value)`.
/// Refuses rows whose family names are not exactly the 24, in order.
pub fn encode_rows(rows: &Rows) -> Result<Vec<u8>, String> {
    let names: Vec<_> = rows.iter().map(|(name, _)| *name).collect();
    if names != FAMILIES {
        return Err(format!(
            "the observed families are not the 24 expected: {names:?}"
        ));
    }
    let mut out = vec![names.len() as u8];
    for name in names {
        out.push(name.len() as u8);
        out.extend(name.as_bytes());
    }
    for (index, (_, family)) in rows.iter().enumerate() {
        for (key, value) in family {
            out.push(index as u8);
            for part in [key, value] {
                out.extend((part.len() as u32).to_be_bytes());
                out.extend(part);
            }
        }
    }
    Ok(out)
}

/// Reads the rows back, refusing a file whose own family names are not the 24, in order.
pub fn decode_rows(bytes: &[u8]) -> Result<Rows, String> {
    let (count, mut rest) = bytes.split_first().ok_or("an empty baseline")?;
    let mut rows: Rows = Vec::new();
    for _ in 0..*count {
        let (len, tail) = rest.split_first().ok_or("a truncated header")?;
        let (name, tail) = tail
            .split_at_checked(*len as usize)
            .ok_or("a truncated name")?;
        let known = FAMILIES.iter().find(|known| known.as_bytes() == name);
        rows.push((known.ok_or("an unknown family name")?, Vec::new()));
        rest = tail;
    }
    if rows.iter().map(|(name, _)| *name).ne(FAMILIES) {
        return Err("the baseline families are not the 24 expected, in order".to_owned());
    }
    while let [index, tail @ ..] = rest {
        let mut parts = Vec::new();
        rest = tail;
        for _ in 0..2 {
            let (len, tail) = rest.split_at_checked(4).ok_or("a truncated length")?;
            let size = u32::from_be_bytes(len.try_into().unwrap()) as usize;
            let (part, tail) = tail.split_at_checked(size).ok_or("a truncated row")?;
            parts.push(part.to_vec());
            rest = tail;
        }
        let value = parts.pop().unwrap();
        let family = rows
            .get_mut(*index as usize)
            .ok_or("a family index out of range")?;
        family.1.push((parts.pop().unwrap(), value));
    }
    Ok(rows)
}

/// Removes, when dropped, the files a child published beside its database and their temporary
/// names, so the sandbox can be removed whether the parent finished, failed or unwound.
pub struct Published {
    dir: std::path::PathBuf,
    names: Vec<String>,
}

impl Published {
    pub fn new(database: &Path, names: &[&str]) -> Self {
        let names = names
            .iter()
            .flat_map(|name| [(*name).to_owned(), format!("{name}.tmp")])
            .collect();
        Self {
            dir: database.parent().expect("a sandbox directory").to_owned(),
            names,
        }
    }
}

impl Drop for Published {
    fn drop(&mut self) {
        for name in &self.names {
            let _ = std::fs::remove_file(self.dir.join(name));
        }
    }
}

/// Writes `bytes` beside the database under `name` so that a reader never sees a partial file.
pub fn publish(database: &Path, name: &str, bytes: &[u8]) {
    let dir = database.parent().expect("a sandbox directory");
    let temporary = dir.join(format!("{name}.tmp"));
    std::fs::write(&temporary, bytes).unwrap();
    std::fs::rename(temporary, dir.join(name)).unwrap();
}

pub fn read_published(database: &Path, name: &str) -> Option<Vec<u8>> {
    std::fs::read(database.parent().unwrap().join(name)).ok()
}

/// Spawns this test binary as the child that runs `scenario` against the authority's path.
pub fn spawn_child(
    authority: &TemporaryCleanupAuthority,
    entry: &str,
    scenario: &str,
) -> RunningTemporaryProcess {
    let exe = std::env::current_exe().expect("current_exe");
    RunningTemporaryProcess::spawn(authority, |path| {
        Command::new(&exe)
            .args(["--exact", entry, "--nocapture", "--test-threads=1"])
            .env("GRAX_CRASH_SCENARIO", scenario)
            .env("GRAX_CRASH_DB", path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    })
    .expect("spawn child")
}

/// One bounded wait for the child to end by itself; a child still running at the bound is killed,
/// confirmed terminated, and the test fails.
pub fn terminate_within(
    running: RunningTemporaryProcess,
    bound: Duration,
) -> TerminatedTemporaryProcess {
    match running.wait_timeout(bound) {
        Ok(terminated) => terminated,
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still_running)) => {
            let _terminated = still_running
                .kill_and_wait()
                .expect("the child must be terminated");
            panic!("the child did not end within {bound:?}");
        }
        Err(other) => panic!("waiting for the child failed: {other:?}"),
    }
}

/// The child ended by SIGABRT, with no exit code.
pub fn assert_aborted(status: ExitStatus) {
    assert_eq!(status.code(), None, "ended by a signal: {status:?}");
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "ended by SIGABRT: {status:?}"
    );
}

/// Publishes the rows of every family of `db`; the encoder refuses anything but the 24 families.
pub fn publish_baseline(database: &Path, db: &Database) {
    let rows = db.store_rows_for_test().unwrap();
    publish(
        database,
        BASELINE,
        &encode_rows(&rows).expect("all 24 families observed"),
    );
}

/// The child's published baseline, decoded and validated against the 24 families.
pub fn read_baseline(database: &Path) -> Rows {
    let bytes = read_published(database, BASELINE).expect("the child's baseline");
    decode_rows(&bytes).expect("a baseline of the 24 families")
}

/// Polls, in slices, until the child has published `marker`, while keeping the child observable:
/// a child that ends first fails with its status, and one still without the marker at `bound` is
/// killed, confirmed terminated, and fails the test.
pub fn await_marker(
    mut running: RunningTemporaryProcess,
    database: &Path,
    marker: &str,
    bound: Duration,
) -> RunningTemporaryProcess {
    let deadline = std::time::Instant::now() + bound;
    while read_published(database, marker).is_none() {
        if std::time::Instant::now() >= deadline {
            let _terminated = running
                .kill_and_wait()
                .expect("the child must be terminated");
            panic!("the child did not publish {marker} within {bound:?}");
        }
        match running.wait_timeout(Duration::from_millis(20)) {
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => running = still,
            Ok(ended) => panic!("the child ended before {marker}: {:?}", ended.status()),
            Err(other) => panic!("waiting for the child failed: {other:?}"),
        }
    }
    // The marker is only evidence of a held child if the child is still running now.
    match running.wait_timeout(Duration::ZERO) {
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => still,
        Ok(ended) => panic!("the child had ended after {marker}: {:?}", ended.status()),
        Err(other) => panic!("waiting for the child failed: {other:?}"),
    }
}

/// The child ended by SIGKILL, with no exit code (its own fallback exits have codes).
pub fn assert_killed(status: ExitStatus) {
    assert_eq!(status.code(), None, "ended by a signal: {status:?}");
    assert_eq!(
        status.signal(),
        Some(SIGKILL),
        "ended by SIGKILL: {status:?}"
    );
}
