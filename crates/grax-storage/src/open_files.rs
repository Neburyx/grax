//! The limit on the files a process may have open. The engine keeps every table file of a
//! database open, so a large database needs more than the usual soft limit. The limit is the
//! whole process's, so only the `main` of a program raises it.

use std::path::Path;

/// What is open beside the table files: the logs, the lock, the manifest and the program's own.
const OTHER_FILES: u64 = 64;

/// The soft limit and the hard one; `None` where there is none or it is not known.
pub fn open_file_limits() -> Option<(u64, Option<u64>)> {
    #[cfg(unix)]
    {
        let limit = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        Some((limit.current?, limit.maximum))
    }
    #[cfg(not(unix))]
    None
}

/// Raises the soft limit as far as the hard one allows.
pub fn raise_open_file_limit() {
    #[cfg(unix)]
    {
        use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};
        let limit = getrlimit(Resource::Nofile);
        let target = most_allowed(limit.maximum);
        if limit
            .current
            .is_some_and(|soft| target.is_none_or(|t| t > soft))
        {
            // One that is refused leaves the old limit, which is what is returned then.
            let raised = Rlimit {
                current: target,
                maximum: limit.maximum,
            };
            let _ = setrlimit(Resource::Nofile, raised);
        }
    }
}

/// Why this process may not be able to hold `database` open, if its limit is near or under what
/// the database's files take.
pub fn open_file_shortfall(database: &Path) -> Option<String> {
    let (limit, _) = open_file_limits()?;
    let entries = std::fs::read_dir(database).ok()?.flatten();
    let tables = entries
        .filter(|entry| entry.path().extension().is_some_and(|e| e == "sst"))
        .count() as u64;
    shortfall(tables, limit)
}

fn shortfall(tables: u64, limit: u64) -> Option<String> {
    (tables > 0 && limit < tables.saturating_add(OTHER_FILES)).then(|| {
        format!(
            "the database has {tables} table files and this process may have only {limit} files \
             open: raise the limit (`ulimit -n`) to at least {}",
            tables + OTHER_FILES
        )
    })
}

/// The kernel of macOS refuses a soft limit above its own for one process.
#[cfg(target_os = "macos")]
fn most_allowed(hard: Option<u64>) -> Option<u64> {
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "kern.maxfilesperproc"])
        .output();
    let kernel = output.ok().filter(|output| output.status.success());
    let kernel = kernel.and_then(|o| String::from_utf8(o.stdout).ok()?.trim().parse().ok());
    // 10240 is what every kernel takes.
    let kernel: u64 = kernel.unwrap_or(10_240);
    Some(hard.map_or(kernel, |hard| hard.min(kernel)))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn most_allowed(hard: Option<u64>) -> Option<u64> {
    hard
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_under_the_files_of_a_database_is_named() {
        assert_eq!(shortfall(100, 164), None);
        assert_eq!(shortfall(0, 1), None);
        let said = shortfall(100, 163).unwrap();
        for part in ["100 table files", "only 163", "`ulimit -n`", "at least 164"] {
            assert!(said.contains(part), "{said}");
        }
    }
}
