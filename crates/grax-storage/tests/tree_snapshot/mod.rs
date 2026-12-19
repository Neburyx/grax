//! Shared by the integration tests that watch a directory tree: a no-follow snapshot with a
//! comparison, the append-only observation of a live store's information log, and the guard that
//! removes what a test created. Unix only.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use grax_testkit::TemporaryCleanupAuthority;

/// What a path is, without following links. Link counts and times are left out on purpose: a
/// directory is unaltered when its names, identities, lengths and contents are.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub kind: String,
    pub device: u64,
    pub inode: u64,
    pub mode: u32,
    pub length: u64,
    pub bytes: Option<Vec<u8>>,
    pub link: Option<PathBuf>,
}

/// Every entry under a root, keyed by its path relative to the root; the root itself is `.`.
pub type Snapshot = BTreeMap<PathBuf, Entry>;

fn fingerprint(path: &Path) -> Entry {
    let fail = |error: std::io::Error| -> ! { panic!("{}: {error}", path.display()) };
    let metadata = std::fs::symlink_metadata(path).unwrap_or_else(|error| fail(error));
    let file_type = metadata.file_type();
    let (device, inode, mode, length, bytes) = if file_type.is_file() && metadata.len() == 0 {
        // An empty file has nothing to read, and a store's `LOCK` is always empty: opening it in
        // this process would release the lock the process may hold on it.
        (
            metadata.dev(),
            metadata.ino(),
            metadata.mode(),
            0,
            Some(Vec::new()),
        )
    } else if file_type.is_file() {
        // The file is read through one handle, so its identity, mode and length describe the same
        // observation even while an incumbent appends; a link swapped in since the classification
        // makes the no-follow open fail.
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(path)
            .unwrap_or_else(|error| fail(error));
        let opened = file.metadata().unwrap_or_else(|error| fail(error));
        assert_eq!(
            (opened.dev(), opened.ino()),
            (metadata.dev(), metadata.ino()),
            "{} was replaced while it was read",
            path.display()
        );
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .unwrap_or_else(|error| fail(error));
        (
            opened.dev(),
            opened.ino(),
            opened.mode(),
            bytes.len() as u64,
            Some(bytes),
        )
    } else {
        (
            metadata.dev(),
            metadata.ino(),
            metadata.mode(),
            metadata.len(),
            None,
        )
    };
    Entry {
        kind: if file_type.is_file() {
            "file"
        } else if file_type.is_dir() {
            "directory"
        } else if file_type.is_symlink() {
            "symlink"
        } else {
            "other"
        }
        .to_owned(),
        device,
        inode,
        mode,
        length,
        bytes,
        link: file_type
            .is_symlink()
            .then(|| std::fs::read_link(path).unwrap_or_else(|error| fail(error))),
    }
}

/// The whole tree under `root`. Every I/O error, a vanished entry included, fails the test.
pub fn snapshot(root: &Path) -> Snapshot {
    fn walk(root: &Path, relative: &Path, out: &mut Snapshot) {
        let path = if relative == Path::new(".") {
            root.to_path_buf()
        } else {
            root.join(relative)
        };
        let entry = fingerprint(&path);
        let is_directory = entry.kind == "directory";
        out.insert(relative.to_path_buf(), entry);
        if is_directory {
            for child in std::fs::read_dir(&path).unwrap() {
                let name = child.unwrap().file_name();
                let child_relative = if relative == Path::new(".") {
                    PathBuf::from(name)
                } else {
                    relative.join(name)
                };
                walk(root, &child_relative, out);
            }
        }
    }
    let mut out = Snapshot::new();
    walk(root, Path::new("."), &mut out);
    out
}

/// Fails at the first name that appeared, disappeared or changed between two snapshots.
pub fn assert_same(before: &Snapshot, after: &Snapshot, what: &str) {
    fn brief(entry: &Entry) -> (&str, u64, u64, u32, u64, Option<&Path>) {
        (
            &entry.kind,
            entry.device,
            entry.inode,
            entry.mode,
            entry.length,
            entry.link.as_deref(),
        )
    }
    for (name, entry) in before {
        match after.get(name) {
            None => panic!("{what}: {} disappeared", name.display()),
            Some(other) if other != entry => panic!(
                "{what}: {} changed from {:?} to {:?}",
                name.display(),
                brief(entry),
                brief(other)
            ),
            Some(_) => {}
        }
    }
    if let Some(name) = after.keys().find(|name| !before.contains_key(*name)) {
        panic!("{what}: {} appeared", name.display());
    }
}

/// What a comparison of two snapshots of a live store found.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Observation {
    Exact,
    LogAppended { bytes: u64 },
}

/// Compares two snapshots of a live store. The only change tolerated is the incumbent appending to
/// its own information log: same names, every other entry equal, and `LOG` keeping its identity and
/// mode while every earlier byte stays. Anything else fails at once; a log that was renamed away
/// and replaced is reported as a rotation.
pub fn observe(before: &Snapshot, after: &Snapshot) -> Observation {
    if before == after {
        return Observation::Exact;
    }
    let log = Path::new("LOG");
    if let Some(name) = after.keys().find(|name| !before.contains_key(*name)) {
        let rotated = name.to_string_lossy().starts_with("LOG.old.");
        panic!(
            "{}: {}",
            if rotated {
                "LOG rotated"
            } else {
                "an unexpected entry appeared"
            },
            name.display()
        );
    }
    let without_log = |snapshot: &Snapshot| -> Snapshot {
        snapshot
            .iter()
            .filter(|(name, _)| name.as_path() != log)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    };
    assert_same(
        &without_log(before),
        &without_log(after),
        "entries other than LOG",
    );
    let (old, new) = (&before[log], &after[log]);
    assert_eq!(
        (old.device, old.inode, old.mode),
        (new.device, new.inode, new.mode),
        "LOG rotated: its identity changed"
    );
    let (old_bytes, new_bytes) = (old.bytes.as_deref().unwrap(), new.bytes.as_deref().unwrap());
    assert!(
        new.length > old.length && new_bytes.starts_with(old_bytes),
        "LOG changed other than by an append"
    );
    Observation::LogAppended {
        bytes: new.length - old.length,
    }
}

/// Waits until the store's `LOG` has kept one length for a second, bounded.
pub fn await_quiet(store: &Path) {
    let log = store.join("LOG");
    let deadline = Instant::now() + Duration::from_secs(10);
    let (mut last, mut equal) = (None, 0);
    loop {
        let metadata = std::fs::symlink_metadata(&log)
            .unwrap_or_else(|error| panic!("{}: {error}", log.display()));
        assert!(
            metadata.is_file(),
            "{} is not a regular file",
            log.display()
        );
        let length = metadata.len();
        if Some(length) == last {
            equal += 1;
        } else {
            (last, equal) = (Some(length), 0);
        }
        if equal >= 20 {
            assert!(
                Instant::now() <= deadline,
                "the store log went quiet too late"
            );
            return;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "the store log never went quiet");
        std::thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

fn remove_without_following(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Removes what a test created. A path is recorded before it is created, a record is consumed once
/// its object is removed, and a finished guard does nothing, so a name that is reused later is
/// never removed twice. The caller supplies the cleanup authority and keeps its own clone where it
/// needs one.
pub struct Sandbox {
    authority: TemporaryCleanupAuthority,
    store: PathBuf,
    records: Vec<PathBuf>,
    store_removed: bool,
    cleaned: bool,
}

impl Sandbox {
    pub fn new(authority: TemporaryCleanupAuthority) -> Self {
        let store = authority.path().unwrap();
        Self {
            authority,
            store,
            records: Vec::new(),
            store_removed: false,
            cleaned: false,
        }
    }

    pub fn record(&mut self, path: &Path) {
        self.records.push(path.to_path_buf());
    }

    /// Retryable: each record stays until its removal has succeeded.
    pub fn finish(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        while let Some(path) = self.records.last() {
            remove_without_following(path)
                .map_err(|error| format!("{}: {error}", path.display()))?;
            self.records.pop();
        }
        if !self.store_removed {
            remove_without_following(&self.store)
                .map_err(|error| format!("{}: {error}", self.store.display()))?;
            self.store_removed = true;
        }
        self.authority
            .checked_cleanup()
            .map_err(|error| error.to_string())?;
        self.cleaned = true;
        Ok(())
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            // A leaked clone keeps the testkit fallback from destroying the sandbox around what is
            // left. It is retained first, and the diagnostic cannot panic.
            std::mem::forget(self.authority.clone());
            let _ = writeln!(
                std::io::stderr(),
                "sandbox left behind at {}: {error} ({} records remain)",
                self.store.display(),
                self.records.len()
            );
        }
    }
}
