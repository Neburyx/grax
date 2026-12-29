//! The server's log written to a file that is rotated by size. `<file>` is the one being written,
//! `<file>.1` the newest rotated one and `<file>.<files - 1>` the oldest. Plain files of these names
//! count as the log's own, whoever made them; anything else under one of them is left alone and
//! refuses the start or fails the rotation. Higher numbers, as a larger count left them, are not
//! looked at. `<file>.lock` keeps a second server off the same files.
//!
//! A line is not divided between files: one longer than the size goes whole into a file. Rotation
//! renames, so a reader that follows the name (`tail -F`) moves on to the new file.
//!
//! A line that cannot be written is dropped and counted, and the next one tries again. What a failed
//! write left of it is cut off; where that fails too, the part stays and the next line starts anew.
//! Nothing is synced to disk, so a loss of power can lose the last lines.
//!
//! At most once a second, before a rotation and before the file is opened again, the folder and the
//! lock file at the path are compared with the ones held; where either is another, all is taken
//! again as at the start. Until that look, lines can still go where they went before: the folder is
//! the operator's. Two writers' reports may change places.
//!
//! The writer for the lines a caller waits for gives the other writer a bounded time to finish. If
//! that is not enough, its line is left out of the file and counted.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{self, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

use rustix::fs::OFlags;

use crate::bootstrap::may_be_within;

/// How often, at most, a failure is said again.
const REPORT_EVERY: Duration = Duration::from_secs(60);
/// How often, at most, the folder and the lock are looked at while the file is where it was.
const LOOK_EVERY: Duration = Duration::from_secs(1);
/// The longest a line that is waited for waits for the other writer.
const REQUIRED_WAIT: Duration = Duration::from_millis(500);

/// Where the log is written and how much of it is kept.
#[derive(Clone, Debug)]
pub(crate) struct LogFileConfig {
    pub(crate) path: PathBuf,
    /// The size a file is not let past, but by a single line longer than this.
    pub(crate) max_bytes: u64,
    /// How many files are kept, the one being written included. At least two.
    pub(crate) files: u32,
    /// The directory the log may not be in.
    pub(crate) database: PathBuf,
}

/// Why a log file cannot be used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LogFileError {
    /// The path, that of its lock file or a numbered one is something else than a plain file.
    NotARegularFile,
    InDatabaseDirectory,
    TooFewFiles,
    /// Another process writes this log.
    InUse,
    Io(ErrorKind),
}

impl From<LogFileError> for io::Error {
    fn from(error: LogFileError) -> Self {
        io::Error::from(match error {
            LogFileError::NotARegularFile | LogFileError::TooFewFiles => ErrorKind::InvalidInput,
            LogFileError::InDatabaseDirectory => ErrorKind::PermissionDenied,
            LogFileError::InUse => ErrorKind::ResourceBusy,
            LogFileError::Io(kind) => kind,
        })
    }
}

impl From<io::Error> for LogFileError {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            ErrorKind::InvalidInput => Self::NotARegularFile,
            kind => Self::Io(kind),
        }
    }
}

/// Where the writers say that writing fails or works again, as `key=value` words.
pub(crate) type Report = Box<dyn FnMut(&str) + Send>;

/// What a write was doing when it failed.
#[derive(Clone, Copy, Debug)]
enum Step {
    Open,
    Write,
    Rename,
}

impl Step {
    fn name(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Write => "write",
            Self::Rename => "rename",
        }
    }
}

type Failed = (Step, ErrorKind);

/// The open file, and which file it is.
struct Held {
    file: File,
    identity: (u64, u64),
}

/// The folder and the lock a writer holds. Both stay open, so that nothing else takes their
/// identity.
struct Place {
    /// The log's path, its folder canonical.
    path: PathBuf,
    folder: File,
    lock: File,
}

fn identity(found: &Metadata) -> (u64, u64) {
    (found.dev(), found.ino())
}

impl Place {
    /// Checks, then the lock.
    fn take(config: &LogFileConfig) -> Result<Self, LogFileError> {
        let path = resolved(&config.path)?;
        if in_database_directory(&path, &config.database)? {
            return Err(LogFileError::InDatabaseDirectory);
        }
        // A pipe put in the folder's place is refused, not waited on.
        let folder = OpenOptions::new()
            .read(true)
            .custom_flags((OFlags::DIRECTORY | OFlags::NONBLOCK).bits().cast_signed())
            .open(path.parent().ok_or(LogFileError::NotARegularFile)?)?;
        for n in 1..config.files {
            occupied(&path, n)?;
        }
        let (lock, _) = open_plain(&suffixed(&path, "lock"))?;
        lock.try_lock().map_err(|error| match error {
            fs::TryLockError::WouldBlock => LogFileError::InUse,
            fs::TryLockError::Error(error) => LogFileError::Io(error.kind()),
        })?;
        Ok(Self { path, folder, lock })
    }

    /// Whether the folder and the lock file at the path are still these.
    fn current(&self, configured: &Path) -> bool {
        let (Ok(folder), Ok(lock)) = (self.folder.metadata(), self.lock.metadata()) else {
            return false;
        };
        [configured, &self.path].iter().all(|path| {
            let at = path.parent().map(fs::metadata);
            at.is_some_and(|at| at.is_ok_and(|at| identity(&at) == identity(&folder)))
        }) && fs::symlink_metadata(suffixed(&self.path, "lock"))
            .is_ok_and(|at| identity(&at) == identity(&lock))
    }
}

/// Whether the file numbered `n` is there. `InvalidInput` says that something else than a plain
/// file has its name.
fn occupied(path: &Path, n: u32) -> io::Result<bool> {
    match fs::symlink_metadata(suffixed(path, n)) {
        Ok(found) if found.is_file() => Ok(true),
        Ok(_) => Err(ErrorKind::InvalidInput.into()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

struct State {
    config: LogFileConfig,
    place: Option<Place>,
    held: Option<Held>,
    /// The file ends inside a line, so the next one starts with a newline.
    torn: bool,
    /// The latest line was not written.
    failing: bool,
    /// Lines lost that no `recovered` report has counted yet.
    unreported: u64,
    said: Option<Instant>,
    /// A failure was reported and its recovery has not been.
    announced: bool,
    /// A failure that no report has said yet.
    owed: Option<Failed>,
    report_every: Duration,
    /// When the folder and the lock were last looked at.
    looked: Option<Instant>,
    look_every: Duration,
    lost: Arc<AtomicU64>,
    /// The bytes a full disk still takes.
    #[cfg(test)]
    room: Option<usize>,
    /// The writes that are interrupted first, while `room` is set.
    #[cfg(test)]
    interrupts: u32,
    /// Whether a part of a line cannot be cut off again.
    #[cfg(test)]
    keep_partial: bool,
}

/// Both writers report through this.
type Reports = Arc<Mutex<Report>>;

/// Called with the state unlocked: the error stream may block.
fn say(report: &Reports, said: Option<String>) {
    if let Some(said) = said {
        (report.lock().unwrap_or_else(PoisonError::into_inner))(&said);
    }
}

/// The log thread's end. It never fails a write, which would mark the whole log as failed for good;
/// its `flush` fails if the latest line was not written.
pub(crate) struct LogFileWriter {
    state: Arc<Mutex<State>>,
    report: Reports,
}

/// The end for lines a caller must know were written.
pub(crate) struct RequiredFileWriter {
    state: Arc<Mutex<State>>,
    report: Reports,
    lost: Arc<AtomicU64>,
}

/// The lines that could not be written, so far.
#[derive(Clone)]
pub(crate) struct LostLines(Arc<AtomicU64>);

impl LostLines {
    #[cfg_attr(not(test), expect(dead_code, reason = "no metric reads it yet"))]
    pub(crate) fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Open the log, locking it against a second writer. Its directory must exist.
pub(crate) fn open(
    config: LogFileConfig,
    report: Report,
) -> Result<(LogFileWriter, RequiredFileWriter, LostLines), LogFileError> {
    if config.files < 2 {
        return Err(LogFileError::TooFewFiles);
    }
    let config = LogFileConfig {
        path: path::absolute(&config.path)?,
        database: path::absolute(&config.database)?,
        ..config
    };
    let lost = Arc::new(AtomicU64::new(0));
    let mut state = State {
        place: Some(Place::take(&config)?),
        config,
        held: None,
        torn: false,
        failing: false,
        unreported: 0,
        said: None,
        announced: false,
        owed: None,
        report_every: REPORT_EVERY,
        looked: None,
        look_every: LOOK_EVERY,
        lost: Arc::clone(&lost),
        #[cfg(test)]
        room: None,
        #[cfg(test)]
        interrupts: 0,
        #[cfg(test)]
        keep_partial: false,
    };
    state.hold()?;
    let state = Arc::new(Mutex::new(state));
    let report = Arc::new(Mutex::new(report));
    let writer = LogFileWriter {
        state: Arc::clone(&state),
        report: Arc::clone(&report),
    };
    let required = RequiredFileWriter {
        state,
        report,
        lost: Arc::clone(&lost),
    };
    Ok((writer, required, LostLines(lost)))
}

/// Whether a log at `log` would be inside the database directory, or take a name that directory or
/// one on the way to it needs. The log's directory must exist; the database's need not.
pub(crate) fn in_database_directory(log: &Path, database: &Path) -> io::Result<bool> {
    let log = resolved(log)?;
    let (Some(folder), Some(name)) = (log.parent(), log.file_name()) else {
        return Err(ErrorKind::InvalidInput.into());
    };
    if may_be_within(folder, database) {
        return Ok(true);
    }
    let identity = |path: &Path| fs::metadata(path).map(|found| (found.dev(), found.ino()));
    let held_by = identity(folder)?;
    let name = name.to_string_lossy().to_lowercase();
    // The database path, canonical as far as it exists.
    let database = path::absolute(database)?;
    let database = database
        .ancestors()
        .find_map(|ancestor| {
            let rest = database.strip_prefix(ancestor).ok()?;
            Some(fs::canonicalize(ancestor).ok()?.join(rest))
        })
        .unwrap_or(database);
    Ok(database.ancestors().any(|taken| {
        let (Some(parent), Some(taken)) = (taken.parent(), taken.file_name()) else {
            return false;
        };
        // Without regard to case: a file system may take two spellings for one name.
        let taken = taken.to_string_lossy().to_lowercase();
        let log_name = taken == name
            || taken
                .strip_prefix(&name)
                .and_then(|rest| rest.strip_prefix('.'))
                .is_some_and(|rest| {
                    rest == "lock" || (!rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
                });
        log_name && identity(parent).is_ok_and(|parent| parent == held_by)
    }))
}

/// `path` with its directory made canonical; the file itself is not followed.
fn resolved(path: &Path) -> io::Result<PathBuf> {
    let path = path::absolute(path)?;
    let (Some(folder), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(ErrorKind::InvalidInput.into());
    };
    Ok(fs::canonicalize(folder)?.join(name))
}

fn suffixed(path: &Path, suffix: impl std::fmt::Display) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".{suffix}"));
    PathBuf::from(name)
}

/// Open a plain file to append to, creating it for its owner alone. An existing file keeps its
/// permissions. `InvalidInput` says that the path is something else than a plain file.
fn open_plain(path: &Path) -> io::Result<(File, Metadata)> {
    let other = || io::Error::from(ErrorKind::InvalidInput);
    match fs::symlink_metadata(path) {
        Ok(found) if !found.is_file() => return Err(other()),
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    // Should the path change after that look: no link is followed, and no pipe is waited on.
    let flags = (OFlags::NOFOLLOW | OFlags::NONBLOCK).bits();
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(flags.cast_signed())
        .open(path)?;
    let found = file.metadata()?;
    if !found.is_file() {
        return Err(other());
    }
    Ok((file, found))
}

impl State {
    /// Have the file that is now at the path open, and give its length. A file or directory removed
    /// or replaced under the log is noticed here.
    fn hold(&mut self) -> io::Result<u64> {
        if self.looked.is_some_and(|at| at.elapsed() < self.look_every) {
            if let (Some(place), Some(held)) = (&self.place, &self.held) {
                match fs::symlink_metadata(&place.path) {
                    Ok(found) if identity(&found) == held.identity => return Ok(found.len()),
                    _ => {}
                }
            }
        }
        self.looked = Some(Instant::now());
        let configured = &self.config.path;
        if !self.place.as_ref().is_some_and(|at| at.current(configured)) {
            // Let go first: the lock file may be the one held.
            (self.held, self.place) = (None, None);
        }
        let place = match &mut self.place {
            Some(place) => place,
            none => none.insert(Place::take(&self.config).map_err(io::Error::from)?),
        };
        if let Some(held) = &self.held {
            match fs::symlink_metadata(&place.path) {
                Ok(found) if identity(&found) == held.identity => return Ok(found.len()),
                _ => self.held = None,
            }
        }
        let (file, found) = open_plain(&place.path)?;
        let mut last = *b"\n";
        if found.len() > 0 {
            file.read_exact_at(&mut last, found.len() - 1)?;
        }
        self.torn = last != *b"\n";
        let identity = identity(&found);
        self.held = Some(Held { file, identity });
        Ok(found.len())
    }

    /// Move the files up by one name, as far as the first name that is free: a rotation that stopped
    /// half way, or is tried again, then pushes nothing older off the end.
    fn rotate(&mut self) -> Result<(), Failed> {
        let renaming = |error: io::Error| (Step::Rename, error.kind());
        let Some(path) = self.place.as_ref().map(|place| place.path.clone()) else {
            return Err((Step::Rename, ErrorKind::NotFound));
        };
        let mut end = self.config.files - 1;
        for n in 1..self.config.files {
            if !occupied(&path, n).map_err(renaming)? {
                end = n;
                break;
            }
        }
        for n in (1..end).rev() {
            fs::rename(suffixed(&path, n), suffixed(&path, n + 1)).map_err(renaming)?;
        }
        fs::rename(&path, suffixed(&path, 1)).map_err(renaming)?;
        self.held = None;
        Ok(())
    }

    fn append(&mut self, line: &[u8]) -> Result<(), Failed> {
        let opening = |error: io::Error| (Step::Open, error.kind());
        let mut length = self.hold().map_err(opening)?;
        let past = |state: &Self, length: u64| {
            let needed = line.len() as u64 + u64::from(state.torn);
            length > 0 && length.saturating_add(needed) > state.config.max_bytes
        };
        if past(self, length) {
            // Nothing is renamed on an old look at the folder and the lock.
            self.looked = None;
            length = self.hold().map_err(opening)?;
        }
        if past(self, length) {
            self.rotate()?;
            length = self.hold().map_err(opening)?;
            // Renaming one name of a file to another of its names moves nothing.
            if length > 0 {
                return Err((Step::Rename, ErrorKind::AlreadyExists));
            }
        }
        let mut bytes = Vec::with_capacity(line.len() + 1);
        if self.torn {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(line);
        let (written, result) = self.put(&bytes);
        match result {
            Ok(()) => {
                self.torn = false;
                Ok(())
            }
            Err(error) => {
                // Take the part of the line out again; where that fails, the next line starts anew.
                if !self.cut(length) {
                    if let Some(&end) = bytes.get(..written).and_then(<[u8]>::last) {
                        self.torn = end != b'\n';
                    }
                }
                Err((Step::Write, error.kind()))
            }
        }
    }

    /// Write `bytes`, and say how many went in.
    fn put(&mut self, bytes: &[u8]) -> (usize, io::Result<()>) {
        let mut written = 0;
        while let Some(rest) = bytes.get(written..).filter(|rest| !rest.is_empty()) {
            match self.write_some(rest) {
                Ok(0) => return (written, Err(ErrorKind::WriteZero.into())),
                Ok(taken) => written += taken,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return (written, Err(error)),
            }
        }
        (written, Ok(()))
    }

    fn write_some(&mut self, rest: &[u8]) -> io::Result<usize> {
        let Some(held) = &mut self.held else {
            return Err(ErrorKind::NotFound.into());
        };
        #[cfg(test)]
        if let Some(room) = &mut self.room {
            if self.interrupts > 0 {
                self.interrupts -= 1;
                return Err(ErrorKind::Interrupted.into());
            }
            let Some(rest) = rest.get(..rest.len().min(*room)).filter(|r| !r.is_empty()) else {
                return Err(ErrorKind::StorageFull.into());
            };
            *room -= rest.len();
            return held.file.write(rest);
        }
        held.file.write(rest)
    }

    fn cut(&self, length: u64) -> bool {
        #[cfg(test)]
        if self.keep_partial {
            return false;
        }
        self.held
            .as_ref()
            .is_some_and(|held| held.file.set_len(length).is_ok())
    }

    /// One line, counted if it is lost, and what there is to say now. Where nothing can be said
    /// now, what there is stays owed to a later line.
    fn line(&mut self, line: &[u8], sayable: bool) -> (Result<(), Failed>, Option<String>) {
        let result = self.append(line);
        self.failing = result.is_err();
        if let Err(failed) = result {
            self.unreported += 1;
            self.lost.fetch_add(1, Ordering::Relaxed);
            self.owed = Some(failed);
        }
        let said = if !sayable {
            None
        } else if result.is_ok() && self.announced {
            (self.announced, self.owed) = (false, None);
            let lost = std::mem::take(&mut self.unreported);
            Some(format!("event=log_file_recovered lost={lost}"))
        } else if self
            .said
            .is_some_and(|said| said.elapsed() < self.report_every)
        {
            None
        } else {
            self.say_owed()
        };
        (result, said)
    }

    fn say_owed(&mut self) -> Option<String> {
        let (step, kind) = self.owed.take()?;
        (self.said, self.announced) = (Some(Instant::now()), true);
        let (step, lost) = (step.name(), self.unreported);
        Some(format!(
            "event=log_file_failed step={step} kind={kind:?} lost={lost}"
        ))
    }
}

/// Poisoned only by a panic while writing: the file is then opened and looked at again.
fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state
        .lock()
        .unwrap_or_else(|poisoned| recovered(state, poisoned))
}

fn recovered<'a>(
    state: &Mutex<State>,
    poisoned: PoisonError<MutexGuard<'a, State>>,
) -> MutexGuard<'a, State> {
    state.clear_poison();
    let mut left = poisoned.into_inner();
    left.held = None;
    left
}

/// The state, unless another writer keeps it for longer than `wait`.
fn lock_within(state: &Mutex<State>, wait: Duration) -> Option<MutexGuard<'_, State>> {
    let until = Instant::now() + wait;
    loop {
        match state.try_lock() {
            Ok(held) => return Some(held),
            Err(TryLockError::Poisoned(poisoned)) => return Some(recovered(state, poisoned)),
            Err(TryLockError::WouldBlock) if Instant::now() < until => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(TryLockError::WouldBlock) => return None,
        }
    }
}

impl Write for LogFileWriter {
    /// Takes `bytes` as one line.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let (_, said) = lock(&self.state).line(bytes, true);
        say(&self.report, said);
        Ok(bytes.len())
    }

    /// The close of the log: what is still unsaid is said, however soon after the last report.
    fn flush(&mut self) -> io::Result<()> {
        let (failing, said) = {
            let mut state = lock(&self.state);
            (state.failing, state.say_owed())
        };
        say(&self.report, said);
        if failing {
            return Err(ErrorKind::Other.into());
        }
        Ok(())
    }
}

impl Write for RequiredFileWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(mut state) = lock_within(&self.state, REQUIRED_WAIT) else {
            self.lost.fetch_add(1, Ordering::Relaxed);
            return Ok(bytes.len());
        };
        // The other writer may be inside a report that blocks: this one's is then left owed.
        let report = match self.report.try_lock() {
            Ok(report) => Some(report),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        let (result, said) = state.line(bytes, report.is_some());
        drop(state);
        if let (Some(mut report), Some(said)) = (report, said) {
            report(&said);
        }
        // Not as interrupted, which a caller answers by writing the line, counted already, again.
        result.map_err(|(_, kind)| match kind {
            ErrorKind::Interrupted => io::Error::from(ErrorKind::Other),
            kind => io::Error::from(kind),
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
