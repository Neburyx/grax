use std::fs::Permissions;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

/// A directory of one test, removed when it ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let name = format!(
            "grax-log-file-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().canonicalize().unwrap().join(name);
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn at(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.at(name)).unwrap()
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.0, Permissions::from_mode(0o700));
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Log {
    writer: LogFileWriter,
    required: RequiredFileWriter,
    lost: LostLines,
    said: Arc<Mutex<Vec<String>>>,
}

impl Log {
    fn open(path: PathBuf, max_bytes: u64, files: u32) -> Result<Self, LogFileError> {
        Self::beside(path, max_bytes, files, "/no-grax-database".into())
    }

    fn beside(
        path: PathBuf,
        max_bytes: u64,
        files: u32,
        database: PathBuf,
    ) -> Result<Self, LogFileError> {
        let said = Arc::new(Mutex::new(Vec::new()));
        let report = Arc::clone(&said);
        let config = LogFileConfig {
            path,
            max_bytes,
            files,
            database,
        };
        let (writer, required, lost) = open(
            config,
            Box::new(move |line| report.lock().unwrap().push(line.to_owned())),
        )?;
        // Every line looks at the folder and the lock, but where a test says otherwise.
        writer.state.lock().unwrap().look_every = Duration::ZERO;
        Ok(Self {
            writer,
            required,
            lost,
            said,
        })
    }

    /// Lines of eight bytes, one for each number.
    fn lines(&mut self, numbers: std::ops::Range<u32>) {
        for n in numbers {
            self.writer.write_all(line(n).as_bytes()).unwrap();
        }
    }

    fn said(&self) -> Vec<String> {
        std::mem::take(&mut self.said.lock().unwrap())
    }
}

fn line(n: u32) -> String {
    format!("line {n:02}\n")
}

fn lines(numbers: std::ops::Range<u32>) -> String {
    numbers.map(line).collect()
}

#[test]
fn rotation_keeps_the_count_and_every_line_whole() {
    let dir = Scratch::new();
    // Room for two lines and a part of a third, which therefore goes on.
    let mut log = Log::open(dir.at("grax.log"), 20, 3).unwrap();
    log.lines(0..2);
    // Held open, so that no other file can get its number.
    let first = File::open(dir.at("grax.log")).unwrap();
    log.lines(2..9);

    let names = ["grax.log", "grax.log.1", "grax.log.2", "grax.log.lock"];
    assert_eq!(dir.names(), names);
    assert_eq!(dir.read("grax.log"), lines(8..9));
    assert_eq!(dir.read("grax.log.1"), lines(6..8));
    assert_eq!(dir.read("grax.log.2"), lines(4..6));
    // A new file is at the name, which is what a reader that follows it looks for.
    let now = fs::metadata(dir.at("grax.log")).unwrap().ino();
    assert_ne!(now, first.metadata().unwrap().ino());
    for name in names {
        let mode = fs::metadata(dir.at(name)).unwrap().permissions().mode();
        // The umask may take bits of the owner's too.
        assert_eq!(mode & 0o077, 0, "{name}");
    }
    assert!(log.said().is_empty());
}

#[test]
fn fewer_than_two_files_are_refused() {
    let dir = Scratch::new();
    for files in [0, 1] {
        let refused = Log::open(dir.at("grax.log"), 20, files).err();
        assert_eq!(refused, Some(LogFileError::TooFewFiles));
    }
    assert!(dir.names().is_empty());
}

#[test]
fn an_existing_file_is_continued_and_a_cut_last_line_is_ended() {
    let dir = Scratch::new();
    fs::write(dir.at("grax.log"), "cut").unwrap();
    fs::set_permissions(dir.at("grax.log"), Permissions::from_mode(0o640)).unwrap();

    Log::open(dir.at("grax.log"), 100, 3).unwrap().lines(0..1);

    assert_eq!(dir.read("grax.log"), format!("cut\n{}", line(0)));
    let mode = fs::metadata(dir.at("grax.log"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o640);
    // One that is already full is rotated at the first line.
    Log::open(dir.at("grax.log"), 12, 3).unwrap().lines(1..2);
    assert_eq!(dir.read("grax.log"), line(1));
    assert_eq!(dir.read("grax.log.1"), format!("cut\n{}", line(0)));
}

#[test]
fn a_free_name_is_filled_before_anything_older_moves() {
    let dir = Scratch::new();
    fs::write(dir.at("grax.log.2"), "two").unwrap();
    fs::write(dir.at("grax.log.3"), "three").unwrap();
    let mut log = Log::open(dir.at("grax.log"), 10, 4).unwrap();
    log.lines(0..2);

    assert_eq!(dir.read("grax.log.1"), line(0));
    assert_eq!(dir.read("grax.log.2"), "two");
    assert_eq!(dir.read("grax.log.3"), "three");
}

#[test]
fn a_link_or_a_directory_is_no_log_file() {
    let dir = Scratch::new();
    fs::write(dir.at("elsewhere"), "kept").unwrap();
    symlink(dir.at("elsewhere"), dir.at("link")).unwrap();
    symlink(dir.at("nowhere"), dir.at("dangling")).unwrap();
    fs::create_dir(dir.at("folder")).unwrap();
    symlink(dir.at("elsewhere"), dir.at("locked.lock")).unwrap();

    for name in ["link", "dangling", "folder", "locked"] {
        let refused = Log::open(dir.at(name), 100, 2).err();
        assert_eq!(refused, Some(LogFileError::NotARegularFile), "{name}");
    }
    assert_eq!(dir.read("elsewhere"), "kept");
    assert!(!dir.at("nowhere").exists());
    let missing = Log::open(dir.at("no/grax.log"), 100, 2).err();
    assert_eq!(missing, Some(LogFileError::Io(ErrorKind::NotFound)));
}

#[test]
fn only_plain_files_are_moved_or_replaced() {
    for link in [false, true] {
        // The name in the way, and the name of a file that must stay as it is.
        for (name, other) in [("grax.log.1", "grax.log.2"), ("grax.log.2", "grax.log.1")] {
            let dir = Scratch::new();
            let block = || match link {
                true => symlink(dir.at("nowhere"), dir.at(name)).unwrap(),
                false => fs::create_dir(dir.at(name)).unwrap(),
            };
            let mut log = Log::open(dir.at("grax.log"), 10, 3).unwrap();
            fs::write(dir.at(other), "other").unwrap();
            block();
            log.lines(0..2);

            assert_eq!(log.lost.count(), 1, "{name} {link}");
            assert_eq!(dir.read("grax.log"), line(0));
            assert_eq!(dir.read(other), "other");
            assert!(fs::symlink_metadata(dir.at(name)).is_ok_and(|at| !at.is_file()));
            drop(log);
            let refused = Log::open(dir.at("grax.log"), 10, 3).err();
            assert_eq!(
                refused,
                Some(LogFileError::NotARegularFile),
                "{name} {link}"
            );
        }
    }
}

#[test]
fn another_folder_or_lock_at_the_path_is_taken_as_at_the_start() {
    let dir = Scratch::new();
    fs::create_dir(dir.at("logs")).unwrap();
    fs::create_dir(dir.at("db")).unwrap();
    let path = dir.at("logs/grax.log");
    let mut first = Log::beside(path.clone(), 100, 2, dir.at("db")).unwrap();
    fs::rename(dir.at("logs"), dir.at("moved")).unwrap();
    fs::create_dir(dir.at("logs")).unwrap();
    let mut second = Log::open(path.clone(), 100, 2).unwrap();
    first.lines(0..1);
    second.lines(1..2);
    assert_eq!(dir.read("logs/grax.log"), line(1));
    assert_eq!(
        first.said(),
        ["event=log_file_failed step=open kind=ResourceBusy lost=1"]
    );
    drop(second);
    first.lines(2..3);
    assert_eq!(dir.read("logs/grax.log"), format!("{}{}", line(1), line(2)));

    // The lock file alone removed: it is made and locked again.
    fs::remove_file(dir.at("logs/grax.log.lock")).unwrap();
    first.lines(3..4);
    let refused = Log::open(path.clone(), 100, 2).err();
    assert_eq!(refused, Some(LogFileError::InUse));

    fs::rename(dir.at("logs"), dir.at("aside")).unwrap();
    symlink(dir.at("db"), dir.at("logs")).unwrap();
    first.lines(4..5);
    assert!(fs::read_dir(dir.at("db")).unwrap().next().is_none());
    assert_eq!(first.lost.count(), 2);
}

#[test]
fn a_rotation_that_moves_nothing_has_failed() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 10, 2).unwrap();
    log.lines(0..1);
    fs::hard_link(dir.at("grax.log"), dir.at("grax.log.1")).unwrap();
    log.lines(1..2);
    assert_eq!(dir.read("grax.log"), line(0));
    assert_eq!(
        log.said(),
        ["event=log_file_failed step=rename kind=AlreadyExists lost=1"]
    );
}

#[test]
fn a_pipe_in_place_of_the_folder_is_not_waited_on() {
    let dir = Scratch::new();
    fs::create_dir(dir.at("logs")).unwrap();
    let path = dir.at("logs/grax.log");
    let mut log = Log::open(path.clone(), 100, 2).unwrap();
    fs::rename(dir.at("logs"), dir.at("aside")).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(dir.at("logs"))
        .status();
    assert!(made.unwrap().success());
    log.lines(0..1);
    assert_eq!(log.lost.count(), 1);
    let refused = Log::open(path, 100, 2).err();
    assert_eq!(refused, Some(LogFileError::Io(ErrorKind::NotADirectory)));
}

#[test]
fn a_long_line_goes_whole_and_higher_numbers_are_left_alone() {
    let dir = Scratch::new();
    fs::write(dir.at("grax.log.2"), "kept").unwrap();
    let mut log = Log::open(dir.at("grax.log"), 10, 2).unwrap();
    log.lines(0..1);
    let long = "a line longer than the limit\n";
    log.writer.write_all(long.as_bytes()).unwrap();
    assert_eq!(dir.read("grax.log"), long);
    log.lines(1..3);
    assert_eq!(dir.read("grax.log.1"), line(1));
    assert_eq!(dir.read("grax.log.2"), "kept");
}

#[test]
fn a_second_writer_of_the_same_file_is_refused() {
    let dir = Scratch::new();
    symlink(&dir.0, dir.at("again")).unwrap();
    let first = Log::open(dir.at("grax.log"), 100, 2).unwrap();
    for path in [dir.at("grax.log"), dir.at("again/grax.log")] {
        assert_eq!(Log::open(path, 100, 2).err(), Some(LogFileError::InUse));
    }
    drop(first);
    assert!(Log::open(dir.at("grax.log"), 100, 2).is_ok());
}

#[test]
fn a_rotation_that_fails_drops_lines_until_it_works() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 20, 2).unwrap();
    fs::create_dir(dir.at("grax.log.1")).unwrap();
    log.lines(0..2);
    assert!(log.writer.flush().is_ok());
    log.lines(2..5);

    assert_eq!(dir.read("grax.log"), lines(0..2));
    assert_eq!(log.lost.count(), 3);
    let said = log.said();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].starts_with("event=log_file_failed step=rename kind="));
    assert!(log.writer.flush().is_err());
    assert!(log.required.write_all(b"required\n").is_err());

    fs::remove_dir(dir.at("grax.log.1")).unwrap();
    log.lines(5..6);
    assert_eq!(dir.read("grax.log"), line(5));
    assert_eq!(dir.read("grax.log.1"), lines(0..2));
    // The close said what the quiet time had held back.
    assert_eq!(
        log.said(),
        [
            "event=log_file_failed step=rename kind=InvalidInput lost=3",
            "event=log_file_recovered lost=4"
        ]
    );
    assert!(log.writer.flush().is_ok());
}

/// The disk takes `room` more bytes, or all there are.
fn full(log: &Log, room: Option<usize>) {
    lock(&log.writer.state).room = room;
}

/// The report of a write to a full disk.
fn failed(lost: u64) -> String {
    format!("event=log_file_failed step=write kind=StorageFull lost={lost}")
}

#[test]
fn a_failure_is_said_again_only_after_a_while() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 100, 2).unwrap();
    full(&log, Some(0));
    log.lines(0..3);
    assert_eq!(log.said(), [failed(1)]);
    full(&log, None);
    log.lines(3..4);
    assert_eq!(log.said(), ["event=log_file_recovered lost=3"]);

    // A second failure within the quiet time is said at its end, though it is over by then.
    full(&log, Some(0));
    assert!(log.required.write_all(b"required\n").is_err());
    full(&log, None);
    log.lines(4..5);
    assert!(log.said().is_empty());
    lock(&log.writer.state).report_every = Duration::ZERO;
    log.lines(5..7);
    assert_eq!(
        log.said(),
        [failed(1), "event=log_file_recovered lost=1".into()]
    );

    // The close says it at once, and a required line reports too.
    lock(&log.writer.state).report_every = REPORT_EVERY;
    full(&log, Some(0));
    log.lines(7..8);
    assert!(log.writer.flush().is_err());
    assert_eq!(log.said(), [failed(1)]);
    lock(&log.writer.state).report_every = Duration::ZERO;
    assert!(log.required.write_all(b"required\n").is_err());
    assert_eq!(log.said(), [failed(2)]);

    // A required line that goes in ends the failure for the other writer too.
    full(&log, None);
    log.required.write_all(b"required\n").unwrap();
    assert!(log.writer.flush().is_ok());
}

#[test]
fn a_report_the_other_writer_keeps_out_is_said_by_a_later_line() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 1024, 3).unwrap();
    full(&log, Some(0));
    log.lines(0..1);
    assert_eq!(log.said(), [failed(1)]);

    full(&log, None);
    let report = Arc::clone(&log.writer.report);
    let kept = report.lock().unwrap();
    log.required.write_all(b"required\n").unwrap();
    drop(kept);
    assert!(log.said().is_empty());
    log.lines(1..2);
    assert_eq!(log.said(), ["event=log_file_recovered lost=1"]);
}

#[test]
fn a_report_is_made_with_the_state_free() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 1024, 3).unwrap();
    let state = Arc::clone(&log.writer.state);
    let (told, free) = std::sync::mpsc::channel();
    *log.writer.report.lock().unwrap() = Box::new(move |_| {
        told.send(state.try_lock().is_ok()).unwrap();
    });
    lock(&log.writer.state).report_every = Duration::ZERO;
    full(&log, Some(0));
    log.lines(0..1);
    assert!(log.required.write_all(b"required\n").is_err());
    assert_eq!(free.try_iter().collect::<Vec<_>>(), [true, true]);
}

#[test]
fn a_directory_that_cannot_be_written_stops_the_rotation_only() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 20, 3).unwrap();
    fs::set_permissions(&dir.0, Permissions::from_mode(0o500)).unwrap();
    // A user who may write a read-only directory, such as root, cannot make this case.
    if File::create(dir.at("probe")).is_ok() {
        return;
    }
    log.lines(0..4);

    assert_eq!(dir.read("grax.log"), lines(0..2));
    assert_eq!(log.lost.count(), 2);
    let said = log.said();
    assert_eq!(
        said,
        ["event=log_file_failed step=rename kind=PermissionDenied lost=1"]
    );
}

#[test]
fn a_removed_file_or_directory_is_opened_again() {
    let dir = Scratch::new();
    fs::create_dir(dir.at("logs")).unwrap();
    let mut log = Log::open(dir.at("logs/grax.log"), 100, 2).unwrap();
    log.lines(0..1);
    fs::remove_file(dir.at("logs/grax.log")).unwrap();
    log.lines(1..2);
    assert_eq!(dir.read("logs/grax.log"), line(1));
    // Moved aside, with another file put in its place.
    fs::rename(dir.at("logs/grax.log"), dir.at("aside")).unwrap();
    fs::write(dir.at("logs/grax.log"), "").unwrap();
    log.lines(5..6);
    assert_eq!(dir.read("logs/grax.log"), line(5));
    assert_eq!(dir.read("aside"), line(1));

    fs::rename(dir.at("logs"), dir.at("moved")).unwrap();
    log.lines(2..3);
    assert_eq!(log.lost.count(), 1);
    assert_eq!(
        log.said(),
        ["event=log_file_failed step=open kind=NotFound lost=1"]
    );

    fs::create_dir(dir.at("logs")).unwrap();
    log.lines(3..4);
    assert_eq!(dir.read("logs/grax.log"), line(3));
    assert_eq!(dir.read("moved/grax.log"), line(5));
}

#[test]
fn a_full_disk_leaves_no_part_of_a_line() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 100, 2).unwrap();
    log.lines(0..1);
    // Room for a part: the write is interrupted, then short, then refused.
    lock(&log.writer.state).room = Some(3);
    lock(&log.writer.state).interrupts = 1;
    log.lines(1..2);
    assert_eq!(dir.read("grax.log"), line(0));
    assert_eq!(
        log.said(),
        ["event=log_file_failed step=write kind=StorageFull lost=1"]
    );

    lock(&log.writer.state).room = None;
    log.lines(2..3);
    assert_eq!(dir.read("grax.log"), format!("{}{}", line(0), line(2)));
}

#[test]
fn a_part_of_a_line_that_stays_does_not_join_the_next() {
    let dir = Scratch::new();
    let mut log = Log::open(dir.at("grax.log"), 100, 2).unwrap();
    {
        let mut state = lock(&log.writer.state);
        state.keep_partial = true;
        state.room = Some(3);
    }
    log.lines(0..1);
    lock(&log.writer.state).room = Some(0);
    log.lines(1..2);
    lock(&log.writer.state).room = None;
    log.lines(2..3);

    assert_eq!(dir.read("grax.log"), format!("lin\n{}", line(2)));
}

#[test]
fn a_log_may_not_be_in_the_database_directory_or_take_its_name() {
    let dir = Scratch::new();
    fs::create_dir_all(dir.at("db/below")).unwrap();
    symlink(dir.at("db"), dir.at("link")).unwrap();
    let inside =
        |log: &str, database: &str| in_database_directory(&dir.at(log), &dir.at(database)).unwrap();

    assert!(inside("db/grax.log", "db"));
    assert!(inside("db/below/grax.log", "db"));
    assert!(inside("link/grax.log", "db"));
    assert!(inside("db/grax.log", "link"));
    assert!(inside("db", "db"));
    assert!(!inside("grax.log", "db"));

    // A database that does not exist yet.
    assert!(inside("new", "new"));
    assert!(inside("new", "NEW"));
    assert!(inside("grax.log", "grax.log.1"));
    assert!(inside("grax.log", "grax.log.lock"));
    assert!(inside("grax.log", "Grax.log/store"));
    assert!(!inside("grax.log", "grax.log.old"));
    assert!(!inside("grax.log", "new"));
    assert!(!inside("db/grax.log", "new"));
    assert!(in_database_directory(&dir.at("no/grax.log"), &dir.at("db")).is_err());
}

#[test]
fn the_folder_and_the_lock_are_looked_at_once_a_while_and_before_a_rotation() {
    let dir = Scratch::new();
    let path = dir.at("log");
    let lock = dir.at("log.lock");
    let mut log = Log::open(path.clone(), 24, 3).unwrap();
    log.writer.state.lock().unwrap().look_every = Duration::from_secs(3600);
    log.lines(0..1);

    fs::remove_file(&lock).unwrap();
    log.lines(1..3);
    assert!(!lock.exists(), "a line looked again");
    log.lines(3..4);
    assert!(lock.exists(), "a rotation did not look");

    // A file that is no longer where it was is opened again only after a look.
    fs::remove_file(&lock).unwrap();
    fs::remove_file(&path).unwrap();
    log.lines(4..5);
    assert!(lock.exists(), "opening the file again did not look");

    fs::remove_file(&lock).unwrap();
    log.writer.state.lock().unwrap().look_every = Duration::ZERO;
    log.lines(5..6);
    assert!(lock.exists(), "a look that was due was not made");
}

#[test]
fn a_waited_for_line_gives_the_other_writer_a_bounded_time() {
    let dir = Scratch::new();
    let path = dir.at("log");
    let mut log = Log::open(path.clone(), 1024, 3).unwrap();
    let state = Arc::clone(&log.writer.state);
    let kept = state.lock().unwrap();

    let started = Instant::now();
    log.required.write_all(line(0).as_bytes()).unwrap();
    let waited = started.elapsed();
    assert!(
        waited >= REQUIRED_WAIT && waited < REQUIRED_WAIT * 10,
        "{waited:?}"
    );
    assert_eq!(log.lost.count(), 1);
    assert_eq!(fs::read_to_string(&path).unwrap(), "");

    drop(kept);
    log.required.write_all(line(1).as_bytes()).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), line(1));
    assert_eq!(log.lost.count(), 1);
}
