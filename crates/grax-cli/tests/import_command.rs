//! `grax import` as a user runs it.
#![forbid(unsafe_code)]
#![cfg(unix)]

use std::ffi::OsString;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

#[path = "support/mod.rs"]
mod support;

const GRAX: &str = env!("CARGO_BIN_EXE_grax");
/// The longest any of the waits here takes on a sound import.
const LIMIT: Duration = Duration::from_secs(60);

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let directory = support::database::tmp_path(tag);
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.0.join(name), text).unwrap();
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn command(&self) -> Command {
        let mut command = Command::new(GRAX);
        command.current_dir(&self.0).stdin(Stdio::null());
        command
    }

    fn files(&self) -> Vec<String> {
        let entries = std::fs::read_dir(&self.0).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The files and the two commands of the user guide, taken from its text and run by a shell.
#[test]
fn the_example_of_the_guide_imports_and_answers() {
    let scratch = Scratch::new("import-example");
    let guide = include_str!("../IMPORT.md");
    let example = guide.split("\n## A first import\n").nth(1).unwrap();
    let example = example.split("\n## ").next().unwrap();
    let mut commands = Vec::new();
    // Every second part is a block; a file's name stands before its own.
    let parts: Vec<_> = example.split("```").collect();
    for pair in parts.as_chunks::<2>().0 {
        let (language, block) = pair[1].split_once('\n').unwrap();
        match language {
            "csv" => scratch.write(pair[0].rsplit('`').nth(1).unwrap(), block),
            "sh" => commands.push(block),
            _ => {}
        }
    }
    let shell = |line: &str| {
        let binaries = Path::new(GRAX).parent().unwrap().display();
        let path = format!("{binaries}:{}", std::env::var("PATH").unwrap());
        let mut command = Command::new("sh");
        command.arg("-c").arg(line).current_dir(&scratch.0);
        command.env("PATH", path).stdin(Stdio::null());
        command.output().unwrap()
    };

    let [import, query] = commands[..] else {
        panic!("an import and a query: {commands:?}");
    };
    let done = shell(import);
    assert!(done.status.success(), "{}", text(&done.stderr));
    let report = text(&done.stdout);
    assert!(report.starts_with("imported movies\n"), "{report}");
    for line in ["nodes                4", "relationships        3"] {
        assert!(report.contains(line), "{report}");
    }
    assert!(text(&done.stderr).contains("[8/8] publish"));
    let answered = shell(query);
    let rows = text(&answered.stdout);
    let shown = example.split("```text\n").nth(1).unwrap();
    for row in shown.split("```").next().unwrap().lines() {
        assert!(rows.contains(row), "{row}: {rows}");
    }
    assert!(rows.contains("Rows: 2"), "{rows}");
}

#[test]
fn every_refused_argument_leaves_the_folder_as_it_was() {
    let scratch = Scratch::new("import-refused");
    scratch.write("n.csv", ":ID,name\n1,a\n");
    scratch.write("r.csv", ":START_ID,:END_ID,:TYPE\n1,1,T\n");
    scratch.write("bad.csv", ":ID,name:point\n1,a\n");
    std::fs::create_dir(scratch.0.join("there")).unwrap();
    std::fs::create_dir(scratch.0.join("half.import-tmp")).unwrap();
    let before = scratch.files();
    let valid = ["db", "--nodes=n.csv"];
    // What is added to a valid command, and a part of what is said.
    let added: &[(&[&str], &str)] = &[
        (&["second"], "more than one database"),
        (&["--frob"], "unknown option"),
        (&["--threads"], "needs a value"),
        (&["--temp", "--no-space-check"], "is written --temp=value"),
        (&["--nodes=n.csv,"], "empty file name"),
        (&["--nodes=A:=n.csv"], "empty name"),
        (&["--nodes=Bad Label=n.csv"], "name"),
        (&["--relationships=A:B=r.csv"], "one type"),
        (&["--index", "Label(p)"], "--index is"),
        (&["--index=:Bad Label(p)"], "name"),
        (&["--index=:A(p)", "--index=:A(p)"], "twice"),
        (&["--delimiter=ab"], "one ASCII character"),
        (&["--delimiter=;"], "must differ"),
        (&["--threads=0"], "above 0"),
        (&["--memory=0"], "above 0"),
        (&["--memory=lots"], "above 0"),
        (&["--memory=1M"], "of memory"),
        (&["--memory=1G", "--memory=1G"], "given twice"),
        (&["--temp=absent"], "No such file"),
        (&["--temp=n.csv"], "is not a folder"),
        (&["--nodes=n.csv,absent.csv"], "absent.csv: "),
        (&["--relationships=absent.csv"], "absent.csv: "),
        (&["--relationships=there"], "is a folder"),
        (&["--nodes=bad.csv"], "bad.csv"),
    ];
    let mut cases: Vec<(Vec<OsString>, &str)> = added
        .iter()
        .map(|(added, said)| {
            let args = valid.iter().chain(*added).map(OsString::from);
            (args.collect(), *said)
        })
        .collect();
    let whole: &[(&[&str], &str)] = &[
        (&[], "no database"),
        (&["--nodes=n.csv"], "no database"),
        (&["db"], "no --nodes"),
        (&["there", "--nodes=n.csv"], "already exists"),
        (&["n.csv", "--nodes=n.csv"], "already exists"),
        (
            &["half", "--nodes=n.csv"],
            "half.import-tmp is already there",
        ),
        (&["absent/db", "--nodes=n.csv"], "absent"),
    ];
    for (args, said) in whole {
        cases.push((args.iter().map(OsString::from).collect(), *said));
    }
    let mut not_text = valid.map(OsString::from).to_vec();
    not_text.push(OsString::from_vec(b"--nodes=\xff=n.csv".to_vec()));
    cases.push((not_text, "not valid UTF-8"));

    for (args, said) in cases {
        let output = scratch.command().arg("import").args(&args).output();
        let output = output.unwrap();
        let stderr = text(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
        let error = stderr.lines().any(|line| line.starts_with("error: "));
        assert!(error, "{args:?}: {stderr}");
        assert!(stderr.contains(said), "{args:?}: {stderr}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert_eq!(scratch.files(), before, "{args:?}");
    }
}

#[test]
fn a_tab_delimiter_a_temp_folder_and_no_space_check_are_taken() {
    let scratch = Scratch::new("import-options");
    scratch.write("n.tsv", ":ID\tname\n1\ta\n");
    let options = [
        "import",
        "db/",
        "--nodes=n.tsv",
        "--delimiter=\\t",
        "--memory=256M",
        "--threads=1",
        "--temp=.",
        "--no-space-check",
    ];
    let taken = scratch.0.join("db.import-sorts");
    std::fs::create_dir(&taken).unwrap();
    let refused = scratch.run(&options);
    assert!(text(&refused.stderr).contains("db.import-sorts is already there"));
    std::fs::remove_dir(&taken).unwrap();

    let done = scratch.run(&options);
    let said = text(&done.stderr);
    assert!(done.status.success(), "{said}");
    let temp = std::fs::canonicalize(&scratch.0).unwrap();
    let chosen = format!(
        "1 threads, 256.0 MiB of memory, sort files below {}, room is not checked",
        temp.display()
    );
    assert!(said.contains(&chosen), "{said}");
    assert_eq!(scratch.files(), ["db", "n.tsv"]);
}

#[test]
fn what_is_left_out_is_counted_and_listed() {
    let scratch = Scratch::new("import-skipped");
    scratch.write("n.csv", "id:ID\na\na\nb\n");
    scratch.write("r.csv", ":START_ID,:END_ID,:TYPE\na,b,T\na,c,T\n");
    let done = scratch.run(&[
        "import",
        "db",
        "--nodes=n.csv",
        "--relationships=r.csv",
        "--skip-duplicate-nodes",
        "--skip-bad-relationships",
    ]);
    assert!(done.status.success(), "{}", text(&done.stderr));
    let report = text(&done.stdout);
    let said = "skipped: 1 duplicate nodes, 1 relationships (see db.import-report)";
    assert!(report.contains(said), "{report}");
    let listed = std::fs::read_to_string(scratch.0.join("db.import-report")).unwrap();
    assert_eq!(listed.lines().count(), 2, "{listed}");
    assert_eq!(
        scratch.files(),
        ["db", "db.import-report", "n.csv", "r.csv"]
    );
}

#[cfg(unix)]
#[test]
fn a_pipe_nobody_writes_to_is_refused_and_not_waited_for() {
    let scratch = Scratch::new("import-pipe");
    let made = Command::new("mkfifo").arg(scratch.0.join("pipe")).status();
    assert!(made.unwrap().success());
    let mut command = scratch.command();
    command.args(["import", "db", "--nodes=pipe", "--skip-duplicate-nodes"]);
    command.stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    assert!(!ended(&mut child).success());
    let mut said = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut said).unwrap();
    assert!(said.contains("pipe is not a regular file"), "{said}");
    assert_eq!(scratch.files(), ["pipe"]);
}

/// Waits for the child to end, and ends it if it does not.
fn ended(child: &mut Child) -> ExitStatus {
    let until = Instant::now() + LIMIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > until {
            child.kill().unwrap();
            panic!("the import did not end");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn interrupt(child: &Child) {
    let pid = child.id().to_string();
    let sent = Command::new("kill").args(["-INT", &pid]).status().unwrap();
    assert!(sent.success());
}

/// An import that waits for the rest of a file it reads from a pipe.
struct Waiting {
    child: Child,
    pipe: Option<std::fs::File>,
}

impl Waiting {
    fn start(scratch: &Scratch, stderr: Stdio) -> Self {
        scratch.write("header.csv", ":ID,name\n");
        let pipe = scratch.0.join("rows.csv");
        let made = Command::new("mkfifo").arg(&pipe).status().unwrap();
        assert!(made.success());
        let child = scratch
            .command()
            .args(["import", "db", "--nodes=header.csv,rows.csv", "--temp=."])
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        // Ends the child on whatever fails from here on.
        let mut waiting = Self { child, pipe: None };
        // Without waiting inside the open, so that an import that ends first is a failure.
        let mut options = std::fs::OpenOptions::new();
        options.write(true);
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
        let until = Instant::now() + LIMIT;
        let mut pipe = loop {
            match options.open(&pipe) {
                Ok(pipe) => break pipe,
                Err(error) => assert_eq!(waiting.child.try_wait().unwrap(), None, "{error}"),
            }
            assert!(Instant::now() < until, "the pipe was not opened");
            std::thread::sleep(Duration::from_millis(10));
        };
        pipe.write_all(b"1,a\n").unwrap();
        assert!(scratch.0.join("db").exists() && scratch.0.join("db.import-tmp").exists());
        waiting.pipe = Some(pipe);
        waiting
    }

    /// Ends the file the import is reading.
    fn end_of_file(&mut self) {
        self.pipe = None;
    }

    /// The lines of stderr as they come.
    fn lines(&mut self) -> Receiver<String> {
        let stderr = BufReader::new(self.child.stderr.take().unwrap());
        let (sent, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                if sent.send(line).is_err() {
                    return;
                }
            }
        });
        lines
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The next line that holds `part`.
fn line_with(lines: &Receiver<String>, part: &str) -> String {
    let until = Instant::now() + LIMIT;
    loop {
        let left = until.saturating_duration_since(Instant::now());
        let line = lines.recv_timeout(left).expect(part);
        if line.contains(part) {
            return line;
        }
    }
}

#[test]
fn an_interrupt_in_the_middle_leaves_nothing() {
    let scratch = Scratch::new("import-interrupt");
    let mut import = Waiting::start(&scratch, Stdio::piped());
    let lines = import.lines();
    interrupt(&import.child);
    line_with(&lines, "cancelling");
    // The end of the file, after which the import looks whether it was cancelled.
    import.end_of_file();
    line_with(&lines, "error: cancelled");
    assert_eq!(ended(&mut import.child).code(), Some(1));
    assert_eq!(scratch.files(), ["header.csv", "rows.csv"]);
}

#[test]
fn a_second_interrupt_stops_at_once_and_names_what_stays() {
    let scratch = Scratch::new("import-stopped");
    let mut import = Waiting::start(&scratch, Stdio::piped());
    let lines = import.lines();
    interrupt(&import.child);
    line_with(&lines, "cancelling");
    interrupt(&import.child);
    let line = line_with(&lines, "stopped without cleaning up");
    for left in ["db,", "db.import-tmp", "db.import-sorts", "If db opens"] {
        assert!(line.contains(left), "{line}");
    }
    assert_eq!(ended(&mut import.child).code(), Some(130));
}

#[test]
fn an_import_goes_on_when_its_progress_cannot_be_written() {
    let scratch = Scratch::new("import-closed");
    let mut import = Waiting::start(&scratch, Stdio::piped());
    drop(import.child.stderr.take());
    import.end_of_file();
    assert_eq!(ended(&mut import.child).code(), Some(0));
    assert_eq!(scratch.files(), ["db", "header.csv", "rows.csv"]);
}

/// Fills the pipe, so that whoever writes to it next waits.
fn fill(pipe: &mut std::io::PipeWriter) {
    let flags = rustix::fs::fcntl_getfl(&*pipe).unwrap();
    rustix::fs::fcntl_setfl(&*pipe, flags | rustix::fs::OFlags::NONBLOCK).unwrap();
    for bytes in [4096, 1] {
        while pipe.write(&vec![b'.'; bytes]).is_ok() {}
    }
    rustix::fs::fcntl_setfl(&*pipe, flags).unwrap();
}

#[test]
fn a_cancelled_import_cleans_up_and_ends_though_nobody_reads_stderr() {
    let scratch = Scratch::new("import-unread");
    let (unread, mut full) = std::io::pipe().unwrap();
    let mut import = Waiting::start(&scratch, Stdio::from(full.try_clone().unwrap()));
    fill(&mut full);
    interrupt(&import.child);
    // Time for the press to be taken before the file ends.
    std::thread::sleep(Duration::from_secs(2));
    import.end_of_file();
    assert_eq!(ended(&mut import.child).code(), Some(1));
    assert_eq!(scratch.files(), ["header.csv", "rows.csv"]);
    drop(unread);
}

#[test]
fn a_second_interrupt_ends_an_import_whose_stderr_nobody_reads() {
    let scratch = Scratch::new("import-stuck");
    let (unread, mut full) = std::io::pipe().unwrap();
    let mut import = Waiting::start(&scratch, Stdio::from(full.try_clone().unwrap()));
    fill(&mut full);
    let until = Instant::now() + LIMIT;
    while import.child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < until, "the import did not end");
        interrupt(&import.child);
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(ended(&mut import.child).code(), Some(130));
    drop(unread);
}

/// A database with more table files than the soft limit allows: it is raised, up to the hard one.
#[test]
fn a_low_limit_on_open_files_is_raised_or_named() {
    let scratch = Scratch::new("import-open-files");
    scratch.write("n.csv", ":ID,:LABEL,name\n1,A,a\n2,B,b\n");
    scratch.write("r.csv", ":START_ID,:END_ID,:TYPE,w:int\n1,2,T,1\n");
    let under = |limit: &str, args: &str| {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(format!("ulimit {limit} && \"$0\" {args}"));
        command
            .arg(GRAX)
            .current_dir(&scratch.0)
            .stdin(Stdio::null());
        command.output().unwrap()
    };
    let import = "import db --nodes=n.csv --relationships=r.csv --index ':A(name)'";
    let refused = under("-n 40", import);
    assert!(text(&refused.stderr).contains("`ulimit -n`"), "{refused:?}");
    assert_eq!(scratch.files(), ["n.csv", "r.csv"]);
    let done = under("-S -n 40", import);
    assert!(done.status.success(), "{}", text(&done.stderr));

    let query = "open db -c 'MATCH (a:A) RETURN a.name'";
    let answered = under("-S -n 20", query);
    assert!(text(&answered.stdout).contains("Rows: 1"), "{answered:?}");
    let failed = under("-n 20", query);
    let said = text(&failed.stderr);
    assert!(
        said.contains("table files") && said.contains("`ulimit -n`"),
        "{said}"
    );
}

/// Writes that the system refuses, here by a limit on the size of a file, at whichever step they
/// first happen: the import says so and leaves nothing.
#[test]
fn a_write_the_system_refuses_ends_the_import_and_leaves_nothing() {
    let scratch = Scratch::new("import-full");
    let mut nodes = ":ID,:LABEL,name\n".to_owned();
    let mut relationships = ":START_ID,:END_ID,:TYPE,note\n".to_owned();
    for node in 0..20_000 {
        nodes += &format!("{node},A,name of node {node}\n");
        for other in [1, 7, 11] {
            let other = (node * other + 1) % 20_000;
            relationships += &format!("{node},{other},T,note on {node} and {other}\n");
        }
    }
    scratch.write("n.csv", &nodes);
    scratch.write("r.csv", &relationships);
    let mut failed = 0;
    // In blocks of 512 bytes, or of 1,024 where the shell counts so.
    for limit in ["16", "1024", "unlimited"] {
        let mut command = Command::new("sh");
        // The signal for a file at its limit is ignored, so that the write itself fails.
        command.arg("-c").arg(format!(
            "trap '' XFSZ && ulimit -f {limit} && \"$0\" import db --nodes=n.csv \
             --relationships=r.csv --index ':A(name)'"
        ));
        command
            .arg(GRAX)
            .current_dir(&scratch.0)
            .stdin(Stdio::null());
        let output = command.output().unwrap();
        let said = text(&output.stderr);
        if output.status.success() {
            std::fs::remove_dir_all(scratch.0.join("db")).unwrap();
        } else {
            failed += 1;
            assert_eq!(output.status.code(), Some(1), "{limit}: {said}");
            assert!(said.contains("error: "), "{limit}: {said}");
        }
        assert_eq!(scratch.files(), ["n.csv", "r.csv"], "{limit}: {said}");
        // The smallest stops the create of the database, the next a sort.
        assert!(limit != "1024" || said.contains("File too large"), "{said}");
        assert!(limit != "unlimited" || output.status.success(), "{said}");
    }
    assert_eq!(failed, 2);
}
