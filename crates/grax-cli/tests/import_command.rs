//! `grax import` as a user runs it.
#![forbid(unsafe_code)]
#![cfg(unix)]

use std::ffi::OsString;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, Command, Output, Stdio};
use std::time::Duration;

#[path = "support/mod.rs"]
mod support;

const GRAX: &str = env!("CARGO_BIN_EXE_grax");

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

/// The files and the two commands the user guide shows, run by a shell as they stand there.
#[test]
fn the_example_of_the_guide_imports_and_answers() {
    let scratch = Scratch::new("import-example");
    scratch.write(
        "titles.csv",
        "tconst:ID,title,year:int\ntt0133093,The Matrix,1999\ntt0111257,Speed,1994\n",
    );
    scratch.write("people_header.csv", "personId:ID,name,born:int\n");
    scratch.write(
        "people.csv",
        "nm0000206,Keanu Reeves,1964\nnm0005251,Carrie-Anne Moss,1967\n",
    );
    scratch.write(
        "acted_in.csv",
        ":START_ID,:END_ID,role\nnm0000206,tt0133093,Neo\nnm0005251,tt0133093,Trinity\n\
         nm0000206,tt0111257,Jack Traven\n",
    );
    let import = "grax import movies --nodes=Title=titles.csv \
                  --nodes=Person:Human=people_header.csv,people.csv \
                  --relationships=ACTED_IN=acted_in.csv --index ':Title(tconst)'";
    let query = "grax open movies -c \"MATCH (p:Person)-[r:ACTED_IN]->(t:Title {tconst: \
                 'tt0133093'}) RETURN p.name, r.role\"";
    let shell = |line: &str| {
        let binaries = Path::new(GRAX).parent().unwrap().display();
        let path = format!("{binaries}:{}", std::env::var("PATH").unwrap());
        let mut command = Command::new("sh");
        command.arg("-c").arg(line).current_dir(&scratch.0);
        command.env("PATH", path).stdin(Stdio::null());
        command.output().unwrap()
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
    for part in ["\"Keanu Reeves\"", "\"Neo\"", "\"Trinity\"", "Rows: 2"] {
        assert!(rows.contains(part), "{rows}");
    }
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
        assert!(stderr.starts_with("error: "), "{args:?}: {stderr}");
        assert!(stderr.contains(said), "{args:?}: {stderr}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert_eq!(scratch.files(), before, "{args:?}");
    }
}

#[test]
fn a_tab_delimiter_a_temp_folder_and_no_space_check_are_taken() {
    let scratch = Scratch::new("import-options");
    scratch.write("n.tsv", ":ID\tname\n1\ta\n");
    let done = scratch.run(&[
        "import",
        "db",
        "--nodes=n.tsv",
        "--delimiter=\\t",
        "--memory=256M",
        "--threads=1",
        "--temp=.",
        "--no-space-check",
    ]);
    assert!(done.status.success(), "{}", text(&done.stderr));
    assert_eq!(scratch.files(), ["db", "n.tsv"]);
}

/// An import that waits for the rest of a file it reads from a pipe.
struct Waiting {
    child: Child,
    stderr: BufReader<ChildStderr>,
    pipe: std::fs::File,
}

impl Waiting {
    fn start(scratch: &Scratch) -> Self {
        scratch.write("header.csv", ":ID,name\n");
        let pipe = scratch.0.join("rows.csv");
        let made = Command::new("mkfifo").arg(&pipe).status().unwrap();
        assert!(made.success());
        let mut child = scratch
            .command()
            .args(["import", "db", "--nodes=header.csv,rows.csv", "--temp=."])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        // Returns once the import reads the pipe, which is after it has made its folders.
        // Without waiting inside the open, so that an import that ends first is a failure.
        let mut options = std::fs::OpenOptions::new();
        options.write(true);
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
        let mut pipe = loop {
            match options.open(&pipe) {
                Ok(pipe) => break pipe,
                Err(error) => assert_eq!(child.try_wait().unwrap(), None, "{error}"),
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        pipe.write_all(b"1,a\n").unwrap();
        assert!(scratch.0.join("db").exists() && scratch.0.join("db.import-tmp").exists());
        Self {
            child,
            stderr,
            pipe,
        }
    }

    /// Sends SIGINT and returns the line it is answered with.
    fn interrupt(&mut self, answer: &str) -> String {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-INT", &pid]).status().unwrap();
        assert!(sent.success());
        loop {
            let mut line = String::new();
            assert_ne!(self.stderr.read_line(&mut line).unwrap(), 0, "no {answer}");
            if line.contains(answer) {
                return line;
            }
        }
    }
}

#[test]
fn an_interrupt_in_the_middle_leaves_nothing() {
    let scratch = Scratch::new("import-interrupt");
    let mut import = Waiting::start(&scratch);
    import.interrupt("cancelling");
    drop(import.pipe);
    let mut rest = String::new();
    import.stderr.read_to_string(&mut rest).unwrap();
    assert_eq!(import.child.wait().unwrap().code(), Some(1), "{rest}");
    assert!(rest.ends_with("error: cancelled\n"), "{rest}");
    assert_eq!(scratch.files(), ["header.csv", "rows.csv"]);
}

#[test]
fn a_second_interrupt_stops_at_once_and_names_what_stays() {
    let scratch = Scratch::new("import-stopped");
    let mut import = Waiting::start(&scratch);
    import.interrupt("cancelling");
    let line = import.interrupt("stopped without cleaning up");
    for left in ["db,", "db.import-tmp", "db.import-sorts", "If db opens"] {
        assert!(line.contains(left), "{line}");
    }
    assert_eq!(import.child.wait().unwrap().code(), Some(130));
}
