//! The shell closes the database it opened however the session ends, so a store it wrote holds no
//! commit that is only in its log.
#![forbid(unsafe_code)]

use std::io::Cursor;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use grax_cli::{
    execute_command, execute_piped, execute_terminal, LineEvent, OutputSink, TargetSpec,
    TerminalAdapter,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[derive(Default)]
struct Output(String);

impl OutputSink for Output {
    fn write_line_out(&mut self, _: &str) -> std::io::Result<()> {
        Ok(())
    }

    fn write_line_err(&mut self, text: &str) {
        self.0.push_str(text);
        self.0.push('\n');
    }

    fn write_err_raw(&mut self, text: &str) {
        self.0.push_str(text);
    }
}

fn tap() -> grax_cli::ObservationTap {
    grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
}

/// Empties every write-ahead log, which loses whatever is only there.
fn empty_logs(path: &Path) {
    for entry in std::fs::read_dir(path).unwrap() {
        let file = entry.unwrap().path();
        if file.extension().is_some_and(|e| e == "log") {
            std::fs::File::create(file).unwrap();
        }
    }
}

/// An empty, closed store.
fn store(tag: &str) -> TemporaryCleanupAuthority {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let database = grax_storage::Database::create(authority.path().unwrap()).unwrap();
    database.close().unwrap();
    authority
}

fn nodes(path: &Path) -> usize {
    let mut out = Count(0);
    let code = execute_command(
        TargetSpec::Open(path.to_path_buf()),
        "MATCH (n:Kept) RETURN n;",
        &mut out,
        &tap(),
    );
    assert_eq!(code, ExitCode::SUCCESS);
    out.0
}

/// Counts the output lines that show a node of the label.
struct Count(usize);

impl OutputSink for Count {
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
        self.0 += text.matches("Kept").count();
        Ok(())
    }

    fn write_line_err(&mut self, _: &str) {}

    fn write_err_raw(&mut self, _: &str) {}
}

/// Ends a session that wrote one node in the way `run` does, and checks what is on disk.
fn leaves_nothing_in_the_log(tag: &str, run: impl FnOnce(TargetSpec, &mut Output)) {
    let authority = store(tag);
    let path = authority.path().unwrap();
    let mut out = Output::default();
    run(TargetSpec::Open(path.clone()), &mut out);
    empty_logs(&path);
    assert_eq!(nodes(&path), 1, "{}", out.0);
    authority.checked_cleanup().unwrap();
}

fn piped(target: TargetSpec, input: &str, out: &mut Output) {
    let mut reader = Cursor::new(input.as_bytes().to_vec());
    let _ = execute_piped(target, &mut reader, out, &tap());
}

#[test]
fn a_one_shot_command_closes_the_database() {
    leaves_nothing_in_the_log("close-command", |target, out| {
        let _ = execute_command(target, "CREATE (n:Kept);", out, &tap());
    });
}

#[test]
fn a_session_ended_by_quit_closes_the_database() {
    leaves_nothing_in_the_log("close-quit", |target, out| {
        piped(target, "CREATE (n:Kept);\n:quit\n", out);
    });
}

#[test]
fn a_session_ended_by_end_of_input_closes_the_database() {
    leaves_nothing_in_the_log("close-eof", |target, out| {
        piped(target, "CREATE (n:Kept);\n", out);
    });
}

#[test]
fn a_session_ended_by_an_incomplete_statement_closes_the_database() {
    leaves_nothing_in_the_log("close-incomplete", |target, out| {
        piped(target, "CREATE (n:Kept);\nMATCH (n)\n", out);
    });
}

#[test]
fn a_switch_closes_the_departed_database() {
    let second = store("close-switch-second");
    let next = second.path().unwrap();
    leaves_nothing_in_the_log("close-switch-first", |target, out| {
        piped(
            target,
            &format!("CREATE (n:Kept);\n:open {}\n:quit\n", next.display()),
            out,
        );
    });
    second.checked_cleanup().unwrap();
}

#[test]
fn a_refused_second_statement_ends_in_failure_and_releases_the_database() {
    let authority = store("close-refused");
    let path = authority.path().unwrap();
    let mut out = Output::default();
    let code = execute_command(
        TargetSpec::Open(path.clone()),
        "RETURN 1; RETURN 2;",
        &mut out,
        &tap(),
    );
    assert_eq!(code, ExitCode::FAILURE);
    let database = grax_storage::Database::open(&path).unwrap();
    database.close().unwrap();
    authority.checked_cleanup().unwrap();
}

/// Ends a terminal session over `target` whose lines are `lines`, with the given outcomes of its
/// two set-up callbacks.
fn terminal(
    target: TargetSpec,
    lines: &[&str],
    init: Result<Option<String>, String>,
    install: Result<(), String>,
    out: &mut Output,
) -> ExitCode {
    let mut lines = lines.iter();
    let mut init = || init.clone();
    let mut read_line = || match lines.next() {
        Some(line) => LineEvent::Submitted((*line).to_string()),
        None => LineEvent::Eof,
    };
    let mut install_sigint = |_: Arc<dyn Fn() + Send + Sync>| install.clone();
    let mut record_dispatched = |_: &str| {};
    let mut clean_quit = || Ok(());
    let adapter = TerminalAdapter {
        init: &mut init,
        read_line: &mut read_line,
        install_sigint: &mut install_sigint,
        record_dispatched: &mut record_dispatched,
        clean_quit: &mut clean_quit,
    };
    execute_terminal(target, adapter, out, &tap())
}

#[test]
fn a_terminal_session_ended_by_quit_or_end_of_input_closes_the_database() {
    for (tag, lines) in [
        ("close-terminal-quit", &["CREATE (n:Kept);", ":quit"][..]),
        ("close-terminal-eof", &["CREATE (n:Kept);"][..]),
    ] {
        leaves_nothing_in_the_log(tag, |target, out| {
            let _ = terminal(target, lines, Ok(None), Ok(()), out);
        });
    }
}

#[test]
fn a_terminal_session_closes_the_database_it_switches_away_from() {
    let second = store("close-terminal-switch-second");
    let open = format!(":open {}", second.path().unwrap().display());
    leaves_nothing_in_the_log("close-terminal-switch-first", |target, out| {
        let lines = ["CREATE (n:Kept);", &open, ":quit"];
        let _ = terminal(target, &lines, Ok(None), Ok(()), out);
    });
    second.checked_cleanup().unwrap();
}

/// A session that never starts has written nothing, so its close shows only in that the session
/// fails for its own reason and the database is released.
#[test]
fn a_terminal_session_that_cannot_start_releases_the_database() {
    let failed = Err("unavailable".to_string());
    for (init, install) in [
        (failed.clone().map(|()| None), Ok(())),
        (Ok(None), failed.clone()),
    ] {
        let authority = store("close-terminal-start");
        let path = authority.path().unwrap();
        let mut out = Output::default();
        let code = terminal(TargetSpec::Open(path.clone()), &[], init, install, &mut out);
        assert_eq!(code, ExitCode::FAILURE);
        assert!(out.0.contains("unavailable"), "{}", out.0);
        assert!(!out.0.contains("failed to close"), "{}", out.0);
        grax_storage::Database::open(&path)
            .unwrap()
            .close()
            .unwrap();
        authority.checked_cleanup().unwrap();
    }
}

/// A close whose flush fails: directories stand where the table files would go, which stops a
/// privileged user too.
mod failed_close {
    use super::*;
    use std::io::{BufReader, Read};
    use std::path::PathBuf;

    /// Runs its action once, between the two parts of a session's input.
    struct Between<F>(Option<F>);

    impl<F: FnOnce()> Read for Between<F> {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            if let Some(action) = self.0.take() {
                action();
            }
            Ok(0)
        }
    }

    /// Every table file number the store's next flush can use, as paths not yet taken.
    fn next_table_files(path: &Path) -> Vec<PathBuf> {
        let newest = std::fs::read_dir(path)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name().into_string().unwrap();
                // The engine's numbered files; its old information logs end in a time stamp.
                let number = name
                    .strip_suffix(".sst")
                    .or_else(|| name.strip_suffix(".log"))
                    .or_else(|| name.strip_prefix("MANIFEST-"))
                    .or_else(|| name.strip_prefix("OPTIONS-"))?;
                number.parse::<u64>().ok()
            })
            .max()
            .unwrap();
        (newest + 1..=newest + 40)
            .map(|number| path.join(format!("{number:06}.sst")))
            .collect()
    }

    /// Takes every table file number the store's next flush can use with a directory.
    fn block_table_files(path: &Path) -> Vec<PathBuf> {
        let files = next_table_files(path);
        for file in &files {
            std::fs::create_dir(file).unwrap();
        }
        files
    }

    /// Writes one node, stops the store's flushes from succeeding, then ends with `rest`.
    fn end_unable_to_flush(tag: &str, rest: &str) {
        let authority = store(tag);
        let path = authority.path().unwrap();
        let mut blocked = Vec::new();
        let block = Between(Some(|| blocked = block_table_files(&path)));
        let mut reader = BufReader::new(
            Cursor::new(b"CREATE (n:Kept);\n".to_vec())
                .chain(block)
                .chain(Cursor::new(rest.as_bytes().to_vec())),
        );
        let mut out = Output::default();
        let code = execute_piped(
            TargetSpec::Open(path.clone()),
            &mut reader,
            &mut out,
            &tap(),
        );
        drop(reader);
        assert!(!blocked.is_empty());
        for file in blocked {
            std::fs::remove_dir(file).unwrap();
        }
        assert_eq!(code, ExitCode::FAILURE, "{}", out.0);
        assert!(out.0.contains("failed to close"), "{}", out.0);
        assert!(out.0.contains("synced write-ahead log"), "{}", out.0);
        assert_eq!(nodes(&path), 1, "the commit is kept");
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn at_the_end_of_a_session_it_is_reported_and_the_exit_is_a_failure() {
        end_unable_to_flush("close-fails-at-exit", ":quit\n");
    }

    #[test]
    fn at_a_switch_it_is_reported_at_once_and_the_session_ends_in_failure() {
        let second = store("close-fails-switch-second");
        let next = second.path().unwrap();
        end_unable_to_flush(
            "close-fails-switch-first",
            &format!(":open {}\n:quit\n", next.display()),
        );
        second.checked_cleanup().unwrap();
    }

    /// An output that, once told the process may be killed, lets the stuck flush end.
    struct Releases {
        store: PathBuf,
        said: String,
        held: Vec<std::fs::File>,
    }

    impl OutputSink for Releases {
        fn write_line_out(&mut self, _: &str) -> std::io::Result<()> {
            Ok(())
        }

        fn write_line_err(&mut self, text: &str) {
            self.said.push_str(text);
            self.said.push('\n');
            if !text.contains("may be killed") {
                return;
            }
            for entry in std::fs::read_dir(&self.store).unwrap() {
                let entry = entry.unwrap();
                // The engine may remove a pipe at any point here.
                let gone = |error: std::io::Error| {
                    assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
                };
                let Ok(kind) = entry.file_type().map_err(gone) else {
                    continue;
                };
                if std::os::unix::fs::FileTypeExt::is_fifo(&kind) {
                    let pipe = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(entry.path());
                    self.held.extend(pipe.map_err(gone).ok());
                    let _ = std::fs::remove_file(entry.path()).map_err(gone);
                }
            }
        }

        fn write_err_raw(&mut self, _: &str) {}
    }

    /// The destruction of the handle does not return until the output is told, so this test ends
    /// only if it is told first. It takes the close's whole default limit.
    #[test]
    fn a_close_out_of_time_says_the_process_may_be_killed_before_it_destroys_the_handle() {
        let authority = store("close-out-of-time");
        let path = authority.path().unwrap();
        // A compaction that opening the store began may still be running here. It waits on a pipe
        // as a flush does, but fails at once on a directory, so no number is ever a directory.
        let block = Between(Some(|| {
            let pipes = next_table_files(&path);
            std::process::Command::new("mkfifo")
                .args(&pipes)
                .status()
                .unwrap();
            // That compaction may create its table first, and `mkfifo` then refuses that name.
            assert!(pipes.iter().all(|pipe| pipe.exists()));
        }));
        let mut reader = BufReader::new(Cursor::new(b"CREATE (n:Kept);\n".to_vec()).chain(block));
        let mut out = Releases {
            store: path.clone(),
            said: String::new(),
            held: Vec::new(),
        };
        let code = execute_piped(
            TargetSpec::Open(path.clone()),
            &mut reader,
            &mut out,
            &tap(),
        );
        drop(reader);
        assert_eq!(code, ExitCode::FAILURE, "{}", out.said);
        assert!(
            out.said.contains("the committed data is safe"),
            "{}",
            out.said
        );
        assert!(out.said.contains("kill -9"), "{}", out.said);
        drop(out);
        assert_eq!(nodes(&path), 1, "the commit is kept");
        authority.checked_cleanup().unwrap();
    }
}
