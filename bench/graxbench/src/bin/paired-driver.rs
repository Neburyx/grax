//! `paired-driver exercise <new-store> <store-cache-bytes> <groups> <per-group> <payload-bytes>`
//!
//! Writes the rows to standard output and, at each point of the run, how many threads a seccomp
//! filter binds to standard error.
//!
//! The commands of the generated workload, in the order a run uses them:
//!
//! - `paired-driver load <new-store> <run.json>` makes the base store.
//! - `paired-driver expect <run.json>` prints what the store must hold, and opens none.
//! - `paired-driver verify <store> <run.json> <expected.json>` checks a base store row by row. A
//!   fixture run's copy is compared with its proof before it is opened, and the run then compares it
//!   with the files the check left. Dropping the page cache after the check is the runner's. The check of a
//!   generated stream's store marks it as it is left, and a run takes only that store, unused: not
//!   another one, nor a copy made after the check.
//! - `paired-driver prepare <new-store> <run.json> <proof.json>` makes the prepared store that a
//!   fixture run reads or writes copies of, and its proof.
//! - `paired-driver restore <prepared> <copy>` copies it and prints the bytes and the time it took.
//! - `paired-driver check <store> <run.json> <expected.json>` or
//!   `paired-driver measure <store> <run.json> <expected.json> <go-ahead.json> [<filter-proofs.json>]`
//!   opens the base with the run's settings, warms it up if the run says so, runs its phases and
//!   checks what a reopen finds.
//! - `paired-driver chain-prepare <new-base> <run.json>` makes the prepared base of the chain the
//!   run file asks for. `chain-restore <base> <new-folder> <run.json>` makes a full copy of it,
//!   checks it and prints the check.
//! - `paired-driver chain-check <folder> <run.json> <check.json>` or
//!   `chain-measure <folder> <run.json> <check.json> <go-ahead.json>` takes the chain's steps on
//!   that copy, unused, and publishes or prints their record. Only `chain-measure` keeps sizes.
//! - `paired-driver pair <report> <report>` refuses halves of a pair from another machine, boot or
//!   session.
//! - `paired-driver reopened-clean <store> <old-logs>` refuses a store that does not keep that many
//!   logs of earlier opens, or whose last open flushed its write-ahead log, by the engine's log of
//!   that open. It opens nothing, and only an engine with such a log has it.
//! - `paired-driver parity <run.json> <redb-base> <rocksdb-base> <redb-end> <rocksdb-end>
//!   <redb-record> <rocksdb-record>` holds the rows read back from both arms' closed stores, and
//!   both records, to what the run's input must leave.
//! - `paired-driver denominators <run.json> <record> <base> <end>` holds one arm's rows, and the
//!   flushes its record tells of where its engine records them, to what the input writes, and
//!   prints each figure by family, marked derived or observed.
//! - `paired-driver compact-check <store> <run.json> <record>` and
//!   `paired-driver compact <store> <run.json> <record> <go-ahead.json>` are the compaction step
//!   after a run, in its own process: `<record>` is the run's published record and the store is as
//!   that run left it. They maintain the store, wait for a quiet engine, close it and publish a
//!   second record at `supplied.compaction_record`; `compact` records the bytes of that.
//!
//! `check` and `measure` close the store, print the line `ended` and wait for the line `continue` on
//! standard input before they reopen it; then they publish the run's record, whole or not at all, at
//! the place the run file names, or print it if it names none. Of the two, only `measure`, which
//! needs a go-ahead that covers the run and a named place, takes figures; `compact`, which needs a
//! go-ahead too, takes those of its step, and `restore` times its copy. Under the launcher's filter
//! `measure` also needs a filter proof of the program, the launcher and the machine. A build states
//! its commit when `PAIRED_BUILD_COMMIT` is set while it compiles, which `measure` needs.
#![forbid(unsafe_code)]

use std::{
    error::Error, ffi::OsString, fs, io::Write, path::Path, process::ExitCode, time::Instant,
};

#[path = "../../../paired-arms/arm.rs"]
mod arm;
#[path = "../paired/mod.rs"]
mod paired;

fn read_json<T: serde::de::DeserializeOwned>(path: &OsString) -> Result<T, Box<dyn Error>> {
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn print(text: &str) -> Result<(), Box<dyn Error>> {
    std::io::stdout().write_all(text.as_bytes())?;
    eprintln!("arm {}", arm::ARM);
    Ok(())
}

fn run(arguments: &[OsString]) -> Result<(), Box<dyn Error>> {
    let [command, first, rest @ ..] = arguments else {
        return Err("usage".into());
    };
    let store = Path::new(first);
    match (command.to_str(), rest) {
        (Some("expect"), []) => {
            let run = run_file(first)?;
            let expected = paired::expect_cell(&run)?;
            print(&(serde_json::to_string(&expected)? + "\n"))
        }
        (Some("pair"), [second]) => Ok(paired::pair(
            &fs::read_to_string(first)?,
            &fs::read_to_string(second)?,
        )?),
        (Some("reopened-clean"), [old_logs]) => {
            let old_logs = old_logs.to_str().ok_or("usage")?.parse()?;
            Ok(paired::reopened_clean(store, old_logs)?)
        }
        (Some("load"), [run]) => {
            let run = run_file(run)?;
            paired::load(store, &run.cell.settings, &run.cell.input)
        }
        (Some("prepare"), [run, proof]) => {
            let run = run_file(run)?;
            let start = Instant::now();
            paired::prepare(
                store,
                &run,
                Path::new(proof),
                &mut || start.elapsed(),
                &mut std::thread::sleep,
            )
        }
        (Some("restore"), [copy]) => {
            let start = Instant::now();
            print(&paired::restore(store, Path::new(copy), &mut || {
                start.elapsed()
            })?)
        }
        (Some("verify"), [run, expected]) => {
            let run = run_file(run)?;
            let check = paired::verify(store, &run, &read_json(expected)?)?;
            print(&(serde_json::to_string(&check)? + "\n"))
        }
        (Some("chain-prepare"), [run]) => paired::chain_prepare(store, &read_json(run)?),
        (Some("chain-restore"), [folder, run]) => {
            let check = paired::chain_restore(store, Path::new(folder), &read_json(run)?)?;
            print(&(serde_json::to_string(&check)? + "\n"))
        }
        (Some("chain-check"), [run, check]) => chain(store, run, check, None),
        (Some("chain-measure"), [run, check, go_ahead]) => chain(store, run, check, Some(go_ahead)),
        (Some("compact-check"), [run, record]) => compact(store, run, record, None),
        (Some("compact"), [run, record, go_ahead]) => compact(store, run, record, Some(go_ahead)),
        (Some("check"), [run, expected]) => drive(store, run, expected, None),
        (Some("measure"), [run, expected, go_ahead]) => {
            drive(store, run, expected, Some((go_ahead, None)))
        }
        (Some("measure"), [run, expected, go_ahead, proofs]) => {
            drive(store, run, expected, Some((go_ahead, Some(proofs))))
        }
        (
            Some("parity"),
            [redb_base, rocks_base, redb_end, rocks_end, redb_record, rocks_record],
        ) => {
            let run = run_file(first)?;
            let text = |path: &OsString| fs::read_to_string(path);
            let dumps = [redb_base, rocks_base, redb_end, rocks_end];
            let [redb_base, rocks_base, redb_end, rocks_end] = dumps.map(text);
            let files = paired::Files {
                base: [&redb_base?, &rocks_base?],
                end: [&redb_end?, &rocks_end?],
                records: [&text(redb_record)?, &text(rocks_record)?],
            };
            print(&paired::parity(&run, &files)?)
        }
        (Some("denominators"), [record, base, end]) => {
            let run = run_file(first)?;
            let text = |path: &OsString| fs::read_to_string(path);
            let report = paired::denominators(&run, &text(record)?, &text(base)?, &text(end)?)?;
            print(&report)
        }
        (Some("exercise"), numbers) => exercise(store, numbers),
        _ => Err("usage".into()),
    }
}

/// The run file of a command that drives phases or reads what one did.
fn run_file(path: &OsString) -> Result<paired::Run, Box<dyn Error>> {
    let run: paired::Run = read_json(path)?;
    if run.cell.chain.is_some() {
        return Err("a chain's run file is taken by the chain's commands".into());
    }
    Ok(run)
}

/// The files that `measure` needs.
type Permission<'a> = (&'a OsString, Option<&'a OsString>);

fn drive(
    store: &Path,
    run: &OsString,
    expected: &OsString,
    permission: Option<Permission<'_>>,
) -> Result<(), Box<dyn Error>> {
    let run = run_file(run)?;
    let expected: paired::Expected = read_json(expected)?;
    // All of it is decided before the store is touched.
    let filter = || {
        paired::filter_state(
            run.supplied.launcher.as_ref(),
            fs::read_to_string("/proc/self/status"),
            &|path| fs::read_to_string(path),
        )
    };
    let mut context = paired::Context {
        commit: option_env!("PAIRED_BUILD_COMMIT"),
        ..paired::Context::default()
    };
    if let Some(path) = &run.supplied.base_check {
        context.base_check = Some(read_json(&OsString::from(path))?);
    }
    let mode = match permission {
        None => {
            // A check needs no filter state, and not every system has a process status.
            if run.supplied.launcher.is_some() {
                context.filter = Some(filter()?);
            }
            paired::Mode::Check
        }
        Some((go_ahead, proofs)) => {
            let go_ahead = fs::read_to_string(go_ahead)?;
            paired::covered(&go_ahead, &run, arm::ARM)?;
            let proofs = proofs.map(fs::read_to_string).transpose()?;
            let host = paired::identify(&|path| fs::read_to_string(path), &run.session)?;
            let filter = filter()?;
            let authorised = paired::authorise(
                &go_ahead,
                &run,
                arm::ARM,
                &filter,
                &host.machine,
                proofs.as_deref(),
            )?;
            context.host = Some(host);
            paired::Mode::Measure(authorised)
        }
    };
    let start = Instant::now();
    let sources = paired::Sources {
        clock: &mut || start.elapsed(),
        wall: &mut std::time::SystemTime::now,
        read: &|path| fs::read_to_string(path),
        pause: &mut std::thread::sleep,
    };
    let ended =
        &mut || paired::exchange(&mut std::io::stdout().lock(), &mut std::io::stdin().lock());
    let record = paired::drive(store, &run, &expected, &mode, context, sources, ended)?;
    match &run.supplied.record {
        Some(to) => {
            paired::publish(&record.write()?, Path::new(to), &mut |_| {})?;
            eprintln!("arm {}", arm::ARM);
            Ok(())
        }
        None => print(&record.write()?),
    }
}

/// The compaction step after the run whose record is at `record`. A step that started and did not
/// complete publishes its record too, and fails.
fn compact(
    store: &Path,
    run: &OsString,
    record: &OsString,
    go_ahead: Option<&OsString>,
) -> Result<(), Box<dyn Error>> {
    let run = run_file(run)?;
    let record = fs::read_to_string(record)?;
    let (mode, host) = step_mode(&run, go_ahead)?;
    let process = paired::Process {
        commit: option_env!("PAIRED_BUILD_COMMIT"),
        host,
    };
    let start = Instant::now();
    let sources = paired::Sources {
        clock: &mut || start.elapsed(),
        wall: &mut std::time::SystemTime::now,
        read: &|path| fs::read_to_string(path),
        pause: &mut std::thread::sleep,
    };
    let made = paired::compact(store, &run, &record, &mode, process, sources)?;
    let to = run.supplied.compaction_record.as_deref();
    let to = to.ok_or("nowhere to publish the compaction record")?;
    paired::conclude(&made, Path::new(to), &mut |line| {
        eprintln!("paired-driver: {line}")
    })?;
    eprintln!("arm {}", arm::ARM);
    Ok(())
}

/// The mode of a step that has a process of its own, and the machine a measuring one is on.
fn step_mode(
    run: &paired::Run,
    go_ahead: Option<&OsString>,
) -> Result<(paired::Mode, Option<paired::Host>), Box<dyn Error>> {
    let Some(go_ahead) = go_ahead else {
        return Ok((paired::Mode::Check, None));
    };
    let go_ahead = fs::read_to_string(go_ahead)?;
    paired::covered(&go_ahead, run, arm::ARM)?;
    let host = paired::identify(&|path| fs::read_to_string(path), &run.session)?;
    let filter = paired::filter_state(
        run.supplied.launcher.as_ref(),
        fs::read_to_string("/proc/self/status"),
        &|path| fs::read_to_string(path),
    )?;
    let authorised = paired::authorise(&go_ahead, run, arm::ARM, &filter, &host.machine, None)?;
    Ok((paired::Mode::Measure(authorised), Some(host)))
}

/// The steps of the chain whose restored base is in `folder`.
fn chain(
    folder: &Path,
    run: &OsString,
    check: &OsString,
    go_ahead: Option<&OsString>,
) -> Result<(), Box<dyn Error>> {
    let run: paired::Run = read_json(run)?;
    let (mode, host) = step_mode(&run, go_ahead)?;
    let program = paired::Program {
        commit: option_env!("PAIRED_BUILD_COMMIT"),
        host,
    };
    let start = Instant::now();
    let sources = paired::Sources {
        clock: &mut || start.elapsed(),
        wall: &mut std::time::SystemTime::now,
        read: &|path| fs::read_to_string(path),
        pause: &mut std::thread::sleep,
    };
    let record = paired::chain_run(folder, &run, &read_json(check)?, &mode, program, sources)?;
    match &run.supplied.record {
        Some(to) => {
            paired::publish(&record.write()?, Path::new(to), &mut |_| {})?;
            eprintln!("arm {}", arm::ARM);
            Ok(())
        }
        None => print(&record.write()?),
    }
}

fn exercise(store: &Path, numbers: &[OsString]) -> Result<(), Box<dyn Error>> {
    let numbers: Vec<u64> = numbers
        .iter()
        .map(|number| number.to_str().and_then(|text| text.parse().ok()))
        .collect::<Option<_>>()
        .ok_or("a size is not a number")?;
    let &[store_cache, groups, per_group, payload_bytes] = numbers.as_slice() else {
        return Err("usage".into());
    };
    let workload = paired::Workload {
        store_cache: store_cache.try_into()?,
        groups,
        per_group,
        payload_bytes: payload_bytes.try_into()?,
    };
    let rows = paired::exercise(store, workload, |point| match paired::filtered_threads() {
        Some((threads, filtered)) => {
            eprintln!("threads {point} total {threads} filtered {filtered}")
        }
        None => eprintln!("threads {point} unavailable"),
    })?;
    std::io::stdout().write_all(rows.as_bytes())?;
    eprintln!("arm {}", arm::ARM);
    Ok(())
}

fn main() -> ExitCode {
    let arguments: Vec<OsString> = std::env::args_os().skip(1).collect();
    match run(&arguments) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("paired-driver: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };

    use super::*;

    fn outcome(arguments: &[&str]) -> String {
        let arguments: Vec<OsString> = arguments.iter().map(OsString::from).collect();
        run(&arguments).unwrap_err().to_string()
    }

    /// What the kill test tells the program it starts to do, one argument to a line.
    const CHILD: &str = "PAIRED_KILL_TEST_CHILD";

    /// Writes a line to the real standard output, which the test harness does not capture.
    fn say(line: &str) {
        let mut out = std::io::stdout().lock();
        writeln!(out, "{line}").and_then(|()| out.flush()).unwrap();
    }

    /// Not a test of its own: the process that the kill test starts and stops. It runs the
    /// program's commands, or publishes and waits at the point it is told.
    #[test]
    fn the_child_of_the_kill_test() {
        let Ok(told) = std::env::var(CHILD) else {
            return;
        };
        let told: Vec<&str> = told.split('\n').collect();
        if let ["publish", at, from, to] = told.as_slice() {
            let text = fs::read_to_string(from).unwrap();
            let wait = &mut |reached: paired::Reached| {
                if format!("{reached:?}") == *at {
                    say("reached");
                    std::io::stdin().read_line(&mut String::new()).unwrap();
                }
            };
            paired::publish(&text, Path::new(to), wait).unwrap();
        } else {
            let arguments: Vec<OsString> = told.iter().map(OsString::from).collect();
            run(&arguments).unwrap();
        }
    }

    /// Starts the child and, once a line of its output ends with `until`, either kills it or
    /// tells it to go on and waits for it to end well.
    fn child(told: &[&str], until: &str, kill: bool) {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::the_child_of_the_kill_test",
                "--nocapture",
            ])
            .env(CHILD, told.join("\n"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let reached = lines.any(|line| line.unwrap().ends_with(until));
        assert!(reached, "the child never wrote {until}");
        if kill {
            // Held until the child is gone: a signal can arrive after its pipe has closed, and
            // the child would then go on.
            let held = child.stdin.take();
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            drop(held);
        } else {
            writeln!(child.stdin.take().unwrap(), "continue").unwrap();
            // The harness's own last lines need somewhere to go.
            lines.for_each(drop);
            assert!(child.wait().unwrap().success());
        }
    }

    #[test]
    fn a_killed_process_leaves_no_partial_record() {
        let folder = std::env::temp_dir().join(format!("paired-kill-{}", std::process::id()));
        fs::create_dir(&folder).unwrap();
        let file = |name: &str| folder.join(name).to_str().unwrap().to_owned();
        let (store, run_file) = (file("store"), file("run"));
        let (expected, record) = (file("expected"), file("record"));
        let asked = serde_json::json!({
            "scope": "s", "repetition": 0, "session": "n", "binary_sha256": "",
            "cell": {
                "name": "c", "warm": false, "disk_waits": true,
                "settings": {
                    "store_cache_bytes": 32 << 20, "total_ceiling_bytes": 1 << 30,
                    "write_buffer_percent": 25, "log_flush_trigger_bytes": 512 << 20
                },
                "input": {
                    "profile": "tuning", "payload": "one_property", "edges": 40,
                    "nodes_per_commit": 2, "edges_per_commit": 7, "loaded": 11
                },
                "phases": [
                    {"kind": "apply", "write_path": "ordinary", "edges_per_commit": 4, "end": 23}
                ]
            },
            "supplied": {"record": record}
        });
        let mut asked = asked;
        let base_check = file("base-check");
        asked["supplied"]["base_check"] = base_check.clone().into();
        fs::write(&run_file, asked.to_string()).unwrap();
        let asked: paired::Run = serde_json::from_value(asked).unwrap();
        let made = paired::expect(&asked.cell.input, &asked.cell.phases).unwrap();
        fs::write(&expected, serde_json::to_string(&made).unwrap()).unwrap();
        let load = || {
            let store = Path::new(&store);
            paired::load(store, &asked.cell.settings, &asked.cell.input)?;
            let made = paired::verify(store, &asked, &made)?;
            fs::write(&base_check, serde_json::to_string(&made)?)?;
            Ok::<_, Box<dyn Error>>(())
        };
        let check = ["check", &store, &run_file, &expected];
        let (published, unfinished) = (Path::new(&record), folder.join("record.part"));

        // Killed while it waits to be told to go on.
        load().unwrap();
        child(&check, "ended", true);
        assert!(!published.exists() && !unfinished.exists());

        // Told to go on, the same run publishes its record.
        fs::remove_dir_all(&store)
            .or_else(|_| fs::remove_file(&store))
            .unwrap();
        // The record of the load that made it goes with it.
        fs::remove_file(format!("{store}.loaded")).unwrap();
        load().unwrap();
        child(&check, "ended", false);
        let whole = fs::read_to_string(published).unwrap();
        assert_eq!(paired::Record::read(&whole).unwrap().runs, 1);
        assert!(!unfinished.exists());

        // Killed at each point of a publication.
        let from = file("record-of-before");
        fs::write(&from, &whole).unwrap();
        for at in ["HalfWritten", "Written", "Named"] {
            let to = folder.join(at);
            let part = folder.join(format!("{at}.part"));
            child(
                &["publish", at, &from, to.to_str().unwrap()],
                "reached",
                true,
            );
            assert_eq!(to.exists(), at == "Named", "{at}");
            if at == "Named" {
                assert_eq!(fs::read_to_string(&to).unwrap(), whole);
            }
            // A name the run does not give: a half of a record does not read as one.
            let left = fs::read_to_string(part).unwrap();
            assert_eq!(
                paired::Record::read(&left).is_ok(),
                at != "HalfWritten",
                "{at}"
            );
        }
        fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn the_chain_commands_publish_a_record_without_sizes() {
        let folder = std::env::temp_dir().join(format!("paired-chain-{}", std::process::id()));
        fs::create_dir(&folder).unwrap();
        let file = |name: &str| folder.join(name).to_str().unwrap().to_owned();
        let (base, run_file, check) = (file("base"), file("run"), file("check"));
        let (steps, record) = (file("steps"), file("steps/record"));
        let asked = serde_json::json!({
            "scope": "s", "repetition": 0, "session": "n", "binary_sha256": "",
            "cell": {
                "name": "c", "warm": false, "disk_waits": true,
                "settings": {
                    "store_cache_bytes": 32 << 20, "total_ceiling_bytes": 1 << 30,
                    "write_buffer_percent": 25, "log_flush_trigger_bytes": 512 << 20
                },
                "input": {
                    "profile": "tuning", "payload": "one_property", "edges": 40,
                    "nodes_per_commit": 6, "edges_per_commit": 6, "loaded": 40
                },
                "phases": [],
                "chain": {"base": 12, "seed": 7}
            },
            "supplied": {"record": record}
        });
        fs::write(&run_file, asked.to_string()).unwrap();
        outcome_of(&["chain-prepare", &base, &run_file]).unwrap();
        let run: paired::Run = serde_json::from_value(asked).unwrap();
        let made = paired::chain_restore(Path::new(&base), Path::new(&steps), &run).unwrap();
        fs::write(&check, serde_json::to_string(&made).unwrap()).unwrap();

        outcome_of(&["chain-check", &steps, &run_file, &check]).unwrap();
        let published: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&record).unwrap()).unwrap();
        assert_eq!(published["mode"], "check");
        assert_eq!(published["base_check"]["write_path"], "ingest");
        assert_eq!(published["steps"][2]["name"], "delete");
        assert_eq!(published["steps"][0]["sizes"], serde_json::json!({}));
        // The store has been used since its check.
        fs::remove_file(&record).unwrap();
        let again = outcome(&["chain-check", &steps, &run_file, &check]);
        assert!(again.starts_with("the store was used"), "{again}");
        // No command that drives phases or reads what one did takes a chain's run file.
        for command in [
            vec!["expect", &run_file],
            vec!["load", &steps, &run_file],
            vec!["prepare", &steps, &run_file, &check],
            vec!["verify", &steps, &run_file, &check],
            vec!["check", &steps, &run_file, &check],
            vec!["measure", &steps, &run_file, &check, &check],
            vec!["measure", &steps, &run_file, &check, &check, &check],
            vec![
                "parity", &run_file, &check, &check, &check, &check, &check, &check,
            ],
            vec!["denominators", &run_file, &check, &check, &check],
            vec!["compact-check", &steps, &run_file, &check],
            vec!["compact", &steps, &run_file, &check, &check],
        ] {
            let why = outcome(&command);
            assert!(why.starts_with("a chain's run file"), "{command:?}: {why}");
        }
        fs::remove_dir_all(&folder).unwrap();
    }

    fn outcome_of(arguments: &[&str]) -> Result<(), Box<dyn Error>> {
        let arguments: Vec<OsString> = arguments.iter().map(OsString::from).collect();
        run(&arguments)
    }

    #[test]
    fn measuring_is_refused_before_the_store_is_touched() {
        let folder = std::env::temp_dir().join(format!("paired-refusal-{}", std::process::id()));
        fs::create_dir(&folder).unwrap();
        let file = |name: &str| folder.join(name).to_str().unwrap().to_owned();
        let (run_file, go_ahead, store) = (file("run"), file("go"), file("store"));
        let expected = file("expected");
        fs::write(
            &run_file,
            r#"{"scope":"s","repetition":0,"session":"n","binary_sha256":"",
                "cell":{"name":"c","warm":false,"disk_waits":true,
                "settings":{"store_cache_bytes":1,"total_ceiling_bytes":1,
                            "write_buffer_percent":1,"log_flush_trigger_bytes":1},
                "input":{"profile":"tuning","payload":"one_property","edges":1,
                         "nodes_per_commit":1,"edges_per_commit":1,"loaded":0},
                "phases":[]}}"#,
        )
        .unwrap();
        fs::write(&go_ahead, "{}").unwrap();
        let run: paired::Run =
            serde_json::from_str(&fs::read_to_string(&run_file).unwrap()).unwrap();
        let made = paired::expect(&run.cell.input, &run.cell.phases).unwrap();
        fs::write(&expected, serde_json::to_string(&made).unwrap()).unwrap();

        let without = outcome(&["measure", &store, &run_file, &expected]);
        let uncovered = outcome(&["measure", &store, &run_file, &expected, &go_ahead]);
        let checked = outcome(&["check", &store, &run_file, &expected]);
        let created = fs::exists(&store).unwrap();
        fs::remove_dir_all(&folder).unwrap();

        assert_eq!(without, "usage");
        assert!(uncovered.starts_with("no go-ahead"), "{uncovered}");
        // A check of the same missing store gets as far as the store.
        assert!(!checked.starts_with("no go-ahead") && checked != "usage");
        assert!(!created);
    }
}
