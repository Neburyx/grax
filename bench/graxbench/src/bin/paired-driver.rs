//! `paired-driver exercise <new-store> <store-cache-bytes> <groups> <per-group> <payload-bytes>`
//!
//! Writes the rows to standard output and, at each point of the run, how many threads a seccomp
//! filter binds to standard error.
//!
//! The commands of the generated workload, in the order a run uses them:
//!
//! - `paired-driver load <new-store> <run.json>` makes the base store.
//! - `paired-driver expect <run.json>` prints what the store must hold, and opens none.
//! - `paired-driver verify <store> <run.json> <expected.json>` checks a base store row by row.
//! - `paired-driver check <store> <run.json> <expected.json>` or
//!   `paired-driver measure <store> <run.json> <expected.json> <go-ahead.json> [<filter-proofs.json>]`
//!   opens the base with the run's settings, warms it up if the run says so, runs its phases and
//!   checks what a reopen finds.
//! - `paired-driver pair <report> <report>` refuses halves of a pair from another machine, boot or
//!   session.
//!
//! Only `measure`, which needs a go-ahead that covers the run, takes and prints figures. Under a
//! seccomp filter it also needs the program's hash among the filter proofs.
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
            let run: paired::Run = read_json(first)?;
            let expected = paired::expect(&run.cell.input, &run.cell.phases)?;
            print(&(serde_json::to_string(&expected)? + "\n"))
        }
        (Some("pair"), [second]) => Ok(paired::pair(
            &fs::read_to_string(first)?,
            &fs::read_to_string(second)?,
        )?),
        (Some("load"), [run]) => {
            let run: paired::Run = read_json(run)?;
            paired::load(store, &run.cell.settings, &run.cell.input)
        }
        (Some("verify"), [run, expected]) => {
            let run: paired::Run = read_json(run)?;
            paired::verify(store, &run.cell.settings, &read_json(expected)?)
        }
        (Some("check"), [run, expected]) => drive(store, run, expected, None),
        (Some("measure"), [run, expected, go_ahead]) => {
            drive(store, run, expected, Some((go_ahead, None)))
        }
        (Some("measure"), [run, expected, go_ahead, proofs]) => {
            drive(store, run, expected, Some((go_ahead, Some(proofs))))
        }
        (Some("exercise"), numbers) => exercise(store, numbers),
        _ => Err("usage".into()),
    }
}

/// The files that `measure` needs.
type Permission<'a> = (&'a OsString, Option<&'a OsString>);

fn drive(
    store: &Path,
    run: &OsString,
    expected: &OsString,
    permission: Option<Permission<'_>>,
) -> Result<(), Box<dyn Error>> {
    let run: paired::Run = read_json(run)?;
    let expected: paired::Expected = read_json(expected)?;
    // Both are decided before the store is touched.
    let (mode, host) = match permission {
        None => (paired::Mode::Check, None),
        Some((go_ahead, proofs)) => {
            let proofs = proofs.map(fs::read_to_string).transpose()?;
            let authorised = paired::authorise(
                &fs::read_to_string(go_ahead)?,
                &run,
                arm::ARM,
                fs::read_to_string("/proc/self/status"),
                proofs.as_deref(),
            )?;
            let host = paired::identify(&|path| fs::read_to_string(path), &run.session)?;
            (paired::Mode::Measure(authorised), Some(host))
        }
    };
    let start = Instant::now();
    let sources = paired::Sources {
        clock: &mut || start.elapsed(),
        read: &|path| fs::read_to_string(path),
    };
    print(&paired::drive(
        store,
        &run.cell,
        &expected,
        &mode,
        host.as_ref(),
        sources,
    )?)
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
    use super::*;

    fn outcome(arguments: &[&str]) -> String {
        let arguments: Vec<OsString> = arguments.iter().map(OsString::from).collect();
        run(&arguments).unwrap_err().to_string()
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
