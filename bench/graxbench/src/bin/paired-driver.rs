//! `paired-driver exercise <new-store> <store-cache-bytes> <groups> <per-group> <payload-bytes>`
//!
//! Writes the rows to standard output and, at each point of the run, how many threads a seccomp
//! filter binds to standard error.
//!
//! `paired-driver check <store> <run.json>` and
//! `paired-driver measure <store> <run.json> <go-ahead.json> [<filter-proofs.json>]`
//!
//! Open an existing store with the run's settings, confirm them and warm it up if the run says so.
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

fn run(arguments: &[OsString]) -> Result<(), Box<dyn Error>> {
    let [command, store, rest @ ..] = arguments else {
        return Err("usage".into());
    };
    let store = Path::new(store);
    match (command.to_str(), rest) {
        (Some("check"), [run]) => observe(store, run, None),
        (Some("measure"), [run, go_ahead]) => observe(store, run, Some((go_ahead, None))),
        (Some("measure"), [run, go_ahead, proofs]) => {
            observe(store, run, Some((go_ahead, Some(proofs))))
        }
        (Some("exercise"), numbers) => exercise(store, numbers),
        _ => Err("usage".into()),
    }
}

/// The files that `measure` needs.
type Permission<'a> = (&'a OsString, Option<&'a OsString>);

fn observe(
    store: &Path,
    run: &OsString,
    permission: Option<Permission<'_>>,
) -> Result<(), Box<dyn Error>> {
    let run: paired::Run = serde_json::from_str(&fs::read_to_string(run)?)?;
    // Decided before the store is touched.
    let mode = match permission {
        None => paired::Mode::Check,
        Some((go_ahead, proofs)) => {
            let proofs = proofs.map(fs::read_to_string).transpose()?;
            paired::Mode::Measure(paired::authorise(
                &fs::read_to_string(go_ahead)?,
                &run,
                arm::ARM,
                fs::read_to_string("/proc/self/status"),
                proofs.as_deref(),
            )?)
        }
    };
    let start = Instant::now();
    let sources = paired::Sources {
        clock: &mut || start.elapsed(),
        read: &|path| fs::read_to_string(path),
    };
    let mut opened = paired::open_observed(store, &run.cell.settings, &mode, sources)?;
    if run.cell.warm {
        opened.warm_up()?;
    }
    std::io::stdout().write_all(opened.report().as_bytes())?;
    eprintln!("arm {}", arm::ARM);
    Ok(())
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
        fs::write(
            &run_file,
            r#"{"scope":"s","repetition":0,"binary_sha256":"",
                "cell":{"name":"c","warm":false,"disk_waits":true,
                "settings":{"store_cache_bytes":1,"total_ceiling_bytes":1,
                            "write_buffer_percent":1,"log_flush_trigger_bytes":1}}}"#,
        )
        .unwrap();
        fs::write(&go_ahead, "{}").unwrap();

        let without = outcome(&["measure", &store, &run_file]);
        let uncovered = outcome(&["measure", &store, &run_file, &go_ahead]);
        let checked = outcome(&["check", &store, &run_file]);
        let created = fs::exists(&store).unwrap();
        fs::remove_dir_all(&folder).unwrap();

        assert_eq!(without, "usage");
        assert!(uncovered.starts_with("no go-ahead"), "{uncovered}");
        // A check of the same missing store gets as far as the store.
        assert!(!checked.starts_with("no go-ahead") && checked != "usage");
        assert!(!created);
    }
}
