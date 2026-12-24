//! `paired-driver exercise <new-store> <store-cache-bytes> <groups> <per-group> <payload-bytes>`
//!
//! Writes the rows to standard output and, at each point of the run, how many threads a seccomp
//! filter binds to standard error.
#![forbid(unsafe_code)]

use std::{error::Error, ffi::OsString, io::Write, path::Path, process::ExitCode};

#[path = "../../../paired-arms/arm.rs"]
mod arm;
#[path = "../paired/mod.rs"]
mod paired;

fn run(arguments: &[OsString]) -> Result<(), Box<dyn Error>> {
    let [command, store, numbers @ ..] = arguments else {
        return Err("usage".into());
    };
    let numbers: Vec<u64> = numbers
        .iter()
        .map(|number| number.to_str().and_then(|text| text.parse().ok()))
        .collect::<Option<_>>()
        .ok_or("a size is not a number")?;
    let ("exercise", &[store_cache, groups, per_group, payload_bytes]) =
        (command.to_str().unwrap_or(""), numbers.as_slice())
    else {
        return Err("usage".into());
    };
    let workload = paired::Workload {
        store_cache: store_cache.try_into()?,
        groups,
        per_group,
        payload_bytes: payload_bytes.try_into()?,
    };
    let rows = paired::exercise(
        Path::new(store),
        workload,
        |point| match paired::filtered_threads() {
            Some((threads, filtered)) => {
                eprintln!("threads {point} total {threads} filtered {filtered}")
            }
            None => eprintln!("threads {point} unavailable"),
        },
    )?;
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
