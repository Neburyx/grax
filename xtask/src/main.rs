//! `cargo xtask <stage>`. Exit codes: 0 the stage passed, 1 it failed, 2 usage error.

#![forbid(unsafe_code)]

const USAGE: &str =
    "usage: cargo xtask <gate [0c|6|all]|ci|feature-policy|wire-contract|production-binary|coverage --profile <a5|a6>|coverage-qualify|\
     coverage-produce|coverage-diff --input <export> --base <rev> --min-lines <0-100>|\
     perf-gate --baseline p5 --contract <path> --hard-floors <HF-1,...> --on-miss require-adr-amendment|\
     perf-gate --r10 --before <dir> --after <dir>|\
    release check-version <tag>|\
    release archive|smoke|floor ..|\
    notices <check|write <folder>> [--features <list>]|\
     test-counts update <gate log>>";

fn exit_code(passed: bool) -> i32 {
    if passed {
        0
    } else {
        1
    }
}

fn gate(phase: xtask::gate::Phase) -> i32 {
    // The in-process stages spawn children that inherit only this process's environment.
    // Nothing else has started, so the process is single-threaded.
    let inherited = std::env::vars_os().map(|(name, _)| name);
    for name in xtask::gate::outside_settings(inherited) {
        std::env::remove_var(name);
    }
    for (key, value) in xtask::gate::CHILD_ENV {
        std::env::set_var(key, value);
    }
    xtask::gate::run(phase)
}

fn main() {
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let code = match args.as_slice() {
        [stage, rest @ ..] if stage == "gate" => match xtask::gate::parse(rest) {
            Some(phase) => gate(phase),
            None => {
                eprintln!("{}", xtask::gate::USAGE);
                2
            }
        },
        [stage, rest @ ..] if stage == "ci" => {
            if rest.is_empty() {
                gate(xtask::gate::Phase::Ci)
            } else {
                eprintln!("{}", xtask::gate::CI_USAGE);
                2
            }
        }
        [stage] if stage == "feature-policy" => exit_code(xtask::feature_policy::run()),
        [stage] if stage == "wire-contract" => exit_code(xtask::wire_contract::run()),
        [stage] if stage == "production-binary" => exit_code(xtask::production_binary::run()),
        [stage, rest @ ..] if stage == "release" => xtask::release::run(rest),
        [stage, rest @ ..] if stage == "notices" => xtask::notices::run(rest),
        [stage, rest @ ..] if stage == "coverage" => xtask::coverage::command::run(rest),
        [stage, rest @ ..] if stage == "coverage-diff" => xtask::coverage_diff::command::run(rest),
        [stage, rest @ ..] if stage == "coverage-qualify" => {
            xtask::coverage_qualifier::command::run(rest)
        }
        [stage, rest @ ..] if stage == "coverage-produce" => {
            xtask::coverage_qualifier::produce_command::run(rest)
        }
        [stage, rest @ ..] if stage == "test-counts" => xtask::gate::counts::run(rest),
        [stage, rest @ ..] if stage == "perf-gate" => xtask::perf_gate::command::run(rest),
        _ => {
            eprintln!("{USAGE}");
            2
        }
    };
    std::process::exit(code);
}
