//! `cargo xtask <stage>`. Exit codes: 0 the stage passed, 1 it failed, 2 usage error.

#![forbid(unsafe_code)]

const USAGE: &str = "usage: cargo xtask <feature-policy|wire-contract>";

fn main() {
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let passed = match args.as_slice() {
        [stage] if stage == "feature-policy" => xtask::feature_policy::run(),
        [stage] if stage == "wire-contract" => xtask::wire_contract::run(),
        _ => {
            eprintln!("{USAGE}");
            std::process::exit(2);
        }
    };
    std::process::exit(if passed { 0 } else { 1 });
}
