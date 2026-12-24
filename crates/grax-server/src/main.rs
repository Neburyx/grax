//! The `grax-server` binary: captures the process inputs for `grax_server::run_host`.

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    let input = grax_server::HostInput::new(
        std::env::args_os().skip(1).collect(),
        std::env::vars_os().collect(),
        std::env::current_dir().ok(),
        Box::new(std::io::stdout()),
        Box::new(std::io::stderr()),
    );
    ExitCode::from(grax_server::run_host(input).exit_class().code())
}
