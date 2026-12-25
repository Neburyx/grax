//! The `grax-server` binary: captures the process inputs for `grax_server::run_host`.

#![forbid(unsafe_code)]

fn main() {
    #[cfg(unix)]
    {
        let input = grax_server::HostInput::new(
            std::env::args_os().skip(1).collect(),
            std::env::vars_os().collect(),
            std::env::current_dir().ok(),
            Box::new(std::io::stdout()),
            Box::new(std::io::stderr()),
        )
        .with_signals();
        let run = grax_server::run_host(input);
        // `run` is still held, so what it retained is not closed by a drop on the way out.
        std::process::exit(i32::from(run.exit_class().code()));
    }
    #[cfg(not(unix))]
    {
        // Nothing could ask it to stop.
        let engine = grax_storage::EngineIdentity::of_this_build().persisted_name();
        eprintln!(
            "engine_identity={engine} event=failed exit=configuration_invalid \
             detail=unsupported_platform health=unknown"
        );
        std::process::exit(i32::from(
            grax_server::ExitClass::ConfigurationInvalid.code(),
        ));
    }
}
