//! The `grax-server` binary: captures the process inputs for `grax_server::run_host`.

#![forbid(unsafe_code)]

fn main() {
    #[cfg(unix)]
    {
        // The engine keeps every table file of the database open.
        grax_storage::raise_open_file_limit();
        // The host parses statements on the thread that calls it, so that thread is one of our
        // own with a known stack.
        let host = std::thread::Builder::new()
            .name("grax-main".to_owned())
            .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
            .spawn(|| {
                let input = grax_server::HostInput::new(
                    std::env::args_os().skip(1).collect(),
                    std::env::vars_os().collect(),
                    std::env::current_dir().ok(),
                    Box::new(std::io::stdout()),
                    Box::new(std::io::stderr()),
                )
                .with_signals()
                .with_exit_watchdog();
                let run = grax_server::run_host(input);
                // `run` is still held, so what it retained is not closed by a drop on the way out.
                let code = i32::from(run.exit_class().code());
                if holds_database(run.close_status()) {
                    // An ordinary exit runs the exit handlers, and the storage engine's waits for its
                    // threads, one of which may be stuck. Every line that will be written is written.
                    signal_hook::low_level::exit(code);
                }
                std::process::exit(code);
            })
            .expect("spawn the host's thread");
        // Reached only by a panic that got past the host, as one out of `main` would.
        let Err(panic) = host.join();
        std::panic::resume_unwind(panic);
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

/// Whether the run ended with a database it did not release.
#[cfg(unix)]
fn holds_database(close: Option<grax_server::ReleaseStatus>) -> bool {
    use grax_server::ReleaseStatus;
    close.is_some_and(|status| !matches!(status, ReleaseStatus::Released { .. }))
}

#[cfg(all(test, unix))]
mod tests {
    use grax_server::ReleaseStatus;

    use super::holds_database;

    #[test]
    fn only_a_database_that_was_not_released_is_held() {
        assert!(!holds_database(None));
        for overran in [false, true] {
            assert!(!holds_database(Some(ReleaseStatus::Released { overran })));
        }
        assert!(holds_database(Some(ReleaseStatus::Refused)));
        assert!(holds_database(Some(ReleaseStatus::NotCompleted)));
    }
}
