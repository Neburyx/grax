//! The host entry point behind the `grax-server` binary: captured process inputs in, redacted
//! diagnostic lines and an exit class out.

mod args;

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use grax_storage::EngineIdentity;

use crate::bootstrap::{
    resolve_and_validate_bootstrap, BootstrapOverride, BootstrapResolutionContext,
    BootstrapValidationError, BootstrapValueSource, ValidatedBootstrapPlan,
};

/// Everything the host takes from its process, captured by the caller.
pub struct HostInput {
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    invocation_directory: Option<PathBuf>,
    output: Box<dyn Write + Send>,
    error: Box<dyn Write + Send>,
}

impl HostInput {
    /// Gather the captured inputs. `arguments` excludes the program name. Relative paths are
    /// resolved against `invocation_directory`, never against the process's working directory.
    pub fn new(
        arguments: Vec<OsString>,
        environment: Vec<(OsString, OsString)>,
        invocation_directory: Option<PathBuf>,
        output: Box<dyn Write + Send>,
        error: Box<dyn Write + Send>,
    ) -> Self {
        Self {
            arguments,
            environment,
            invocation_directory,
            output,
            error,
        }
    }
}

impl fmt::Debug for HostInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostInput(<redacted>)")
    }
}

/// Why a host run ended. Each class has a stable process exit number.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExitClass {
    /// Nothing failed.
    Clean,
    /// The arguments, environment, file or resolved configuration were refused.
    ConfigurationInvalid,
    /// The database could not be opened or created.
    StorageRefused,
    /// The service could not be started.
    ServiceRefused,
    /// A listener address could not be bound.
    ListenerBindFailure,
    /// A task of the host panicked.
    TaskPanicked,
    /// Shutdown ran to its end with a failed step.
    ShutdownStepFailed,
}

impl ExitClass {
    /// The process exit number.
    pub const fn code(self) -> u8 {
        match self {
            Self::Clean => 0,
            Self::ConfigurationInvalid => 2,
            Self::StorageRefused => 3,
            Self::ServiceRefused => 4,
            Self::ListenerBindFailure => 5,
            Self::TaskPanicked => 6,
            Self::ShutdownStepFailed => 7,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::ConfigurationInvalid => "configuration_invalid",
            Self::StorageRefused => "storage_refused",
            Self::ServiceRefused => "service_refused",
            Self::ListenerBindFailure => "listener_bind_failure",
            Self::TaskPanicked => "task_panicked",
            Self::ShutdownStepFailed => "shutdown_step_failed",
        }
    }
}

/// The result of one host run.
#[derive(Debug)]
pub struct HostRun {
    exit_class: ExitClass,
}

impl HostRun {
    /// Why the run ended.
    pub fn exit_class(&self) -> ExitClass {
        self.exit_class
    }
}

/// Read and validate the configuration and report it on the error stream. No database is opened and
/// no listener is bound.
pub fn run_host(input: HostInput) -> HostRun {
    let HostInput {
        arguments,
        environment,
        invocation_directory,
        output: _output,
        error,
    } = input;
    let mut diagnostics = Diagnostics {
        stream: error,
        engine: EngineIdentity::of_this_build().persisted_name(),
    };
    diagnostics.line(format_args!("event=starting"));

    let exit_class = match configure(arguments, environment, invocation_directory.as_deref()) {
        Ok(plan) => {
            report(&mut diagnostics, &plan);
            ExitClass::Clean
        }
        Err(refusal) => {
            let class = ExitClass::ConfigurationInvalid;
            diagnostics.line(format_args!(
                "event=failed exit={} detail={} {}",
                class.label(),
                refusal.detail,
                refusal.fields
            ));
            class
        }
    };
    HostRun { exit_class }
}

/// The diagnostic writer used before logging exists.
struct Diagnostics {
    stream: Box<dyn Write + Send>,
    engine: &'static str,
}

impl Diagnostics {
    fn line(&mut self, fields: fmt::Arguments<'_>) {
        let text = format!("engine_identity={} {fields}\n", self.engine);
        // The result is not acted on: there is nowhere else to report it.
        let _ = self
            .stream
            .write_all(text.as_bytes())
            .and_then(|()| self.stream.flush());
    }
}

/// A refused configuration, in bounded names only: no value, path or error text.
struct Refusal {
    detail: &'static str,
    fields: String,
}

impl Refusal {
    fn new(detail: &'static str, variant: impl fmt::Debug) -> Self {
        Self {
            detail,
            fields: format!("error={variant:?}"),
        }
    }

    fn with_key(mut self, key: Option<&'static str>) -> Self {
        if let Some(key) = key {
            self.fields = format!("{} key={key}", self.fields);
        }
        self
    }
}

fn configure(
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    invocation_directory: Option<&Path>,
) -> Result<ValidatedBootstrapPlan, Refusal> {
    let invocation =
        args::parse_arguments(arguments).map_err(|error| Refusal::new("arguments", error))?;
    let environment = args::read_environment(environment)
        .map_err(|error| Refusal::new("environment", error.kind).with_key(error.key))?;

    let selected = match invocation.config {
        Some(path) => {
            let path = invocation_directory.map_or_else(|| path.clone(), |base| base.join(&path));
            if !path.is_absolute() {
                return Err(Refusal::new(
                    "invocation_directory",
                    std::io::ErrorKind::NotFound,
                ));
            }
            let contents = fs::read_to_string(&path)
                .map_err(|error| Refusal::new("configuration_file", error.kind()))?;
            Some((path, contents))
        }
        None => None,
    };
    let context = match &selected {
        Some((path, contents)) => BootstrapResolutionContext::SelectedFile { contents, path },
        // Without a captured directory an absolute database path still works; a relative one is
        // refused by the path validator.
        None => BootstrapResolutionContext::InvocationDirectory(
            invocation_directory.unwrap_or_else(|| Path::new("")),
        ),
    };

    let environment: Vec<_> = environment
        .iter()
        .map(|(key, value)| BootstrapOverride::new(key, value))
        .collect();
    let command_line: Vec<_> = invocation
        .overrides
        .iter()
        .map(|(key, value)| BootstrapOverride::new(key, value))
        .collect();
    resolve_and_validate_bootstrap(context, &environment, &command_line).map_err(refused)
}

fn refused(error: BootstrapValidationError) -> Refusal {
    match error {
        BootstrapValidationError::SelectedFile(error) => {
            let key = error
                .extended_key()
                .map_or(error.key().label(), |key| key.label());
            Refusal::new("configuration_file", error.kind()).with_key(Some(key))
        }
        BootstrapValidationError::Override(error) => {
            let key = error
                .extended_key()
                .map(|key| key.label())
                .or_else(|| error.key().map(|key| key.label()));
            let mut refusal = Refusal::new("override", error.kind()).with_key(key);
            refusal.fields = format!("{} source={:?}", refusal.fields, error.source_class());
            refusal
        }
        BootstrapValidationError::DatabasePath(error) => Refusal::new("database_path", error),
        BootstrapValidationError::Listener(error) => Refusal::new("listener", error),
        BootstrapValidationError::Logging(error) => Refusal::new("logging", error),
        error @ BootstrapValidationError::DeadlinePolicy => Refusal::new("deadline_policy", error),
    }
}

/// One line per effective key with the layer that won, then the digest.
fn report(diagnostics: &mut Diagnostics, plan: &ValidatedBootstrapPlan) {
    let effective = plan.effective_config();
    for entry in effective.entries() {
        setting(diagnostics, entry.key().label(), entry.source());
    }
    for entry in effective.extended_entries() {
        setting(diagnostics, entry.key().label(), entry.source());
    }
    diagnostics.line(format_args!(
        "event=configuration schema=1 digest={}",
        effective.digest()
    ));
}

fn setting(diagnostics: &mut Diagnostics, key: &str, source: BootstrapValueSource) {
    let source = match source {
        BootstrapValueSource::CompiledDefault => "default",
        BootstrapValueSource::SelectedFile => "file",
        BootstrapValueSource::Environment => "environment",
        BootstrapValueSource::Cli => "command_line",
    };
    diagnostics.line(format_args!("event=setting key={key} source={source}"));
}
