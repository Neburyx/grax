//! The log file a configuration names: where it is, and its opening before the database is.

use std::io::Write;

use super::{Diagnostics, ExitClass, Failure};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::host_log::LostLines;
#[cfg(unix)]
use crate::log_file::{LogFileConfig, LogFileError};

/// The two ends of an opened log file.
pub(super) struct LogFile {
    /// For the log's writer thread.
    pub(super) writer: Box<dyn Write + Send>,
    /// For the lines the host writes itself.
    pub(super) required: Box<dyn Write + Send>,
    /// The lines the two could not write.
    pub(super) lost: LostLines,
}

#[cfg(unix)]
const DEFAULT_MAX_MIB: u64 = 64;
#[cfg(unix)]
const DEFAULT_FILES: u64 = 8;

fn refused(class: ExitClass, reason: &str) -> Failure {
    Failure {
        class,
        detail: "logging",
        fields: format!("reason={reason}"),
    }
}

/// The file of a log with destination `file`, opened, or `None` for a log to a stream. A relative
/// path is taken from `selected_folder` where the configuration file names it, and from the
/// directory the command was started in where the environment or the command line does.
pub(super) fn open(
    plan: &ValidatedBootstrapPlan,
    diagnostics: &Diagnostics,
) -> Result<Option<LogFile>, Failure> {
    let file = plan.log_file().file.as_deref();
    if file.is_some_and(|file| file.as_os_str().is_empty()) {
        return Err(refused(ExitClass::ConfigurationInvalid, "file_empty"));
    }
    if !plan.logs_to_file() {
        return Ok(None);
    }
    let Some(file) = file else {
        return Err(refused(ExitClass::ConfigurationInvalid, "file_missing"));
    };
    #[cfg(not(unix))]
    {
        let _ = (file, diagnostics);
        Err(refused(ExitClass::ConfigurationInvalid, "file_unsupported"))
    }
    #[cfg(unix)]
    {
        let path = file.to_path_buf();
        if !path.is_absolute() {
            return Err(Failure::new(
                "invocation_directory",
                std::io::ErrorKind::NotFound,
            ));
        }
        let settings = plan.log_file();
        let config = LogFileConfig {
            path,
            max_bytes: settings.max_mib.unwrap_or(DEFAULT_MAX_MIB) << 20,
            // The configuration holds it to 1000 at most.
            files: u32::try_from(settings.files.unwrap_or(DEFAULT_FILES)).unwrap_or(u32::MAX),
            database: plan.database_path().as_path().to_path_buf(),
        };
        let (stream, engine) = (diagnostics.stream.clone(), diagnostics.engine);
        let report = Box::new(move |fields: &str| {
            let text = format!("engine_identity={engine} {fields}\n");
            // A report that cannot be written is left.
            let _ = super::write_line(&stream, false, &text);
        });
        let (writer, required, lost) = crate::log_file::open(config, report).map_err(unusable)?;
        Ok(Some(LogFile {
            writer: Box::new(writer),
            required: Box::new(required),
            lost,
        }))
    }
}

#[cfg(unix)]
fn unusable(error: LogFileError) -> Failure {
    use std::io::ErrorKind;
    let invalid = ExitClass::ConfigurationInvalid;
    let service = ExitClass::ServiceRefused;
    match error {
        LogFileError::InDatabaseDirectory => refused(invalid, "file_in_database_directory"),
        LogFileError::NotARegularFile => refused(invalid, "file_not_regular"),
        LogFileError::TooFewFiles => refused(invalid, "too_few_files"),
        LogFileError::Io(ErrorKind::NotFound) => refused(invalid, "file_folder_missing"),
        LogFileError::InUse => refused(service, "file_in_use"),
        LogFileError::Io(kind) => {
            refused(service, "file_unusable").with_field("error", Some(&format!("{kind:?}")))
        }
    }
}
