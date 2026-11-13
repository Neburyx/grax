//! The Phase 5 Slice 21c baseline-keyed evidence sidecar (21c-S7, evolved to persist full
//! [`Observation`]s in 21c-S20).
//!
//! Persists a `Vec<harness::observation::Observation>` fragment to a JSON file keyed by the selected
//! Criterion baseline identity (`RunMode::NamedBaseline::baseline`, 21c-S4), merging it into whatever is
//! already on disk for that baseline: a hard-floor subject's observation is REPLACED by the newest
//! witness (each hard floor is evidenced at most once per bundle, matching 21c-S6's own duplicate-
//! subject rule, keyed on `observation.evidence.subject`); a canonical measurement's observation is
//! APPENDED (a `read_executor_scaling` curve legitimately accumulates many observations under one
//! subject, one per concurrency point WITHIN one benchmark process). [`reset_subject`] establishes an
//! explicit RUN BOUNDARY for accumulating subjects — a caller starting a genuinely new dedicated-host
//! run should call it first, so a previous, separate process's stale curve points are never silently
//! mixed into the new run. Reading a baseline with no existing sidecar file returns an EMPTY bundle
//! rather than an error — a fresh, non-existent artifact is expected, not a failure. Every observation's
//! embedded [`super::evidence::EvidenceRecord::schema_version`] is checked against
//! [`super::evidence::EvidenceSchemaVersion::CURRENT`] on read AND on write — the decode-time version
//! *rejection* 21c-S5 explicitly deferred to "the first story that actually reads bytes back from a
//! file," which 21c-S7 was. A loaded bundle is also re-validated via 21c-S6's
//! [`validate_evidence_bundle`] (over each observation's embedded evidence) AND via 21c-S3's
//! [`super::metadata::ReproducibilityMetadata::validate`] (over each observation's embedded metadata,
//! new in 21c-S20 — the sidecar's own persistence boundary is the first REAL place an `Observation`'s
//! metadata must actually be checked, not merely well-typed), so a hand-edited or stale-schema sidecar
//! file can never silently flow back into a trusted in-memory bundle. Every write goes through a sibling
//! temp file plus an atomic rename, so a crash/short-write mid-write can never leave the real sidecar
//! file itself truncated or corrupted — the previous valid bundle survives any failed write attempt. A
//! baseline identity is validated, via the platform-native `std::path::Path::components()` parser, as
//! exactly one plain (`Component::Normal`) path component before it is ever interpolated into a
//! filesystem path — correct on whichever platform actually runs it (e.g. a Windows drive prefix is
//! rejected there via `Component::Prefix`, not merely by a hard-coded `/`/`\` substring check). This
//! module neither evaluates performance nor decides a hard-floor disposition; it is a pure artifact I/O
//! boundary.

use super::evidence::{
    is_hard_floor_subject, validate_evidence_bundle, EvidenceRecord, EvidenceSchemaVersion,
    EvidenceSubject, EvidenceValidationError,
};
use super::metadata::MetadataError;
use super::observation::Observation;
use std::io;
use std::path::{Path, PathBuf};

/// Why a sidecar read/write failed. Unlike this module's purely-internal semantic error enums
/// (`MetadataError`, `EvidenceValidationError`, which need no `Display`/`std::error::Error` impl since
/// they carry no external message to preserve), `SinkError` WRAPS genuine external, message-bearing
/// errors (`std::io::Error`, `serde_json::Error`) — implementing the standard `std::error::Error` trait
/// (with `source()`) is the idiomatic way to preserve and surface those messages rather than discarding
/// them behind a bare `Debug` derive.
#[derive(Debug)]
pub(crate) enum SinkError {
    Io(io::Error),
    Json(serde_json::Error),
    Validation(EvidenceValidationError),
    /// An observation's embedded `ReproducibilityMetadata` failed `validate()` (21c-S20) — encountered
    /// while reading an existing sidecar file, or while writing an incoming fragment.
    MetadataValidation(MetadataError),
    /// A record's `schema_version` was not [`EvidenceSchemaVersion::CURRENT`] — encountered while
    /// reading an existing sidecar file, or while writing an incoming fragment stamped with a
    /// non-current version.
    UnsupportedSchemaVersion(EvidenceSchemaVersion),
    /// `baseline` is not a safe single path component (empty, `.`/`..`, or contains a path separator) —
    /// rejected before it is ever interpolated into a filesystem path.
    InvalidBaselineIdentity(String),
}

impl std::fmt::Display for SinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SinkError::Io(err) => write!(f, "sidecar I/O error: {err}"),
            SinkError::Json(err) => write!(f, "sidecar JSON decode error: {err}"),
            SinkError::Validation(err) => write!(f, "sidecar fragment failed validation: {err:?}"),
            SinkError::MetadataValidation(err) => {
                write!(f, "sidecar fragment's metadata failed validation: {err:?}")
            }
            SinkError::UnsupportedSchemaVersion(version) => write!(
                f,
                "sidecar record has unsupported schema version {version:?} (expected {:?})",
                EvidenceSchemaVersion::CURRENT
            ),
            SinkError::InvalidBaselineIdentity(baseline) => write!(
                f,
                "baseline identity {baseline:?} is not a safe single path component"
            ),
        }
    }
}

impl std::error::Error for SinkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SinkError::Io(err) => Some(err),
            SinkError::Json(err) => Some(err),
            SinkError::Validation(_)
            | SinkError::MetadataValidation(_)
            | SinkError::UnsupportedSchemaVersion(_)
            | SinkError::InvalidBaselineIdentity(_) => None,
        }
    }
}

impl From<io::Error> for SinkError {
    fn from(err: io::Error) -> Self {
        SinkError::Io(err)
    }
}

impl From<serde_json::Error> for SinkError {
    fn from(err: serde_json::Error) -> Self {
        SinkError::Json(err)
    }
}

impl From<EvidenceValidationError> for SinkError {
    fn from(err: EvidenceValidationError) -> Self {
        SinkError::Validation(err)
    }
}

impl From<MetadataError> for SinkError {
    fn from(err: MetadataError) -> Self {
        SinkError::MetadataValidation(err)
    }
}

/// Rejects a `baseline` that does not parse as EXACTLY one plain (`Component::Normal`) path component —
/// via `std::path::Path::components()`, the standard platform-NATIVE parser, rather than a hand-rolled
/// substring check. This rejects an empty string, `.`/`..`, any value containing a separator (multiple
/// components), AND a platform-specific root/prefix form the current platform's own parser recognizes
/// (e.g. a Windows drive prefix like `C:` parses as `Component::Prefix`, not `Normal`, on a Windows
/// target — `Path`'s parsing is inherently platform-native, so this check is correct on whichever
/// platform actually runs it, unlike a substring check hard-coded to only `/`/`\`). The extracted
/// component is also compared against the ORIGINAL full string, guarding against any silent
/// normalization (e.g. a dropped trailing separator) masking an otherwise-unsafe input. Called before
/// `baseline` is used to build any path, so an unsafe identity is rejected before it can escape
/// `base_dir` or produce a confusing nested-path I/O error.
fn validate_baseline_identity(baseline: &str) -> Result<(), SinkError> {
    let mut components = Path::new(baseline).components();
    let is_single_normal_component = matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(component)), None)
            if component == std::ffi::OsStr::new(baseline)
    );
    if is_single_normal_component {
        Ok(())
    } else {
        Err(SinkError::InvalidBaselineIdentity(baseline.to_owned()))
    }
}

/// Rejects any observation in `observations` whose embedded evidence's `schema_version` is not
/// [`EvidenceSchemaVersion::CURRENT`]. This is the decode-time version *rejection* 21c-S5 explicitly
/// deferred to "the first story that actually reads bytes back from a file" — applied uniformly to a
/// freshly-read sidecar AND to an incoming fragment about to be written, so a stale or future-schema
/// record can never enter a trusted in-memory bundle from either direction.
fn ensure_current_schema_version(observations: &[Observation]) -> Result<(), SinkError> {
    for observation in observations {
        if observation.evidence.schema_version != EvidenceSchemaVersion::CURRENT {
            return Err(SinkError::UnsupportedSchemaVersion(
                observation.evidence.schema_version,
            ));
        }
    }
    Ok(())
}

/// Validates every observation's embedded `ReproducibilityMetadata` (21c-S3's construct-then-validate
/// contract, 21c-S20) — the sidecar's own persistence boundary is the first REAL place an
/// `Observation`'s metadata must actually be checked, not merely well-typed, exactly like its embedded
/// evidence already is via [`ensure_valid_evidence_bundle`].
fn ensure_valid_metadata(observations: &[Observation]) -> Result<(), SinkError> {
    for observation in observations {
        observation.metadata.validate()?;
    }
    Ok(())
}

/// Extracts each observation's embedded evidence and re-uses 21c-S6's existing bundle-level
/// [`validate_evidence_bundle`] UNCHANGED (per-record semantic validation, plus the
/// duplicate-hard-floor-subject scan) — evidence validation itself is not reimplemented here.
fn ensure_valid_evidence_bundle(observations: &[Observation]) -> Result<(), SinkError> {
    let evidence: Vec<EvidenceRecord> = observations.iter().map(|o| o.evidence.clone()).collect();
    validate_evidence_bundle(&evidence)?;
    Ok(())
}

/// The sidecar file path for `baseline` under `base_dir` — `<base_dir>/<baseline>.json`.
fn sidecar_path(base_dir: &Path, baseline: &str) -> PathBuf {
    base_dir.join(format!("{baseline}.json"))
}

/// Writes `contents` to `path` via a sibling temp file plus an atomic rename, so a crash or short write
/// during the write itself can never leave `path` truncated or corrupted — `path` either still holds its
/// previous complete contents, or the new complete contents; never a partial mix of both. `rename` is
/// atomic on POSIX when the source and destination share a filesystem, which a sibling file in the same
/// directory always does.
fn atomic_write(path: &Path, contents: &[u8]) -> io::Result<()> {
    let file_name = path
        .file_name()
        .expect("sidecar_path always produces a path with a file name component");
    let tmp_file_name = format!(
        "{}.tmp-{}-{}",
        file_name.to_string_lossy(),
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the system clock is after the Unix epoch")
            .as_nanos()
    );
    let tmp_path = path.with_file_name(tmp_file_name);
    std::fs::write(&tmp_path, contents)?;
    std::fs::rename(&tmp_path, path)
}

/// Validates `observations` (schema version, embedded metadata, then embedded-evidence 21c-S6 semantic
/// validation), then persists them as the COMPLETE bundle for `baseline` under `base_dir` (creating
/// `base_dir` if needed) via [`atomic_write`]. The shared tail [`write_fragment`] and [`reset_subject`]
/// both funnel through.
fn write_all(
    base_dir: &Path,
    baseline: &str,
    observations: &[Observation],
) -> Result<(), SinkError> {
    ensure_current_schema_version(observations)?;
    ensure_valid_metadata(observations)?;
    ensure_valid_evidence_bundle(observations)?;
    std::fs::create_dir_all(base_dir)?;
    let json = serde_json::to_string_pretty(observations)?;
    atomic_write(&sidecar_path(base_dir, baseline), json.as_bytes())?;
    Ok(())
}

/// Reads the currently-persisted evidence bundle for `baseline` under `base_dir`. Returns an EMPTY
/// bundle (not an error) when no sidecar file exists yet for this baseline — a fresh baseline is
/// expected, not a failure. Rejects an observation whose embedded evidence carries an unsupported
/// [`EvidenceSchemaVersion`], whose embedded metadata fails [`super::metadata::
/// ReproducibilityMetadata::validate`], or a bundle that fails 21c-S6's [`validate_evidence_bundle`] —
/// a hand-edited or stale-schema sidecar file never silently becomes a trusted in-memory bundle.
pub(crate) fn read_bundle(base_dir: &Path, baseline: &str) -> Result<Vec<Observation>, SinkError> {
    validate_baseline_identity(baseline)?;
    let path = sidecar_path(base_dir, baseline);
    let contents = match std::fs::read_to_string(&path) {
        Ok(contents) => contents,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(SinkError::Io(err)),
    };
    let observations: Vec<Observation> = serde_json::from_str(&contents)?;
    ensure_current_schema_version(&observations)?;
    ensure_valid_metadata(&observations)?;
    ensure_valid_evidence_bundle(&observations)?;
    Ok(observations)
}

/// Validates `fragment` (schema version, embedded metadata, then embedded-evidence 21c-S6's
/// [`validate_evidence_bundle`]), merges it into the currently-persisted bundle for `baseline` under
/// `base_dir`, and writes the merged result back via [`write_all`]. A hard-floor subject already
/// present is REPLACED by `fragment`'s observation; a canonical-measurement subject is APPENDED — see
/// [`reset_subject`] for establishing a run boundary before a fresh accumulation begins. Validation runs
/// BEFORE any filesystem mutation, so a rejected fragment leaves an existing sidecar file (if any)
/// completely untouched.
pub(crate) fn write_fragment(
    base_dir: &Path,
    baseline: &str,
    fragment: &[Observation],
) -> Result<(), SinkError> {
    validate_baseline_identity(baseline)?;
    ensure_current_schema_version(fragment)?;
    ensure_valid_metadata(fragment)?;
    ensure_valid_evidence_bundle(fragment)?;

    let mut merged = read_bundle(base_dir, baseline)?;
    for incoming in fragment {
        if is_hard_floor_subject(incoming.evidence.subject) {
            merged.retain(|existing| existing.evidence.subject != incoming.evidence.subject);
        }
        merged.push(incoming.clone());
    }
    write_all(base_dir, baseline, &merged)
}

/// Removes every persisted observation for `subject` under `baseline` (a no-op, not an error, if none
/// exists). Establishes an explicit RUN BOUNDARY for a subject whose observations otherwise accumulate
/// across [`write_fragment`] calls (canonical measurements, whose curve points legitimately pile up
/// WITHIN one benchmark process) — a caller starting a genuinely NEW dedicated-host run should call
/// this first for each canonical-measurement subject it is about to (re-)populate, so a previous,
/// separate process's stale curve points are never silently mixed with the new run's.
pub(crate) fn reset_subject(
    base_dir: &Path,
    baseline: &str,
    subject: EvidenceSubject,
) -> Result<(), SinkError> {
    validate_baseline_identity(baseline)?;
    let mut existing = read_bundle(base_dir, baseline)?;
    existing.retain(|observation| observation.evidence.subject != subject);
    write_all(base_dir, baseline, &existing)
}
