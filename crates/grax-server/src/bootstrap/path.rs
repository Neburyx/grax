use std::fmt;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

/// Caller-captured context used to resolve a relative bootstrap database path.
#[derive(Clone, Eq, PartialEq)]
pub struct DatabasePathContext {
    kind: DatabasePathContextKind,
}

#[derive(Clone, Eq, PartialEq)]
enum DatabasePathContextKind {
    SelectedFile(PathBuf),
    InvocationDirectory(PathBuf),
}

impl DatabasePathContext {
    /// Use one selected configuration file as the relative-path context.
    pub fn selected_file(path: impl Into<PathBuf>) -> Self {
        Self {
            kind: DatabasePathContextKind::SelectedFile(path.into()),
        }
    }

    /// Use the caller-captured invocation directory when no file was selected.
    pub fn invocation_directory(path: impl Into<PathBuf>) -> Self {
        Self {
            kind: DatabasePathContextKind::InvocationDirectory(path.into()),
        }
    }
}

impl fmt::Debug for DatabasePathContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            DatabasePathContextKind::SelectedFile(_) => f.write_str("SelectedFile(<redacted>)"),
            DatabasePathContextKind::InvocationDirectory(_) => {
                f.write_str("InvocationDirectory(<redacted>)")
            }
        }
    }
}

/// A database open-or-create target whose existing parent has been canonicalized and checked.
#[derive(Clone, Eq, PartialEq)]
pub struct ValidatedDatabasePath {
    target: PathBuf,
}

impl ValidatedDatabasePath {
    /// Return the checked target for the later guarded database consumer.
    pub fn as_path(&self) -> &Path {
        &self.target
    }
}

impl fmt::Debug for ValidatedDatabasePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ValidatedDatabasePath(<redacted>)")
    }
}

/// Why a configured database path could not become a checked open-or-create target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatabasePathError {
    /// The configured path has no ordinary final database component.
    InvalidTarget,
    /// The caller-supplied relative resolution base is invalid or unavailable.
    InvalidResolutionBase,
    /// The configured target's parent is missing, inaccessible, or not a directory.
    InvalidParent,
    /// Relative traversal or a symlink resolved outside the contextual base.
    RelativeEscape,
    /// An existing final symlink could not be resolved safely.
    InvalidExistingTarget,
}

impl fmt::Display for DatabasePathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidTarget => "invalid database target",
            Self::InvalidResolutionBase => "invalid database resolution base",
            Self::InvalidParent => "invalid database parent",
            Self::RelativeEscape => "relative database path escapes its resolution base",
            Self::InvalidExistingTarget => "invalid existing database target",
        };
        f.write_str(message)
    }
}

impl std::error::Error for DatabasePathError {}

/// A refused database path and, when there is one, the target that may be examined further.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct DatabasePathRefusal {
    pub(crate) error: DatabasePathError,
    /// Present only for an existing target that was resolved, and contained when the path was
    /// relative, and then refused for its kind or access.
    pub(crate) target: Option<PathBuf>,
}

impl From<DatabasePathError> for DatabasePathRefusal {
    fn from(error: DatabasePathError) -> Self {
        Self {
            error,
            target: None,
        }
    }
}

/// Validate and canonicalize a database open-or-create target without opening it.
///
/// The returned path is the canonical existing parent joined to the configured final component.
/// A missing final component is valid. For relative inputs, the canonical parent and any existing
/// final symlink target must remain inside the caller-supplied contextual base. Absolute inputs are
/// intentionally not confined by that base.
///
/// This portable check cannot prevent another process from replacing a parent or final entry after
/// validation and before the later open. Consumers must use this exact checked target; eliminating
/// that TOCTOU window would require an OS-specific handle-relative open contract outside V2.
pub fn validate_database_path(
    configured: &Path,
    context: &DatabasePathContext,
) -> Result<ValidatedDatabasePath, DatabasePathError> {
    classify_database_path(configured, context).map_err(|refusal| refusal.error)
}

/// [`validate_database_path`], keeping the refused target where there is one.
pub(crate) fn classify_database_path(
    configured: &Path,
    context: &DatabasePathContext,
) -> Result<ValidatedDatabasePath, DatabasePathRefusal> {
    let final_component = match configured.components().next_back() {
        Some(Component::Normal(component)) => component,
        _ => return Err(DatabasePathError::InvalidTarget.into()),
    };
    let configured_parent = configured.parent().unwrap_or_else(|| Path::new(""));

    let (candidate_parent, relative_base) = if configured.is_absolute() {
        (configured_parent.to_path_buf(), None)
    } else {
        let base = canonical_resolution_base(context)?;
        (base.join(configured_parent), Some(base))
    };

    let canonical_parent =
        fs::canonicalize(candidate_parent).map_err(|_| DatabasePathError::InvalidParent)?;
    if !fs::metadata(&canonical_parent)
        .map_err(|_| DatabasePathError::InvalidParent)?
        .is_dir()
    {
        return Err(DatabasePathError::InvalidParent.into());
    }
    if relative_base
        .as_ref()
        .is_some_and(|base| !canonical_parent.starts_with(base))
    {
        return Err(DatabasePathError::RelativeEscape.into());
    }
    require_parent_access(&canonical_parent, false)?;

    let target = canonical_parent.join(final_component);
    match fs::symlink_metadata(&target) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            let canonical_target =
                fs::canonicalize(&target).map_err(|_| DatabasePathError::InvalidExistingTarget)?;
            if relative_base
                .as_ref()
                .is_some_and(|base| !canonical_target.starts_with(base))
            {
                return Err(DatabasePathError::RelativeEscape.into());
            }
            validate_existing_target(&canonical_target)?;
        }
        Ok(_) => {
            validate_existing_target(&target)?;
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            require_parent_access(&canonical_parent, true)?;
        }
        Err(_) => return Err(DatabasePathError::InvalidExistingTarget.into()),
    }

    Ok(ValidatedDatabasePath { target })
}

/// The configured backup root in resolved form, if it names a directory that is not a symlink
/// and is neither the database directory nor inside it. A relative root is resolved as a relative
/// database path is, and must stay inside the same base.
pub(super) fn resolve_backup_root(
    configured: &Path,
    context: &DatabasePathContext,
    database: &Path,
) -> Option<PathBuf> {
    if configured.as_os_str().is_empty() {
        return None;
    }
    let base = if configured.is_absolute() {
        None
    } else {
        Some(canonical_resolution_base(context).ok()?)
    };
    // Rebuilt from its components, which drops a trailing separator or `.`: either would make the
    // look at the final entry follow a symlink.
    let entry: PathBuf = configured.components().collect();
    let entry = base
        .as_ref()
        .map_or_else(|| entry.clone(), |base| base.join(&entry));
    // Of the entry itself, so a symlink is not a directory here.
    if !fs::symlink_metadata(&entry).ok()?.is_dir() {
        return None;
    }
    // Storage refuses a backup whose destination crosses any symlink, so none is kept.
    let root = fs::canonicalize(&entry).ok()?;
    let escapes = base.is_some_and(|base| !root.starts_with(base));
    (!escapes && !may_be_within(&root, database)).then_some(root)
}

/// Whether `path`, which is canonical, may be the directory at `directory` or lie under it. A
/// directory that does not exist holds nothing; any other failure to examine either side counts as
/// inside, so that the root is refused.
#[cfg(unix)]
pub(crate) fn may_be_within(path: &Path, directory: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    // Compared as files and not by name: a file system may take two spellings for one directory,
    // and the database path may itself be a symlink.
    let identity = |path: &Path| fs::metadata(path).map(|found| (found.dev(), found.ino()));
    let directory = match identity(directory) {
        Ok(directory) => directory,
        Err(error) => return error.kind() != ErrorKind::NotFound,
    };
    path.ancestors()
        .any(|ancestor| identity(ancestor).map_or(true, |ancestor| ancestor == directory))
}

#[cfg(not(unix))]
fn may_be_within(path: &Path, directory: &Path) -> bool {
    match fs::canonicalize(directory) {
        Ok(directory) => path.starts_with(directory),
        Err(error) => error.kind() != ErrorKind::NotFound,
    }
}

fn validate_existing_target(target: &Path) -> Result<(), DatabasePathRefusal> {
    validate_existing_target_with(
        target,
        grax_storage::selected_database_accepts_existing_target_kind,
    )
}

fn validate_existing_target_with(
    target: &Path,
    accepts_kind: impl FnOnce(grax_storage::DatabaseTargetKind) -> bool,
) -> Result<(), DatabasePathRefusal> {
    let metadata = fs::metadata(target).map_err(|_| DatabasePathError::InvalidExistingTarget)?;
    let kind = if metadata.is_file() {
        grax_storage::DatabaseTargetKind::File
    } else if metadata.is_dir() {
        grax_storage::DatabaseTargetKind::Directory
    } else {
        grax_storage::DatabaseTargetKind::Other
    };
    if !accepts_kind(kind) || !target_is_read_write_accessible(target, &metadata) {
        return Err(DatabasePathRefusal {
            error: DatabasePathError::InvalidExistingTarget,
            target: Some(target.to_path_buf()),
        });
    }
    Ok(())
}

fn require_parent_access(path: &Path, creation: bool) -> Result<(), DatabasePathError> {
    #[cfg(unix)]
    {
        use rustix::fs::{accessat, Access, AtFlags, CWD};

        let access = if creation {
            Access::EXEC_OK | Access::WRITE_OK
        } else {
            Access::EXEC_OK
        };
        if accessat(CWD, path, access, AtFlags::EACCESS).is_ok() {
            Ok(())
        } else {
            Err(DatabasePathError::InvalidParent)
        }
    }
    #[cfg(not(unix))]
    {
        let metadata = fs::metadata(path).map_err(|_| DatabasePathError::InvalidParent)?;
        if !creation || !metadata.permissions().readonly() {
            Ok(())
        } else {
            Err(DatabasePathError::InvalidParent)
        }
    }
}

fn target_is_read_write_accessible(target: &Path, metadata: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use rustix::fs::{accessat, Access, AtFlags, CWD};

        let mut access = Access::READ_OK | Access::WRITE_OK;
        // The files of a directory database can only be reached through its search permission.
        if metadata.is_dir() {
            access |= Access::EXEC_OK;
        }
        accessat(CWD, target, access, AtFlags::EACCESS).is_ok()
    }
    #[cfg(not(unix))]
    {
        // Windows gives the read-only attribute no meaning on a directory, so for a directory
        // database this says nothing about whether it can be used.
        !metadata.permissions().readonly()
    }
}

fn canonical_resolution_base(context: &DatabasePathContext) -> Result<PathBuf, DatabasePathError> {
    let base = match &context.kind {
        DatabasePathContextKind::SelectedFile(path) => {
            if !path.is_absolute() {
                return Err(DatabasePathError::InvalidResolutionBase);
            }
            let parent = path
                .parent()
                .ok_or(DatabasePathError::InvalidResolutionBase)?;
            fs::canonicalize(parent).map_err(|_| DatabasePathError::InvalidResolutionBase)?
        }
        DatabasePathContextKind::InvocationDirectory(path) => {
            if !path.is_absolute() {
                return Err(DatabasePathError::InvalidResolutionBase);
            }
            fs::canonicalize(path).map_err(|_| DatabasePathError::InvalidResolutionBase)?
        }
    };
    if !fs::metadata(&base)
        .map_err(|_| DatabasePathError::InvalidResolutionBase)?
        .is_dir()
    {
        return Err(DatabasePathError::InvalidResolutionBase);
    }
    Ok(base)
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File, OpenOptions};
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use super::*;

    static FIXTURE_ID: AtomicU64 = AtomicU64::new(0);

    struct Fixture {
        root: PathBuf,
        cleanup: TemporaryCleanupAuthority,
    }

    impl Fixture {
        fn new(label: &str) -> Self {
            let id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("s3a-f-path-{id}-{label}")).unwrap(),
            );
            let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
            fs::create_dir_all(&root).unwrap();
            Self { root, cleanup }
        }

        fn mkdir(&self, relative: &str) -> PathBuf {
            let path = self.root.join(relative);
            fs::create_dir_all(&path).unwrap();
            path
        }

        fn file(&self, relative: &str) -> PathBuf {
            let path = self.root.join(relative);
            File::create(&path).unwrap();
            path
        }

        /// A stand-in for an existing database, in the shape this engine stores one.
        #[cfg(unix)]
        fn database(&self, relative: &str) -> PathBuf {
            {
                let path = self.mkdir(relative);
                set_mode(&path, 0o700);
                path
            }
        }

        /// The shape this engine does not store a database in.
        fn wrong_kind(&self, relative: &str) -> PathBuf {
            {
                self.file(relative)
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
            let _ = self.cleanup.checked_cleanup();
        }
    }

    #[derive(Default)]
    struct OpenProbePair {
        database: AtomicUsize,
        listener: AtomicUsize,
    }

    impl OpenProbePair {
        fn open_database(&self) {
            self.database.fetch_add(1, Ordering::Relaxed);
        }

        fn open_listener(&self) {
            self.listener.fetch_add(1, Ordering::Relaxed);
        }

        fn assert_untouched(&self) {
            assert_eq!(self.database.load(Ordering::Relaxed), 0);
            assert_eq!(self.listener.load(Ordering::Relaxed), 0);
        }
    }

    fn assert_failure_without_open(
        configured: &Path,
        context: &DatabasePathContext,
        expected: DatabasePathError,
    ) {
        let probes = OpenProbePair::default();
        assert_eq!(
            guarded_consumers(configured, context, &probes),
            Err(expected)
        );
        probes.assert_untouched();
    }

    fn guarded_consumers(
        configured: &Path,
        context: &DatabasePathContext,
        probes: &OpenProbePair,
    ) -> Result<ValidatedDatabasePath, DatabasePathError> {
        let validated = validate_database_path(configured, context)?;
        probes.open_database();
        probes.open_listener();
        Ok(validated)
    }

    #[cfg(unix)]
    fn can_create_file(parent: &Path) -> bool {
        let probe = parent.join("access-probe");
        match OpenOptions::new().write(true).create_new(true).open(&probe) {
            Ok(_) => {
                fs::remove_file(probe).unwrap();
                true
            }
            Err(_) => false,
        }
    }

    /// Whether this process can really read and write the database at `path`.
    #[cfg(unix)]
    fn can_open_read_write(path: &Path) -> bool {
        {
            fs::read_dir(path).is_ok() && can_create_file(path)
        }
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn selected_file_and_invocation_contexts_resolve_missing_final_targets() {
        let fixture = Fixture::new("contexts");
        let selected_dir = fixture.mkdir("selected/data");
        let selected_file = fixture.file("selected/grax.toml");
        let invocation_dir = fixture.mkdir("invocation/data");

        let selected = validate_database_path(
            Path::new("data/selected.db"),
            &DatabasePathContext::selected_file(selected_file),
        )
        .unwrap();
        let invoked = validate_database_path(
            Path::new("data/invoked.db"),
            &DatabasePathContext::invocation_directory(fixture.root.join("invocation")),
        )
        .unwrap();

        assert_eq!(
            selected.as_path(),
            fs::canonicalize(selected_dir).unwrap().join("selected.db")
        );
        assert_eq!(
            invoked.as_path(),
            fs::canonicalize(invocation_dir).unwrap().join("invoked.db")
        );
        assert!(!selected.as_path().exists());
        assert!(!invoked.as_path().exists());

        let probes = OpenProbePair::default();
        guarded_consumers(
            Path::new("data/control.db"),
            &DatabasePathContext::invocation_directory(fixture.root.join("invocation")),
            &probes,
        )
        .unwrap();
        assert_eq!(probes.database.load(Ordering::Relaxed), 1);
        assert_eq!(probes.listener.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn selected_file_identity_anchors_to_its_parent_without_rechecking_the_file() {
        let fixture = Fixture::new("captured-selected-file");
        let selected_dir = fixture.mkdir("selected/data");
        let selected_file = fixture.file("selected/grax.toml");
        fs::remove_file(&selected_file).unwrap();

        let validated = validate_database_path(
            Path::new("data/captured.db"),
            &DatabasePathContext::selected_file(&selected_file),
        )
        .unwrap();
        assert_eq!(
            validated.as_path(),
            fs::canonicalize(selected_dir).unwrap().join("captured.db")
        );

        assert_failure_without_open(
            Path::new("target.db"),
            &DatabasePathContext::selected_file(fixture.root.join("missing/grax.toml")),
            DatabasePathError::InvalidResolutionBase,
        );
        let parent_file = fixture.file("parent-file");
        assert_failure_without_open(
            Path::new("target.db"),
            &DatabasePathContext::selected_file(parent_file.join("grax.toml")),
            DatabasePathError::InvalidResolutionBase,
        );
    }

    #[cfg(unix)]
    #[test]
    fn traversal_and_parent_symlinks_are_confined_to_the_relative_base() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::new("parent-containment");
        let base = fixture.mkdir("base");
        fixture.mkdir("base/inside/deep");
        let outside = fixture.mkdir("outside");
        symlink(base.join("inside"), base.join("inside-link")).unwrap();
        symlink(&outside, base.join("outside-link")).unwrap();
        let context = DatabasePathContext::invocation_directory(&base);
        let canonical_base = fs::canonicalize(&base).unwrap();

        let traversal =
            validate_database_path(Path::new("inside/deep/../ok.db"), &context).unwrap();
        assert_eq!(traversal.as_path(), canonical_base.join("inside/ok.db"));
        let linked = validate_database_path(Path::new("inside-link/linked.db"), &context).unwrap();
        assert_eq!(linked.as_path(), canonical_base.join("inside/linked.db"));

        assert_failure_without_open(
            Path::new("../outside/escape.db"),
            &context,
            DatabasePathError::RelativeEscape,
        );
        assert_failure_without_open(
            Path::new("outside-link/escape.db"),
            &context,
            DatabasePathError::RelativeEscape,
        );
    }

    #[cfg(unix)]
    #[test]
    fn existing_final_symlinks_obey_the_same_relative_containment() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::new("final-symlink");
        let base = fixture.mkdir("base");
        let inside = fixture.database("base/inside.db");
        let outside = fixture.database("outside.db");
        symlink(&inside, base.join("inside-link.db")).unwrap();
        symlink(&outside, base.join("outside-link.db")).unwrap();
        let context = DatabasePathContext::invocation_directory(&base);

        let accepted = validate_database_path(Path::new("inside-link.db"), &context).unwrap();
        assert_eq!(
            accepted.as_path(),
            fs::canonicalize(&base).unwrap().join("inside-link.db")
        );
        assert_failure_without_open(
            Path::new("outside-link.db"),
            &context,
            DatabasePathError::RelativeEscape,
        );
    }

    #[test]
    fn absolute_target_skips_only_contextual_confinement() {
        let fixture = Fixture::new("absolute");
        let absolute_parent = fixture.mkdir("absolute-parent");
        let unrelated = DatabasePathContext::invocation_directory(
            fixture.root.join("missing-context-is-ignored"),
        );
        let target = absolute_parent.join("absolute.db");

        let validated = validate_database_path(&target, &unrelated).unwrap();
        assert_eq!(
            validated.as_path(),
            fs::canonicalize(absolute_parent)
                .unwrap()
                .join("absolute.db")
        );

        assert_failure_without_open(
            &fixture.root.join("missing-parent/target.db"),
            &unrelated,
            DatabasePathError::InvalidParent,
        );
        let parent_file = fixture.file("absolute-parent-file");
        assert_failure_without_open(
            &parent_file.join("target.db"),
            &unrelated,
            DatabasePathError::InvalidParent,
        );
    }

    #[test]
    fn malformed_bases_parents_and_targets_fail_with_redacted_errors() {
        let fixture = Fixture::new("errors");
        let base = fixture.mkdir("base");
        let not_directory = fixture.file("base/not-directory");
        let sentinel = "s3a-f-sensitive-path";

        let cases = [
            (
                PathBuf::from("missing/target.db"),
                DatabasePathContext::invocation_directory(&base),
                DatabasePathError::InvalidParent,
            ),
            (
                PathBuf::from("not-directory/target.db"),
                DatabasePathContext::invocation_directory(&base),
                DatabasePathError::InvalidParent,
            ),
            (
                PathBuf::from("target.db"),
                DatabasePathContext::invocation_directory(
                    fixture.root.join(format!("missing-{sentinel}")),
                ),
                DatabasePathError::InvalidResolutionBase,
            ),
            (
                PathBuf::from("target.db"),
                DatabasePathContext::invocation_directory(&not_directory),
                DatabasePathError::InvalidResolutionBase,
            ),
            (
                PathBuf::from("."),
                DatabasePathContext::invocation_directory(&base),
                DatabasePathError::InvalidTarget,
            ),
        ];

        assert!(not_directory.is_file());
        for (configured, context, expected) in cases {
            assert_failure_without_open(&configured, &context, expected);
            let display = expected.to_string();
            let debug = format!("{expected:?}");
            assert!(!display.contains(sentinel));
            assert!(!debug.contains(sentinel));
            assert!(std::error::Error::source(&expected).is_none());
        }
        assert!(
            !format!("{:?}", DatabasePathContext::invocation_directory(&base))
                .contains(base.to_string_lossy().as_ref())
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_or_create_permissions_distinguish_existing_targets_and_permission_classes() {
        const OWNER_ONLY: u32 = 0o700;

        let fixture = Fixture::new("permissions");
        let context = DatabasePathContext::invocation_directory(&fixture.root);

        let existing_parent = fixture.mkdir("existing-parent");
        let existing = fixture.database("existing-parent/database.db");
        set_mode(&existing_parent, 0o500);
        set_mode(&existing, OWNER_ONLY);
        validate_database_path(Path::new("existing-parent/database.db"), &context).unwrap();
        set_mode(&existing_parent, 0o700);

        let mismatched_parent = fixture.mkdir("mismatched-parent");
        set_mode(&mismatched_parent, 0o003);
        let creation_allowed = can_create_file(&mismatched_parent);
        assert_eq!(
            require_parent_access(&mismatched_parent, true).is_ok(),
            creation_allowed
        );
        if creation_allowed {
            validate_database_path(Path::new("mismatched-parent/database.db"), &context).unwrap();
        } else {
            assert_failure_without_open(
                Path::new("mismatched-parent/database.db"),
                &context,
                DatabasePathError::InvalidParent,
            );
        }
        set_mode(&mismatched_parent, 0o700);

        let mismatched_target = fixture.database("mismatched-target.db");
        set_mode(&mismatched_target, 0o006);
        let read_write_allowed = can_open_read_write(&mismatched_target);
        assert_eq!(
            target_is_read_write_accessible(
                &mismatched_target,
                &fs::metadata(&mismatched_target).unwrap()
            ),
            read_write_allowed
        );
        if read_write_allowed {
            validate_database_path(Path::new("mismatched-target.db"), &context).unwrap();
        } else {
            assert_failure_without_open(
                Path::new("mismatched-target.db"),
                &context,
                DatabasePathError::InvalidExistingTarget,
            );
        }
        // With its access back the same target is accepted, so the refusal was not about its shape.
        set_mode(&mismatched_target, OWNER_ONLY);
        validate_database_path(Path::new("mismatched-target.db"), &context).unwrap();

        // A directory database that can be listed but not searched cannot be opened.
        {
            let unsearchable = fixture.database("unsearchable.db");
            set_mode(&unsearchable, 0o600);
            let usable = can_open_read_write(&unsearchable);
            assert_eq!(
                target_is_read_write_accessible(
                    &unsearchable,
                    &fs::metadata(&unsearchable).unwrap()
                ),
                usable
            );
            if usable {
                validate_database_path(Path::new("unsearchable.db"), &context).unwrap();
            } else {
                assert_failure_without_open(
                    Path::new("unsearchable.db"),
                    &context,
                    DatabasePathError::InvalidExistingTarget,
                );
            }
            set_mode(&unsearchable, 0o700);
            validate_database_path(Path::new("unsearchable.db"), &context).unwrap();
        }
    }

    #[test]
    fn selected_kind_probe_can_admit_the_other_kind_without_rewriting_context_policy() {
        const OTHER_KIND: grax_storage::DatabaseTargetKind = grax_storage::DatabaseTargetKind::File;

        let fixture = Fixture::new("selected-other-shape");
        let target = fixture.wrong_kind("other-shape.db");

        validate_existing_target_with(&target, |kind| kind == OTHER_KIND).unwrap();
        assert_eq!(
            validate_existing_target(&target),
            Err(DatabasePathRefusal {
                error: DatabasePathError::InvalidExistingTarget,
                target: Some(target.clone()),
            })
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_a_resolved_and_contained_target_is_carried_for_probing() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::new("carried-target");
        let base = fixture.mkdir("base");
        let outside = fixture.file("outside.db");
        let wrong = fixture.wrong_kind("base/wrong.db");
        symlink("../outside.db", base.join("out")).unwrap();
        symlink("absent", base.join("dangling")).unwrap();
        symlink("loop", base.join("loop")).unwrap();
        let context = DatabasePathContext::invocation_directory(&base);
        let refusal = |path: &str| classify_database_path(Path::new(path), &context).unwrap_err();

        use DatabasePathError::{InvalidExistingTarget, InvalidParent, RelativeEscape};
        let long = "n".repeat(300);
        for (path, error) in [
            ("absent/db", InvalidParent),
            ("wrong.db/db", InvalidParent),
            ("../outside.db", RelativeEscape),
            ("out", RelativeEscape),
            ("dangling", InvalidExistingTarget),
            ("loop", InvalidExistingTarget),
            (long.as_str(), InvalidExistingTarget),
        ] {
            let refused = refusal(path);
            assert_eq!(refused.error, error, "{path}");
            assert!(refused.target.is_none(), "{path}: {:?}", refused.target);
        }
        assert!(outside.is_file(), "the escaped target exists");
        // The control: a target that was resolved is carried.
        assert_eq!(
            refusal("wrong.db").target,
            Some(fs::canonicalize(wrong).unwrap())
        );
    }

    #[cfg(unix)]
    #[test]
    fn selected_engine_kind_probe_rejects_fifo_as_other() {
        use std::os::unix::fs::FileTypeExt;
        use std::process::Command;

        let fixture = Fixture::new("selected-other-kind");
        let fifo = fixture.root.join("special.db");
        assert!(Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());

        assert_eq!(
            validate_existing_target_with(&fifo, |kind| {
                assert_eq!(kind, grax_storage::DatabaseTargetKind::Other);
                grax_storage::selected_database_accepts_existing_target_kind(kind)
            }),
            Err(DatabasePathRefusal {
                error: DatabasePathError::InvalidExistingTarget,
                target: Some(fifo.clone()),
            })
        );
        assert_eq!(
            validate_database_path(
                Path::new("special.db"),
                &DatabasePathContext::invocation_directory(&fixture.root)
            ),
            Err(DatabasePathError::InvalidExistingTarget)
        );
    }
}
