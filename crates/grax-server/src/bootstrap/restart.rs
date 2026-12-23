use std::fmt;

use super::parser::EXTENDED_VALUE_KEYS;
use super::{
    BootstrapConfigKey, BootstrapExtendedKey, EffectiveBootstrapConfig, SCHEMA_V1_VALUE_KEYS,
};

/// A deterministic, entirely redacted restart-only comparison result.
#[derive(Clone, Eq, PartialEq)]
pub struct RestartRequiredDiff {
    changed_keys: Vec<BootstrapConfigKey>,
    extended_changes: Vec<BootstrapExtendedKey>,
}

impl RestartRequiredDiff {
    /// Whether at least one effective schema-v1 value changed.
    pub fn is_required(&self) -> bool {
        !self.changed_keys.is_empty() || !self.extended_changes.is_empty()
    }

    /// Changed original restart-only keys in canonical schema order. A change of an extended key
    /// is not listed here, so this can be empty while [`Self::is_required`] is true.
    pub fn changed_keys(&self) -> &[BootstrapConfigKey] {
        &self.changed_keys
    }

    /// Changed restart-only extended keys, in canonical order.
    pub fn extended_changes(&self) -> &[BootstrapExtendedKey] {
        &self.extended_changes
    }
}

impl fmt::Debug for RestartRequiredDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestartRequiredDiff")
            .field("changed_keys", &self.changed_keys)
            .field("extended_changes", &self.extended_changes)
            .finish()
    }
}

impl fmt::Display for RestartRequiredDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "restart_required={:?}", self.changed_keys)?;
        if !self.extended_changes.is_empty() {
            write!(f, " extended={:?}", self.extended_changes)?;
        }
        Ok(())
    }
}

/// Compare immutable effective configurations without applying or mutating either one.
pub fn compare_restart_required(
    active: &EffectiveBootstrapConfig,
    candidate: &EffectiveBootstrapConfig,
) -> RestartRequiredDiff {
    let changed_keys = SCHEMA_V1_VALUE_KEYS
        .into_iter()
        .filter(|key| active.identity.differs_at(&candidate.identity, *key))
        .collect();
    let extended_changes = EXTENDED_VALUE_KEYS
        .into_iter()
        .filter(|key| {
            active
                .identity
                .differs_at_extended(&candidate.identity, *key)
        })
        .collect();
    RestartRequiredDiff {
        changed_keys,
        extended_changes,
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use super::*;
    use crate::bootstrap::{
        resolve_and_validate_bootstrap, BootstrapOverride, BootstrapResolutionContext,
        BootstrapValueSource,
    };

    struct Fixture(PathBuf, TemporaryCleanupAuthority);

    impl Fixture {
        fn new() -> Self {
            static ID: AtomicUsize = AtomicUsize::new(0);
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!(
                    "s3af-restart-{}",
                    ID.fetch_add(1, Ordering::Relaxed)
                ))
                .unwrap(),
            );
            let path = cleanup.path().unwrap().parent().unwrap().join("fixture");
            fs::create_dir_all(&path).unwrap();
            Self(path, cleanup)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
            let _ = self.1.checked_cleanup();
        }
    }

    fn effective(
        root: &std::path::Path,
        overrides: &[BootstrapOverride<'_>],
    ) -> EffectiveBootstrapConfig {
        resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(root),
            &[],
            overrides,
        )
        .unwrap()
        .effective_config()
    }

    #[test]
    fn every_mutable_schema_v1_key_is_restart_only() {
        let fixture = Fixture::new();
        let active = effective(&fixture.0, &[]);
        let cases = [
            (
                "server.listen",
                "127.0.0.1:7475",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "database.path",
                "other.db",
                BootstrapConfigKey::DatabasePath,
            ),
            (
                "logging.filter",
                "grax_server=debug",
                BootstrapConfigKey::LoggingFilter,
            ),
            ("logging.format", "json", BootstrapConfigKey::LoggingFormat),
            (
                "logging.destination",
                "stdout",
                BootstrapConfigKey::LoggingDestination,
            ),
            (
                "query.default_deadline_ms",
                "31000",
                BootstrapConfigKey::QueryDefaultDeadlineMs,
            ),
            (
                "query.max_deadline_ms",
                "301000",
                BootstrapConfigKey::QueryMaxDeadlineMs,
            ),
        ];

        for (name, value, expected) in cases {
            let overrides = [BootstrapOverride::new(name, value)];
            let candidate = effective(&fixture.0, &overrides);
            let diff = compare_restart_required(&active, &candidate);
            assert!(diff.is_required());
            assert_eq!(diff.changed_keys(), &[expected], "wrong diff for {name}");
        }
    }

    #[test]
    fn multi_key_diff_is_unique_and_follows_schema_order_without_values() {
        let fixture = Fixture::new();
        let active = effective(&fixture.0, &[]);
        let overrides = [
            BootstrapOverride::new("query.max_deadline_ms", "301000"),
            BootstrapOverride::new("server.listen", "127.0.0.1:7475"),
            BootstrapOverride::new("logging.filter", "restart_diff_sentinel=debug"),
        ];
        let candidate = effective(&fixture.0, &overrides);
        let diff = compare_restart_required(&active, &candidate);
        assert_eq!(
            diff.changed_keys(),
            &[
                BootstrapConfigKey::ServerListen,
                BootstrapConfigKey::LoggingFilter,
                BootstrapConfigKey::QueryMaxDeadlineMs,
            ]
        );
        let rendered = format!("{diff:?} {diff}");
        assert!(!rendered.contains("restart_diff_sentinel"));
        assert!(!rendered.contains("127.0.0.1"));
        assert!(!rendered.contains("301000"));
    }

    #[test]
    fn comparison_is_pure_and_preserves_last_known_good() {
        let fixture = Fixture::new();
        let active = effective(&fixture.0, &[]);
        let before = active.clone();
        let overrides = [BootstrapOverride::new("logging.format", "json")];
        let candidate = effective(&fixture.0, &overrides);
        let candidate_before = candidate.clone();

        let _ = compare_restart_required(&active, &candidate);
        assert_eq!(active, before);
        assert_eq!(active.digest(), before.digest());
        assert_eq!(active.summary(), before.summary());
        assert_eq!(candidate, candidate_before);
    }

    #[test]
    fn source_only_change_does_not_require_restart() {
        let fixture = Fixture::new();
        let active = effective(&fixture.0, &[]);
        let overrides = [BootstrapOverride::new("logging.format", "compact")];
        let candidate = effective(&fixture.0, &overrides);
        assert_eq!(
            active
                .entries()
                .iter()
                .find(|entry| entry.key() == BootstrapConfigKey::LoggingFormat)
                .unwrap()
                .source(),
            BootstrapValueSource::CompiledDefault
        );
        assert_eq!(
            candidate
                .entries()
                .iter()
                .find(|entry| entry.key() == BootstrapConfigKey::LoggingFormat)
                .unwrap()
                .source(),
            BootstrapValueSource::Cli
        );
        assert!(!compare_restart_required(&active, &candidate).is_required());
    }

    #[test]
    fn invalid_candidate_cannot_reach_comparison_or_change_active() {
        let fixture = Fixture::new();
        let active = effective(&fixture.0, &[]);
        let before = active.clone();
        let invalid = [BootstrapOverride::new(
            "logging.filter",
            "invalid_candidate_sentinel[",
        )];
        let error = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.0),
            &[],
            &invalid,
        )
        .unwrap_err();
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains("invalid_candidate_sentinel"));
        assert_eq!(active, before);
    }
}
