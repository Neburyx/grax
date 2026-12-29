//! The keys added after the first eight of schema v1, through the public bootstrap surface.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use grax_server::{
    compare_restart_required, parse_bootstrap_file_layer, resolve_and_validate_bootstrap,
    BootstrapConfigErrorKind, BootstrapConfigKey, BootstrapDatabaseLayer, BootstrapExtendedKey,
    BootstrapFileLayer, BootstrapListenerError, BootstrapLogDestination, BootstrapLogFormat,
    BootstrapLoggingLayer, BootstrapOverride, BootstrapOverrideErrorKind, BootstrapOverrideSource,
    BootstrapQueryLayer, BootstrapResolutionContext, BootstrapSchemaVersion, BootstrapSensitivity,
    BootstrapServerLayer, BootstrapShutdownLayer, BootstrapShutdownLimits, BootstrapStorageLayer,
    BootstrapValidationError, BootstrapValueSource, EffectiveBootstrapEntry,
    ValidatedBootstrapPlan, SCHEMA_V1_VALUE_KEYS,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const KEY: &str = "server.grpc_listen";
const EXTENDED: BootstrapExtendedKey = BootstrapExtendedKey::ServerGrpcListen;

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!(
                "extended-keys-{}",
                ID.fetch_add(1, Ordering::Relaxed)
            ))
            .unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        Self { root, cleanup }
    }

    fn resolve(
        &self,
        file: Option<&str>,
        environment: &[BootstrapOverride<'_>],
        cli: &[BootstrapOverride<'_>],
    ) -> Result<ValidatedBootstrapPlan, BootstrapValidationError> {
        let path = self.root.join("grax.toml");
        let context = match file {
            Some(contents) => {
                std::fs::write(&path, contents).unwrap();
                BootstrapResolutionContext::SelectedFile {
                    contents,
                    path: &path,
                }
            }
            None => BootstrapResolutionContext::InvocationDirectory(&self.root),
        };
        resolve_and_validate_bootstrap(context, environment, cli)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.cleanup.checked_cleanup();
    }
}

/// Every extended key in the order it is reported.
const ORDER: [BootstrapExtendedKey; 15] = [
    EXTENDED,
    BootstrapExtendedKey::ShutdownReaderDrainMs,
    BootstrapExtendedKey::ShutdownTransportJoinMs,
    BootstrapExtendedKey::ShutdownRuntimeTeardownMs,
    BootstrapExtendedKey::ShutdownLogJoinMs,
    BootstrapExtendedKey::StorageCloseTimeLimitMs,
    BootstrapExtendedKey::StorageBackupRoot,
    BootstrapExtendedKey::ServerSlowClientTimeoutMs,
    BootstrapExtendedKey::QueryThreads,
    BootstrapExtendedKey::QueryExtraThreads,
    BootstrapExtendedKey::StorageMemoryLimitMib,
    BootstrapExtendedKey::StorageCacheMib,
    BootstrapExtendedKey::LoggingFile,
    BootstrapExtendedKey::LoggingFileMaxMib,
    BootstrapExtendedKey::LoggingFiles,
];

/// The `shutdown` table's key names, their public keys and their default milliseconds.
const LIMITS: [(&str, BootstrapExtendedKey, u64); 4] = [
    ("reader_drain_ms", ORDER[1], 30_000),
    ("transport_join_ms", ORDER[2], 30_000),
    ("runtime_teardown_ms", ORDER[3], 5_000),
    ("log_join_ms", ORDER[4], 5_000),
];

fn millis(limits: BootstrapShutdownLimits) -> [u64; 4] {
    [
        limits.reader_drain(),
        limits.transport_join(),
        limits.runtime_teardown(),
        limits.log_join(),
    ]
    .map(|limit| {
        assert_eq!(limit.subsec_nanos() % 1_000_000, 0);
        u64::try_from(limit.as_millis()).unwrap()
    })
}

fn shutdown_file(body: &str) -> String {
    format!("config_version = 1\n[shutdown]\n{body}\n")
}

fn source_of(plan: &ValidatedBootstrapPlan, key: BootstrapExtendedKey) -> BootstrapValueSource {
    let effective = plan.effective_config();
    let entry = *effective
        .extended_entries()
        .iter()
        .find(|entry| entry.key() == key)
        .expect("every extended key is reported");
    assert_eq!(entry.sensitivity(), BootstrapSensitivity::Redacted);
    assert_eq!(entry.source(), plan.extended_source_for(key));
    entry.source()
}

/// A file, the two override layers, and the port and source that must win.
type Case<'a> = (
    Option<&'a str>,
    &'a [BootstrapOverride<'a>],
    &'a [BootstrapOverride<'a>],
    u16,
    BootstrapValueSource,
);

fn address(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

fn file(server: &str) -> String {
    format!("config_version = 1\n[server]\n{server}\n")
}

#[test]
fn each_layer_supplies_the_grpc_address_and_the_higher_layer_wins() {
    let fixture = Fixture::new();
    let selected = file("grpc_listen = \"127.0.0.1:8001\"");
    let without_key = file("listen = \"127.0.0.1:7474\"");
    let environment = [BootstrapOverride::new(KEY, "127.0.0.1:8002")];
    let cli = [BootstrapOverride::new(KEY, "127.0.0.1:8003")];
    let cases: [Case<'_>; 7] = [
        (None, &[], &[], 7475, BootstrapValueSource::CompiledDefault),
        (
            Some(&without_key),
            &[],
            &[],
            7475,
            BootstrapValueSource::CompiledDefault,
        ),
        (
            Some(&selected),
            &[],
            &[],
            8001,
            BootstrapValueSource::SelectedFile,
        ),
        (
            None,
            &environment,
            &[],
            8002,
            BootstrapValueSource::Environment,
        ),
        (None, &[], &cli, 8003, BootstrapValueSource::Cli),
        (
            Some(&selected),
            &environment,
            &[],
            8002,
            BootstrapValueSource::Environment,
        ),
        (
            Some(&selected),
            &environment,
            &cli,
            8003,
            BootstrapValueSource::Cli,
        ),
    ];
    for (selected, environment, cli, port, source) in cases {
        let plan = fixture.resolve(selected, environment, cli).unwrap();
        assert_eq!(plan.grpc_config().bind_addr, address(port));
        assert!(!plan.grpc_config().allow_insecure_remote);
        assert_eq!(plan.extended_source_for(EXTENDED), source);
        assert_eq!(plan.http_config().bind_addr, address(7474));

        assert_eq!(source_of(&plan, EXTENDED), source);
        let effective = plan.effective_config();
        let entries = effective.extended_entries();
        assert_eq!(
            entries.iter().map(|entry| entry.key()).collect::<Vec<_>>(),
            ORDER
        );
        assert_eq!(effective.summary().extended_entries(), entries);
    }
}

/// The duplicate check counts each key on its own, so one layer can name all of them.
#[test]
fn one_layer_accepts_every_overrideable_key_at_once() {
    let fixture = Fixture::new();
    let inputs = [
        ("server.listen", "127.0.0.1:8001"),
        (KEY, "127.0.0.1:8002"),
        ("database.path", "other.db"),
        ("logging.filter", "debug"),
        ("logging.format", "json"),
        ("logging.destination", "stdout"),
        ("query.default_deadline_ms", "33"),
        ("query.max_deadline_ms", "44"),
        ("shutdown.reader_drain_ms", "101"),
        ("shutdown.transport_join_ms", "102"),
        ("shutdown.runtime_teardown_ms", "103"),
        ("shutdown.log_join_ms", "104"),
        ("server.slow_client_timeout_ms", "1005"),
        ("logging.file", "server.log"),
    ]
    .map(|(key, value)| BootstrapOverride::new(key, value));
    for (environment, cli) in [(&inputs[..], &[][..]), (&[][..], &inputs[..])] {
        let plan = fixture.resolve(None, environment, cli).unwrap();
        assert_eq!(plan.grpc_config().bind_addr, address(8002));
        assert_eq!(millis(plan.shutdown_limits()), [101, 102, 103, 104]);
        assert_eq!(
            plan.server_config().slow_client_timeout,
            Duration::from_millis(1_005)
        );
    }
}

#[test]
fn each_layer_supplies_each_shutdown_limit_and_no_other() {
    let fixture = Fixture::new();
    let without_table = file("listen = \"127.0.0.1:7474\"");
    let empty_table = shutdown_file("");
    for (index, (leaf, key, default)) in LIMITS.into_iter().enumerate() {
        let name = format!("shutdown.{leaf}");
        let selected = shutdown_file(&format!("{leaf} = 8001"));
        let environment = [BootstrapOverride::new(&name, "8002")];
        let cli = [BootstrapOverride::new(&name, "8003")];
        let cases: [(Option<&str>, &[_], &[_], u64, BootstrapValueSource); 8] = [
            (
                None,
                &[],
                &[],
                default,
                BootstrapValueSource::CompiledDefault,
            ),
            (
                Some(&without_table),
                &[],
                &[],
                default,
                BootstrapValueSource::CompiledDefault,
            ),
            (
                Some(&empty_table),
                &[],
                &[],
                default,
                BootstrapValueSource::CompiledDefault,
            ),
            (
                Some(&selected),
                &[],
                &[],
                8001,
                BootstrapValueSource::SelectedFile,
            ),
            (
                None,
                &environment,
                &[],
                8002,
                BootstrapValueSource::Environment,
            ),
            (None, &[], &cli, 8003, BootstrapValueSource::Cli),
            (
                Some(&selected),
                &environment,
                &[],
                8002,
                BootstrapValueSource::Environment,
            ),
            (
                Some(&selected),
                &environment,
                &cli,
                8003,
                BootstrapValueSource::Cli,
            ),
        ];
        for (selected, environment, cli, value, source) in cases {
            let plan = fixture.resolve(selected, environment, cli).unwrap();
            let mut expected = LIMITS.map(|limit| limit.2);
            expected[index] = value;
            assert_eq!(millis(plan.shutdown_limits()), expected, "{name}");
            assert_eq!(source_of(&plan, key), source, "{name}");
            for other in ORDER.into_iter().filter(|other| *other != key) {
                assert_eq!(
                    source_of(&plan, other),
                    BootstrapValueSource::CompiledDefault,
                    "{name} changed {other:?}"
                );
            }
            assert_eq!(plan.grpc_config().bind_addr, address(7475));
        }
    }
}

#[test]
fn each_shutdown_limit_is_accepted_at_both_bounds_and_refused_outside_in_every_layer() {
    let fixture = Fixture::new();
    for (index, (leaf, _, _)) in LIMITS.into_iter().enumerate() {
        let name = format!("shutdown.{leaf}");
        for (value, accepted) in [(0, false), (1, true), (3_600_000, true), (3_600_001, false)] {
            let selected = shutdown_file(&format!("{leaf} = {value}"));
            let text = value.to_string();
            let layer = [BootstrapOverride::new(&name, &text)];
            for (selected, environment, cli) in [
                (Some(selected.as_str()), &[][..], &[][..]),
                (None, &layer[..], &[][..]),
                (None, &[][..], &layer[..]),
            ] {
                match fixture.resolve(selected, environment, cli) {
                    Ok(plan) => {
                        assert!(accepted, "{name} = {value} was accepted");
                        assert_eq!(millis(plan.shutdown_limits())[index], value);
                    }
                    Err(error) => {
                        assert!(!accepted, "{name} = {value} was refused: {error:?}");
                        assert_eq!(error, BootstrapValidationError::DeadlinePolicy);
                    }
                }
            }
        }
    }
}

/// The range applies to the value that wins, not to a value a higher layer replaced.
#[test]
fn a_higher_layer_replaces_an_out_of_range_shutdown_limit() {
    let fixture = Fixture::new();
    for (index, (leaf, _, _)) in LIMITS.into_iter().enumerate() {
        let name = format!("shutdown.{leaf}");
        for outside in [0, 3_600_001] {
            let selected = shutdown_file(&format!("{leaf} = {outside}"));
            let text = outside.to_string();
            let low = [BootstrapOverride::new(&name, &text)];
            let high = [BootstrapOverride::new(&name, "7")];
            for (selected, environment, cli) in [
                (Some(selected.as_str()), &high[..], &[][..]),
                (Some(selected.as_str()), &[][..], &high[..]),
                (None, &low[..], &high[..]),
            ] {
                let plan = fixture.resolve(selected, environment, cli).unwrap();
                assert_eq!(millis(plan.shutdown_limits())[index], 7, "{name}");
            }
        }
    }
}

#[test]
fn a_bad_shutdown_file_value_names_its_key_and_shows_nothing_supplied() {
    for (leaf, key, _) in LIMITS {
        for (body, kind, supplied) in [
            (
                format!("{leaf} = \"secret_value\""),
                BootstrapConfigErrorKind::InvalidType,
                &["secret_value"][..],
            ),
            (
                format!("{leaf} = -2718281"),
                BootstrapConfigErrorKind::InvalidValue,
                &["2718281"],
            ),
            (
                format!("{leaf} = 2718282\n{leaf} = 2718283"),
                BootstrapConfigErrorKind::DuplicateKey,
                &["2718282", "2718283"],
            ),
        ] {
            let error = parse_bootstrap_file_layer(&shutdown_file(&body)).unwrap_err();
            assert_eq!(error.kind(), kind, "{body}");
            assert_eq!(error.extended_key(), Some(key), "{body}");
            assert_eq!(error.key(), BootstrapConfigKey::Root, "{body}");
            assert!(error.to_string().ends_with(&format!("at shutdown.{leaf}")));
            let rendered = format!("{error} {error:?}");
            for value in supplied {
                assert!(!rendered.contains(value), "{rendered}");
            }
        }
    }

    for (document, kind) in [
        (
            shutdown_file("secret_name = 1"),
            BootstrapConfigErrorKind::UnknownKey,
        ),
        (
            "config_version = 1\nshutdown = 2718281\n".to_owned(),
            BootstrapConfigErrorKind::InvalidType,
        ),
    ] {
        let error = parse_bootstrap_file_layer(&document).unwrap_err();
        assert_eq!(error.kind(), kind, "{document}");
        assert_eq!(error.key(), BootstrapConfigKey::Root);
        assert_eq!(error.extended_key(), None);
        let rendered = format!("{error} {error:?}");
        assert!(!rendered.contains("secret_name"), "{rendered}");
        assert!(!rendered.contains("2718281"), "{rendered}");
    }
}

#[test]
fn a_grpc_address_off_loopback_is_refused() {
    let fixture = Fixture::new();
    for value in ["0.0.0.0:7475", "192.0.2.1:7475", "[::]:7475"] {
        let cli = [BootstrapOverride::new(KEY, value)];
        assert_eq!(
            fixture.resolve(None, &[], &cli).unwrap_err(),
            BootstrapValidationError::Listener(BootstrapListenerError::UnsafeBind),
            "{value}"
        );
    }
}

#[test]
fn a_bad_file_value_names_the_extended_key_and_the_server_table() {
    for (server, kind, supplied) in [
        (
            "grpc_listen = 918273",
            BootstrapConfigErrorKind::InvalidType,
            &["918273"][..],
        ),
        (
            "grpc_listen = \"secret_value\"",
            BootstrapConfigErrorKind::InvalidValue,
            &["secret_value"],
        ),
        (
            "grpc_listen = \"127.0.0.1:61001\"\ngrpc_listen = \"127.0.0.1:61002\"",
            BootstrapConfigErrorKind::DuplicateKey,
            &["127.0.0.1:61001", "127.0.0.1:61002"],
        ),
    ] {
        let error = parse_bootstrap_file_layer(&file(server)).unwrap_err();
        assert_eq!(error.kind(), kind, "{server}");
        assert_eq!(error.extended_key(), Some(EXTENDED), "{server}");
        assert_eq!(error.key(), BootstrapConfigKey::Server, "{server}");
        assert!(error.to_string().ends_with("at server.grpc_listen"));
        let rendered = format!("{error} {error:?}");
        for value in supplied {
            assert!(!rendered.contains(value), "{rendered}");
        }
    }

    let unknown = parse_bootstrap_file_layer(&file("grpc_port = 1")).unwrap_err();
    assert_eq!(unknown.kind(), BootstrapConfigErrorKind::UnknownKey);
    assert_eq!(unknown.extended_key(), None);
}

#[test]
fn a_bad_override_names_the_extended_key_and_no_original_one() {
    let fixture = Fixture::new();
    let mut keys = vec![(KEY.to_owned(), EXTENDED, "127.0.0.1:61003")];
    keys.extend(
        LIMITS
            .into_iter()
            .map(|(leaf, key, _)| (format!("shutdown.{leaf}"), key, "2718281")),
    );
    for (name, extended, value) in &keys {
        let valid = BootstrapOverride::new(name, value);
        for (inputs, kind, supplied) in [
            (
                vec![valid, valid],
                BootstrapOverrideErrorKind::DuplicateKey,
                *value,
            ),
            (
                vec![BootstrapOverride::new(name, "secret_value")],
                BootstrapOverrideErrorKind::InvalidType,
                "secret_value",
            ),
        ] {
            for (environment, cli, source) in [
                (
                    inputs.as_slice(),
                    &[][..],
                    BootstrapOverrideSource::Environment,
                ),
                (&[][..], inputs.as_slice(), BootstrapOverrideSource::Cli),
            ] {
                let Err(BootstrapValidationError::Override(error)) =
                    fixture.resolve(None, environment, cli)
                else {
                    panic!("an override refusal");
                };
                assert_eq!((error.kind(), error.source_class()), (kind, source));
                assert_eq!(error.extended_key(), Some(*extended), "{name}");
                assert_eq!(error.key(), None);
                assert!(!format!("{error} {error:?}").contains(supplied));
            }
        }
    }

    let unknown = [BootstrapOverride::new("shutdown.secret_name", "1")];
    let Err(BootstrapValidationError::Override(error)) = fixture.resolve(None, &[], &unknown)
    else {
        panic!("an override refusal");
    };
    assert_eq!(error.kind(), BootstrapOverrideErrorKind::NonAllowlistedKey);
    assert_eq!((error.key(), error.extended_key()), (None, None));
    assert!(!format!("{error} {error:?}").contains("secret_name"));
}

#[test]
fn each_changed_shutdown_limit_changes_the_digest_and_is_reported_by_the_restart_diff() {
    let fixture = Fixture::new();
    let active = fixture.resolve(None, &[], &[]).unwrap().effective_config();
    // The value as supplied, and as a `Duration` would print it.
    let changed = "2718281";
    let as_duration = format!("{:?}", Duration::from_millis(2_718_281));
    assert_eq!(as_duration, "2718.281s");
    for (leaf, key, _) in LIMITS {
        let name = format!("shutdown.{leaf}");
        let cli = [BootstrapOverride::new(&name, changed)];
        let candidate = fixture.resolve(None, &[], &cli).unwrap().effective_config();

        assert_ne!(active.digest(), candidate.digest(), "{name}");
        let diff = compare_restart_required(&active, &candidate);
        assert!(diff.is_required(), "{name}");
        assert_eq!(diff.changed_keys(), &[]);
        assert_eq!(diff.extended_changes(), &[key]);
        for text in [format!("{diff}"), format!("{diff:?}")] {
            assert!(text.contains(&format!("{key:?}")), "{text}");
            assert!(!text.contains(changed), "{text}");
            assert!(!text.contains(&as_duration), "{text}");
        }
        // The digest is hexadecimal and may hold any run of digits, so it is taken out first.
        let digest = candidate.digest().to_string();
        let shown = format!("{candidate:?}");
        assert!(shown.contains(&digest), "{shown}");
        let shown = shown.replace(&digest, "");
        assert!(!shown.contains(changed), "{shown}");
        assert!(!shown.contains(&as_duration), "{shown}");
    }
}

#[test]
fn a_changed_grpc_address_changes_the_digest_and_is_reported_by_the_restart_diff() {
    let fixture = Fixture::new();
    let active = fixture.resolve(None, &[], &[]).unwrap().effective_config();
    let changed = "127.0.0.1:8123";
    let cli = [BootstrapOverride::new(KEY, changed)];
    let candidate = fixture.resolve(None, &[], &cli).unwrap().effective_config();

    assert_ne!(active.digest(), candidate.digest());
    let diff = compare_restart_required(&active, &candidate);
    assert!(diff.is_required());
    assert_eq!(diff.changed_keys(), &[]);
    assert_eq!(diff.extended_changes(), &[EXTENDED]);
    for text in [format!("{diff}"), format!("{diff:?}")] {
        assert!(text.contains("ServerGrpcListen"), "{text}");
        assert!(!text.contains(changed), "{text}");
    }
    assert!(!format!("{candidate:?}").contains(changed));

    let unchanged = compare_restart_required(&active, &active);
    assert!(!unchanged.is_required());
    assert_eq!(unchanged.to_string(), "restart_required=[]");
}

/// The signatures published before the key was added, written out so a change of one fails to
/// compile.
#[test]
fn the_original_surface_keeps_its_eight_values() {
    let fixture = Fixture::new();
    let effective = fixture.resolve(None, &[], &[]).unwrap().effective_config();
    let keys: [BootstrapConfigKey; 8] = SCHEMA_V1_VALUE_KEYS;
    let entries: &[EffectiveBootstrapEntry; 8] = effective.entries();
    let summary_entries: &[EffectiveBootstrapEntry; 8] = effective.summary().entries();
    assert_eq!(entries.map(EffectiveBootstrapEntry::key), keys);
    assert_eq!(summary_entries, entries);

    let source_for: fn(
        &ValidatedBootstrapPlan,
        BootstrapConfigKey,
    ) -> Option<BootstrapValueSource> = ValidatedBootstrapPlan::source_for;
    let plan = fixture.resolve(None, &[], &[]).unwrap();
    assert_eq!(
        source_for(&plan, BootstrapConfigKey::ServerListen),
        Some(BootstrapValueSource::CompiledDefault)
    );

    let server: fn(Option<SocketAddr>) -> BootstrapServerLayer = BootstrapServerLayer::new;
    let database: fn(Option<PathBuf>) -> BootstrapDatabaseLayer = BootstrapDatabaseLayer::new;
    let logging: fn(
        Option<String>,
        Option<BootstrapLogFormat>,
        Option<BootstrapLogDestination>,
    ) -> BootstrapLoggingLayer = BootstrapLoggingLayer::new;
    let query: fn(Option<u64>, Option<u64>) -> BootstrapQueryLayer = BootstrapQueryLayer::new;
    let whole: fn(
        BootstrapSchemaVersion,
        BootstrapServerLayer,
        BootstrapDatabaseLayer,
        BootstrapLoggingLayer,
        BootstrapQueryLayer,
    ) -> BootstrapFileLayer = BootstrapFileLayer::new;
    let with_shutdown: fn(BootstrapFileLayer, BootstrapShutdownLayer) -> BootstrapFileLayer =
        BootstrapFileLayer::with_shutdown;
    let limits: fn(&ValidatedBootstrapPlan) -> BootstrapShutdownLimits =
        ValidatedBootstrapPlan::shutdown_limits;
    let close: fn(&ValidatedBootstrapPlan) -> Duration = ValidatedBootstrapPlan::close_time_limit;
    assert_eq!(close(&plan), Duration::from_secs(30));
    assert_eq!(millis(limits(&plan)), [30_000, 30_000, 5_000, 5_000]);
    let storage = BootstrapStorageLayer::default().with_close_time_limit_ms(Some(5));
    assert_eq!(storage.close_time_limit_ms(), Some(5));
    let with_storage: fn(BootstrapFileLayer, BootstrapStorageLayer) -> BootstrapFileLayer =
        BootstrapFileLayer::with_storage;
    let section = BootstrapShutdownLayer::default()
        .with_reader_drain_ms(Some(1))
        .with_transport_join_ms(Some(2))
        .with_runtime_teardown_ms(Some(3))
        .with_log_join_ms(Some(4));
    assert_eq!(
        [
            section.reader_drain_ms(),
            section.transport_join_ms(),
            section.runtime_teardown_ms(),
            section.log_join_ms(),
        ],
        [1, 2, 3, 4].map(Some)
    );

    let layer = server(Some(address(1)));
    let built = whole(
        BootstrapSchemaVersion::V1,
        layer.clone(),
        database(None),
        logging(None, None, None),
        query(None, None),
    );
    assert_eq!(built.server(), &layer);
    assert_eq!(built.shutdown(), &BootstrapShutdownLayer::default());
    assert_eq!(
        with_shutdown(built.clone(), section.clone()).shutdown(),
        &section
    );
    assert_eq!(built.storage(), &BootstrapStorageLayer::default());
    assert_eq!(with_storage(built, storage.clone()).storage(), &storage);
    assert_eq!(layer.grpc_listen(), None);
    assert_eq!(
        layer.with_grpc_listen(Some(address(2))).grpc_listen(),
        Some(address(2))
    );
}

const CLOSE_KEY: &str = "storage.close_time_limit_ms";
const CLOSE: BootstrapExtendedKey = BootstrapExtendedKey::StorageCloseTimeLimitMs;

fn storage_file(body: &str) -> String {
    format!("config_version = 1\n[storage]\n{body}\n")
}

#[test]
fn the_close_time_limit_comes_from_the_file_or_its_default() {
    let fixture = Fixture::new();
    for (selected, milliseconds, source) in [
        (None, 30_000, BootstrapValueSource::CompiledDefault),
        (
            Some(file("listen = \"127.0.0.1:7474\"")),
            30_000,
            BootstrapValueSource::CompiledDefault,
        ),
        (
            Some(storage_file("")),
            30_000,
            BootstrapValueSource::CompiledDefault,
        ),
        (
            Some(storage_file("close_time_limit_ms = 8001")),
            8_001,
            BootstrapValueSource::SelectedFile,
        ),
    ] {
        let plan = fixture.resolve(selected.as_deref(), &[], &[]).unwrap();
        assert_eq!(plan.close_time_limit(), Duration::from_millis(milliseconds));
        assert_eq!(source_of(&plan, CLOSE), source);
        assert_eq!(millis(plan.shutdown_limits()), LIMITS.map(|limit| limit.2));
        for other in ORDER.into_iter().filter(|other| *other != CLOSE) {
            assert_eq!(
                source_of(&plan, other),
                BootstrapValueSource::CompiledDefault,
                "{other:?}"
            );
        }
        assert_eq!(plan.grpc_config().bind_addr, address(7475));
    }
}

#[test]
fn the_close_time_limit_is_accepted_at_both_bounds_and_refused_outside() {
    let fixture = Fixture::new();
    for (value, accepted) in [
        (0, false),
        (999, false),
        (1_000, true),
        (3_600_000, true),
        (3_600_001, false),
    ] {
        let selected = storage_file(&format!("close_time_limit_ms = {value}"));
        match fixture.resolve(Some(&selected), &[], &[]) {
            Ok(plan) => {
                assert!(accepted, "{value} was accepted");
                assert_eq!(plan.close_time_limit(), Duration::from_millis(value));
            }
            Err(error) => {
                assert!(!accepted, "{value} was refused: {error:?}");
                assert_eq!(error, BootstrapValidationError::DeadlinePolicy);
            }
        }
    }
}

#[test]
fn the_close_time_limit_has_no_override_in_any_layer() {
    let fixture = Fixture::new();
    let layer = [BootstrapOverride::new(CLOSE_KEY, "8002")];
    for (environment, cli, source) in [
        (&layer[..], &[][..], BootstrapOverrideSource::Environment),
        (&[][..], &layer[..], BootstrapOverrideSource::Cli),
    ] {
        let Err(BootstrapValidationError::Override(error)) =
            fixture.resolve(None, environment, cli)
        else {
            panic!("an override of a file-only key was accepted");
        };
        assert_eq!(error.kind(), BootstrapOverrideErrorKind::NonAllowlistedKey);
        assert_eq!(error.source_class(), source);
        assert_eq!((error.key(), error.extended_key()), (None, None));
    }
}

/// The key this one replaces is not an alias: every way of naming it is refused.
#[test]
fn the_shutdown_table_no_longer_holds_a_close_limit() {
    let fixture = Fixture::new();
    let error = parse_bootstrap_file_layer(&shutdown_file("close_ms = 8001")).unwrap_err();
    assert_eq!(error.kind(), BootstrapConfigErrorKind::UnknownKey);
    let layer = [BootstrapOverride::new("shutdown.close_ms", "8001")];
    for (environment, cli, source) in [
        (&layer[..], &[][..], BootstrapOverrideSource::Environment),
        (&[][..], &layer[..], BootstrapOverrideSource::Cli),
    ] {
        let Err(BootstrapValidationError::Override(error)) =
            fixture.resolve(None, environment, cli)
        else {
            panic!("the replaced key was accepted");
        };
        assert_eq!(error.kind(), BootstrapOverrideErrorKind::NonAllowlistedKey);
        assert_eq!(error.source_class(), source);
        assert_eq!((error.key(), error.extended_key()), (None, None));
    }
}

#[test]
fn a_bad_close_time_limit_names_its_key_and_shows_nothing_supplied() {
    for (body, kind, supplied) in [
        (
            "close_time_limit_ms = \"secret_value\"",
            BootstrapConfigErrorKind::InvalidType,
            &["secret_value"][..],
        ),
        (
            "close_time_limit_ms = -2718281",
            BootstrapConfigErrorKind::InvalidValue,
            &["2718281"],
        ),
        (
            "close_time_limit_ms = 2718282\nclose_time_limit_ms = 2718283",
            BootstrapConfigErrorKind::DuplicateKey,
            &["2718282", "2718283"],
        ),
    ] {
        let error = parse_bootstrap_file_layer(&storage_file(body)).unwrap_err();
        assert_eq!(error.kind(), kind, "{body}");
        assert_eq!(error.extended_key(), Some(CLOSE), "{body}");
        assert_eq!(error.key(), BootstrapConfigKey::Root, "{body}");
        assert!(error
            .to_string()
            .ends_with("at storage.close_time_limit_ms"));
        let rendered = format!("{error} {error:?}");
        for value in supplied {
            assert!(!rendered.contains(value), "{rendered}");
        }
    }

    for (document, kind) in [
        (
            storage_file("secret_name = 1"),
            BootstrapConfigErrorKind::UnknownKey,
        ),
        (
            "config_version = 1\nstorage = 2718281\n".to_owned(),
            BootstrapConfigErrorKind::InvalidType,
        ),
    ] {
        let error = parse_bootstrap_file_layer(&document).unwrap_err();
        assert_eq!(error.kind(), kind, "{document}");
        assert_eq!(error.key(), BootstrapConfigKey::Root);
        assert_eq!(error.extended_key(), None);
        let rendered = format!("{error} {error:?}");
        assert!(!rendered.contains("secret_name"), "{rendered}");
        assert!(!rendered.contains("2718281"), "{rendered}");
    }
}

#[test]
fn a_changed_close_time_limit_changes_the_digest_and_needs_a_restart() {
    let fixture = Fixture::new();
    let effective = |milliseconds: u64| {
        let selected = storage_file(&format!("close_time_limit_ms = {milliseconds}"));
        fixture
            .resolve(Some(&selected), &[], &[])
            .unwrap()
            .effective_config()
    };
    let (active, candidate) = (effective(30_000), effective(2_718_281));
    // The value as supplied, and as a `Duration` would print it.
    let changed = "2718281";
    let as_duration = format!("{:?}", Duration::from_millis(2_718_281));
    assert_eq!(as_duration, "2718.281s");

    assert_ne!(active.digest(), candidate.digest());
    let diff = compare_restart_required(&active, &candidate);
    assert!(diff.is_required());
    assert_eq!(diff.changed_keys(), &[]);
    assert_eq!(diff.extended_changes(), &[CLOSE]);
    for text in [format!("{diff}"), format!("{diff:?}")] {
        assert!(text.contains("StorageCloseTimeLimitMs"), "{text}");
        assert!(!text.contains(changed), "{text}");
        assert!(!text.contains(&as_duration), "{text}");
    }
    // The digest is hexadecimal and may hold any run of digits, so it is taken out first.
    let digest = candidate.digest().to_string();
    let shown = format!("{candidate:?}");
    assert!(shown.contains(&digest), "{shown}");
    let shown = shown.replace(&digest, "");
    assert!(!shown.contains(changed), "{shown}");
    assert!(!shown.contains(&as_duration), "{shown}");
}

const BACKUP_KEY: &str = "storage.backup_root";
const BACKUP: BootstrapExtendedKey = BootstrapExtendedKey::StorageBackupRoot;

/// A selected file with the database at `db` beside it and this backup root.
fn rooted(root: &str) -> String {
    format!("config_version = 1\n[database]\npath = \"db\"\n[storage]\nbackup_root = '{root}'\n")
}

impl Fixture {
    fn accept_root(&self, root: &str) -> ValidatedBootstrapPlan {
        self.resolve(Some(&rooted(root)), &[], &[])
            .unwrap_or_else(|error| panic!("{root} was refused: {error:?}"))
    }

    #[track_caller]
    fn refuse_root(&self, root: &str) {
        let Err(BootstrapValidationError::SelectedFile(error)) =
            self.resolve(Some(&rooted(root)), &[], &[])
        else {
            panic!("{root} was not refused as a backup root");
        };
        assert_eq!(error.kind(), BootstrapConfigErrorKind::SemanticValidation);
        assert_eq!(error.extended_key(), Some(BACKUP));
        let shown = format!("{error} {error:?}");
        assert!(shown.contains(BACKUP_KEY), "{shown}");
        assert!(!shown.contains("secret"), "{shown}");
        assert!(!shown.contains(self.root.to_str().unwrap()), "{shown}");
    }
}

#[test]
fn the_backup_root_comes_from_the_file_only_and_is_absent_by_default() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.root.join("secret_backups")).unwrap();

    let plan = fixture.resolve(None, &[], &[]).unwrap();
    assert_eq!(
        source_of(&plan, BACKUP),
        BootstrapValueSource::CompiledDefault
    );
    let plan = fixture.accept_root("secret_backups");
    assert_eq!(source_of(&plan, BACKUP), BootstrapValueSource::SelectedFile);
    assert_eq!(
        source_of(&plan, CLOSE),
        BootstrapValueSource::CompiledDefault
    );

    let layer = parse_bootstrap_file_layer(&rooted("secret_backups")).unwrap();
    assert_eq!(
        layer.storage().backup_root(),
        Some(std::path::Path::new("secret_backups"))
    );
    let shown = format!("{layer:?}");
    assert!(!shown.contains("secret_backups"), "{shown}");

    let layer = [BootstrapOverride::new(BACKUP_KEY, "secret_backups")];
    for (environment, cli) in [(&layer[..], &[][..]), (&[][..], &layer[..])] {
        let Err(BootstrapValidationError::Override(error)) =
            fixture.resolve(None, environment, cli)
        else {
            panic!("an override of a file-only key was accepted");
        };
        assert_eq!(error.kind(), BootstrapOverrideErrorKind::NonAllowlistedKey);
    }

    let error = parse_bootstrap_file_layer(&storage_file("backup_root = 2718281")).unwrap_err();
    assert_eq!(error.kind(), BootstrapConfigErrorKind::InvalidType);
    assert_eq!(error.extended_key(), Some(BACKUP));
    let error = parse_bootstrap_file_layer(&storage_file("backup_roots = 'a'")).unwrap_err();
    assert_eq!(error.kind(), BootstrapConfigErrorKind::UnknownKey);
}

#[test]
fn a_backup_root_that_is_not_a_directory_apart_from_the_database_is_refused() {
    let fixture = Fixture::new();
    let root = &fixture.root;
    std::fs::create_dir_all(root.join("db/secret_inside")).unwrap();
    std::fs::write(root.join("secret_file"), b"").unwrap();
    let absolute = |name: &str| root.join(name).to_str().unwrap().to_owned();

    for refused in [
        "",
        "secret_missing",
        "secret_file",
        "db",
        "db/",
        "db/secret_inside",
    ] {
        fixture.refuse_root(refused);
    }
    fixture.refuse_root(&absolute("secret_missing"));
    fixture.refuse_root(&absolute("db"));
    fixture.refuse_root(&absolute("db/secret_inside"));
    // A relative root stays under the directory of the selected file; an absolute one need not.
    fixture.refuse_root("..");
    fixture.accept_root(root.parent().unwrap().to_str().unwrap());
}

/// A name that begins with the database's is another directory.
#[test]
fn a_directory_beside_the_database_is_accepted() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.root.join("db")).unwrap();
    std::fs::create_dir(fixture.root.join("db-backups")).unwrap();
    fixture.accept_root("db-backups");
    // The directory that holds the database is not inside it.
    fixture.accept_root(".");
}

#[cfg(unix)]
#[test]
fn a_final_symlink_is_refused_and_a_symlinked_parent_is_resolved() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let root = &fixture.root;
    std::fs::create_dir_all(root.join("real/backups")).unwrap();
    symlink(root.join("real/backups"), root.join("secret_link")).unwrap();
    symlink(root.join("real"), root.join("parent")).unwrap();

    for refused in ["secret_link", "secret_link/", "secret_link/."] {
        fixture.refuse_root(refused);
    }
    // Both spellings are kept as the same resolved root.
    let direct = fixture.accept_root("real/backups").effective_config();
    let through = fixture.accept_root("parent/backups").effective_config();
    assert_eq!(direct.digest(), through.digest());
    assert!(!compare_restart_required(&direct, &through).is_required());
}

/// The database path may be a symlink, and a root inside what it leads to is inside the database.
#[cfg(unix)]
#[test]
fn a_backup_root_inside_a_symlinked_database_is_refused() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.root.join("data/secret_inside")).unwrap();
    std::os::unix::fs::symlink(fixture.root.join("data"), fixture.root.join("db")).unwrap();
    fixture.refuse_root("data");
    fixture.refuse_root("data/secret_inside");
}

/// The default file system of this platform takes either case for one directory.
#[cfg(target_os = "macos")]
#[test]
fn the_database_directory_in_another_case_is_refused() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.root.join("db/secret_inside")).unwrap();
    assert!(
        fixture.root.join("DB").is_dir(),
        "this test needs a volume that ignores case"
    );
    fixture.refuse_root("DB");
    fixture.refuse_root("DB/secret_inside");
}

#[test]
fn a_backup_root_is_reported_redacted_and_changes_the_digest_only_when_set() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.root.join("secret_one")).unwrap();
    std::fs::create_dir(fixture.root.join("secret_two")).unwrap();
    let effective = |selected: &str| {
        fixture
            .resolve(Some(selected), &[], &[])
            .unwrap()
            .effective_config()
    };
    let without = effective("config_version = 1\n[database]\npath = \"db\"\n");
    let (one, two) = (
        effective(&rooted("secret_one")),
        effective(&rooted("secret_two")),
    );

    assert_ne!(without.digest(), one.digest());
    assert_ne!(one.digest(), two.digest());
    for (active, candidate) in [(&without, &one), (&one, &two)] {
        let diff = compare_restart_required(active, candidate);
        assert_eq!(diff.changed_keys(), &[]);
        assert_eq!(diff.extended_changes(), &[BACKUP]);
        let shown = format!("{diff} {diff:?} {candidate:?} {:?}", candidate.summary());
        assert!(!shown.contains("secret_"), "{shown}");
    }
    let entry = one
        .extended_entries()
        .iter()
        .find(|entry| entry.key() == BACKUP)
        .unwrap();
    assert_eq!(entry.sensitivity(), BootstrapSensitivity::Redacted);
}

const SLOW_KEY: &str = "server.slow_client_timeout_ms";
const SLOW: BootstrapExtendedKey = BootstrapExtendedKey::ServerSlowClientTimeoutMs;

#[test]
fn each_layer_supplies_the_slow_client_limit_and_the_higher_layer_wins() {
    let fixture = Fixture::new();
    let selected = file("slow_client_timeout_ms = 8001");
    let without_key = file("listen = \"127.0.0.1:7474\"");
    let environment = [BootstrapOverride::new(SLOW_KEY, "8002")];
    let cli = [BootstrapOverride::new(SLOW_KEY, "8003")];
    let cases: [(Option<&str>, &[_], &[_], u64, BootstrapValueSource); 6] = [
        (
            None,
            &[],
            &[],
            30_000,
            BootstrapValueSource::CompiledDefault,
        ),
        (
            Some(&without_key),
            &[],
            &[],
            30_000,
            BootstrapValueSource::CompiledDefault,
        ),
        (
            Some(&selected),
            &[],
            &[],
            8001,
            BootstrapValueSource::SelectedFile,
        ),
        (
            Some(&selected),
            &environment,
            &[],
            8002,
            BootstrapValueSource::Environment,
        ),
        (None, &[], &cli, 8003, BootstrapValueSource::Cli),
        (
            Some(&selected),
            &environment,
            &cli,
            8003,
            BootstrapValueSource::Cli,
        ),
    ];
    for (selected, environment, cli, milliseconds, source) in cases {
        let plan = fixture.resolve(selected, environment, cli).unwrap();
        assert_eq!(
            plan.server_config().slow_client_timeout,
            Duration::from_millis(milliseconds)
        );
        assert_eq!(source_of(&plan, SLOW), source);
    }
}

#[test]
fn the_slow_client_limit_is_accepted_at_both_bounds_and_refused_outside() {
    let fixture = Fixture::new();
    for (value, accepted) in [
        (0, false),
        (999, false),
        (1_000, true),
        (3_600_000, true),
        (3_600_001, false),
    ] {
        let selected = file(&format!("slow_client_timeout_ms = {value}"));
        let text = value.to_string();
        let supplied = [BootstrapOverride::new(SLOW_KEY, &text)];
        for plan in [
            fixture.resolve(Some(&selected), &[], &[]),
            fixture.resolve(None, &supplied, &[]),
            fixture.resolve(None, &[], &supplied),
        ] {
            match plan {
                Ok(plan) => {
                    assert!(accepted, "{value} was accepted");
                    assert_eq!(
                        plan.server_config().slow_client_timeout,
                        Duration::from_millis(value)
                    );
                }
                Err(error) => {
                    assert!(!accepted, "{value} was refused");
                    assert_eq!(error, BootstrapValidationError::DeadlinePolicy);
                }
            }
        }
    }
}

#[test]
fn a_bad_slow_client_limit_names_its_key_and_shows_nothing_supplied() {
    for (body, kind) in [
        (
            "slow_client_timeout_ms = \"secret_value\"",
            BootstrapConfigErrorKind::InvalidType,
        ),
        (
            "slow_client_timeout_ms = -2718281",
            BootstrapConfigErrorKind::InvalidValue,
        ),
        (
            "slow_client_timeout_ms = 2718282\nslow_client_timeout_ms = 2718283",
            BootstrapConfigErrorKind::DuplicateKey,
        ),
    ] {
        let error = parse_bootstrap_file_layer(&file(body)).unwrap_err();
        assert_eq!(error.kind(), kind, "{body}");
        assert_eq!(error.key(), BootstrapConfigKey::Server);
        assert_eq!(error.extended_key(), Some(SLOW));
        let rendered = format!("{error} {error:?}");
        assert!(error
            .to_string()
            .ends_with("at server.slow_client_timeout_ms"));
        assert!(!rendered.contains("secret_value"), "{rendered}");
        assert!(!rendered.contains("271828"), "{rendered}");
    }

    let fixture = Fixture::new();
    let supplied = [BootstrapOverride::new(SLOW_KEY, "secret_value")];
    let Err(BootstrapValidationError::Override(error)) = fixture.resolve(None, &[], &supplied)
    else {
        panic!("an override that is not a number was accepted");
    };
    assert_eq!(error.kind(), BootstrapOverrideErrorKind::InvalidType);
    assert_eq!(error.extended_key(), Some(SLOW));
}

#[test]
fn a_changed_slow_client_limit_changes_the_digest_and_needs_a_restart() {
    let fixture = Fixture::new();
    let effective = |body: &str| {
        fixture
            .resolve(Some(&file(body)), &[], &[])
            .unwrap()
            .effective_config()
    };
    let active = effective("slow_client_timeout_ms = 30000");
    let candidate = effective("slow_client_timeout_ms = 60000");

    assert_ne!(active.digest(), candidate.digest());
    let diff = compare_restart_required(&active, &candidate);
    assert!(diff.is_required());
    assert_eq!(diff.changed_keys(), &[]);
    assert_eq!(diff.extended_changes(), &[SLOW]);
}

#[test]
fn the_query_thread_settings_come_from_the_file_within_their_bounds() {
    let fixture = Fixture::new();
    let query = |body: &str| format!("config_version = 1\n[query]\n{body}\n");
    let resolve = |body: &str| fixture.resolve(Some(&query(body)), &[], &[]);

    let plan = resolve("threads = 16\nextra_threads = 1024").unwrap();
    assert_eq!(
        (plan.query_threads(), plan.query_extra_threads()),
        (16, 1024)
    );
    for key in [
        BootstrapExtendedKey::QueryThreads,
        BootstrapExtendedKey::QueryExtraThreads,
    ] {
        assert_eq!(source_of(&plan, key), BootstrapValueSource::SelectedFile);
    }
    let plan = resolve("extra_threads = 0").unwrap();
    assert_eq!((plan.query_threads(), plan.query_extra_threads()), (1, 0));

    for body in ["threads = 0", "threads = 17", "extra_threads = 1025"] {
        let error = parse_bootstrap_file_layer(&query(body)).unwrap_err();
        assert_eq!(
            error.kind(),
            BootstrapConfigErrorKind::InvalidValue,
            "{body}"
        );
    }
    let defaults = fixture.resolve(None, &[], &[]).unwrap().effective_config();
    let split = resolve("threads = 4").unwrap().effective_config();
    assert_ne!(defaults.digest(), split.digest());

    // Unset may mean 4 on this machine, so a set 1 is another configuration.
    let one = resolve("threads = 1").unwrap();
    assert_eq!(one.query_threads(), 1);
    assert_ne!(defaults.digest(), one.effective_config().digest());
    assert!(compare_restart_required(&defaults, &one.effective_config()).is_required());
    // Too few extra threads for a split, set alone, leave the default at 1.
    let plan = resolve("extra_threads = 2").unwrap();
    assert_eq!(plan.query_threads(), 1);
}

#[test]
fn the_memory_settings_come_from_the_file_and_change_the_digest_only_when_set_apart() {
    let fixture = Fixture::new();
    let storage = |body: &str| format!("config_version = 1\n[storage]\n{body}\n");
    let resolve = |body: &str| fixture.resolve(Some(&storage(body)), &[], &[]);
    let memory = |body: &str| {
        let memory = resolve(body).unwrap().memory_config();
        (memory.total_ceiling >> 20, memory.store_cache >> 20)
    };
    assert_eq!(memory(""), (1024, 256));
    assert_eq!(memory("memory_limit_mib = 2048"), (2048, 512));
    assert_eq!(
        memory("memory_limit_mib = 2048\ncache_mib = 100"),
        (2048, 100)
    );
    let plan = resolve("cache_mib = 100").unwrap();
    assert_eq!(
        source_of(&plan, BootstrapExtendedKey::StorageCacheMib),
        BootstrapValueSource::SelectedFile
    );

    for body in [
        "memory_limit_mib = 0",
        "cache_mib = 0",
        "memory_limit_mib = 1073741825",
    ] {
        let error = parse_bootstrap_file_layer(&storage(body)).unwrap_err();
        assert_eq!(
            error.kind(),
            BootstrapConfigErrorKind::InvalidValue,
            "{body}"
        );
    }

    let digest = |body: &str| resolve(body).unwrap().effective_config().digest();
    assert_eq!(digest(""), digest("memory_limit_mib = 1024"));
    assert_ne!(digest(""), digest("memory_limit_mib = 2048"));
    assert_ne!(digest(""), digest("cache_mib = 256"));
}

#[test]
fn the_log_file_is_named_in_every_layer_and_sized_in_the_file_only() {
    let fixture = Fixture::new();
    let plain = fixture.resolve(None, &[], &[]).unwrap();
    let file = "config_version = 1\n[logging]\ndestination = \"file\"\nfile = \"a.log\"\n";
    let sized = format!("{file}file_max_mib = 4096\nfiles = 1000\n");
    let plan = fixture.resolve(Some(&sized), &[], &[]).unwrap();
    for key in &ORDER[12..] {
        assert_eq!(source_of(&plan, *key), BootstrapValueSource::SelectedFile);
    }
    assert!(
        !plan.tracing_config().eq(plain.tracing_config()),
        "no colour codes"
    );

    // The environment and the command line set the file and the destination.
    let inputs = [
        BootstrapOverride::new("logging.destination", "file"),
        BootstrapOverride::new("logging.file", "b.log"),
    ];
    let from = [
        (&inputs[..], &[][..], BootstrapValueSource::Environment),
        (&[][..], &inputs[..], BootstrapValueSource::Cli),
    ];
    for (environment, cli, source) in from {
        let plan = fixture.resolve(Some(&sized), environment, cli).unwrap();
        assert_eq!(source_of(&plan, BootstrapExtendedKey::LoggingFile), source);
    }
    for name in ["logging.file_max_mib", "logging.files"] {
        let cli = [BootstrapOverride::new(name, "2")];
        let refused = fixture.resolve(None, &[], &cli);
        assert!(matches!(
            refused,
            Err(BootstrapValidationError::Override(error))
                if error.kind() == BootstrapOverrideErrorKind::NonAllowlistedKey
        ));
    }

    let ranges = [
        ("file_max_mib", [1, 4096], [0, 4097]),
        ("files", [2, 1000], [1, 1001]),
    ];
    for (name, taken, refused) in ranges {
        for value in taken {
            let contents = format!("config_version = 1\n[logging]\n{name} = {value}\n");
            fixture.resolve(Some(&contents), &[], &[]).unwrap();
        }
        for value in refused {
            let contents = format!("config_version = 1\n[logging]\n{name} = {value}\n");
            assert!(
                fixture.resolve(Some(&contents), &[], &[]).is_err(),
                "{name} {value}"
            );
        }
    }

    // Each of the three is part of what a restart is compared by.
    let other = [
        file.replace("a.log", "b.log") + "file_max_mib = 4096\nfiles = 1000\n",
        format!("{file}file_max_mib = 4095\nfiles = 1000\n"),
        format!("{file}file_max_mib = 4096\nfiles = 999\n"),
    ];
    let before = plan.effective_config();
    for (contents, key) in other.iter().zip(&ORDER[12..]) {
        let after = fixture
            .resolve(Some(contents), &[], &[])
            .unwrap()
            .effective_config();
        assert_ne!(before.digest(), after.digest(), "{key:?}");
        let changed = compare_restart_required(&before, &after);
        assert!(
            format!("{changed:?}").contains(&format!("{key:?}")),
            "{changed:?}"
        );
    }
}
