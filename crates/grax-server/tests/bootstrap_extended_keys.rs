//! The keys added after the first eight of schema v1, through the public bootstrap surface.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use grax_server::{
    compare_restart_required, parse_bootstrap_file_layer, resolve_and_validate_bootstrap,
    BootstrapConfigErrorKind, BootstrapConfigKey, BootstrapDatabaseLayer, BootstrapExtendedKey,
    BootstrapFileLayer, BootstrapListenerError, BootstrapLogDestination, BootstrapLogFormat,
    BootstrapLoggingLayer, BootstrapOverride, BootstrapOverrideErrorKind, BootstrapOverrideSource,
    BootstrapQueryLayer, BootstrapResolutionContext, BootstrapSchemaVersion, BootstrapSensitivity,
    BootstrapServerLayer, BootstrapValidationError, BootstrapValueSource, EffectiveBootstrapEntry,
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

        let effective = plan.effective_config();
        let [entry] = effective.extended_entries() else {
            panic!("one extended entry");
        };
        assert_eq!((entry.key(), entry.source()), (EXTENDED, source));
        assert_eq!(entry.sensitivity(), BootstrapSensitivity::Redacted);
        assert_eq!(
            effective.summary().extended_entries(),
            effective.extended_entries()
        );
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
    ]
    .map(|(key, value)| BootstrapOverride::new(key, value));
    for (environment, cli) in [(&inputs[..], &[][..]), (&[][..], &inputs[..])] {
        let plan = fixture.resolve(None, environment, cli).unwrap();
        assert_eq!(plan.grpc_config().bind_addr, address(8002));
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
    let valid = BootstrapOverride::new(KEY, "127.0.0.1:61003");
    for (inputs, kind, supplied) in [
        (
            vec![valid, valid],
            BootstrapOverrideErrorKind::DuplicateKey,
            "127.0.0.1:61003",
        ),
        (
            vec![BootstrapOverride::new(KEY, "secret_value")],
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
            assert_eq!(error.extended_key(), Some(EXTENDED));
            assert_eq!(error.key(), None);
            assert!(!format!("{error} {error:?}").contains(supplied));
        }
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
    let layer = server(Some(address(1)));
    let built = whole(
        BootstrapSchemaVersion::V1,
        layer.clone(),
        database(None),
        logging(None, None, None),
        query(None, None),
    );
    assert_eq!(built.server(), &layer);
    assert_eq!(layer.grpc_listen(), None);
    assert_eq!(
        layer.with_grpc_listen(Some(address(2))).grpc_listen(),
        Some(address(2))
    );
}
