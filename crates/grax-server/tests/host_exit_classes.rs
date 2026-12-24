//! The host entry and the `grax-server` binary: inputs, diagnostics and exit numbers.

use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{
    resolve_and_validate_bootstrap, run_host, BootstrapOverride, BootstrapResolutionContext,
    ExitClass, HostInput,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The keys in the order they are reported, each with a valid value. `config_version` has none: only
/// a file sets it.
const KEYS: [(&str, Option<&str>); 15] = [
    ("config_version", None),
    ("server.listen", Some("127.0.0.1:8001")),
    ("database.path", Some("other.db")),
    ("logging.filter", Some("debug")),
    ("logging.format", Some("json")),
    ("logging.destination", Some("stdout")),
    ("query.default_deadline_ms", Some("33")),
    ("query.max_deadline_ms", Some("400000")),
    ("server.grpc_listen", Some("127.0.0.1:8002")),
    ("shutdown.reader_drain_ms", Some("101")),
    ("shutdown.transport_join_ms", Some("102")),
    ("shutdown.runtime_teardown_ms", Some("103")),
    ("shutdown.log_join_ms", Some("104")),
    ("storage.close_time_limit_ms", None),
    ("storage.backup_root", None),
];

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!(
                "host-exit-{}",
                ID.fetch_add(1, Ordering::Relaxed)
            ))
            .unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.cleanup.checked_cleanup();
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Captured {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

struct Outcome {
    class: ExitClass,
    error: String,
}

impl Outcome {
    /// The lines after the common engine prefix, which every line must carry.
    fn lines(&self) -> Vec<&str> {
        self.error
            .lines()
            .map(|line| {
                line.strip_prefix("engine_identity=rocksdb ")
                    .unwrap_or_else(|| panic!("unprefixed line: {line}"))
            })
            .collect()
    }

    fn source_of(&self, key: &str) -> &str {
        let start = format!("event=setting key={key} source=");
        self.lines()
            .into_iter()
            .find_map(|line| line.strip_prefix(&start))
            .unwrap_or_else(|| panic!("no line for {key}: {}", self.error))
    }

    fn assert_refused(&self, failure: &str) {
        assert_eq!(self.class, ExitClass::ConfigurationInvalid, "{failure}");
        assert_eq!(
            self.lines(),
            [
                "event=starting".to_owned(),
                format!("event=failed exit=configuration_invalid {failure}"),
            ]
        );
    }
}

fn pairs(environment: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
    environment
        .iter()
        .map(|(name, value)| (name.into(), value.into()))
        .collect()
}

fn host(
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    invocation_directory: Option<PathBuf>,
) -> Outcome {
    let output = Captured::default();
    let error = Captured::default();
    let input = HostInput::new(
        arguments,
        environment,
        invocation_directory,
        Box::new(output.clone()),
        Box::new(error.clone()),
    );
    // A run that does not return fails the test instead of hanging it.
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || done.send(run_host(input)));
    let run = result
        .recv_timeout(Duration::from_secs(60))
        .expect("the run did not end");
    assert_eq!(output.text(), "", "nothing belongs on the output stream");
    Outcome {
        class: run.exit_class(),
        error: error.text(),
    }
}

fn run(fixture: &Fixture, arguments: &[&str], environment: &[(&str, &str)]) -> Outcome {
    host(
        arguments.iter().map(OsString::from).collect(),
        pairs(environment),
        Some(fixture.root.clone()),
    )
}

/// The digest the resolver gives for these command-line pairs.
fn digest_of(fixture: &Fixture, pairs: &[(&str, &str)]) -> String {
    let pairs: Vec<_> = pairs
        .iter()
        .map(|(key, value)| BootstrapOverride::new(key, value))
        .collect();
    let context = BootstrapResolutionContext::InvocationDirectory(&fixture.root);
    resolve_and_validate_bootstrap(context, &[], &pairs)
        .unwrap()
        .effective_config()
        .digest()
        .to_string()
}

fn summary(digest: &str) -> String {
    format!("event=configuration schema=1 digest={digest}")
}

const CLOSED: &str = "event=database_close status=released";

/// The last two lines of a clean run: the digest, then the release.
fn assert_ends_clean(outcome: &Outcome, digest: &str, context: &str) {
    let lines = outcome.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [summary(digest).as_str(), CLOSED],
        "{context}"
    );
}

#[test]
fn exit_numbers_are_stable() {
    assert_eq!(
        [
            ExitClass::Clean,
            ExitClass::ConfigurationInvalid,
            ExitClass::StorageRefused,
            ExitClass::ServiceRefused,
            ExitClass::ListenerBindFailure,
            ExitClass::TaskPanicked,
            ExitClass::ShutdownStepFailed,
        ]
        .map(ExitClass::code),
        [0, 2, 3, 4, 5, 6, 7]
    );
}

#[test]
fn a_default_run_creates_the_default_database_and_reports_every_key_and_the_digest() {
    let fixture = Fixture::new();
    // A file of the usual name that no one selected is neither read nor changed.
    let unselected = fixture.root.join("grax.toml");
    std::fs::write(&unselected, "not a configuration").unwrap();
    let outcome = run(&fixture, &[], &[]);
    let digest = digest_of(&fixture, &[]);

    let mut expected = vec!["event=starting".to_owned(), "database=created".to_owned()];
    expected.extend(
        KEYS.iter()
            .map(|(key, _)| format!("event=setting key={key} source=default")),
    );
    expected.push(summary(&digest));
    expected.push(CLOSED.to_owned());
    assert_eq!(outcome.class, ExitClass::Clean);
    assert_eq!(outcome.lines(), expected);
    // The unselected file and the database, and nothing else.
    assert_eq!(std::fs::read_dir(&fixture.root).unwrap().count(), 2);
    assert!(fixture.root.join("grax.db").is_dir());
    assert_eq!(
        std::fs::read_to_string(unselected).unwrap(),
        "not a configuration"
    );
}

#[test]
fn each_environment_name_sets_its_own_key() {
    let fixture = Fixture::new();
    for (key, value) in KEYS {
        let Some(value) = value else { continue };
        // Every variable is the key in capitals with the dot as an underscore.
        let variable = format!("GRAX_{}", key.to_ascii_uppercase().replace('.', "_"));
        let outcome = run(&fixture, &[], &[(&variable, value)]);
        assert_eq!(outcome.class, ExitClass::Clean, "{key}: {}", outcome.error);
        let digest = digest_of(&fixture, &[(key, value)]);
        assert_ne!(digest, digest_of(&fixture, &[]), "{key}: a default value");
        assert_ends_clean(&outcome, &digest, key);
        for (other, _) in KEYS {
            let source = if other == key {
                "environment"
            } else {
                "default"
            };
            assert_eq!(outcome.source_of(other), source, "{key} set, {other} read");
        }
    }
}

#[test]
fn file_environment_and_command_line_each_win_their_key() {
    let fixture = Fixture::new();
    std::fs::write(
        fixture.root.join("grax.toml"),
        "config_version = 1\n[server]\nlisten = \"127.0.0.1:8001\"\n[logging]\nformat = \"json\"\n[shutdown]\nlog_join_ms = 10\n[storage]\nclose_time_limit_ms = 1000\n",
    )
    .unwrap();
    let outcome = run(
        &fixture,
        &[
            "--set",
            "shutdown.log_join_ms=12",
            "--config",
            "grax.toml",
            "--set",
            "query.max_deadline_ms=400000",
        ],
        &[
            ("GRAX_LOGGING_FORMAT", "compact"),
            ("GRAX_SHUTDOWN_LOG_JOIN_MS", "11"),
        ],
    );
    assert_eq!(outcome.class, ExitClass::Clean, "{}", outcome.error);
    assert_eq!(outcome.source_of("server.listen"), "file");
    assert_eq!(outcome.source_of("logging.format"), "environment");
    assert_eq!(outcome.source_of("shutdown.log_join_ms"), "command_line");
    assert_eq!(outcome.source_of("storage.close_time_limit_ms"), "file");
    assert_eq!(outcome.source_of("query.max_deadline_ms"), "command_line");
    assert_eq!(outcome.source_of("database.path"), "default");
}

#[test]
fn a_bad_command_line_is_refused_without_echoing_it() {
    let fixture = Fixture::new();
    for (arguments, failure) in [
        (
            &["secret_marker"][..],
            "detail=arguments error=UnknownArgument",
        ),
        (
            &["--config=secret_marker"],
            "detail=arguments error=UnknownArgument",
        ),
        (&["--config"], "detail=arguments error=MissingValue"),
        (&["--set"], "detail=arguments error=MissingValue"),
        (
            &["--set", "secret_marker"],
            "detail=arguments error=MissingSeparator",
        ),
        (
            &["--config", "secret_marker", "--config", "secret_marker"],
            "detail=arguments error=RepeatedConfig",
        ),
        (
            &[
                "--set",
                "logging.format=json",
                "--set",
                "logging.format=json",
            ],
            "detail=override error=DuplicateKey key=logging.format source=Cli",
        ),
        (
            &["--set", "secret_marker=1"],
            "detail=override error=NonAllowlistedKey source=Cli",
        ),
        (
            &["--set", "config_version=secret_marker"],
            "detail=override error=NonAllowlistedKey source=Cli",
        ),
        (
            &["--set", "shutdown.log_join_ms=secret_marker"],
            "detail=override error=InvalidType key=shutdown.log_join_ms source=Cli",
        ),
        (
            &["--set", "storage.close_time_limit_ms=30000"],
            "detail=override error=NonAllowlistedKey source=Cli",
        ),
        (
            &["--set", "shutdown.close_ms=30000"],
            "detail=override error=NonAllowlistedKey source=Cli",
        ),
        (
            &["--set", "logging.format=secret_marker"],
            "detail=override error=InvalidType key=logging.format source=Cli",
        ),
    ] {
        run(&fixture, arguments, &[]).assert_refused(failure);
    }
}

#[test]
fn a_bad_environment_is_refused_and_unrelated_variables_are_ignored() {
    let fixture = Fixture::new();
    for prefix in [
        "SERVER", "DATABASE", "LOGGING", "QUERY", "SHUTDOWN", "STORAGE",
    ] {
        let name = format!("GRAX_{prefix}_SECRET_MARKER");
        run(&fixture, &[], &[(&name, "secret_marker")])
            .assert_refused("detail=environment error=UnknownName");
    }
    // The file-only key has no variable, and the one it replaced is gone.
    for name in ["GRAX_STORAGE_CLOSE_TIME_LIMIT_MS", "GRAX_SHUTDOWN_CLOSE_MS"] {
        run(&fixture, &[], &[(name, "30000")])
            .assert_refused("detail=environment error=UnknownName");
    }
    run(
        &fixture,
        &[],
        &[
            ("GRAX_LOGGING_FORMAT", "json"),
            ("GRAX_LOGGING_FORMAT", "json"),
        ],
    )
    .assert_refused("detail=override error=DuplicateKey key=logging.format source=Environment");

    let outcome = run(
        &fixture,
        &[],
        &[
            ("GRAX_OTHER", "x"),
            ("GRAX_SERVER", "x"),
            ("XGRAX_SERVER_LISTEN", "x"),
            ("RUST_LOG", "x"),
            ("PATH", "x"),
        ],
    );
    assert_eq!(outcome.class, ExitClass::Clean, "{}", outcome.error);
}

#[cfg(unix)]
#[test]
fn input_that_is_not_text_is_refused_only_where_the_host_reads_it() {
    use std::os::unix::ffi::OsStringExt;

    let fixture = Fixture::new();
    let bytes = || OsString::from_vec(b"secret_marker\xff".to_vec());
    let directory = Some(fixture.root.clone());
    host(vec![bytes()], Vec::new(), directory.clone())
        .assert_refused("detail=arguments error=UnknownArgument");
    host(vec!["--set".into(), bytes()], Vec::new(), directory.clone())
        .assert_refused("detail=arguments error=NotText");
    host(
        Vec::new(),
        vec![("GRAX_DATABASE_PATH".into(), bytes())],
        directory.clone(),
    )
    .assert_refused("detail=environment error=NotText key=database.path");
    let reserved = OsString::from_vec(b"GRAX_QUERY_\xff".to_vec());
    host(Vec::new(), vec![(reserved, "x".into())], directory.clone())
        .assert_refused("detail=environment error=UnknownName");
    let unrelated = host(Vec::new(), vec![(bytes(), bytes())], directory);
    assert_eq!(unrelated.class, ExitClass::Clean, "{}", unrelated.error);
}

#[test]
fn a_bad_file_or_resolved_value_is_refused_by_name() {
    let fixture = Fixture::new();
    run(&fixture, &["--config", "secret_marker"], &[])
        .assert_refused("detail=configuration_file error=NotFound");
    let kind = std::fs::read_to_string(&fixture.root).unwrap_err().kind();
    run(&fixture, &["--config", "."], &[])
        .assert_refused(&format!("detail=configuration_file error={kind:?}"));
    std::fs::write(fixture.root.join("binary"), b"secret_marker\xff").unwrap();
    run(&fixture, &["--config", "binary"], &[])
        .assert_refused("detail=configuration_file error=InvalidData");

    for (body, failure) in [
        (
            "[storage]\nclose_time_limit_ms = \"secret_marker\"",
            "detail=configuration_file error=InvalidType key=storage.close_time_limit_ms",
        ),
        (
            "[server]\nlisten = \"secret_marker\"",
            "detail=configuration_file error=InvalidValue key=server.listen",
        ),
        (
            "secret_marker = 1",
            "detail=configuration_file error=UnknownKey key=root",
        ),
        (
            "[server]\nlisten = \"192.0.2.77:61000\"",
            "detail=listener error=UnsafeBind",
        ),
        (
            "[database]\npath = \"secret_marker/db\"",
            "detail=database_path error=InvalidParent",
        ),
        (
            "[logging]\nfilter = \"debug\"\n[query]\ndefault_deadline_ms = 0",
            "detail=deadline_policy error=DeadlinePolicy",
        ),
    ] {
        std::fs::write(
            fixture.root.join("grax.toml"),
            format!("config_version = 1\n{body}\n"),
        )
        .unwrap();
        run(&fixture, &["--config", "grax.toml"], &[]).assert_refused(failure);
    }
    run(&fixture, &["--set", "logging.filter=secret_marker["], &[])
        .assert_refused("detail=logging error=InvalidFilter");
}

#[test]
fn a_bad_backup_root_refuses_the_start_before_the_database() {
    let fixture = Fixture::new();
    let configure = |root: &str| {
        std::fs::write(
            fixture.root.join("grax.toml"),
            format!(
                "config_version = 1\n[database]\npath = \"db\"\n[storage]\nbackup_root = \"{root}\"\n"
            ),
        )
        .unwrap();
        run(&fixture, &["--config", "grax.toml"], &[])
    };

    configure("secret_marker").assert_refused(
        "detail=configuration_file error=SemanticValidation key=storage.backup_root",
    );
    assert!(
        !fixture.root.join("db").exists(),
        "the database was created"
    );

    std::fs::create_dir(fixture.root.join("secret_marker")).unwrap();
    let accepted = configure("secret_marker");
    assert_eq!(accepted.class, ExitClass::Clean, "{}", accepted.error);
    assert_eq!(accepted.source_of("storage.backup_root"), "file");
    assert!(
        !accepted.error.contains("secret_marker"),
        "{}",
        accepted.error
    );
}

#[test]
fn accepted_values_never_appear() {
    let fixture = Fixture::new();
    std::fs::write(
        fixture.root.join("selected_marker.toml"),
        "config_version = 1\n[database]\npath = \"file_marker.db\"\n[server]\ngrpc_listen = \"127.0.0.1:61001\"\n[storage]\nclose_time_limit_ms = 1618033\n",
    )
    .unwrap();
    let outcome = run(
        &fixture,
        &[
            "--config",
            "selected_marker.toml",
            "--set",
            "shutdown.log_join_ms=2718281",
        ],
        &[
            ("GRAX_LOGGING_FILTER", "secret_marker=debug"),
            ("GRAX_SERVER_LISTEN", "127.0.0.1:61000"),
        ],
    );
    assert_eq!(outcome.class, ExitClass::Clean, "{}", outcome.error);
    assert_eq!(outcome.source_of("database.path"), "file");
    assert_eq!(outcome.source_of("storage.close_time_limit_ms"), "file");

    // The digest is hexadecimal and may hold any run of digits; nothing else is left out.
    let digest = outcome.error.rsplit_once("digest=").unwrap().1;
    let digest = digest.split_once('\n').unwrap().0;
    assert_eq!(digest.len(), 16);
    let shown = outcome.error.replace(digest, "");
    for supplied in [
        "marker",
        "61000",
        "61001",
        "2718281",
        "2718.281",
        "1618033",
        "1618.033",
        fixture.root.to_str().unwrap(),
    ] {
        assert!(!shown.contains(supplied), "{supplied}: {shown}");
    }
}

#[test]
fn relative_paths_are_taken_from_the_captured_directory_and_the_selected_file() {
    let fixture = Fixture::new();
    let config = fixture.root.join("conf");
    std::fs::create_dir_all(config.join("data")).unwrap();
    std::fs::write(
        config.join("grax.toml"),
        "config_version = 1\n[database]\npath = \"data/db\"\n",
    )
    .unwrap();
    let arguments = ["--config", "conf/grax.toml"];
    let outcome = run(&fixture, &arguments, &[]);
    assert_eq!(outcome.class, ExitClass::Clean, "{}", outcome.error);

    // The same database path is not taken from the invocation directory.
    std::fs::rename(config.join("data"), fixture.root.join("data")).unwrap();
    run(&fixture, &arguments, &[]).assert_refused("detail=database_path error=InvalidParent");

    // With no file selected it is.
    let outcome = run(&fixture, &["--set", "database.path=data/db"], &[]);
    assert_eq!(outcome.class, ExitClass::Clean, "{}", outcome.error);
}

#[test]
fn a_missing_invocation_directory_refuses_only_what_needs_one() {
    let fixture = Fixture::new();
    let file = fixture.root.join("grax.toml");
    std::fs::write(&file, "config_version = 1\n").unwrap();
    let set = |path: PathBuf| {
        let mut pair = OsString::from("database.path=");
        pair.push(path);
        vec![OsString::from("--set"), pair]
    };

    host(Vec::new(), Vec::new(), None)
        .assert_refused("detail=database_path error=InvalidResolutionBase");
    host(
        vec!["--config".into(), "grax.toml".into()],
        Vec::new(),
        None,
    )
    .assert_refused("detail=invocation_directory error=NotFound");
    host(
        vec!["--config".into(), "grax.toml".into()],
        Vec::new(),
        Some("relative".into()),
    )
    .assert_refused("detail=invocation_directory error=NotFound");

    let absolute = host(set(fixture.root.join("db")), Vec::new(), None);
    assert_eq!(absolute.class, ExitClass::Clean, "{}", absolute.error);
    let selected = host(vec!["--config".into(), file.into()], Vec::new(), None);
    assert_eq!(selected.class, ExitClass::Clean, "{}", selected.error);
}

/// Run the built binary in the fixture, without the host's variables of this process, and end it if
/// it outlives the bound.
fn binary(
    fixture: &Fixture,
    arguments: &[OsString],
    environment: &[(&str, &str)],
) -> (i32, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    let mut child = command
        .args(arguments)
        .envs(environment.iter().copied())
        .current_dir(&fixture.root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the binary did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    // The few lines written fit a pipe, so the child never waits for a reader.
    let (mut output, mut error) = (String::new(), String::new());
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut output)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut error)
        .unwrap();
    assert_eq!(output, "");
    (status.code().expect("an exit number"), error)
}

#[test]
fn the_binary_passes_its_inputs_in_and_the_exit_number_out() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.root.join("data")).unwrap();
    let relative = ["--set", "database.path=data/db"].map(OsString::from);
    let (code, error) = binary(&fixture, &relative, &[("GRAX_LOGGING_FORMAT", "json")]);
    assert_eq!(code, 0, "{error}");
    assert!(error.starts_with("engine_identity=rocksdb event=starting\n"));
    for line in [
        "key=database.path source=command_line",
        "key=logging.format source=environment",
    ] {
        assert!(error.contains(line), "{error}");
    }

    let (code, error) = binary(&fixture, &[], &[("GRAX_SHUTDOWN_LOG_JOIN_MS", "0")]);
    assert_eq!(code, 2, "{error}");
    assert!(error.ends_with(
        "event=failed exit=configuration_invalid detail=deadline_policy error=DeadlinePolicy\n"
    ));

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let argument = OsString::from_vec(b"\xff".to_vec());
        let (code, error) = binary(&fixture, &[argument], &[]);
        assert_eq!(code, 2, "{error}");
        assert!(error.ends_with("detail=arguments error=UnknownArgument\n"));
    }
}
