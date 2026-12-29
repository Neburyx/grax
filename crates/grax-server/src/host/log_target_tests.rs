//! The log in a file, from its settings to a writer that never returns. A run that installs a log
//! is made in a bounded child, as it takes the process's log.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use grax_wire::{proto, WIRE_VERSION};
use prost::Message;

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::serving_tests::h2;
use super::{run_host, ExitClass, HostRun, HostStop};

#[path = "../../tests/support/query.rs"]
mod query;

const BOUND: Duration = Duration::from_secs(20);

/// The settings of a log to `file`.
fn to_file(file: &str) -> [String; 4] {
    let file = format!("logging.file={file}");
    ["--set", "logging.destination=file", "--set", &file].map(str::to_owned)
}

fn run(fixture: &Fixture, arguments: &[&str]) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    grax_storage::raise_open_file_limit();
    let run = run_host(input(&fixture.root, arguments, &error));
    (run, error.lines())
}

#[test]
fn a_log_file_that_cannot_be_used_refuses_the_start_and_makes_no_database() {
    let fixture = Fixture::new("log-refused");
    let to = |file: &str| to_file(file).to_vec();
    let cases = [
        (to_file("x")[..2].to_vec(), "reason=file_missing"),
        (to(""), "reason=file_empty"),
        (to("grax.db"), "reason=file_in_database_directory"),
        (to("none/server.log"), "reason=file_folder_missing"),
        (to("folder"), "reason=file_not_regular"),
    ];
    fs::create_dir(fixture.root.join("folder")).unwrap();
    for (arguments, reason) in cases {
        let arguments: Vec<_> = arguments.iter().map(String::as_str).collect();
        let (run, lines) = run(&fixture, &arguments);
        assert_eq!(
            run.exit_class(),
            ExitClass::ConfigurationInvalid,
            "{lines:?}"
        );
        let said = format!("detail=logging {reason}");
        assert!(lines.iter().any(|line| line.contains(&said)), "{lines:?}");
        assert!(!fixture.database().exists(), "{reason}");
    }
}

#[test]
fn settings_of_a_log_file_are_left_unused_where_the_log_goes_to_a_stream() {
    if in_module_child(
        "log_target_tests",
        "settings_of_a_log_file_are_left_unused_where_the_log_goes_to_a_stream",
        unused,
    )
    .is_some()
    {}
}

fn unused() {
    let fixture = Fixture::new("log-unused");
    let config = fixture.root.join("server.toml");
    fs::write(&config, "config_version = 1\n[logging]\nfiles = 3\n").unwrap();
    let config = config.to_str().unwrap();
    let file = "logging.file=none/server.log";
    let (run, lines) = run(&fixture, &["--config", config, "--set", file]);
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    for key in ["logging.file", "logging.files"] {
        let said = format!("event=setting_unused key={key}");
        assert_eq!(
            lines.iter().filter(|line| **line == said).count(),
            1,
            "{lines:?}"
        );
    }
    assert!(!lines
        .iter()
        .any(|line| line.contains("key=logging.file_max_mib") && line.contains("unused")));
}

#[test]
fn the_log_goes_to_the_file_without_colour_codes() {
    if in_module_child(
        "log_target_tests",
        "the_log_goes_to_the_file_without_colour_codes",
        filed,
    )
    .is_some()
    {}
}

/// The path is the configuration file's, and so is its base.
fn filed() {
    let fixture = Fixture::new("log-filed");
    let folder = fixture.root.join("etc");
    fs::create_dir(&folder).unwrap();
    let config = folder.join("server.toml");
    let database = fixture.database();
    let text = format!(
        "config_version = 1\n[logging]\ndestination = \"file\"\nfile = \"server.log\"\n\
         [database]\npath = {database:?}\n"
    );
    fs::write(&config, text).unwrap();
    let error = Captured::default();
    let mut input = input(
        &fixture.root,
        &["--config", config.to_str().unwrap()],
        &error,
    );
    // Whether the error stream has each such line by the time the file is given it.
    let (seen, identity) = mpsc::channel();
    let so_far = error.clone();
    input.probes.required_watch = Some(Box::new(move || {
        let has = |line: &String| line.ends_with("event=identity");
        let _ = seen.send(so_far.lines().iter().any(has));
    }));
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert_eq!(identity.try_iter().next(), Some(true), "{lines:?}");
    let written = fs::read_to_string(folder.join("server.log")).unwrap();
    assert!(
        written.lines().next().unwrap().ends_with("event=identity"),
        "{written}"
    );
    // An event of the log's own, from the server, beside the lines the host waits for.
    assert!(written.contains(" INFO "), "{written}");
    assert!(!written.contains('\u{1b}'), "{written:?}");
}

#[test]
fn a_relative_log_file_is_known_by_the_place_it_names() {
    let fixture = Fixture::new("log-place");
    let folder = fixture.root.join("etc");
    fs::create_dir(&folder).unwrap();
    let config = folder.join("server.toml");
    fs::write(
        &config,
        "config_version = 1\n[logging]\nfile = \"server.log\"\n",
    )
    .unwrap();
    let plan = |arguments: &[&str]| {
        let mut all = vec!["--config".into(), config.clone().into_os_string()];
        all.extend(arguments.iter().map(Into::into));
        super::configure(all, Vec::new(), Some(&fixture.root)).unwrap_or_else(|_| panic!("refused"))
    };
    let from_the_file = plan(&[]);
    let from_the_command_line = plan(&["--set", "logging.file=server.log"]);
    assert_ne!(
        from_the_file.effective_config().digest(),
        from_the_command_line.effective_config().digest()
    );
}

/// The metrics, over a connection of their own.
fn metrics(address: SocketAddr) -> String {
    let mut stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

#[test]
fn a_log_file_that_takes_no_line_holds_no_statement_up() {
    if in_module_child(
        "log_target_tests",
        "a_log_file_that_takes_no_line_holds_no_statement_up",
        stuck,
    )
    .is_some()
    {}
}

fn stuck() {
    grax_storage::raise_open_file_limit();
    let fixture = Fixture::new("log-stuck");
    let settings = to_file("server.log");
    let mut arguments: Vec<_> = settings.iter().map(String::as_str).collect();
    arguments.extend(["--set", "shutdown.log_join_ms=300"]);
    let error = Captured::default();
    let stop = HostStop::new();
    let mut input = input(&fixture.root, &arguments, &error).with_stop(stop.clone());
    input.probes.stop_when_served = false;
    // Never sent on, so the first write of the log's thread never returns.
    let (_held, never) = mpsc::channel::<()>();
    let (entered, stalled) = mpsc::channel();
    input.probes.log_stall = Some(Box::new(move || {
        let _ = entered.send(());
        let _ = never.recv();
    }));
    let run = thread::spawn(move || run_host(input));
    let until = Instant::now() + BOUND;
    let [web, grpc]: [SocketAddr; 2] = loop {
        let lines = error.lines();
        let said = |protocol: &str| {
            let start = format!("event=listening protocol={protocol} address=");
            let mut said = lines.iter().filter_map(|line| line.split_once(&start));
            said.next().map(|(_, address)| address.parse().unwrap())
        };
        if let (Some(http), Some(grpc)) = (said("http"), said("grpc")) {
            break [http, grpc];
        }
        assert!(!run.is_finished() && Instant::now() < until, "{lines:?}");
        thread::sleep(Duration::from_millis(10));
    };
    // More events than the queue takes.
    for _ in 0..5000 {
        tracing::info!("filler");
    }
    stalled.recv_timeout(BOUND).unwrap();

    for (call, (statement, mode)) in [
        (1, ("CREATE (:Item)", "write")),
        (2, ("MATCH (n:Item) RETURN n", "read")),
    ] {
        let answer = query::http(web, call, statement, mode);
        assert!(!answer.contains("\"code\":"), "{answer}");
    }
    for (call, statement, mode) in [
        (3, "CREATE (:Item)", proto::ExecutionMode::Write),
        (4, "MATCH (n:Item) RETURN n", proto::ExecutionMode::Read),
    ] {
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            mode: mode as i32,
            query_handle: Some(proto::QueryHandle {
                value: query::handle(call),
            }),
            ..Default::default()
        };
        let answered = h2::request(grpc, "/grax.v1.Grax/Run", &request.encode_to_vec());
        assert!(!answered.is_empty(), "{statement}");
    }
    // Writes sent together, so that some share a commit.
    thread::scope(|scope| {
        for call in 10..26 {
            scope.spawn(move || {
                let answer = query::http(web, call, "CREATE (:Item)", "write");
                assert!(!answer.contains("\"code\":"), "{answer}");
            });
        }
    });
    let metrics = metrics(web);
    let dropped = metrics
        .lines()
        .find(|line| !line.starts_with('#') && line.contains("log") && line.contains("dropped"))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|count| count.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("{metrics}"));
    assert!(dropped > 0, "{metrics}");
    // The file's own count is there beside it: nothing was tried and lost.
    let none = |line: &str| line == "store_log_write_failures_total 0";
    assert!(metrics.lines().any(none), "{metrics}");

    let asked = Instant::now();
    stop.request();
    let run = run.join().unwrap();
    assert!(asked.elapsed() < BOUND, "{:?}", asked.elapsed());
    assert_eq!(
        run.exit_class(),
        ExitClass::ShutdownStepFailed,
        "{:?}",
        error.lines()
    );
}
