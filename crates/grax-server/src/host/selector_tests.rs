//! Each selector, in process, over a new database and over one that is there.

use grax_storage::{path_is_claimed_for_test, Database as Storage};

use super::open_tests::{in_module_children, input, prepared, Captured};
use super::selectors::{NAMES, VARIABLE};
use super::{run_host, ExitClass, HostRun};
use crate::hosted::ReleaseStatus;

/// The class and the `detail=` of the run that `name` fails.
fn expected(name: &str) -> (ExitClass, &'static str) {
    use ExitClass::{ServiceRefused, StorageRefused, TaskPanicked};
    match name {
        "scheduler-fail" => (StorageRefused, "io "),
        "scheduler-panic" => (TaskPanicked, "startup location=scheduler.rs:"),
        "facade-panic" => (TaskPanicked, "startup location=selectors.rs:"),
        "service-panic" => (TaskPanicked, "startup location=hosted.rs:"),
        "facade-refused" | "service-capacity" => (ServiceRefused, "service error=Resource"),
        "log-refused" => (ServiceRefused, "logging error=AlreadyInitialized"),
        "identity-line" | "grpc-line" | "report-line" => {
            (ServiceRefused, "logging error=BrokenPipe")
        }
        "service-claimed" => (ServiceRefused, "service error=Core"),
        "handover-panic" | "serving-panic" => (TaskPanicked, "serving location="),
        other => panic!("no expectation for {other}"),
    }
}

/// A run over `directory` with the variable set to each of `values`.
fn selected(directory: &std::path::Path, values: &[&str]) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    let mut input = input(directory, &["--set", "logging.filter=warn"], &error);
    input.environment = values
        .iter()
        .map(|value| (VARIABLE.into(), value.into()))
        .collect();
    let run = run_host(input);
    (run, error.lines())
}

fn said(lines: &[String], start: &str) -> usize {
    lines.iter().filter(|line| line.starts_with(start)).count()
}

#[test]
fn every_named_failure_fires_once_and_leaves_the_path_free() {
    in_module_children(
        "selector_tests",
        "every_named_failure_fires_once_and_leaves_the_path_free",
        NAMES.len() * 2,
        |taken| {
            for name in NAMES {
                for existing in [false, true] {
                    if !taken.take() {
                        continue;
                    }
                    let fixture = prepared("selected", existing);
                    let context = format!("{name} existing={existing}");
                    let (run, lines) = selected(&fixture.root, &[name]);

                    let (class, detail) = expected(name);
                    assert_eq!(run.exit_class(), class, "{context}: {lines:?}");
                    let selector = format!("event=selector name={name}");
                    assert_eq!(said(&lines, &selector), 1, "{context}: {lines:?}");
                    assert_eq!(said(&lines, "event=failed "), 1, "{context}: {lines:?}");
                    let failed = lines
                        .iter()
                        .find(|line| line.starts_with("event=failed "))
                        .unwrap();
                    assert!(
                        failed.contains(&format!(" detail={detail}")),
                        "{context}: {failed}"
                    );
                    assert!(
                        matches!(run.close_status(), Some(ReleaseStatus::Released { .. })),
                        "{context}: {lines:?}"
                    );
                    drop(run);
                    let path = fixture.database();
                    assert!(!path_is_claimed_for_test(&path).unwrap(), "{context}");
                    drop(Storage::open(&path).expect("it opens again"));
                }
            }
        },
    );
}

#[test]
fn a_name_that_is_not_one_selector_is_refused_before_the_database() {
    let fixture = prepared("selected-unknown", false);
    for values in [&["no-such-failure"][..], &["facade-panic", "facade-panic"]] {
        let (run, lines) = selected(&fixture.root, values);
        assert_eq!(run.exit_class(), ExitClass::ConfigurationInvalid);
        assert_eq!(said(&lines, "event=selector "), 0, "{lines:?}");
        assert_eq!(
            said(
                &lines,
                "event=failed exit=configuration_invalid detail=selector "
            ),
            1,
            "{lines:?}"
        );
        assert!(!fixture.database().exists(), "{lines:?}");
    }
}
