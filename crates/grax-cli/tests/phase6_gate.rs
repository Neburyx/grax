//! Phase 6 Slice 8, sub-slice 8b: canonical CLI acceptance witnesses composing already-landed
//! `grax-cli` behavior under the approved dotted `phase6_gate::` testcase namespace. These
//! witnesses drive the same public seams the detailed regressions in `local_open_dispatch.rs`/
//! `administration.rs` already exercise; they do not reimplement rendering or job dispatch.

#![forbid(unsafe_code)]

#[path = "support/mod.rs"]
mod support;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use support::{database, diagnostics, loopback, process};

fn temporary_database(
    tag: &str,
    initialize: impl FnOnce(&grax_storage::Database),
) -> (TemporaryCleanupAuthority, std::path::PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    initialize(database.handle());
    drop(database);
    (authority, path)
}

mod phase6_gate {
    use super::*;

    /// AC8b-4 (job IDs): a `CREATE INDEX`/`DROP INDEX` pair returns two distinct job ids, and
    /// neither registration's own render claims synchronous completion (no `ONLINE`/`REMOVED`
    /// anywhere in the captured output) -- mirroring `local_open_dispatch.rs`'s established
    /// `sugar_registration_ids_feed_directly_into_index_job` capture half, through the real
    /// compiled binary.
    #[test]
    fn meta_commands() {
        let (authority, path) = temporary_database("phase6-gate-meta-commands", |_| {});

        const LABEL: &str = "Phase6GateMetaCommandsMarker";
        const PROPERTY: &str = "email";

        let input =
            format!("CREATE INDEX ON :{LABEL}({PROPERTY});\nDROP INDEX ON :{LABEL}({PROPERTY});\n");
        let output =
            process::run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());
        assert!(output.status.success());
        assert_eq!(output.stderr, b"");

        let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
        let job_lines: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Job ")).collect();
        assert_eq!(
            job_lines.len(),
            2,
            "expected exactly one create render and one drop render, got: {stdout:?}"
        );

        let job_id_of = |line: &str| -> u32 {
            line.strip_prefix("Job ")
                .and_then(|rest| rest.split(':').next())
                .and_then(|id| id.parse().ok())
                .unwrap_or_else(|| panic!("could not parse job id from line: {line:?}"))
        };
        let create_job_id = job_id_of(job_lines[0]);
        let drop_job_id = job_id_of(job_lines[1]);
        assert_ne!(
            create_job_id, drop_job_id,
            "create and drop must return distinct job ids"
        );

        assert!(
            !stdout.contains("ONLINE") && !stdout.contains("REMOVED"),
            "a registration render must never claim synchronous completion, got: {stdout:?}"
        );

        authority.checked_cleanup().unwrap();
    }

    /// AC8b-4 (progress/error plus terminal truth): `:index-job <id>` against a freshly created
    /// job observes a real early state (`BUILDING`, via genuine background-scheduler timing,
    /// tolerant of an already-`ONLINE` fast scheduler exactly like the established
    /// `administration_commands_stay_bound_to_the_current_target_across_switches` precedent).
    ///
    /// `ONLINE`/`FAILED`/`CANCELLED`/`REMOVED` are proven deterministically by composing the same
    /// landed `grax_cli::index_job_to_wire`/`render_index_job` pipeline `:index-job` itself calls
    /// (`crates/grax-cli/src/administration.rs`), fed synthetic `grax::IndexJobView` values --
    /// this is the same reasoning `administration.rs`'s own
    /// `index_job_to_wire_and_render_index_job_cover_all_six_states` unit test already gives for
    /// why real scheduler-driven completion timing is not a deterministic, repeatable way to
    /// reach these terminal states, per the sub-slices document's own "must not race an
    /// asynchronous job into one assumed terminal state" concern. This composes the landed
    /// behavior rather than reimplementing it.
    #[test]
    fn index_job_status() {
        let (authority, path) = temporary_database("phase6-gate-index-job-status", |_| {});

        const LABEL: &str = "Phase6GateIndexJobStatusMarker";
        const PROPERTY: &str = "value";

        let create_output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            format!("CREATE INDEX ON :{LABEL}({PROPERTY});\n").as_bytes(),
        );
        assert!(create_output.status.success());
        let create_stdout =
            String::from_utf8(create_output.stdout).expect("stdout should be valid UTF-8");
        let create_line = create_stdout
            .lines()
            .find(|l| l.starts_with("Job "))
            .unwrap_or_else(|| panic!("no job registration line in: {create_stdout:?}"));
        let job_id: u32 = create_line
            .strip_prefix("Job ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("could not parse job id from line: {create_line:?}"));

        let status_output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            format!(":index-job {job_id}\n").as_bytes(),
        );
        assert!(status_output.status.success());
        let status_stdout =
            String::from_utf8(status_output.stdout).expect("stdout should be valid UTF-8");
        let status_line = status_stdout
            .lines()
            .find(|l| l.starts_with(&format!("Job {job_id}:")) && l.contains("kind="))
            .unwrap_or_else(|| {
                panic!("no :index-job render for job {job_id} in: {status_stdout:?}")
            });
        assert!(
            status_line.contains("state=BUILDING") || status_line.contains("state=ONLINE"),
            "expected an early real state (BUILDING or an already-fast-scheduled ONLINE), got: \
             {status_line:?}"
        );

        authority.checked_cleanup().unwrap();

        let no_progress_no_error = grax::IndexJobView {
            job_id: 99,
            kind: grax::JobKind::Create,
            index_id: 1,
            generation: 1,
            label: LABEL.to_string(),
            property: PROPERTY.to_string(),
            state: grax_core::IndexJobState::Online,
            error: None,
            progress: None,
        };

        let online_with_progress = grax::IndexJobView {
            progress: Some(100),
            ..no_progress_no_error.clone()
        };
        let rendered =
            grax_cli::render_index_job(&grax_cli::index_job_to_wire(&online_with_progress));
        assert!(rendered.contains("state=ONLINE"), "got: {rendered:?}");
        assert!(rendered.contains("progress=100"), "got: {rendered:?}");
        assert!(rendered.contains("error=<none>"), "got: {rendered:?}");

        let failed_with_error = grax::IndexJobView {
            state: grax_core::IndexJobState::Failed,
            error: Some("phase6_gate synthetic failure".to_string()),
            ..no_progress_no_error.clone()
        };
        let rendered = grax_cli::render_index_job(&grax_cli::index_job_to_wire(&failed_with_error));
        assert!(rendered.contains("state=FAILED"), "got: {rendered:?}");
        assert!(
            rendered.contains("error=\"phase6_gate synthetic failure\""),
            "got: {rendered:?}"
        );
        assert!(rendered.contains("progress=<none>"), "got: {rendered:?}");

        let cancelled = grax::IndexJobView {
            state: grax_core::IndexJobState::Cancelled,
            ..no_progress_no_error.clone()
        };
        let rendered = grax_cli::render_index_job(&grax_cli::index_job_to_wire(&cancelled));
        assert!(rendered.contains("state=CANCELLED"), "got: {rendered:?}");

        let removed = grax::IndexJobView {
            state: grax_core::IndexJobState::Removed,
            ..no_progress_no_error
        };
        let rendered = grax_cli::render_index_job(&grax_cli::index_job_to_wire(&removed));
        assert!(rendered.contains("state=REMOVED"), "got: {rendered:?}");
    }

    /// AC8b-5 (embedded/remote integration half): `EXPLAIN` never executes (no `rows=`/`work=`/
    /// `time=` operator markers) while `PROFILE` of the same statement always does, in both
    /// backends -- mirroring the already-landed embedded
    /// `profile_of_a_read_renders_a_tree_with_real_operator_metrics` proof and
    /// `remote_full_surface.rs`'s scripted `WireResponseBody::Plan` pattern, driven through the
    /// real public rendering seam rather than a canned assertion on a hand-built string.
    #[test]
    fn explain_profile_render() {
        // --- Embedded half: a real plan against a real seeded database. ---
        let (authority, path) =
            temporary_database("phase6-gate-explain-profile-embedded", |database| {
                database::seed_ada_knows_bob(database);
            });

        let explain_output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            b"EXPLAIN MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
        );
        assert!(explain_output.status.success());
        let explain_stdout =
            String::from_utf8(explain_output.stdout).expect("stdout should be valid UTF-8");
        for marker in ["rows=", "work=", "time="] {
            assert!(
                !explain_stdout.contains(marker),
                "EXPLAIN must never execute (no operator metrics), got: {explain_stdout:?}"
            );
        }
        assert!(
            explain_stdout.contains("Expand") || explain_stdout.contains("LabelScan"),
            "expected a real rendered EXPLAIN plan tree, got: {explain_stdout:?}"
        );

        let profile_output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            b"PROFILE MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
        );
        assert!(profile_output.status.success());
        let profile_stdout =
            String::from_utf8(profile_output.stdout).expect("stdout should be valid UTF-8");
        for marker in ["rows=", "work=", "time="] {
            assert!(
                profile_stdout.contains(marker),
                "PROFILE of a real read must carry rows/work/time for its real operators, got: \
                 {profile_stdout:?}"
            );
        }

        authority.checked_cleanup().unwrap();

        // --- Remote half: a scripted server distinguishing a plan-only response (EXPLAIN) from a
        // profiled response (PROFILE), both wrapped in the real `WireResponseBody::Plan` variant.
        // Distinct node names (not just distinct `profile` fields) so neither rendered block can
        // ever be a substring of the other -- an `explain_stdout.contains(explain_block)` style
        // check would otherwise pass vacuously if only the profiled response were actually served
        // for both dispatches, since "AllNodesScan[0]" is itself a prefix of
        // "AllNodesScan[0] rows=1 work=1 time=1ns" (Codex review round 1 finding).
        let explain_plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "Phase6ExplainOnlyMarkerScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: None,
            }],
        };
        let profile_plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "Phase6ProfiledMarkerScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 1,
                    work: 1,
                    time_coarse: "1".to_string(),
                }),
            }],
        };
        let script = vec![
            (
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&grax_wire::WireResponse {
                    handle: None,
                    effective_deadline: None,
                    format_version: grax_wire::WireVersion::CURRENT,
                    body: grax_wire::WireResponseBody::Plan {
                        plan: explain_plan.clone(),
                    },
                })
                .expect("encode explain plan response"),
            ),
            (
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&grax_wire::WireResponse {
                    handle: None,
                    effective_deadline: None,
                    format_version: grax_wire::WireVersion::CURRENT,
                    body: grax_wire::WireResponseBody::Plan {
                        plan: profile_plan.clone(),
                    },
                })
                .expect("encode profile plan response"),
            ),
        ];
        let (url, rx, accepted, handle) = loopback::start_scripted_loopback_server(script);
        let remote_output = process::run_grax_with_stdin(
            &["connect", &url],
            b":timing off\n:explain MATCH (n) RETURN n;\n:profile MATCH (n) RETURN n;\n:quit\n",
        );
        let requests = loopback::drain_requests(rx, handle, 2);
        loopback::assert_request_log(
            &requests,
            &[("POST", "/query"), ("POST", "/query")],
            &accepted,
        );

        assert!(remote_output.status.success());
        assert_eq!(remote_output.stderr, b"");
        let remote_stdout =
            String::from_utf8(remote_output.stdout).expect("stdout should be valid UTF-8");
        let expected_explain_block = grax_cli::render_plan_table(&explain_plan);
        let expected_profile_block = grax_cli::render_plan_table(&profile_plan);
        assert!(
            !expected_explain_block.contains("rows=")
                && !expected_explain_block.contains("work=")
                && !expected_explain_block.contains("time="),
            "the remote EXPLAIN render must carry no operator metrics, got: \
             {expected_explain_block:?}"
        );
        for marker in ["rows=", "work=", "time="] {
            assert!(
                expected_profile_block.contains(marker),
                "the remote PROFILE render must carry operator metrics, got: \
                 {expected_profile_block:?}"
            );
        }
        // Exact, ordered, whole-output comparison -- not a substring check -- so a regression that
        // served the profiled response for both dispatches (or vice versa) cannot pass vacuously:
        // `:timing off` means each block is followed by exactly one newline and nothing else.
        let expected_stdout = format!("{expected_explain_block}\n{expected_profile_block}\n");
        assert_eq!(
            remote_stdout, expected_stdout,
            "expected the exact ordered EXPLAIN-then-PROFILE remote output and nothing else"
        );
    }

    /// AC8b-6 (embedded transaction half): a real embedded `:begin`/`:commit` write survives a
    /// reopen of the same database, and a real embedded `:begin`/`:rollback` write does not.
    /// AC8b-6 (remote refusal half): `:begin`/`:commit`/`:rollback` are each rejected with the
    /// exact embedded-only diagnostic, and [`loopback::assert_no_remote_request_during`]'s
    /// fail-closed audit thread proves no transaction request of any kind was ever sent.
    #[test]
    fn txn_embedded_only() {
        let (commit_authority, commit_path) = temporary_database("phase6-gate-txn-commit", |_| {});

        let commit_output = process::run_grax_with_stdin(
            &["open", commit_path.to_str().unwrap()],
            b":begin\nCREATE (n:Phase6TxnMarker {tag: 'committed'});\n:commit\n",
        );
        assert!(commit_output.status.success());
        assert_eq!(
            commit_output.stderr,
            diagnostics::expected_unbound_create_warning(
                "CREATE (n:Phase6TxnMarker {tag: 'committed'})"
            )
        );

        let reopen_commit = process::run_grax_with_stdin(
            &["open", commit_path.to_str().unwrap()],
            b"MATCH (n:Phase6TxnMarker) RETURN n.tag;\n",
        );
        assert!(reopen_commit.status.success());
        let reopen_commit_stdout = String::from_utf8(reopen_commit.stdout).unwrap();
        assert!(
            reopen_commit_stdout.contains("committed"),
            "a committed write must survive a reopen, got: {reopen_commit_stdout:?}"
        );
        commit_authority.checked_cleanup().unwrap();

        let (rollback_authority, rollback_path) =
            temporary_database("phase6-gate-txn-rollback", |_| {});

        let rollback_output = process::run_grax_with_stdin(
            &["open", rollback_path.to_str().unwrap()],
            b":begin\nCREATE (n:Phase6TxnMarker {tag: 'rolledback'});\n:rollback\n",
        );
        assert!(rollback_output.status.success());

        let reopen_rollback = process::run_grax_with_stdin(
            &["open", rollback_path.to_str().unwrap()],
            b"MATCH (n:Phase6TxnMarker) RETURN n.tag;\n",
        );
        assert!(reopen_rollback.status.success());
        let reopen_rollback_stdout = String::from_utf8(reopen_rollback.stdout).unwrap();
        assert!(
            !reopen_rollback_stdout.contains("rolledback"),
            "a rolled-back write must not survive a reopen, got: {reopen_rollback_stdout:?}"
        );
        rollback_authority.checked_cleanup().unwrap();

        let remote_output = loopback::assert_no_remote_request_during(|url| {
            process::run_grax_with_stdin(&["connect", url], b":commit\n:rollback\n:begin\n:quit\n")
        });
        assert_eq!(remote_output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&remote_output.stderr);
        let expected_stderr = "error: transactions require embedded mode (`grax open`)\n".repeat(3)
            + "error: stopped because `:begin` did not start a transaction: the rest of the input \
               was not run\n";
        assert_eq!(
            stderr, expected_stderr,
            "expected the three embedded-only rejections and the stop at `:begin`"
        );
    }

    /// AC8b-6: both `-c` and piped stdin exit 0 on a valid statement and exit 1 on an invalid one.
    #[test]
    fn noninteractive_exit_codes() {
        let (authority, path) = temporary_database("phase6-gate-noninteractive-exit-codes", |_| {});

        let c_success =
            process::run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN 1;"]);
        assert_eq!(
            c_success.status.code(),
            Some(0),
            "-c with a valid statement must exit 0"
        );

        let c_failure =
            process::run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN @;"]);
        assert_eq!(
            c_failure.status.code(),
            Some(1),
            "-c with an invalid statement must exit 1"
        );

        let stdin_success =
            process::run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN 1;\n");
        assert_eq!(
            stdin_success.status.code(),
            Some(0),
            "piped stdin with a valid statement must exit 0"
        );

        let stdin_failure =
            process::run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN @;\n");
        assert_eq!(
            stdin_failure.status.code(),
            Some(1),
            "piped stdin with an invalid statement must exit 1"
        );

        authority.checked_cleanup().unwrap();
    }

    /// AC8b-6: an invalid statement followed by a valid one still renders the later statement's
    /// result, while the overall exit result still reports the earlier failure. `:timing off`
    /// plus an exact whole-stdout comparison (not `stdout.contains("2")`, which the elapsed-time
    /// footer text can satisfy without the later statement having rendered at all) proves the
    /// later table actually rendered, using a value distinctive enough that no other part of the
    /// output could accidentally contain it.
    #[test]
    fn error_keeps_repl() {
        let (authority, path) = temporary_database("phase6-gate-error-keeps-repl", |_| {});

        let output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            b":timing off\nRETURN @;\nRETURN 918273;\n",
        );
        assert_eq!(
            output.status.code(),
            Some(1),
            "the overall run must still report the earlier statement's failure"
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            stdout, "918273\n918273\n\nRows: 1\n",
            "expected exactly the later, successful statement's own rendered table and nothing \
             else, got: {stdout:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("error:"),
            "the earlier statement's failure must still be reported, got: {stderr:?}"
        );

        authority.checked_cleanup().unwrap();
    }
}
