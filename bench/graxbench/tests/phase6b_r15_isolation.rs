//! Core-P6B-R15's fail-closed canonical isolation-order contract.
#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

const RUN_ID: &str = "r15-isolation-test";
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("graxbench lives below the repository's bench directory")
        .to_path_buf()
}

fn event(kind: &str) -> Value {
    json!({"kind": kind, "run_id": RUN_ID, "ok": true})
}

fn ledger(kinds: &[&str]) -> Value {
    json!({
        "schema_version": 1,
        "run_id": RUN_ID,
        "events": kinds.iter().map(|kind| event(kind)).collect::<Vec<_>>(),
    })
}

fn embedded_then_http() -> Vec<&'static str> {
    vec![
        "reads_and_parity_complete",
        "fresh_grax_reload",
        "update_embedded",
        "fresh_grax_reload",
        "update_unwind_embedded",
        "fresh_grax_reload",
        "update_http",
        "fresh_grax_reload",
        "update_unwind_http",
        "run_sealed",
    ]
}

fn http_then_embedded() -> Vec<&'static str> {
    vec![
        "reads_and_parity_complete",
        "fresh_grax_reload",
        "update_http",
        "fresh_grax_reload",
        "update_unwind_http",
        "fresh_grax_reload",
        "update_embedded",
        "fresh_grax_reload",
        "update_unwind_embedded",
        "run_sealed",
    ]
}

fn validate(document: &Value) -> bool {
    let ordinal = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "grax-r15-isolation-{}-{ordinal}.json",
        std::process::id()
    ));
    std::fs::write(&path, serde_json::to_vec(document).unwrap()).unwrap();
    let status = Command::new("python3")
        .arg(repo_root().join("bench/py/r15_isolation.py"))
        .arg("--validate")
        .arg(&path)
        .status()
        .expect("python3 must run the canonical isolation validator");
    let _ = std::fs::remove_file(path);
    status.success()
}

fn unique_command_line(source: &str, needle: &str) -> usize {
    let matches = source
        .lines()
        .enumerate()
        .filter(|(_, line)| {
            let line = line.trim();
            !line.starts_with('#') && line.contains(needle)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        matches.len(),
        1,
        "expected one executable line containing {needle:?}, got {matches:?}"
    );
    matches[0].0
}

#[test]
fn both_complete_whole_pair_orders_are_accepted() {
    assert!(validate(&ledger(&embedded_then_http())));
    assert!(validate(&ledger(&http_then_embedded())));
}

#[test]
fn stale_spliced_reordered_failed_and_incomplete_ledgers_are_rejected() {
    let good = ledger(&embedded_then_http());

    let mut cases = Vec::new();
    let mut stale = good.clone();
    stale["schema_version"] = json!(0);
    cases.push(stale);

    let mut spliced = good.clone();
    spliced["events"][5]["run_id"] = json!("different-run");
    cases.push(spliced);

    let mut failed = good.clone();
    failed["events"][2]["ok"] = json!(false);
    cases.push(failed);

    let mut failed_preflight = good.clone();
    failed_preflight["events"][0]["ok"] = json!(false);
    cases.push(failed_preflight);

    let mut update_before_preflight = good.clone();
    update_before_preflight["events"][0]["kind"] = json!("update_embedded");
    cases.push(update_before_preflight);

    let mut unknown = good.clone();
    unknown["events"][2]["kind"] = json!("invented_event");
    cases.push(unknown);

    let mut extra_field = good.clone();
    extra_field["events"][2]["elapsed_ms"] = json!(1);
    cases.push(extra_field);

    for remove_at in [0, 1, 4, 9] {
        let mut incomplete = good.clone();
        incomplete["events"]
            .as_array_mut()
            .unwrap()
            .remove(remove_at);
        cases.push(incomplete);
    }

    let mut interleaved = embedded_then_http();
    interleaved.swap(4, 6);
    cases.push(ledger(&interleaved));

    let mut no_reload = embedded_then_http();
    no_reload[3] = "update_unwind_embedded";
    no_reload[4] = "fresh_grax_reload";
    cases.push(ledger(&no_reload));

    let mut duplicated = embedded_then_http();
    duplicated[6] = "update_embedded";
    cases.push(ledger(&duplicated));

    let mut boolean_schema = good.clone();
    boolean_schema["schema_version"] = json!(true);
    cases.push(boolean_schema);

    let mut float_schema = good.clone();
    float_schema["schema_version"] = json!(1.0);
    cases.push(float_schema);

    let mut list_kind = good.clone();
    list_kind["events"][2]["kind"] = json!(["update_embedded"]);
    cases.push(list_kind);

    let mut oversized = good.clone();
    oversized["run_id"] = json!("x".repeat(5000));
    cases.push(oversized);

    for case in cases {
        assert!(!validate(&case), "invalid ledger was accepted: {case}");
    }
}

#[test]
fn canonical_script_orders_reads_before_mutation_and_baselines_after_fresh_reloads() {
    let source = std::fs::read_to_string(repo_root().join("bench/run-all.sh")).unwrap();
    let parity = unique_command_line(&source, "python3 \"$PY/parity.py\"");
    let reads = [
        "--out \"$RES/full_grax_embedded_t${t}.json",
        "--out \"$RES/full_grax_embedded_param.json",
        "--out \"$RES/full_grax_http_t${t}.json",
        "--out \"$RES/full_neo4j_bolt_t${t}.json",
        "--out \"$RES/full_neo4j_bolt_literal.json",
    ]
    .map(|needle| unique_command_line(&source, needle));
    let preflight = unique_command_line(&source, "r15_isolation.py\" --preflight");
    assert!(parity < reads[0]);
    assert!(reads.iter().all(|line| *line < preflight));

    let mutation_commands = [
        "--legs autocommit,unwind --out \"$RES/grax_write_http.json\"",
        "--out \"$RES/grax_write.json\"",
        "--legs autocommit,batch_txn,unwind --out \"$RES/neo4j_write.json\"",
        "--out \"$RES/L5_neo4j_edges_by_id.json\"",
        "--out \"$RES/L6_grax_tuned.json\"",
        "OUT=\"$RES/L7_neo4j_offline_import.json\"",
        "--legs update --out \"$RES/grax_write_http_update.json\"",
        "--out \"$RES/grax_write_embedded_update.json\"",
        "--legs update --out \"$RES/neo4j_write_update.json\"",
    ]
    .map(|needle| unique_command_line(&source, needle));
    assert!(mutation_commands.iter().all(|line| preflight < *line));

    let http_reload = unique_command_line(
        &source,
        "grax_reload \"$RES/R15_http_baseline_reload.json\"",
    );
    let http_update = unique_command_line(
        &source,
        "--legs update --out \"$RES/grax_write_http_update.json\"",
    );
    let http_bulk_reload =
        unique_command_line(&source, "grax_reload \"$RES/R15_http_bulk_reload.json\"");
    let http_bulk = unique_command_line(
        &source,
        "--legs update_unwind --out \"$RES/grax_write_http_update_unwind.json\"",
    );
    let embedded_reload = unique_command_line(
        &source,
        "grax_reload \"$RES/R15_embedded_baseline_reload.json\"",
    );
    let embedded_update =
        unique_command_line(&source, "--out \"$RES/grax_write_embedded_update.json\"");
    let embedded_bulk_reload = unique_command_line(
        &source,
        "grax_reload \"$RES/R15_embedded_bulk_reload.json\"",
    );
    let embedded_bulk = unique_command_line(
        &source,
        "--out \"$RES/grax_write_embedded_update_unwind.json\"",
    );
    let bolt_reset = source
        .lines()
        .enumerate()
        .find(|(line, text)| *line > embedded_update && text.trim() == "neo4j_reset")
        .map(|(line, _)| line)
        .unwrap();
    let bolt_update = unique_command_line(
        &source,
        "--legs update --out \"$RES/neo4j_write_update.json\"",
    );
    assert!(http_reload < http_update);
    assert!(http_update < http_bulk_reload);
    assert!(http_bulk_reload < http_bulk);
    assert!(http_bulk < embedded_reload);
    assert!(embedded_reload < embedded_update);
    assert!(embedded_update < embedded_bulk_reload);
    assert!(embedded_bulk_reload < embedded_bulk);
    assert!(embedded_bulk < bolt_reset);
    assert!(bolt_reset < bolt_update);

    let late_updates = unique_command_line(&source, "step \"W indexed-update pairs: run last\"");
    let updates = source
        .lines()
        .skip(late_updates)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(updates.contains("r15_event run_sealed"));
    assert!(updates.contains("--isolation \"$R15_LEDGER\""));
    assert!(updates.contains("--legs update_unwind"));
    assert!(!updates.contains("--engine bolt --legs update_unwind"));

    let execution = source.lines().skip(parity).collect::<Vec<_>>().join("\n");
    assert!(execution.contains("no later measurement from this run is admissible"));
    assert!(!execution.contains("| grep -E \"^\\w\" || true"));
    assert!(!execution.contains("L5 failed"));
    assert!(!execution.contains("L7 failed"));
}

#[test]
fn isolated_update_measurements_are_merged_back_into_the_canonical_report() {
    let ordinal = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "grax-r15-report-merge-{}-{ordinal}",
        std::process::id()
    ));
    std::fs::create_dir(&dir).unwrap();
    let canonical = dir.join("canonical.json");
    let isolated = dir.join("isolated.json");
    let base = json!({
        "engine": "grax", "transport": "http", "phase": "write", "batch": 1000,
        "legs": {"autocommit": {"rows_total": 1, "wall_secs": 1.0}}
    });
    let update = json!({
        "engine": "grax", "transport": "http", "phase": "write", "batch": 1000,
        "legs": {"update": {"rows_total": 1000, "wall_secs": 2.0}}
    });
    std::fs::write(&canonical, serde_json::to_vec(&base).unwrap()).unwrap();
    std::fs::write(&isolated, serde_json::to_vec(&update).unwrap()).unwrap();
    let status = Command::new("python3")
        .arg(repo_root().join("bench/py/merge_write_report.py"))
        .args([&canonical, &isolated])
        .arg("update")
        .status()
        .unwrap();
    assert!(status.success());
    let merged: Value = serde_json::from_slice(&std::fs::read(&canonical).unwrap()).unwrap();
    assert_eq!(merged["legs"]["autocommit"]["rows_total"], 1);
    assert_eq!(merged["legs"]["update"]["rows_total"], 1000);

    let before = std::fs::read(&canonical).unwrap();
    let duplicate = Command::new("python3")
        .arg(repo_root().join("bench/py/merge_write_report.py"))
        .args([&canonical, &isolated])
        .arg("update")
        .status()
        .unwrap();
    assert!(!duplicate.success());
    assert_eq!(std::fs::read(&canonical).unwrap(), before);
    std::fs::remove_dir_all(dir).unwrap();
}
