//! Core-P6B-R06: a real, untimed cross-engine semantic differential for the unbound-`CREATE`
//! hazard (`MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})`), against a real
//! Neo4j reached over Bolt through a spawned Python observer (`bench/py/diff_unbound_create.py`
//! -- no Rust Bolt dependency is added, matching this sub-slice's lockfile-change ban) and a
//! real, freshly created embedded Grax database.
//!
//! `#[ignore]`d so ordinary `cargo xtask gate`/`cargo nextest run --workspace` (which passes
//! neither `--run-ignored` nor `--include-ignored`) never executes this test; the dedicated,
//! mandatory closure command is `bash bench/run-phase6b-diff.sh` (see `bench/README.md`).
#![forbid(unsafe_code)]

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::diff::{
    classify, compare, endpoint_role, Disposition, EndpointRole, RawObservation, Verdict,
};
use std::io::Write as _;

const SEED_KEY1_STMT: &str = "CREATE (n:Person {key: 1}) RETURN id(n) AS id";
const SEED_KEY2_STMT: &str = "CREATE (n:Person {key: 2}) RETURN id(n) AS id";
/// The exact hazard shape, byte-for-byte, with no `RETURN` appended -- also reproduced ad hoc in
/// `bench/graxbench/examples/probe-edge-creation.rs` (its "single MATCH, CREATE naming an
/// existing key inline" case), which stays untouched per this story's own division. Deliberately
/// NOT instrumented with its own `RETURN` clause, so the statement actually executed is
/// identical to the one quoted everywhere else in this repo's planning documents -- the created
/// edge's endpoint identity is instead obtained by a separate follow-up query,
/// `HAZARD_ENDPOINT_STMT`, run only after this statement succeeds.
const HAZARD_STMT: &str = "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})";
/// Finds the just-created edge's own endpoint id. Safe and unambiguous because this runs against
/// a freshly seeded two-node graph on which `HAZARD_STMT` has executed exactly once, so there is
/// exactly one `(a)-[:KNOWS]->(b:Person {key: 2})` edge to find.
const HAZARD_ENDPOINT_STMT: &str =
    "MATCH (a:Person {key: 1})-[:KNOWS]->(b:Person {key: 2}) RETURN id(b) AS id";
const KEY2_IDS_STMT: &str = "MATCH (n:Person {key: 2}) RETURN id(n) AS id";
const TOTAL_COUNT_STMT: &str = "MATCH (n:Person) RETURN count(n) AS c";

const SECTION_BEGIN: &str = "<!-- phase6b-diff:begin -->";
const SECTION_END: &str = "<!-- phase6b-diff:end -->";

fn evidence_path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../results/phase6b-diff-unbound-create-vs-neo4j.json")
}

fn findings_doc_path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/neo4j-comparison-findings.md")
}

mod phase6b_diff {
    use super::*;

    #[test]
    #[ignore = "requires the dedicated real-Neo4j R06 gate; run via bench/run-phase6b-diff.sh"]
    fn unbound_create_vs_neo4j() {
        let grax_obs = observe_grax();
        let grax_disp = classify(&grax_obs);

        let neo_obs = observe_neo4j();
        let neo_disp = classify(&neo_obs);

        let verdict = compare(&grax_obs, grax_disp, &neo_obs, neo_disp);
        assert_ne!(
            verdict,
            Verdict::Incomplete,
            "R06 differential incomplete -- grax={grax_obs:?} ({grax_disp:?}) \
             neo4j={neo_obs:?} ({neo_disp:?})"
        );

        if std::env::var_os("PHASE6B_DIFF_RECORD").is_some() {
            let record = build_record(grax_obs, grax_disp, neo_obs, neo_disp, verdict);
            write_and_publish(&record);
            return;
        }

        let committed = read_committed();
        assert_committed_is_internally_consistent(&committed);
        let fresh = build_record(grax_obs, grax_disp, neo_obs, neo_disp, verdict);
        assert_matches_committed(&fresh, &committed);
        assert_publication_matches(&committed);
    }
}

fn observe_grax() -> RawObservation {
    use grax::params;
    use graxbench::{create_db, load_limits, Budget};

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("graxbench-phase6b-diff")
            .expect("reserve differential database target"),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            path.to_str().expect("UTF-8 path"),
            Budget {
                ceiling_mib: 64,
                cache_mib: 16,
            },
            load_limits(1_000, 8),
        ))
    })
    .expect("create differential database");
    let db = owned.handle();

    let seed1 = db
        .session()
        .run(SEED_KEY1_STMT, params! {})
        .expect("seed key1 node");
    let seed_key1_id = extract_int(&seed1.rows);
    let seed2 = db
        .session()
        .run(SEED_KEY2_STMT, params! {})
        .expect("seed key2 node");
    let seed_key2_id = extract_int(&seed2.rows);

    let (hazard_ok, hazard_returned_id, hazard_error) =
        match db.session().run(HAZARD_STMT, params! {}) {
            Ok(_) => {
                let endpoint = db
                    .session()
                    .run(HAZARD_ENDPOINT_STMT, params! {})
                    .expect("hazard endpoint query");
                (true, extract_int(&endpoint.rows), None)
            }
            Err(e) => (false, None, Some(e.to_string())),
        };

    let key2_result = db
        .session()
        .run(KEY2_IDS_STMT, params! {})
        .expect("key2 ids query");
    let key2_ids_after = extract_int_list(&key2_result.rows);

    let total_result = db
        .session()
        .run(TOTAL_COUNT_STMT, params! {})
        .expect("total count query");
    let total_person_after = extract_int(&total_result.rows);

    let observation = RawObservation {
        engine_name: "grax".to_string(),
        engine_version: grax::VERSION.to_string(),
        engine_edition: None,
        seed_key1_id,
        seed_key2_id,
        hazard_ok,
        hazard_returned_id,
        hazard_error,
        key2_ids_after,
        total_person_after,
    };
    owned.close().expect("close differential database");
    observation
}

fn extract_int(rows: &[Vec<grax_core::ResultCell>]) -> Option<i64> {
    match rows.first()?.first()? {
        grax_core::ResultCell::Value(grax_core::Value::Int(n)) => Some(*n),
        _ => None,
    }
}

fn extract_int_list(rows: &[Vec<grax_core::ResultCell>]) -> Vec<i64> {
    rows.iter()
        .filter_map(|row| match row.first() {
            Some(grax_core::ResultCell::Value(grax_core::Value::Int(n))) => Some(*n),
            _ => None,
        })
        .collect()
}

fn observe_neo4j() -> RawObservation {
    let request = serde_json::json!({
        "seed_key1_stmt": SEED_KEY1_STMT,
        "seed_key2_stmt": SEED_KEY2_STMT,
        "hazard_stmt": HAZARD_STMT,
        "hazard_endpoint_stmt": HAZARD_ENDPOINT_STMT,
        "key2_ids_stmt": KEY2_IDS_STMT,
        "total_count_stmt": TOTAL_COUNT_STMT,
    });

    let script =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/diff_unbound_create.py");
    let mut child = match std::process::Command::new("python3")
        .arg(&script)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return incomplete_neo4j(&format!("failed to spawn python3 observer: {e}")),
    };

    {
        let stdin = child.stdin.as_mut().expect("piped stdin");
        if let Err(e) = stdin.write_all(request.to_string().as_bytes()) {
            return incomplete_neo4j(&format!("failed to write request to python3 observer: {e}"));
        }
    }

    let output = match child.wait_with_output() {
        Ok(o) => o,
        Err(e) => return incomplete_neo4j(&format!("failed to wait for python3 observer: {e}")),
    };
    if !output.status.success() {
        return incomplete_neo4j(&format!(
            "python3 observer exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }

    match serde_json::from_slice::<RawObservation>(&output.stdout) {
        Ok(obs) => obs,
        Err(e) => incomplete_neo4j(&format!(
            "failed to parse python3 observer output: {e}; stdout={:?} stderr={:?}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )),
    }
}

fn incomplete_neo4j(reason: &str) -> RawObservation {
    eprintln!("neo4j observation incomplete: {reason}");
    RawObservation {
        engine_name: "neo4j".to_string(),
        engine_version: "unknown".to_string(),
        engine_edition: None,
        seed_key1_id: None,
        seed_key2_id: None,
        hazard_ok: false,
        hazard_returned_id: None,
        hazard_error: None,
        key2_ids_after: Vec::new(),
        total_person_after: None,
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ObservationWithDisposition {
    #[serde(flatten)]
    raw: RawObservation,
    disposition: Disposition,
    /// Round-3 review finding: `compare` includes `endpoint_role` in its cross-engine tuple, but
    /// nothing previously persisted or compared it per engine across a record/fresh boundary --
    /// two same-disposition/same-count/same-multiplicity observations with a genuinely different
    /// endpoint could drift undetected. Stored explicitly (not left implicit in the raw ids) so
    /// it's visible in the committed evidence and can be independently re-derived and checked,
    /// exactly like `disposition` already is.
    endpoint_role: Option<EndpointRole>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Provenance {
    observed_at: String,
    source_revision: String,
    neo4j_image_reference: String,
    neo4j_image_digest: String,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
struct EvidenceRecord {
    checks: u32,
    failures: Vec<String>,
    statement: String,
    verdict: Verdict,
    grax: ObservationWithDisposition,
    neo4j: ObservationWithDisposition,
    provenance: Provenance,
}

fn build_record(
    grax_obs: RawObservation,
    grax_disp: Disposition,
    neo_obs: RawObservation,
    neo_disp: Disposition,
    verdict: Verdict,
) -> EvidenceRecord {
    EvidenceRecord {
        checks: 1,
        failures: Vec::new(),
        statement: HAZARD_STMT.to_string(),
        verdict,
        grax: ObservationWithDisposition {
            endpoint_role: endpoint_role(&grax_obs),
            raw: grax_obs,
            disposition: grax_disp,
        },
        neo4j: ObservationWithDisposition {
            endpoint_role: endpoint_role(&neo_obs),
            raw: neo_obs,
            disposition: neo_disp,
        },
        provenance: Provenance {
            observed_at: capture_observed_at(),
            source_revision: capture_source_revision(),
            // Round-1 review finding: silently defaulting to a placeholder on a missing/empty
            // env var would let record mode publish evidence with unsubstantiated provenance.
            // `bench/run-phase6b-diff.sh` always sets both of these, for both modes; a missing
            // or empty value means the runner itself failed to resolve the running container's
            // real image reference/digest, which must hard-fail here, not degrade silently.
            neo4j_image_reference: non_empty_env("PHASE6B_DIFF_NEO4J_IMAGE_REFERENCE"),
            neo4j_image_digest: non_empty_env("PHASE6B_DIFF_NEO4J_IMAGE_DIGEST"),
        },
    }
}

/// Round-1 review finding: silently degrading to `"unknown"` on capture failure would let record
/// mode publish green evidence with missing required provenance. Required provenance capture
/// hard-fails (panics) instead -- record mode is the one path allowed to write evidence at all,
/// so it must never write evidence it cannot fully substantiate.
fn non_empty_env(name: &str) -> String {
    let value = std::env::var(name)
        .unwrap_or_else(|e| panic!("required provenance env var {name} is not set: {e}"));
    assert!(
        !value.trim().is_empty(),
        "required provenance env var {name} is empty"
    );
    value
}

fn capture_observed_at() -> String {
    let output = std::process::Command::new("date")
        .args(["-u", "+%Y-%m-%dT%H:%M:%SZ"])
        .output()
        .expect("failed to spawn `date` for provenance capture");
    assert!(
        output.status.success(),
        "`date` exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn capture_source_revision() -> String {
    let output = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .expect("failed to spawn `git rev-parse HEAD` for provenance capture");
    assert!(
        output.status.success(),
        "`git rev-parse HEAD` exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn disposition_label(d: Disposition) -> &'static str {
    match d {
        Disposition::FreshCreation => "fresh_creation",
        Disposition::ExistingNodeReuse => "existing_node_reuse",
        Disposition::StatementRejection => "statement_rejection",
        Disposition::OtherComplete => "other_complete",
        Disposition::Incomplete => "incomplete",
    }
}

fn display_opt(v: Option<i64>) -> String {
    v.map(|n| n.to_string())
        .unwrap_or_else(|| "<none>".to_string())
}

fn endpoint_role_label(role: Option<EndpointRole>) -> &'static str {
    match role {
        Some(EndpointRole::SeedKey1) => "seed_key1",
        Some(EndpointRole::SeedKey2) => "seed_key2",
        Some(EndpointRole::Fresh) => "fresh",
        None => "none",
    }
}

fn render_section(record: &EvidenceRecord) -> String {
    let verdict_text = match record.verdict {
        Verdict::Agreement => "engines AGREE",
        Verdict::DocumentedDifference => "engines DIFFER (documented)",
        Verdict::Incomplete => "INCOMPLETE",
    };
    format!(
        "**Statement:** `{stmt}`\n\n\
         **Verdict: {verdict_text}.** Grax classifies this statement's own execution as \
         `{grax_disp}`; Neo4j classifies it as `{neo4j_disp}`. This statement is scoped to \
         exactly this shape; it is not a general Cypher-conformance claim.\n\n\
         | | Grax | Neo4j |\n\
         |---|---|---|\n\
         | version | {grax_version} (rev `{rev}`) | {neo4j_version} ({neo4j_edition}) |\n\
         | disposition | {grax_disp} | {neo4j_disp} |\n\
         | Person count after | {grax_count} | {neo4j_count} |\n\
         | `key:2` node count after | {grax_key2_count} | {neo4j_key2_count} |\n\
         | hazard endpoint role | {grax_role} | {neo4j_role} |\n\n\
         Observed `{observed_at}`. Neo4j image `{image_ref}` (digest `{digest}`). Reproduce via \
         `bash bench/run-phase6b-diff.sh` (see `bench/README.md`).",
        stmt = record.statement,
        verdict_text = verdict_text,
        grax_disp = disposition_label(record.grax.disposition),
        neo4j_disp = disposition_label(record.neo4j.disposition),
        grax_version = record.grax.raw.engine_version,
        rev = record.provenance.source_revision,
        neo4j_version = record.neo4j.raw.engine_version,
        neo4j_edition = record
            .neo4j
            .raw
            .engine_edition
            .as_deref()
            .unwrap_or("unknown"),
        grax_count = display_opt(record.grax.raw.total_person_after),
        neo4j_count = display_opt(record.neo4j.raw.total_person_after),
        grax_key2_count = record.grax.raw.key2_ids_after.len(),
        neo4j_key2_count = record.neo4j.raw.key2_ids_after.len(),
        grax_role = endpoint_role_label(record.grax.endpoint_role),
        neo4j_role = endpoint_role_label(record.neo4j.endpoint_role),
        observed_at = record.provenance.observed_at,
        image_ref = record.provenance.neo4j_image_reference,
        digest = record.provenance.neo4j_image_digest,
    )
}

fn extract_delimited(doc: &str) -> Option<String> {
    let start = doc.find(SECTION_BEGIN)? + SECTION_BEGIN.len();
    let rest = &doc[start..];
    let end = rest.find(SECTION_END)?;
    Some(rest[..end].to_string())
}

/// Writes the evidence JSON and the findings-doc section, each individually atomic (a same-
/// filesystem `rename`), but the PAIR is not compound-atomic -- round-1 review finding: an
/// earlier version of this comment overclaimed "both or neither". If the process is killed
/// between the two renames, the evidence JSON reflects the new run while the doc still shows the
/// OLD published section. This is fail-closed, not silently accepted: the next validation run's
/// `assert_publication_matches` re-renders the (now newer) committed JSON's section and compares
/// it against the doc's (still stale) text, which mismatches and fails -- a half-updated pair is
/// always detected, never mistaken for genuine evidence, matching the spirit of "harness
/// interruption leaves R06 incomplete rather than publishing partial conformance" even without a
/// true cross-file transaction.
fn write_and_publish(record: &EvidenceRecord) {
    let json_path = evidence_path();
    if let Some(parent) = json_path.parent() {
        std::fs::create_dir_all(parent).expect("create bench/results directory");
    }
    let json_tmp = json_path.with_extension("json.tmp");
    std::fs::write(
        &json_tmp,
        serde_json::to_string_pretty(record).expect("serialize evidence record"),
    )
    .expect("write evidence json to temp path");

    let doc_path = findings_doc_path();
    let doc = std::fs::read_to_string(&doc_path).expect("read findings doc");
    let section = render_section(record);
    let new_doc = match (doc.find(SECTION_BEGIN), doc.find(SECTION_END)) {
        (Some(begin), Some(end_marker_start)) => {
            let before = &doc[..begin + SECTION_BEGIN.len()];
            let after = &doc[end_marker_start..];
            format!("{before}\n{section}\n{after}")
        }
        _ => format!(
            "{doc}\n## 11. Core-P6B-R06 — real cross-engine differential: the unbound-`CREATE` \
             hazard\n\n{SECTION_BEGIN}\n{section}\n{SECTION_END}\n"
        ),
    };
    let doc_tmp = doc_path.with_extension("md.tmp");
    std::fs::write(&doc_tmp, &new_doc).expect("write findings doc to temp path");

    std::fs::rename(&json_tmp, &json_path).expect("promote evidence json");
    std::fs::rename(&doc_tmp, &doc_path).expect("promote findings doc");
}

fn read_committed() -> EvidenceRecord {
    let path = evidence_path();
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "no committed R06 evidence record at {path:?} to validate against \
             (run `PHASE6B_DIFF_RECORD=1 bash bench/run-phase6b-diff.sh` first): {e}"
        )
    });
    serde_json::from_str(&text).unwrap_or_else(|e| {
        panic!("committed R06 evidence record at {path:?} is not valid JSON: {e}")
    })
}

/// Drift check: does the CURRENT real engines' behavior still match what was recorded? Compares
/// the freshly observed semantic tuple against the committed one -- never the volatile,
/// run-specific fields (raw node ids, exact `observed_at`), which are expected to differ on
/// every run.
/// Round-1 review finding: comparing only the STORED `disposition`/`verdict` fields (as
/// `assert_matches_committed` does) never re-derives them from the committed record's own raw
/// observations, so a hand-edited raw field (e.g. changing `hazard_returned_id` while leaving
/// `disposition` unchanged) would pass undetected. This reclassifies both engines' committed raw
/// observations and re-derives the verdict, and requires them to match the record's own stored
/// classification exactly -- closing the "evidence hand-edited into agreement" gap the
/// publication-consistency check alone cannot catch (that check only validates the doc against
/// the JSON, never the JSON against itself). Also requires `checks`/`failures` to be internally
/// consistent with a genuinely complete run.
fn assert_committed_is_internally_consistent(committed: &EvidenceRecord) {
    let grax_reclassified = classify(&committed.grax.raw);
    assert_eq!(
        grax_reclassified, committed.grax.disposition,
        "the committed record's stored Grax disposition does not match what its own raw \
         observation actually classifies as -- the evidence appears hand-edited"
    );
    let neo_reclassified = classify(&committed.neo4j.raw);
    assert_eq!(
        neo_reclassified, committed.neo4j.disposition,
        "the committed record's stored Neo4j disposition does not match what its own raw \
         observation actually classifies as -- the evidence appears hand-edited"
    );
    // Round-3 review finding: the stored `endpoint_role` must also be re-derived from the
    // committed record's own raw ids and checked, exactly like `disposition` above -- otherwise
    // a hand-edited `endpoint_role` field could disagree with the raw ids it's supposed to
    // summarize without being caught.
    assert_eq!(
        endpoint_role(&committed.grax.raw),
        committed.grax.endpoint_role,
        "the committed record's stored Grax endpoint role does not match what its own raw ids \
         actually derive -- the evidence appears hand-edited"
    );
    assert_eq!(
        endpoint_role(&committed.neo4j.raw),
        committed.neo4j.endpoint_role,
        "the committed record's stored Neo4j endpoint role does not match what its own raw ids \
         actually derive -- the evidence appears hand-edited"
    );
    let recomputed_verdict = compare(
        &committed.grax.raw,
        grax_reclassified,
        &committed.neo4j.raw,
        neo_reclassified,
    );
    assert_eq!(
        recomputed_verdict, committed.verdict,
        "the committed record's stored verdict does not match what its own raw observations \
         actually compare as -- the evidence appears hand-edited"
    );
    assert_ne!(
        committed.verdict,
        Verdict::Incomplete,
        "a committed evidence record can never itself be Incomplete"
    );
    assert_eq!(
        committed.checks, 1,
        "the committed record's own `checks` counter is inconsistent with a single differential run"
    );
    assert!(
        committed.failures.is_empty(),
        "a committed evidence record can never carry a recorded failure: {:?}",
        committed.failures
    );
}

fn assert_matches_committed(fresh: &EvidenceRecord, committed: &EvidenceRecord) {
    assert_eq!(
        fresh.statement, committed.statement,
        "the hazard statement text changed since the evidence was recorded"
    );
    assert_eq!(
        fresh.verdict, committed.verdict,
        "the comparison verdict drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.grax.disposition, committed.grax.disposition,
        "Grax's own disposition drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.neo4j.disposition, committed.neo4j.disposition,
        "Neo4j's own disposition drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.grax.raw.total_person_after, committed.grax.raw.total_person_after,
        "Grax's Person count drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.neo4j.raw.total_person_after, committed.neo4j.raw.total_person_after,
        "Neo4j's Person count drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.grax.raw.key2_ids_after.len(),
        committed.grax.raw.key2_ids_after.len(),
        "Grax's key:2 multiplicity drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.neo4j.raw.key2_ids_after.len(),
        committed.neo4j.raw.key2_ids_after.len(),
        "Neo4j's key:2 multiplicity drifted since the evidence was recorded"
    );
    // Round-3 review finding: `compare` includes `endpoint_role` in ITS OWN cross-engine tuple,
    // but this function -- comparing one engine's fresh observation against its OWN committed
    // observation -- never checked it, so two observations with matching disposition/total/
    // multiplicity but a genuinely different endpoint (e.g. the seed key2 node vs. a fresh node)
    // would have drifted undetected.
    assert_eq!(
        fresh.grax.endpoint_role, committed.grax.endpoint_role,
        "Grax's hazard endpoint role drifted since the evidence was recorded"
    );
    assert_eq!(
        fresh.neo4j.endpoint_role, committed.neo4j.endpoint_role,
        "Neo4j's hazard endpoint role drifted since the evidence was recorded"
    );
}

/// Publication-consistency check: re-render the findings-doc section from the COMMITTED record
/// (never the fresh observation -- provenance is frozen at record time) and require an exact
/// match against the actual current delimited section in the Neo4j comparison findings document. A
/// hand-edited divergence, including one that still "looks plausible", fails this assertion.
fn assert_publication_matches(committed: &EvidenceRecord) {
    let expected = render_section(committed);
    let doc_path = findings_doc_path();
    let doc = std::fs::read_to_string(&doc_path).expect("read findings doc");
    let actual = extract_delimited(&doc).unwrap_or_else(|| {
        panic!(
            "no delimited phase6b-diff section found in {doc_path:?} \
             (expected {SECTION_BEGIN} ... {SECTION_END})"
        )
    });
    assert_eq!(
        actual.trim(),
        expected.trim(),
        "the published findings-doc section does not match the committed evidence record"
    );
}
