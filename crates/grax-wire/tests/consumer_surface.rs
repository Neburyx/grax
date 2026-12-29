//! Criterion 2: this file imports every name the
//! consumers under `crates/{grax-server,grax-cli,grax-testkit}/**` and `bench/**` reference from
//! `grax_wire` and `grax_wire::proto`, and a std-only scan of their comment-stripped text asserts
//! that the referenced set is a subset of this file's own `use` items. Names under the public
//! modules `cell`, `version`, `fixtures` and `proto` are keyed by full path. The variant check does
//! the same for the variants of `proto::ExecutionMode` and `proto::ServiceState`. Criterion 3:
//! every member form a consumer uses is mirrored here or in a `consumer_contract_*.rs`, and
//! every `INVENTORY_MEMBERS` row is a syn-collected candidate.

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use syn::ext::IdentExt;
use syn::visit::Visit;

use grax_wire::accepted_members;
use grax_wire::decode_memory_bound;
use grax_wire::fixtures::{
    all_cases as fixtures_all_cases, FixtureCase, FixtureEncoding, FixtureFamily,
};
use grax_wire::proto::{
    committed_row_batch_encoded_len, encode_error_detail, message_encoded_len,
    plan_document_to_wire, proto_effective_deadline_to_wire, proto_error_code_to_wire,
    proto_execution_mode, proto_health_to_wire, proto_job_state_to_wire,
    proto_query_handle_to_wire, proto_to_cancel_request, proto_to_cancel_response,
    proto_to_capability_advertisement, proto_to_terminal_envelope, row_batch,
    row_batch_encoded_len, row_to_wire_cells, run_request_params, run_request_values,
    terminal_envelope, value, value_to_wire_cell, wire_body_to_terminal_row_batch,
    wire_body_to_terminal_row_batch_checked, wire_cancel_request_to_proto,
    wire_cancel_response_to_proto, wire_capability_advertisement_to_proto,
    wire_cell_to_checked_value, wire_cell_to_value, wire_effective_deadline_to_proto,
    wire_error_code_to_proto, wire_health_to_proto, wire_plan_document_to_proto_checked,
    wire_query_handle_to_proto, wire_schema_to_proto, wire_terminal_envelope_to_proto,
    AdminRequest, CancelRequest, CancelResponse, ErrorCode, ErrorDetail, ExecutionMode,
    HealthResponse, IndexJobState, ListValue, Parameter, QueryHandle, RequestedDeadline, Row,
    RowBatch, Rows, RunHeader, RunRequest, SchemaResponse, ServiceState, TerminalEnvelope,
    TerminalStats, Value,
};
use grax_wire::proto::{proto_request_memory_bound, ProtoRequest};
use grax_wire::{
    all_cases, consume_json_failure, consume_json_ndjson_read, consume_json_response,
    consume_proto_failure, consume_proto_run, convert_failure, convert_outcome, convert_value,
    convert_wire_params, decode_backup_report, decode_backup_request, decode_cancel_request,
    decode_compaction_report, decode_compaction_request, decode_error_response,
    decode_health_response, decode_index_ddl_request, decode_index_job, decode_index_list,
    decode_operation_refusal, decode_query_request, decode_readiness_response, decode_request,
    decode_response, decode_schema_response, decode_terminal_envelope, encode_buffered_json,
    encode_buffered_json_value, encode_ndjson_record, encode_ndjson_record_capped,
    fold_terminal_envelope, from_json, proto, to_json, BufferedRowsWriter, ConsumerError,
    ConsumerFailure, ConsumerOutcome, ConsumerTerminal, EntityNameResolver, ReadOutcome,
    ReadStreamViolation, TerminalFoldOutcome, WireBackupReport, WireBusyAges, WireCancelRequest,
    WireCancelResponse, WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId,
    WireCapabilityMetadata, WireCell, WireCompactionEnd, WireCompactionReport, WireCompactionWork,
    WireConditionObserved, WireControlMetadata, WireEdge, WireEffectiveDeadline, WireError,
    WireErrorCode, WireErrorResponse, WireExecutionMode, WireFigure, WireFilesChanged,
    WireFramingPreference, WireHealthResponse, WireIndexDdlRequest, WireIndexDescriptor,
    WireIndexJob, WireIndexJobState, WireIndexList, WireIndexState, WireJobKind,
    WireMemoryPressure, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireNode,
    WireObservedAge, WireOperationRefusal, WirePath, WirePlanArg, WirePlanDocument, WirePlanNode,
    WirePlanProfile, WireQueryHandle, WireReadiness, WireReadinessHold, WireReadinessReason,
    WireReadinessResponse, WireRequest, WireRequestedDeadline, WireResponse, WireResponseBody,
    WireSchemaResponse, WireServiceState, WireStats, WireStorageHealth, WireStorageHealthState,
    WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion,
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES, MAX_NESTING_DEPTH,
    MAX_PARAMETER_BYTES, MAX_VALUE_BYTES, MIN_RESPONSE_BYTES, WIRE_VERSION,
};

/// Every imported name used: types through `PhantomData`,
/// functions and constants as tuples of items, modules through a path, the proto variants as arrays
/// written through `proto::` so that the variant reader reads them.
const _: () = {
    let _ = PhantomData::<(WireCell, WireEdge, WireNode, WirePath)>;
    let _ = PhantomData::<(ConsumerError, ConsumerFailure, ConsumerOutcome)>;
    let _ = PhantomData::<(ConsumerTerminal, ReadOutcome)>;
    let _ = PhantomData::<(ReadStreamViolation, TerminalFoldOutcome)>;
    let _ = PhantomData::<(WireCancelRequest, WireCancelResponse)>;
    let _ = PhantomData::<(WireCapabilityAdvertisement, WireCapabilityEntry)>;
    let _ = PhantomData::<(WireCapabilityId, WireCapabilityMetadata)>;
    let _ = PhantomData::<(WireControlMetadata, WireEffectiveDeadline)>;
    let _ = PhantomData::<(WireErrorResponse, WireExecutionMode)>;
    let _ = PhantomData::<(WireFramingPreference, WireHealthResponse)>;
    let _ = PhantomData::<(WireIndexDdlRequest, WireIndexDescriptor)>;
    let _ = PhantomData::<(WireIndexJob, WireIndexJobState, WireIndexList)>;
    let _ = PhantomData::<(WireIndexState, WireJobKind, WireNdjsonHeader)>;
    let _ = PhantomData::<(WireNdjsonRecord, WireNdjsonRow, WireQueryHandle)>;
    let _ = PhantomData::<(WireRequest, WireRequestedDeadline, WireResponse)>;
    let _ = PhantomData::<(WireResponseBody, WireSchemaResponse)>;
    let _ = PhantomData::<(WireServiceState, WireStats, WireTerminalBody)>;
    let _ = PhantomData::<(
        WireMemoryPressure,
        WireStorageHealth,
        WireStorageHealthState,
    )>;
    let _ = PhantomData::<(WireReadiness, WireReadinessReason)>;
    let _ = PhantomData::<(WireReadinessHold, WireConditionObserved)>;
    let _ = PhantomData::<(WireTerminalEnvelope, WireTerminalReason)>;
    let _ = PhantomData::<(WireTerminalStats, WireError, WireErrorCode)>;
    let _ = PhantomData::<(BufferedRowsWriter, WirePlanArg)>;
    let _ = PhantomData::<(WirePlanDocument, WirePlanNode, WirePlanProfile)>;
    let _ = PhantomData::<(WireVersion, FixtureCase, FixtureEncoding)>;
    let _ = PhantomData::<(FixtureFamily, proto::RowBatch)>;
    let _ = (decode_cancel_request, decode_error_response);
    let _ = (decode_health_response, decode_index_ddl_request);
    let _ = (decode_backup_request, decode_compaction_request);
    let _ = (
        decode_readiness_response,
        PhantomData::<WireReadinessResponse>,
    );
    let _ = (decode_index_job, decode_index_list, decode_request);
    let _ = decode_memory_bound;
    let _ = (proto_request_memory_bound, ProtoRequest::Run);
    let _ = (decode_query_request, run_request_values);
    let _ = (decode_response, decode_schema_response);
    let _ = (decode_terminal_envelope, from_json::<WireCell>);
    let _ = (to_json::<WireCell>, consume_json_failure);
    let _ = (consume_json_ndjson_read, consume_json_response);
    let _ = (consume_proto_failure, consume_proto_run);
    let _ = (fold_terminal_envelope, convert_failure);
    let _ = (convert_outcome::<dyn EntityNameResolver>,);
    let _ = (convert_value::<dyn EntityNameResolver>, convert_wire_params);
    let _ = (all_cases, encode_buffered_json);
    let _ = accepted_members;
    let _ = (encode_buffered_json_value::<WireCell>,);
    let _ = (encode_ndjson_record::<WireNdjsonRecord>,);
    let _ = (encode_ndjson_record_capped::<WireNdjsonRecord>,);
    let _ = (MAX_NESTING_DEPTH, MAX_VALUE_BYTES, MAX_CAPABILITY_ENTRIES);
    let _ = MAX_PARAMETER_BYTES;
    let _ = (MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES);
    let _ = (MAX_CAPABILITY_METADATA_KEY_BYTES,);
    let _ = (MAX_CAPABILITY_METADATA_VALUE_BYTES, MIN_RESPONSE_BYTES);
    let _ = (WIRE_VERSION, fixtures_all_cases);
    let _ = PhantomData::<(AdminRequest, CancelRequest, CancelResponse)>;
    let _ = PhantomData::<(ErrorCode, ErrorDetail, ExecutionMode)>;
    let _ = PhantomData::<(HealthResponse, IndexJobState, ListValue, Parameter, Row)>;
    let _ = PhantomData::<(QueryHandle, RequestedDeadline, RowBatch, Rows)>;
    let _ = PhantomData::<(RunHeader, RunRequest, SchemaResponse, Value)>;
    let _ = PhantomData::<(ServiceState, TerminalEnvelope, TerminalStats)>;
    let _ = PhantomData::<(value::Kind, row_batch::Body)>;
    let _ = PhantomData::<(terminal_envelope::Body,)>;
    let _ = (committed_row_batch_encoded_len, encode_error_detail);
    let _ = (message_encoded_len::<RowBatch>, plan_document_to_wire);
    let _ = (proto_effective_deadline_to_wire, proto_error_code_to_wire);
    let _ = (proto_execution_mode, proto_health_to_wire);
    let _ = (proto_job_state_to_wire, proto_query_handle_to_wire);
    let _ = (proto_to_cancel_request, proto_to_cancel_response);
    let _ = (proto_to_capability_advertisement,);
    let _ = (proto_to_terminal_envelope, row_batch_encoded_len);
    let _ = (row_to_wire_cells, run_request_params, value_to_wire_cell);
    let _ = (wire_body_to_terminal_row_batch,);
    let _ = (wire_body_to_terminal_row_batch_checked,);
    let _ = (wire_cancel_request_to_proto, wire_cancel_response_to_proto);
    let _ = (wire_capability_advertisement_to_proto,);
    let _ = (wire_cell_to_checked_value, wire_cell_to_value);
    let _ = (wire_effective_deadline_to_proto, wire_error_code_to_proto);
    let _ = (wire_health_to_proto, wire_plan_document_to_proto_checked);
    let _ = (wire_query_handle_to_proto, wire_schema_to_proto);
    let _ = (wire_terminal_envelope_to_proto,);
    let _ = [proto::ExecutionMode::Unspecified];
    let _ = [proto::ExecutionMode::Auto, proto::ExecutionMode::Read];
    let _ = [proto::ExecutionMode::Write];
    let _ = [proto::ServiceState::Unspecified];
    let _ = [proto::ServiceState::Running, proto::ServiceState::Draining];
    let _ = [proto::ServiceState::Stopping, proto::ServiceState::Stopped];
    let _ = [proto::ServiceState::Failed];
};

/// Criterion 2's roots, relative to the workspace (`bench/**` has no consumer).
const CONSUMER_ROOTS: [&str; 4] = [
    "crates/grax-server",
    "crates/grax-cli",
    "crates/grax-testkit",
    "bench",
];

/// Public modules whose names are keyed by full module path (`proto` so that a
/// `proto` name is never met by a top-level name of the same spelling).
const PATH_MODULES: [&str; 4] = ["cell", "fixtures", "proto", "version"];

/// A criterion-3 candidate: (type, member, kind), the kind `method`, `assoc` or `field`.
type Member = (String, String, &'static str);

/// The members the consumers use, as `line kind Type name…` (`line` only labels failures).
/// Associated consts, enum variant fields and free functions are not members.
const INVENTORY_MEMBERS: &str = "
251 field WireVersion 0
269 method WireError code
281 method WireCell validate validate_response_size
284 field WireNode db id labels props
284 field WireEdge db id ty src dst props
285 field WirePath db edges nodes
300 field WireRequest statement params mode framing format_version
300 field WireRequest query_handle requested_deadline
303 field WireRequestedDeadline timeout_ms
303 field WireEffectiveDeadline timeout_ms clamped
304 assoc WireQueryHandle from_bytes
304 method WireQueryHandle as_str
308 field WireResponse format_version handle effective_deadline body
312 field WireStats rows_returned
313 field WireErrorResponse format_version code message partial_plan
316 field WireTerminalEnvelope format_version handle effective_deadline body
320 field WireTerminalStats rows_returned
321 field WireNdjsonHeader format_version columns
322 field WireNdjsonRow values
324 field WireCancelRequest format_version handle control
324 field WireCancelResponse format_version
326 assoc WireControlMetadata new
359 field WirePlanDocument segments
359 field WirePlanNode id name args children profile
360 field WirePlanArg name value
360 field WirePlanProfile rows work time_coarse
365 method WirePlanDocument validate
374 assoc BufferedRowsWriter start_with_cell_cap
375 method BufferedRowsWriter write_result_row finish
378 method WireResponse validate_response_sizes
384 field WireIndexDdlRequest label property format_version
385 field WireIndexJob format_version job_id kind index_id generation
385 field WireIndexJob label property state error progress
387 field WireIndexList format_version indexes
388 field WireIndexDescriptor label property index_id generation state
391 field WireSchemaResponse format_version labels relationship_types property_keys
392 field WireHealthResponse format_version state active_reads active_writes
392 field WireHealthResponse read_queue_depth reserved_bytes scheduler_id
392 field WireHealthResponse config_fingerprint capabilities
392 field WireHealthResponse storage_engine schema_version build_version
392 field WireHealthResponse storage_health memory_pressure
392 field WireHealthResponse readiness reasons generation holds
392 field WireReadinessHold reason condition_observed remaining_ms
392 field WireReadinessResponse format_version readiness reasons holds generation
392 field WireStorageHealth state observed_state observed_age_ms background_errors
397 assoc WireCapabilityAdvertisement new
398 method WireCapabilityAdvertisement entries
400 field WireCapabilityEntry id metadata
403 assoc WireCapabilityId parse
404 method WireCapabilityId as_str
408 assoc WireCapabilityMetadata new
410 method WireCapabilityMetadata reserved
425 field ConsumerFailure code message partial_plan
492 field FixtureCase family encoding id path bytes
";

/// The trait impls and trait members listed with them, as `line Type item…` (`line` only labels
/// failures): not candidates, they rest on the mirrors. `Message` stands for every `prost` message.
const EXCLUDED_TRAIT_IMPLS: &str = "
270 WireError Error Display
273 WireErrorCode From
276 WireErrorCode Copy Eq Debug
289 EntityNameResolver label reltype propkey
306 WireQueryHandle Clone Eq Hash
308 WireResponse Serialize
313 WireErrorResponse Serialize
325 WireControlMetadata default
329 WireIndexJobState From
338 WireExecutionMode Copy
338 WireFramingPreference Copy
338 WireEffectiveDeadline Copy
339 WireTerminalReason Copy
339 WireIndexJobState Copy
344 WireResponse Clone Debug PartialEq
345 WireTerminalReason Eq Debug
347 WireCancelResponse Serialize Deserialize PartialEq Debug
349 WireCancelRequest Serialize
361 WirePlanDocument From
399 WireCapabilityAdvertisement PartialEq Debug
401 WireCapabilityEntry Clone
405 WireCapabilityId Ord Eq
412 WireCapabilityMetadata PartialEq
460 Message decode encode_to_vec
462 ErrorCode try_from
462 ServiceState try_from
462 IndexJobState try_from
484 Message Default Send Sync
491 FixtureEncoding PartialEq Debug
";

/// A fresh directory under the system temp dir, removed on drop (including during a panic).
/// Adapted from `tests/fixture_loader_rules.rs:157-189` (W6a p5 DV-2 form).
struct TempTree(PathBuf);

impl TempTree {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grax-wire-surface-{tag}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to create `{}`: {e}", dir.display()));
        Self(dir)
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().expect("a planted file has a parent"))
            .expect("create a planted directory");
        std::fs::write(&path, text).expect("write a planted file");
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every `.rs` file under `dir`, recursively. Adapted from `tests/source_inventory.rs:101-127`.
fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory `{}`: {e}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to read an entry of `{}`: {e}", dir.display()))
            .path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_word(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

/// Removes `//` comments (doc comments included) and nested `/* */` comments, tracking string,
/// raw-string and char literals so that `//` inside one is not a comment and a lifetime is not a
/// char literal. Literal contents are kept, or blanked to `""`.
fn strip_comments(text: &str, keep_literals: bool) -> String {
    let c: Vec<char> = text.chars().collect();
    let at = |i: usize, s: &str| {
        s.chars()
            .enumerate()
            .all(|(k, ch)| c.get(i + k) == Some(&ch))
    };
    let (mut out, mut i) = (String::new(), 0);
    while i < c.len() {
        let start = i;
        if at(i, "//") {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
            continue;
        } else if at(i, "/*") {
            let mut depth = 0_i32;
            while i < c.len() {
                let delta = i32::from(at(i, "/*")) - i32::from(at(i, "*/"));
                depth += delta;
                i += if delta == 0 { 1 } else { 2 };
                if depth == 0 {
                    break;
                }
            }
            out.push(' ');
            continue;
        } else if is_word(c[i]) {
            while i < c.len() && is_word(c[i]) {
                i += 1;
            }
            let word: String = c[start..i].iter().collect();
            let hashes = c[i..].iter().take_while(|&&ch| ch == '#').count();
            if !(matches!(word.as_str(), "r" | "br" | "cr") && c.get(i + hashes) == Some(&'"')) {
                out.push_str(&word);
                continue;
            }
            let close = format!("\"{}", "#".repeat(hashes));
            i += hashes + 1;
            while i < c.len() && !at(i, &close) {
                i += 1;
            }
            i += hashes + 1;
        } else if c[i] == '"' {
            i += 1;
            while i < c.len() && c[i] != '"' {
                i += if c[i] == '\\' { 2 } else { 1 };
            }
            i += 1;
        } else if c[i] == '\'' && (c.get(i + 1) == Some(&'\\') || c.get(i + 2) == Some(&'\'')) {
            i += if c[i + 1] == '\\' { 3 } else { 2 };
            while i < c.len() && c[i] != '\'' {
                i += 1;
            }
            i += 1;
        } else {
            out.push(c[i]);
            i += 1;
            continue;
        }
        if keep_literals {
            out.extend(&c[start..i.min(c.len())]);
        } else {
            out.push_str("\"\"");
        }
    }
    out
}

/// Splits text into identifiers, `::` and single characters, skipping whitespace.
fn tokens(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text.trim_start();
    while let Some(ch) = rest.chars().next() {
        let len = if rest.starts_with("::") {
            2
        } else if is_word(ch) {
            rest.find(|c: char| !is_word(c)).unwrap_or(rest.len())
        } else {
            ch.len_utf8()
        };
        out.push(&rest[..len]);
        rest = rest[len..].trim_start();
    }
    out
}

/// Expands the use tree at `toks[at..]` under `prefix` into `out`; returns the index after it.
fn use_tree(toks: &[&str], mut at: usize, prefix: &[String], out: &mut Vec<Vec<String>>) -> usize {
    if toks[at] == "{" {
        at += 1;
        while toks[at] != "}" {
            at = use_tree(toks, at, prefix, out);
            at += usize::from(toks[at] == ",");
        }
        return at + 1;
    }
    let hidden = toks[at] == "self" && toks.get(at + 1) == Some(&"as");
    assert!(
        !hidden,
        "`self as` renames `grax_wire::{}`",
        prefix.join("::")
    );
    let mut path = prefix.to_vec();
    if toks[at] != "self" {
        path.push(toks[at].to_owned());
    }
    if toks.get(at + 1) == Some(&"::") {
        return use_tree(toks, at + 2, &path, out);
    }
    out.push(path);
    at + if toks.get(at + 1) == Some(&"as") {
        3
    } else {
        1
    }
}

/// Every `grax_wire` path in comment-stripped text: each `use grax_wire::…;` tree expanded, and
/// every other `grax_wire::a::b` path (ending before a non-identifier such as `::<`). A top-level
/// glob yields the name `*`, which no surface imports. A crate rename, `self as` and a path naming
/// nothing (a crate-rooted `use {grax_wire::{…}}`) would hide names, so each panics (r1, D4).
fn wire_paths(text: &str) -> Vec<Vec<String>> {
    let toks = tokens(text);
    let (mut out, mut at) = (Vec::new(), 0);
    while at < toks.len() {
        let lead = at + 1 + usize::from(toks.get(at + 1) == Some(&"::"));
        let wire_use = toks.get(lead) == Some(&"grax_wire") && toks.get(lead + 1) == Some(&"::");
        if toks[at] == "use" && wire_use {
            at = use_tree(&toks, lead + 2, &[], &mut out);
            continue;
        }
        if toks[at] == "grax_wire" {
            assert_ne!(
                toks.get(at + 1),
                Some(&"as"),
                "a `grax_wire` rename hides its paths"
            );
        }
        if toks[at] == "grax_wire" && toks.get(at + 1) == Some(&"::") {
            let mut path = Vec::new();
            at += 2;
            while toks.get(at).is_some_and(|tok| tok.starts_with(is_word)) {
                path.push(toks[at].to_owned());
                at += 1;
                if toks.get(at) != Some(&"::") {
                    break;
                }
                at += 1;
            }
            assert!(
                !path.is_empty(),
                "a `grax_wire::` path names nothing (a crate-rooted tree?)"
            );
            out.push(path);
            continue;
        }
        at += 1;
    }
    out
}

/// The `proto::…` paths of a file importing `proto`: each `proto` token not after
/// `::` read as a use tree, so `use proto::{a, b::C};` expands like a plain path. A `proto` rename
/// (A5.1) or a `self::`, `super::` or `crate::proto` path (p5 r1) would hide paths: each panics.
fn proto_paths(text: &str) -> Vec<Vec<String>> {
    let toks = tokens(text);
    let mut out = Vec::new();
    for at in 0..toks.len() {
        if toks[at] != "proto" {
            continue;
        }
        let next = toks.get(at + 1);
        assert_ne!(next, Some(&"as"), "a `proto` rename hides its paths");
        let relative = at > 1 && matches!(toks[at - 2], "self" | "super" | "crate");
        assert!(
            !(relative && toks[at - 1] == "::"),
            "a module-relative `proto` path hides its names"
        );
        if next == Some(&"::") && (at == 0 || toks[at - 1] != "::") {
            use_tree(&toks, at, &[], &mut out);
        }
    }
    out
}

/// The `grax_wire` paths of `text`, with its `proto::…` paths when it imports `proto`.
fn consumer_paths(text: &str) -> Vec<Vec<String>> {
    let mut paths = wire_paths(text);
    if paths.iter().any(|path| *path == ["proto"]) {
        paths.extend(proto_paths(text));
    }
    paths
}

/// The criterion-2 name of a `grax_wire` path: `module::item` under a public module (N6), otherwise
/// the first segment (so `use grax_wire::proto;` names the module `proto`).
fn top_level_name(path: &[String]) -> String {
    match path {
        [module, item, ..] if PATH_MODULES.contains(&module.as_str()) => {
            format!("{module}::{item}")
        }
        _ => path[0].clone(),
    }
}

/// The comment-stripped text (literals kept) of every `.rs` file under `roots` naming `grax_wire`.
fn consumer_texts(roots: &[PathBuf]) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    for root in roots {
        collect_rs_files(root, &mut files);
    }
    files
        .into_iter()
        .filter_map(|path| {
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
            text.contains("grax_wire")
                .then(|| (path, strip_comments(&text, true)))
        })
        .collect()
}

/// The top-level names the `grax_wire` paths of `texts` reference.
fn top_level_names(texts: &[(PathBuf, String)]) -> BTreeSet<String> {
    texts
        .iter()
        .flat_map(|(_, text)| consumer_paths(text))
        .filter(|path| !path.is_empty())
        .map(|path| top_level_name(&path))
        .collect()
}

/// The names a surface text imports: its `use` items only, not its `proto::` use-sites (p5 D2),
/// read with literals blanked so that planted self-test text is not an import (p4 D2).
fn surface_names(text: &str) -> BTreeSet<String> {
    wire_paths(&strip_comments(text, false))
        .iter()
        .filter(|path| !path.is_empty())
        .map(|path| top_level_name(path))
        .collect()
}

/// The `proto::{ExecutionMode,ServiceState}::V` variants of `texts`, keyed
/// `Enum::V`. A lower-case `V` (`try_from`) is not a variant; anything else, a glob included, is.
fn proto_variants(texts: &[(PathBuf, String)]) -> BTreeSet<String> {
    texts
        .iter()
        .flat_map(|(_, text)| consumer_paths(text))
        .filter_map(|path| match &path[..] {
            [module, ty, v, ..]
                if module == "proto"
                    && matches!(ty.as_str(), "ExecutionMode" | "ServiceState")
                    && !v.starts_with(char::is_lowercase) =>
            {
                Some(format!("{ty}::{v}"))
            }
            _ => None,
        })
        .collect()
}

/// The consumer texts under the four roots, each consumer crate root contributing a file.
fn workspace_texts() -> Vec<(PathBuf, String)> {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let roots: Vec<PathBuf> = CONSUMER_ROOTS
        .iter()
        .map(|root| workspace.join(root))
        .collect();
    let texts = consumer_texts(&roots);
    for root in &roots[..3] {
        let found = texts.iter().any(|(path, _)| path.starts_with(root));
        assert!(found, "no consumer file under `{}`", root.display());
    }
    texts
}

/// Criterion 3's candidates: `pub` fns of inherent `impl`s (`method` with a
/// receiver, else `assoc`) and `pub` named or tuple fields (`field`; a tuple field is its index),
/// keyed by the bare type name (p6 D1), with the `pub` types seen.
#[derive(Default)]
struct Candidates {
    types: BTreeSet<String>,
    members: BTreeSet<Member>,
}

/// `Visibility::Public` only (`pub(crate)` is not a candidate).
fn public(vis: &syn::Visibility) -> bool {
    matches!(vis, syn::Visibility::Public(_))
}

impl Visit<'_> for Candidates {
    fn visit_item_struct(&mut self, item: &syn::ItemStruct) {
        if public(&item.vis) {
            let ty = item.ident.to_string();
            for (index, field) in item.fields.iter().enumerate() {
                let name = field.ident.as_ref().map(|id| id.unraw().to_string());
                if public(&field.vis) {
                    let name = name.unwrap_or_else(|| index.to_string());
                    self.members.insert((ty.clone(), name, "field"));
                }
            }
            self.types.insert(ty);
        }
    }

    fn visit_item_enum(&mut self, item: &syn::ItemEnum) {
        if public(&item.vis) {
            self.types.insert(item.ident.to_string());
        }
    }

    fn visit_item_impl(&mut self, item: &syn::ItemImpl) {
        let (None, syn::Type::Path(path)) = (&item.trait_, &*item.self_ty) else {
            return;
        };
        let ty = path
            .path
            .segments
            .last()
            .expect("a type path")
            .ident
            .to_string();
        for fun in &item.items {
            if let syn::ImplItem::Fn(fun) = fun {
                if public(&fun.vis) {
                    let kind = if fun.sig.receiver().is_some() {
                        "method"
                    } else {
                        "assoc"
                    };
                    self.members
                        .insert((ty.clone(), fun.sig.ident.to_string(), kind));
                }
            }
        }
    }
}

/// The candidates of the source `texts` (modules are reached by the default visitor), members of
/// a type no text declares `pub` dropped.
fn candidates(texts: &[String]) -> BTreeSet<Member> {
    let mut found = Candidates::default();
    for text in texts {
        found.visit_file(&syn::parse_file(text).expect("a source file parses"));
    }
    let types = found.types;
    found
        .members
        .into_iter()
        .filter(|(ty, _, _)| types.contains(ty))
        .collect()
}

/// Every `.rs` file under this crate's `src/` (`source_inventory.rs` shows it is the module graph).
fn source_texts() -> Vec<String> {
    let mut files = Vec::new();
    collect_rs_files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a source file"))
        .collect()
}

/// The member forms of `texts` whose name is a candidate of the matching kind (A4, F6): `.x(` (or
/// `.x::<`) and `::x` for methods and associated functions, `.x` and `x:` for fields. `r#` is
/// removed first, so that a raw `.r#type` is the form `.type` (p6 D3).
fn member_forms(texts: &[String], candidates: &BTreeSet<Member>) -> BTreeSet<String> {
    let names = |field: bool| -> BTreeSet<&str> {
        candidates
            .iter()
            .filter(|(_, _, kind)| (*kind == "field") == field)
            .map(|(_, name, _)| name.as_str())
            .collect()
    };
    let (fns, fields) = (names(false), names(true));
    let mut out = BTreeSet::new();
    for text in texts {
        let text = text.replace("r#", "");
        let toks = tokens(&text);
        for (at, &tok) in toks.iter().enumerate() {
            let prev = if at == 0 { "" } else { toks[at - 1] };
            let next = toks.get(at + 1).copied();
            let call = matches!(next, Some("(" | "::"));
            out.insert(match prev {
                "." if call && fns.contains(tok) => format!(".{tok}("),
                "::" if fns.contains(tok) => format!("::{tok}"),
                "." if !call && fields.contains(tok) => format!(".{tok}"),
                _ if next == Some(":") && fields.contains(tok) => format!("{tok}:"),
                _ => continue,
            });
        }
    }
    out
}

/// The comment-stripped, literal-blanked text of each mirror file under `dir`: every
/// `consumer_contract_*.rs` and `consumer_surface.rs` (criterion 3); blanked, so that a planted
/// self-test string is not a mirror (p6 D4).
fn mirror_texts(dir: &Path) -> Vec<String> {
    let mut files = Vec::new();
    collect_rs_files(dir, &mut files);
    files.retain(|path| {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        name.starts_with("consumer_contract_") || name == "consumer_surface.rs"
    });
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a mirror file"))
        .map(|text| strip_comments(&text, false))
        .collect()
}

/// The whitespace-separated rows of a text table.
fn rows(table: &str) -> impl Iterator<Item = Vec<&str>> {
    table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .filter(|row| !row.is_empty())
}

/// Criterion 2: every top-level and `proto` name a consumer references is imported here, with
/// `all_cases` at both of its paths (W6a F1, N6).
#[test]
fn consumer_referenced_names_are_imported_by_the_surface() {
    let consumer = top_level_names(&workspace_texts());
    let surface = surface_names(include_str!("consumer_surface.rs"));
    assert!(!consumer.is_empty(), "no consumer references `grax_wire`");
    for name in ["all_cases", "fixtures::all_cases"] {
        assert!(surface.contains(name), "the surface must import `{name}`");
    }
    let missing: Vec<_> = consumer.difference(&surface).collect();
    assert!(
        missing.is_empty(),
        "consumers reference names `consumer_surface.rs` does not import: {missing:?}"
    );
}

/// The variant check: every `proto::ExecutionMode`/`proto::ServiceState` variant a consumer uses is
/// named here; the surface names all 10 (`src/proto.rs:53-58`, `:510-517`).
#[test]
fn consumer_used_proto_variants_are_named_by_the_surface() {
    let consumer = proto_variants(&workspace_texts());
    let text = strip_comments(include_str!("consumer_surface.rs"), false);
    let surface = proto_variants(&[(PathBuf::new(), text)]);
    assert!(!consumer.is_empty(), "no consumer uses a `proto` variant");
    assert_eq!(surface.len(), 10, "{surface:?}");
    let missing: Vec<_> = consumer.difference(&surface).collect();
    assert!(
        missing.is_empty(),
        "consumers use variants `consumer_surface.rs` does not name: {missing:?}"
    );
}

#[test]
fn lexer_strips_comments_and_keeps_literals() {
    let text =
        "/// grax_wire::Bogus\na /* x /* y */ z */ b \"http://x\" \"\\\"//\" '\"' '\\'' r#\"//\"# cr#\"/*\"# &'a ()\n";
    assert_eq!(
        strip_comments(text, true),
        "\na   b \"http://x\" \"\\\"//\" '\"' '\\'' r#\"//\"# cr#\"/*\"# &'a ()\n"
    );
    assert_eq!(
        strip_comments(text, false),
        "\na   b \"\" \"\" \"\" \"\" \"\" \"\" &'a ()\n"
    );
}

#[test]
fn scanner_reads_use_trees_paths_and_full_module_paths() {
    let tree = TempTree::new("scan");
    tree.write(
        "a/nested.rs",
        "use grax_wire::{\n    fixtures::{all_cases, FixtureCase},\n    \
         proto::{self, RowBatch},\n    WireCell as Cell,\n};\n",
    );
    tree.write(
        "b.rs",
        "pub use ::grax_wire::{self, cell::MAX_NESTING_DEPTH};\n\
         fn f() { grax_wire::from_json::<Cell>(\"{}\"); grax_wire\n    ::version::WireVersion(2); }\n",
    );
    tree.write(
        "c.rs",
        "/// grax_wire::Bogus\n/* /* grax_wire::Nested */ */\n\
         const S: &str = \"http://grax_wire::Literal\";\n",
    );
    tree.write("d.txt", "use grax_wire::NotRust;\n");
    tree.write("e.rs", "impl grax_wire::A for grax_wire::B {}\n");
    let names = top_level_names(&consumer_texts(std::slice::from_ref(&tree.0)));
    let expected = [
        "A",
        "B",
        "Literal",
        "WireCell",
        "cell::MAX_NESTING_DEPTH",
        "fixtures::FixtureCase",
        "fixtures::all_cases",
        "from_json",
        "proto",
        "proto::RowBatch",
        "version::WireVersion",
    ];
    assert_eq!(names, expected.map(String::from).into());
    let surface = surface_names(
        "use grax_wire::{cell::MAX_VALUE_BYTES, fixtures::{all_cases, FixtureCase}, proto};\n\
         use grax_wire::{from_json, proto::RowBatch, version::WireVersion, WireCell};\n\
         const S: &str = \"grax_wire::Literal\";\n",
    );
    let missing: Vec<_> = names.difference(&surface).collect();
    assert_eq!(missing, ["A", "B", "Literal", "cell::MAX_NESTING_DEPTH"]);
    let dir = tree.0.clone();
    drop(tree);
    assert!(!dir.exists(), "the temp tree is removed on drop");
}

/// D4 as corrected by review r1, and the `proto` renames (A5.1): each form that would hide a name
/// panics.
#[test]
fn scanner_fails_closed_on_hidden_paths() {
    for text in [
        "use grax_wire as gw;",
        "use grax_wire::{self as gw};",
        "use {grax_wire::{WireCell}, std::fmt};",
        "use grax_wire::proto as p;",
        "use grax_wire::{proto as p, WireCell};",
        "use grax_wire::proto; use proto as p;",
        "use grax_wire::proto; fn f() { self::proto::A; }",
        "use grax_wire::proto; fn f() { super::proto::A; }",
        "use grax_wire::proto; fn f() { crate::proto::A; }",
    ] {
        let scan = std::panic::catch_unwind(|| consumer_paths(text));
        assert!(scan.is_err(), "`{text}` must fail closed");
    }
}

/// Piece 2-ii: `proto::` paths count only in a file importing `proto` and not after `::`; a
/// `use proto::{…}` tree expands; variants skip `try_from` and unqualified uses, and keep a glob.
#[test]
fn scanner_reads_proto_paths_and_variants() {
    let tree = TempTree::new("proto");
    tree.write(
        "p.rs",
        "use grax_wire::{proto, WireCell};\nuse proto::{row_batch, Row};\n\
         use proto::ExecutionMode::*;\nfn f() { proto::RunRequest { mode: proto::ExecutionMode::Auto as i32 };\n\
         proto::value::Kind::IntValue(1); proto::ServiceState::try_from(1);\n\
         ServiceState::Running; tonic::proto::Other; }\n",
    );
    tree.write(
        "q.rs",
        "fn g() { proto::Unimported; grax_wire::proto::ServiceState::Bogus; }\n",
    );
    let texts = consumer_texts(std::slice::from_ref(&tree.0));
    let expected = [
        "WireCell",
        "proto",
        "proto::ExecutionMode",
        "proto::Row",
        "proto::RunRequest",
        "proto::ServiceState",
        "proto::row_batch",
        "proto::value",
    ];
    let consumer = top_level_names(&texts);
    assert_eq!(consumer, expected.map(String::from).into());
    let variants = proto_variants(&texts);
    let expected = [
        "ExecutionMode::*",
        "ExecutionMode::Auto",
        "ServiceState::Bogus",
    ];
    assert_eq!(variants, expected.map(String::from).into());
    let surface = "use grax_wire::{proto::{self, ExecutionMode, Row, RunRequest}, WireCell};\n\
                   const _: () = { let _ = [proto::ExecutionMode::Auto]; proto::value::Kind; };\n\
                   const S: &str = \"grax_wire::proto::ServiceState\";\n";
    let names = surface_names(surface);
    let missing: Vec<_> = consumer.difference(&names).collect();
    assert_eq!(
        missing,
        ["proto::ServiceState", "proto::row_batch", "proto::value"]
    );
    let named = proto_variants(&[(PathBuf::new(), strip_comments(surface, false))]);
    let missing: Vec<_> = variants.difference(&named).collect();
    assert_eq!(missing, ["ExecutionMode::*", "ServiceState::Bogus"]);
}

/// Criterion 3: every member form a consumer uses appears with the same form in a mirror.
#[test]
fn consumer_member_uses_are_mirrored() {
    let candidates = candidates(&source_texts());
    let texts: Vec<String> = workspace_texts()
        .into_iter()
        .map(|(_, text)| text)
        .collect();
    let consumer = member_forms(&texts, &candidates);
    for form in ["::from_bytes", ".as_str(", ".src", "props:"] {
        assert!(consumer.contains(form), "consumers use `{form}`");
    }
    let mirrors = mirror_texts(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests"));
    assert_eq!(
        mirrors.len(),
        7,
        "six `consumer_contract_*.rs` files and this one"
    );
    let mirror = member_forms(&mirrors, &candidates);
    let missing: Vec<_> = consumer.difference(&mirror).collect();
    assert!(
        missing.is_empty(),
        "consumers use member forms no mirror uses: {missing:?}"
    );
}

/// Criterion 3: each listed member is a candidate of its type and kind, and no trait impl or
/// trait member it names is one.
#[test]
fn inventory_members_are_candidates() {
    let candidates = candidates(&source_texts());
    let mut count = 0;
    for row in rows(INVENTORY_MEMBERS) {
        let [line, kind, ty, names @ ..] = &row[..] else {
            panic!("a short row: {row:?}");
        };
        for name in names {
            let member = (ty.to_string(), name.to_string(), *kind);
            let found = candidates.contains(&member);
            assert!(
                found,
                "inventory :{line} `{ty}::{name}` is not a {kind} candidate"
            );
            count += 1;
        }
    }
    assert_eq!(
        count, 137,
        "inventory §1 names 137 methods, functions and fields"
    );
    for row in rows(EXCLUDED_TRAIT_IMPLS) {
        let [line, ty, items @ ..] = &row[..] else {
            panic!("a short row: {row:?}");
        };
        for item in items {
            let hit = candidates.iter().any(|(t, n, _)| t == ty && n == item);
            assert!(!hit, "inventory :{line} `{ty}::{item}` is a candidate");
        }
    }
}

/// 3-1: only `pub` fields of `pub` structs and `pub` fns of inherent impls of `pub` types count;
/// a tuple field is its index, a raw name is unrawed, and an `impl` in a module of another text
/// is read.
#[test]
fn candidate_collector_keeps_public_inherent_members() {
    let source = "pub struct S { pub f: u8, pub(crate) g: u8, h: u8, pub r#type: u8 }\n\
                  pub struct T(pub u32, u8);\nstruct Hidden { pub z: u8 }\n\
                  impl Hidden { pub fn hid(&self) {} }\npub enum V { A { pub x: u8 } }\n\
                  impl S { pub fn m(&self) {} pub fn a() {} pub(crate) fn c(&self) {} fn p() {} }\n\
                  impl Clone for S { pub fn t(&self) {} }\n";
    let module = "pub mod inner { impl super::T { pub fn e() {} } }\n";
    let found = candidates(&[source.to_owned(), module.to_owned()]);
    let expected = [
        ("S", "a", "assoc"),
        ("S", "f", "field"),
        ("S", "m", "method"),
        ("S", "type", "field"),
        ("T", "0", "field"),
        ("T", "e", "assoc"),
    ];
    let expected = expected.map(|(ty, name, kind)| (ty.to_owned(), name.to_owned(), kind));
    assert_eq!(found, expected.into());
}

/// 3-2, 3-3, the kind rule (A4): a method used as `.m` in a mirror leaves `.m(` missing, as does a
/// mirror string or a non-mirror file; a field `.g()` is no form; `.r#type` is `.type`.
#[test]
fn member_forms_match_form_and_kind() {
    let source = "pub struct S { pub f: u8, pub g: u8, pub r#type: u8 }\n\
                  impl S { pub fn m(&self) {} pub fn a() {} }\n";
    let candidates = candidates(&[source.to_owned()]);
    let consumer = "x.m::<u8>(); S::a(); x.f; S { f: 1 }; x.g(); x.r#type; y.a; x.h\n\
                    // z.type S::m\n";
    let forms = member_forms(&[strip_comments(consumer, true)], &candidates);
    let expected = [".f", ".m(", ".type", "::a", "f:"];
    assert_eq!(forms, expected.map(String::from).into());
    let tree = TempTree::new("members");
    tree.write(
        "consumer_contract_a.rs",
        "x.m; S::a; \"x.m()\"; S { f: 0 };",
    );
    tree.write("consumer_surface.rs", "x.f; x.r#type;");
    tree.write("other.rs", "x.m();");
    let mirror = member_forms(&mirror_texts(&tree.0), &candidates);
    let missing: Vec<_> = forms.difference(&mirror).collect();
    assert_eq!(missing, [".m("]);
}

/// The operator documents, in the forms `grax-server` uses.
#[allow(dead_code)]
fn operator_document_forms(
    compaction: WireCompactionReport,
    backup: WireBackupReport,
    ages: WireBusyAges,
) {
    let _ = WireCompactionReport {
        run_end: compaction.run_end,
        waited_ms: compaction.waited_ms,
        duration_ms: compaction.duration_ms,
        reclaimable_figure: compaction.reclaimable_figure,
        pending_figure: compaction.pending_figure,
        headroom_figure: compaction.headroom_figure,
    };
    let _ = WireBackupReport {
        database_id: backup.database_id,
        commit_seq: backup.commit_seq,
        store_schema: backup.store_schema,
        size_bytes: backup.size_bytes,
        files_linked: backup.files_linked,
        files_copied: backup.files_copied,
        new_table_file_observed: backup.new_table_file_observed,
        elapsed_ms: backup.elapsed_ms,
        lane_held_ms: backup.lane_held_ms,
    };
    let _ = backup.shares_files();
    let _: (
        WireCompactionEnd,
        WireCompactionWork,
        WireFigure,
        WireFilesChanged,
        WireObservedAge,
        WireOperationRefusal,
    );
    let _ = (
        decode_backup_report,
        decode_compaction_report,
        decode_operation_refusal,
    );
    let _ = WireBusyAges {
        writer_age: ages.writer_age,
        oldest_read_age: ages.oldest_read_age,
    };
}
