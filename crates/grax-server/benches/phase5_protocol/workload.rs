//! One immutable logical workload description, deriving equivalent requests across every Phase 5
//! surface (21c-S11).
//!
//! [`LogicalWorkload`] is the ONE shared source of truth every later CANONICAL cross-surface
//! measurement leg (S12's direct runner, S13/S14's adapter legs) derives its own request from — so those
//! surface runners never independently invent workloads that make their deltas incomparable (this
//! sub-slice's own position rationale for this story). The hard-floor witnesses (21c-S24's HF-1, 21c-
//! S25's HF-2) do NOT derive from `LogicalWorkload` at all — each constructs its own independent
//! LITERAL-valued statement instead: HF-1 needs one because the parameterized statement takes a
//! non-`IndexSeekScan` plan path (see the index-seek-eligibility note further below), and HF-2 needs
//! its own DIFFERENT `MATCH` pattern entirely (a one-hop expansion, not a bare point lookup) —
//! `LogicalWorkload`'s fixed statement shape differs from both witness queries; see
//! `cap.a3.index_seek.inline_literal_equality` and `cap.a3.index_seek.parameterized`. It holds a fixed point-lookup
//! statement (matching
//! 21c-S10's `BenchNode`/`key` dataset shape), one named integer parameter, a `seed_identity` tying it to
//! a specific dataset (`DatasetProfile::seed`, 21c-S10 — not itself dereferenced or validated here, since
//! no dataset is built or queried by this story), and the workload's own stated
//! [`ExpectedLogicalResult`].
//!
//! Four methods each derive one surface-specific request bundle — [`LogicalWorkload::to_embedded_request`],
//! [`LogicalWorkload::to_service_request`], [`LogicalWorkload::to_json_request`],
//! [`LogicalWorkload::to_protobuf_request`] — every one carrying the SAME statement text, the SAME
//! parameter value (re-encoded into that surface's own representation), the SAME `seed_identity`, and the
//! SAME `expected` fact. **No request is ever dispatched against any engine, service, or transport in this
//! story** — only argument-shape construction. Dispatching one of these derived requests against a real
//! `Fixture` (21c-S9) with S10's dataset already built is later stories' job (S12+).
//!
//! **This workload's statement does NOT itself trigger an index seek (round-2 review finding):**
//! `grax-query`'s optimizer (`index_seek_candidate`, `crates/grax-query/src/optimize.rs`) only ever seeds
//! an `IndexSeekScan` off an inline pattern-property filter whose value is a bare `ExprKind::Literal` —
//! NEVER a parameter (`ExprKind::Parameter`), even written inline (`{key: $key}`, exactly this workload's
//! own predicate shape); this is confirmed by `grax-query`'s own optimizer regression test
//! (`index_residual_matches_scan`, `crates/grax-query/tests/phase4_gate.rs`), which documents that
//! dumping the physical plan for a parameterized equality filter shows `LabelScan`, never `IndexSeekScan`,
//! regardless of whether the index is `Online`; see `cap.a3.index_seek.inline_literal_equality` and
//! `cap.a3.index_seek.parameterized`. So THIS workload — parameterized deliberately, because
//! this story's own acceptance criterion requires comparing "the same PARAMETER" across all four derived
//! representations — executes via `LabelScan` + residual filtering when a later story dispatches it, not
//! an index seek; see `cap.a3.index_seek.inline_literal_equality` and
//! `cap.a3.index_seek.parameterized`. It is still logically a point lookup (returns exactly one row matching one key); it is
//! simply not INDEX-ACCELERATED as parameterized. A later story wanting to demonstrate genuine
//! index-seek-accelerated point lookup (21c-S24's HF-1 witness, `harness::hf1`) constructs its OWN
//! LITERAL-valued statement directly — a different workload shape than this one, out of this module's
//! own scope to construct; see `cap.a3.index_seek.inline_literal_equality`.
//!
//! **Why "service" and "embedded" are distinct types despite similar shape:** `grax::Session::run` takes
//! `(statement: &str, params: HashMap<String, Value>)` directly, while
//! `grax_server::ExecutionService::execute_query` additionally requires a [`grax_server::QueryMode`] — so
//! the service request bundle is a genuinely distinct shape (carrying `QueryMode::Auto` alongside the
//! same statement/parameters), not a mechanical duplicate of the embedded one.

use std::collections::{BTreeMap, HashMap};

/// The workload's own stated expectation about what a real execution (any surface) SHOULD return once a
/// later story actually dispatches it — NOT evaluated by this story, which never executes anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExpectedLogicalResult {
    pub(crate) row_count: usize,
    pub(crate) returned_key: i64,
}

/// One immutable logical workload: a fixed point-lookup statement, one named integer parameter, a seed
/// identity, and the workload's own stated expectation. See the module doc for the full contract.
///
/// Every field is PRIVATE — the only constructor is [`LogicalWorkload::point_lookup`], and every accessor
/// below takes `&self` with no mutating counterpart, so a `LogicalWorkload` cannot be altered after
/// construction. This is the actual mechanism behind "immutable": a later harness module cannot replace
/// the fixed statement, parameter, seed, or expected result independently of the others (round-1 review
/// finding — a `pub(crate)`-field struct would have allowed exactly that).
pub(crate) struct LogicalWorkload {
    statement: &'static str,
    key_value: i64,
    /// Ties this workload to the dataset seed (`DatasetProfile::seed`, 21c-S10) it is meant to run
    /// against — not itself dereferenced or validated here.
    seed_identity: u64,
    expected: ExpectedLogicalResult,
}

impl LogicalWorkload {
    /// The fixed point-lookup statement every constructor below shares, matching 21c-S10's
    /// `BenchNode`/`key` dataset shape.
    pub(crate) const POINT_LOOKUP_STATEMENT: &'static str =
        "MATCH (n:BenchNode {key: $key}) RETURN n.key AS key";

    /// A workload targeting the dataset built with `seed_identity`, looking up `key_value`.
    pub(crate) fn point_lookup(seed_identity: u64, key_value: i64) -> LogicalWorkload {
        LogicalWorkload {
            statement: Self::POINT_LOOKUP_STATEMENT,
            key_value,
            seed_identity,
            expected: ExpectedLogicalResult {
                row_count: 1,
                returned_key: key_value,
            },
        }
    }

    pub(crate) fn statement(&self) -> &'static str {
        self.statement
    }

    pub(crate) fn key_value(&self) -> i64 {
        self.key_value
    }

    pub(crate) fn seed_identity(&self) -> u64 {
        self.seed_identity
    }

    pub(crate) fn expected(&self) -> ExpectedLogicalResult {
        self.expected
    }

    pub(crate) fn to_embedded_request(&self) -> EmbeddedRequest {
        EmbeddedRequest {
            statement: self.statement(),
            parameters: HashMap::from([("key".to_owned(), grax::Value::Int(self.key_value()))]),
            seed_identity: self.seed_identity(),
            expected: self.expected(),
        }
    }

    pub(crate) fn to_service_request(&self) -> ServiceRequest {
        ServiceRequest {
            mode: grax_server::QueryMode::Auto,
            statement: self.statement().to_owned(),
            parameters: HashMap::from([("key".to_owned(), grax::Value::Int(self.key_value()))]),
            seed_identity: self.seed_identity(),
            expected: self.expected(),
        }
    }

    pub(crate) fn to_json_request(&self) -> JsonRequest {
        JsonRequest {
            wire: grax_wire::WireRequest {
                query_handle: Self::next_query_handle(),
                requested_deadline: None,
                statement: self.statement().to_owned(),
                params: BTreeMap::from([(
                    "key".to_owned(),
                    grax_wire::WireCell::Int(self.key_value()),
                )]),
                mode: grax_wire::WireExecutionMode::Auto,
                framing: grax_wire::WireFramingPreference::Json,
                format_version: grax_wire::WIRE_VERSION,
            },
            seed_identity: self.seed_identity(),
            expected: self.expected(),
        }
    }

    fn next_query_handle() -> grax_wire::WireQueryHandle {
        let mut bytes = [0; 16];
        getrandom::getrandom(&mut bytes).expect("benchmark query-handle entropy");
        grax_wire::WireQueryHandle::from_bytes(bytes)
    }

    pub(crate) fn to_protobuf_request(&self) -> ProtobufRequest {
        ProtobufRequest {
            wire: grax_wire::proto::RunRequest {
                format_version: grax_wire::WIRE_VERSION.0,
                statement: self.statement().to_owned(),
                parameters: vec![grax_wire::proto::Parameter {
                    name: "key".to_owned(),
                    // Reuses the established `wire_cell_to_value` conversion (the SAME one
                    // `crates/grax-server/tests/phase5_gate.rs`'s own gRPC parameter-matrix test builds
                    // its `proto::Parameter`s from) rather than hand-constructing `proto::Value`
                    // separately — deriving the protobuf parameter from the SAME `WireCell` the JSON
                    // request already builds, instead of duplicating the encoding.
                    value: Some(grax_wire::proto::wire_cell_to_value(
                        &grax_wire::WireCell::Int(self.key_value()),
                    )),
                }],
                mode: grax_wire::proto::ExecutionMode::Auto as i32,
                query_handle: Some(grax_wire::proto::wire_query_handle_to_proto(
                    &Self::next_query_handle(),
                )),
                ..Default::default()
            },
            seed_identity: self.seed_identity(),
            expected: self.expected(),
        }
    }
}

/// The embedded/direct-facade request bundle: exactly what `grax::Session::run` takes, plus this
/// workload's own bookkeeping facts (`seed_identity`, `expected`) riding alongside.
pub(crate) struct EmbeddedRequest {
    pub(crate) statement: &'static str,
    pub(crate) parameters: HashMap<String, grax::Value>,
    pub(crate) seed_identity: u64,
    pub(crate) expected: ExpectedLogicalResult,
}

/// The `ExecutionService::execute_query` request bundle — the SAME statement/parameters as
/// [`EmbeddedRequest`], plus the `QueryMode` that surface additionally requires.
pub(crate) struct ServiceRequest {
    pub(crate) mode: grax_server::QueryMode,
    pub(crate) statement: String,
    pub(crate) parameters: HashMap<String, grax::Value>,
    pub(crate) seed_identity: u64,
    pub(crate) expected: ExpectedLogicalResult,
}

/// The JSON/HTTP wire request bundle: a real [`grax_wire::WireRequest`], the same shape
/// `crates/grax-server/tests/phase5_gate.rs`'s own `wire_request` helper already constructs.
pub(crate) struct JsonRequest {
    pub(crate) wire: grax_wire::WireRequest,
    pub(crate) seed_identity: u64,
    pub(crate) expected: ExpectedLogicalResult,
}

/// The protobuf/gRPC wire request bundle: a real [`grax_wire::proto::RunRequest`], the same shape
/// `crates/grax-server/tests/phase5_gate.rs`'s own `grpc_run_request` helper already constructs.
pub(crate) struct ProtobufRequest {
    pub(crate) wire: grax_wire::proto::RunRequest,
    pub(crate) seed_identity: u64,
    pub(crate) expected: ExpectedLogicalResult,
}
