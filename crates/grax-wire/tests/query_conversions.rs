//! Criterion 4: `convert_outcome`, `convert_failure` and `WireIndexJobState::from`.

use std::time::Duration;

use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, ErrorCode, IndexJobState, LabelId, NodeId, NodeSnapshot,
    PropKeyId, PropMap, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile,
    RelTypeId, ResultCell, StatementFailure, StatementOutcome, Value,
};
use grax_wire::{
    convert_failure, convert_outcome, to_json, EntityNameResolver, WireCell, WireEffectiveDeadline,
    WireError, WireErrorCode, WireIndexJobState, WirePlanArg, WirePlanDocument, WirePlanNode,
    WirePlanProfile, WireQueryHandle, WireResponseBody, WireStats, WireVersion, MAX_NESTING_DEPTH,
};

const DB: DatabaseId = DatabaseId(0x1234);
const DB_HEX: &str = "00000000000000000000000000001234";
const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";
const DEADLINE: &str = r#"{"timeout_ms":30000,"clamped":false}"#;

/// `phase5_gate.rs:759-792`'s names, plus `age`.
struct GateNames;

impl EntityNameResolver for GateNames {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        match id {
            LabelId(7) => Ok("Person"),
            _ => Err(unresolved("label", id.get())),
        }
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        match id {
            RelTypeId(8) => Ok("KNOWS"),
            _ => Err(unresolved("relationship type", id.get())),
        }
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        match id {
            PropKeyId(9) => Ok("name"),
            PropKeyId(11) => Ok("age"),
            _ => Err(unresolved("property key", id.get())),
        }
    }
}

/// Fails every lookup, so a conversion through it proves no name was needed.
struct NoNames;

impl EntityNameResolver for NoNames {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }

    fn reltype(&self, _: RelTypeId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }
}

/// Resolves every property key to the same name.
struct OneName;

impl EntityNameResolver for OneName {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Ok("L")
    }

    fn reltype(&self, _: RelTypeId) -> Result<&str, WireError> {
        Ok("T")
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Ok("same")
    }
}

fn unresolved(kind: &'static str, id: u32) -> WireError {
    WireError::UnresolvedName { kind, id }
}

fn props(entries: &[(u32, Value)]) -> PropMap {
    entries
        .iter()
        .map(|(key, value)| (PropKeyId(*key), value.clone()))
        .collect()
}

fn node(id: u64, labels: &[u32], props: PropMap) -> ResultCell {
    ResultCell::Node(NodeSnapshot {
        db: DB,
        id: NodeId(id),
        labels: labels.iter().copied().map(LabelId).collect(),
        props,
    })
}

fn edge(ty: u32, props: PropMap) -> ResultCell {
    ResultCell::Edge(EdgeSnapshot {
        db: DB,
        id: EdgeId(0),
        ty: RelTypeId(ty),
        src: NodeId(0),
        dst: NodeId(1),
        props,
    })
}

fn person(id: u64, name: &str, age: i64) -> ResultCell {
    node(
        id,
        &[7],
        props(&[(9, Value::Str(name.to_owned())), (11, Value::Int(age))]),
    )
}

fn int(n: i64) -> ResultCell {
    ResultCell::Value(Value::Int(n))
}

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// `MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r` (`phase5_gate.rs:1040-1048`).
fn gate_read() -> StatementOutcome {
    StatementOutcome::Rows {
        columns: columns(&["a", "r"]),
        rows: vec![vec![person(0, "Ada", 36), edge(8, PropMap::new())]],
    }
}

/// `CREATE (n:Person {name: 'Zed', age: 7}) RETURN n` (`phase5_gate.rs:1074-1085`).
fn gate_write() -> StatementOutcome {
    StatementOutcome::Write {
        columns: columns(&["n"]),
        rows: vec![vec![person(3, "Zed", 7)]],
    }
}

fn kind(body: &WireResponseBody) -> &'static str {
    match body {
        WireResponseBody::Rows { .. } => "rows",
        WireResponseBody::Write { .. } => "write",
        WireResponseBody::Ddl { .. } => "ddl",
        WireResponseBody::Plan { .. } => "plan",
        WireResponseBody::Committed => "committed",
    }
}

fn public_node(id: u64, name: &str, children: Vec<PublicPlanNode>) -> PublicPlanNode {
    PublicPlanNode {
        id,
        name: name.to_owned(),
        args: vec![],
        children,
        profile: None,
    }
}

/// A single-segment plan whose deepest node sits at `depth`.
fn public_chain(depth: usize) -> PublicPlanDocument {
    let mut root = public_node(depth as u64, "Leaf", vec![]);
    for id in (0..depth as u64).rev() {
        root = public_node(id, "Nested", vec![root]);
    }
    PublicPlanDocument {
        segments: vec![root],
    }
}

/// `phase5_gate.rs:8390-8417`.
fn gate_plan() -> PublicPlanDocument {
    PublicPlanDocument {
        segments: vec![PublicPlanNode {
            id: 7,
            name: "Root".to_owned(),
            args: vec![
                PublicPlanArg {
                    name: "second".to_owned(),
                    value: "2".to_owned(),
                },
                PublicPlanArg {
                    name: "first".to_owned(),
                    value: "1".to_owned(),
                },
            ],
            children: vec![public_node(8, "Child", vec![])],
            profile: Some(PublicPlanProfile {
                rows: 3,
                work: 5,
                time_coarse: Duration::new(12, 345),
            }),
        }],
    }
}

const GATE_PLAN_JSON: &str = r#"{"segments":[{"id":7,"name":"Root","args":[{"name":"second","value":"2"},{"name":"first","value":"1"}],"children":[{"id":8,"name":"Child","args":[],"children":[]}],"profile":{"rows":3,"work":5,"time_coarse":"12000000345"}}]}"#;

const JOB_STATES: [(IndexJobState, WireIndexJobState, &str); 6] = [
    (
        IndexJobState::Building,
        WireIndexJobState::Building,
        "building",
    ),
    (IndexJobState::Online, WireIndexJobState::Online, "online"),
    (IndexJobState::Failed, WireIndexJobState::Failed, "failed"),
    (
        IndexJobState::Cancelled,
        WireIndexJobState::Cancelled,
        "cancelled",
    ),
    (
        IndexJobState::Dropping,
        WireIndexJobState::Dropping,
        "dropping",
    ),
    (
        IndexJobState::Removed,
        WireIndexJobState::Removed,
        "removed",
    ),
];

/// Position in `CORE_CODES`; the match has no wildcard, so a new core code breaks the build here.
fn core_index(code: ErrorCode) -> usize {
    match code {
        ErrorCode::SyntaxError => 0,
        ErrorCode::UnsupportedStatement => 1,
        ErrorCode::UnsupportedVersion => 2,
        ErrorCode::ResourceLimit => 3,
        ErrorCode::UndefinedVariable => 4,
        ErrorCode::UnknownFunction => 5,
        ErrorCode::InvalidQuery => 6,
        ErrorCode::UnknownParameter => 7,
        ErrorCode::InvalidArgument => 8,
        ErrorCode::TypeError => 9,
        ErrorCode::DdlRequiresAutoCommit => 10,
        ErrorCode::RequestTooLarge => 11,
        ErrorCode::WriteTooLarge => 12,
        ErrorCode::ArithmeticOverflow => 13,
        ErrorCode::CapacityError => 14,
        ErrorCode::Cancelled => 15,
        ErrorCode::DeadlineExceeded => 16,
        ErrorCode::Busy => 17,
        ErrorCode::DatabaseBusy => 18,
        ErrorCode::SchedulerAlreadyRunning => 19,
        ErrorCode::SchedulerPanicked => 20,
        ErrorCode::AlreadyServing => 21,
        ErrorCode::InvalidConfiguration => 22,
        ErrorCode::UnsupportedFile => 23,
        ErrorCode::MigrationRequired => 24,
        ErrorCode::IoError => 25,
        ErrorCode::CodecError => 26,
        ErrorCode::Corruption => 27,
        ErrorCode::NodeNotFound => 28,
        ErrorCode::EdgeNotFound => 29,
        ErrorCode::MissingEndpoint => 30,
        ErrorCode::NodeHasEdges => 31,
        ErrorCode::IndexEncodingError => 32,
        ErrorCode::IndexAlreadyExists => 33,
        ErrorCode::IndexNotFound => 34,
        ErrorCode::IndexJobNotFound => 35,
        ErrorCode::InternalError => 36,
        ErrorCode::ResponseBufferOverflow => 37,
        ErrorCode::SchedulerStopped => 38,
        ErrorCode::StorageUnavailable => 39,
        ErrorCode::NotPermitted => 40,
        ErrorCode::OutcomeUnknown => 41,
    }
}

const CORE_CODES: [ErrorCode; 42] = [
    ErrorCode::SyntaxError,
    ErrorCode::UnsupportedStatement,
    ErrorCode::UnsupportedVersion,
    ErrorCode::ResourceLimit,
    ErrorCode::UndefinedVariable,
    ErrorCode::UnknownFunction,
    ErrorCode::InvalidQuery,
    ErrorCode::UnknownParameter,
    ErrorCode::InvalidArgument,
    ErrorCode::TypeError,
    ErrorCode::DdlRequiresAutoCommit,
    ErrorCode::RequestTooLarge,
    ErrorCode::WriteTooLarge,
    ErrorCode::ArithmeticOverflow,
    ErrorCode::CapacityError,
    ErrorCode::Cancelled,
    ErrorCode::DeadlineExceeded,
    ErrorCode::Busy,
    ErrorCode::DatabaseBusy,
    ErrorCode::SchedulerAlreadyRunning,
    ErrorCode::SchedulerPanicked,
    ErrorCode::AlreadyServing,
    ErrorCode::InvalidConfiguration,
    ErrorCode::UnsupportedFile,
    ErrorCode::MigrationRequired,
    ErrorCode::IoError,
    ErrorCode::CodecError,
    ErrorCode::Corruption,
    ErrorCode::NodeNotFound,
    ErrorCode::EdgeNotFound,
    ErrorCode::MissingEndpoint,
    ErrorCode::NodeHasEdges,
    ErrorCode::IndexEncodingError,
    ErrorCode::IndexAlreadyExists,
    ErrorCode::IndexNotFound,
    ErrorCode::IndexJobNotFound,
    ErrorCode::InternalError,
    ErrorCode::ResponseBufferOverflow,
    ErrorCode::SchedulerStopped,
    ErrorCode::StorageUnavailable,
    ErrorCode::NotPermitted,
    ErrorCode::OutcomeUnknown,
];

#[test]
fn rows_and_write_convert_through_the_resolver() {
    let handle = WireQueryHandle::from_bytes(std::array::from_fn(|i| i as u8));
    assert_eq!(handle.as_str(), HANDLE);
    let deadline = WireEffectiveDeadline {
        timeout_ms: 30000,
        clamped: false,
    };
    let node = |id: &str, name: &str, age: i64| {
        format!(
            r#"{{"$grax":"node","v":{{"db":"{DB_HEX}","id":"{id}","labels":["Person"],"props":{{"age":{age},"name":"{name}"}}}}}}"#
        )
    };
    let edge = format!(
        r#"{{"$grax":"edge","v":{{"db":"{DB_HEX}","id":"0","type":"KNOWS","src":"0","dst":"1","props":{{}}}}}}"#
    );
    let gate = [
        (
            gate_read(),
            format!(
                r#"{{"kind":"rows","columns":["a","r"],"rows":[[{},{edge}]],"stats":{{"rows_returned":1}}}}"#,
                node("0", "Ada", 36)
            ),
        ),
        (
            gate_write(),
            format!(
                r#"{{"kind":"write","columns":["n"],"rows":[[{}]],"stats":{{"rows_returned":1}}}}"#,
                node("3", "Zed", 7)
            ),
        ),
    ];
    for (outcome, body) in gate {
        let mut wire = convert_outcome(outcome, &GateNames).unwrap();
        assert_eq!(wire.format_version, WireVersion::CURRENT);
        assert_eq!(wire.handle, None);
        assert_eq!(wire.effective_deadline, None);
        // As the server fills them (`http.rs:1041-1045`).
        wire.handle = Some(handle.clone());
        wire.effective_deadline = Some(deadline);
        assert_eq!(
            to_json(&wire).unwrap(),
            format!(
                r#"{{"format_version":3,"handle":"{HANDLE}","effective_deadline":{DEADLINE},"body":{body}}}"#
            )
        );
    }

    let nan = f64::from_bits(0x7ff8_0000_0000_0abc);
    for count in [0usize, 1, 3] {
        let rows: Vec<Vec<ResultCell>> = (0..count)
            .map(|i| {
                vec![
                    int(i as i64),
                    ResultCell::Value(Value::Float(nan)),
                    ResultCell::Value(Value::Float(-0.0)),
                ]
            })
            .collect();
        let expected: Vec<Vec<WireCell>> = (0..count)
            .map(|i| {
                vec![
                    WireCell::Int(i as i64),
                    WireCell::Float(nan),
                    WireCell::Float(-0.0),
                ]
            })
            .collect();
        let stats = WireStats {
            rows_returned: count as u64,
        };
        let names = columns(&["i", "nan", "zero"]);
        let read = convert_outcome(
            StatementOutcome::Rows {
                columns: names.clone(),
                rows: rows.clone(),
            },
            &NoNames,
        )
        .unwrap();
        assert_eq!(
            read.body,
            WireResponseBody::Rows {
                columns: names.clone(),
                rows: expected.clone(),
                stats,
            }
        );
        let write = convert_outcome(
            StatementOutcome::Write {
                columns: names.clone(),
                rows,
            },
            &NoNames,
        )
        .unwrap();
        assert_eq!(
            write.body,
            WireResponseBody::Write {
                columns: names,
                rows: expected,
                stats,
            }
        );
    }
}

#[test]
fn plan_outcome_matches_the_gate_golden() {
    let wire = convert_outcome(StatementOutcome::Plan { plan: gate_plan() }, &NoNames)
        .expect("plan converts");
    let expected_plan = WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 7,
            name: "Root".to_owned(),
            args: vec![
                WirePlanArg {
                    name: "second".to_owned(),
                    value: "2".to_owned(),
                },
                WirePlanArg {
                    name: "first".to_owned(),
                    value: "1".to_owned(),
                },
            ],
            children: vec![WirePlanNode {
                id: 8,
                name: "Child".to_owned(),
                args: vec![],
                children: vec![],
                profile: None,
            }],
            profile: Some(WirePlanProfile {
                rows: 3,
                work: 5,
                time_coarse: "12000000345".to_owned(),
            }),
        }],
    };
    assert_eq!(
        wire.body,
        WireResponseBody::Plan {
            plan: expected_plan
        }
    );
    assert_eq!(
        to_json(&wire).unwrap(),
        format!(
            r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{{"kind":"plan","plan":{GATE_PLAN_JSON}}}}}"#
        )
    );
}

#[test]
fn ddl_maps_every_job_state() {
    for (core, wire_state, spelling) in JOB_STATES {
        assert_eq!(WireIndexJobState::from(core), wire_state);
        let wire = convert_outcome(
            StatementOutcome::Ddl {
                job_id: 1,
                index_id: 1,
                generation: 0,
                state: core,
            },
            &NoNames,
        )
        .unwrap();
        assert_eq!(
            wire.body,
            WireResponseBody::Ddl {
                job_id: 1,
                index_id: 1,
                generation: 0,
                state: wire_state,
            }
        );
        // embedded_backend.rs:1318-1319 for `building`.
        assert_eq!(
            to_json(&wire).unwrap(),
            format!(
                r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"{spelling}"}}}}"#
            )
        );
    }
    let wide = convert_outcome(
        StatementOutcome::Ddl {
            job_id: u32::MAX,
            index_id: 0,
            generation: u32::MAX,
            state: IndexJobState::Removed,
        },
        &NoNames,
    )
    .unwrap();
    assert_eq!(
        wide.body,
        WireResponseBody::Ddl {
            job_id: u32::MAX,
            index_id: 0,
            generation: u32::MAX,
            state: WireIndexJobState::Removed,
        }
    );
}

#[test]
fn resolver_misses_are_errors() {
    let misses = [
        (node(0, &[70], PropMap::new()), unresolved("label", 70)),
        (
            edge(80, PropMap::new()),
            unresolved("relationship type", 80),
        ),
        (
            node(0, &[7], props(&[(90, Value::Null)])),
            unresolved("property key", 90),
        ),
        (
            edge(8, props(&[(91, Value::Null)])),
            unresolved("property key", 91),
        ),
        (
            ResultCell::List(vec![int(1), node(0, &[71], PropMap::new())]),
            unresolved("label", 71),
        ),
    ];
    for (cell, error) in misses {
        let rows = vec![vec![person(0, "Ada", 36)], vec![int(2)], vec![cell.clone()]];
        let read = StatementOutcome::Rows {
            columns: columns(&["x"]),
            rows: rows.clone(),
        };
        let write = StatementOutcome::Write {
            columns: columns(&["x"]),
            rows,
        };
        assert_eq!(convert_outcome(read, &GateNames), Err(error.clone()));
        assert_eq!(convert_outcome(write, &GateNames), Err(error));
    }

    let collision = StatementOutcome::Rows {
        columns: columns(&["n"]),
        rows: vec![vec![node(
            0,
            &[7],
            props(&[(1, Value::Int(1)), (2, Value::Int(2))]),
        )]],
    };
    assert_eq!(
        convert_outcome(collision, &OneName),
        Err(WireError::InvalidEntity)
    );

    // No lookup is needed for these, so a resolver that fails everything still converts them.
    assert!(convert_outcome(StatementOutcome::Plan { plan: gate_plan() }, &NoNames).is_ok());
    assert!(convert_outcome(
        StatementOutcome::Write {
            columns: columns(&["v"]),
            rows: vec![vec![ResultCell::Value(Value::Str("x".to_owned()))]],
        },
        &NoNames
    )
    .is_ok());
}

#[test]
fn every_outcome_variant_converts() {
    let outcomes = [
        gate_read(),
        gate_write(),
        StatementOutcome::Plan { plan: gate_plan() },
        StatementOutcome::Ddl {
            job_id: 4,
            index_id: 5,
            generation: 6,
            state: IndexJobState::Online,
        },
    ];
    for outcome in outcomes {
        // No wildcard: a new core outcome must be given its body kind here.
        let expected = match &outcome {
            StatementOutcome::Rows { .. } => "rows",
            StatementOutcome::Write { .. } => "write",
            StatementOutcome::Plan { .. } => "plan",
            StatementOutcome::Ddl { .. } => "ddl",
        };
        let wire = convert_outcome(outcome, &GateNames).unwrap();
        assert_eq!(kind(&wire.body), expected);
        assert_eq!(wire.format_version, WireVersion::CURRENT);
        assert_eq!(wire.handle, None);
        assert_eq!(wire.effective_deadline, None);
    }
}

#[test]
fn convert_failure_carries_the_public_message_for_every_code() {
    for (i, code) in CORE_CODES.into_iter().enumerate() {
        assert_eq!(core_index(code), i, "{code:?} is out of place");
    }
    for code in CORE_CODES {
        let failure = StatementFailure::new(code);
        let wire = convert_failure(&failure);
        assert_eq!(wire.format_version, WireVersion::CURRENT);
        assert_eq!(wire.code, WireErrorCode::from(code));
        assert_eq!(wire.message, code.public_message());
        assert_eq!(wire.partial_plan, None);
        let json = to_json(&wire).unwrap();
        assert_eq!(
            json,
            format!(
                r#"{{"format_version":3,"code":{},"message":{}}}"#,
                to_json(&wire.code).unwrap(),
                to_json(&code.public_message()).unwrap()
            )
        );
        assert!(!json.contains("partial_plan"), "{json}");
    }
}

#[test]
fn convert_failure_carries_a_partial_plan() {
    let failure = StatementFailure::with_partial_plan(ErrorCode::ResourceLimit, gate_plan());
    let before = failure.clone();
    let wire = convert_failure(&failure);
    assert_eq!(failure, before);
    assert_eq!(wire.code, WireErrorCode::ResourceLimit);
    assert_eq!(wire.message, ErrorCode::ResourceLimit.public_message());
    assert_eq!(wire.partial_plan, Some(WirePlanDocument::from(gate_plan())));
    assert_eq!(
        to_json(&wire).unwrap(),
        format!(
            r#"{{"format_version":3,"code":"RESOURCE_LIMIT","message":{},"partial_plan":{GATE_PLAN_JSON}}}"#,
            to_json(&ErrorCode::ResourceLimit.public_message()).unwrap()
        )
    );
}

#[test]
fn over_deep_carried_plans_convert_then_fail_to_encode() {
    for depth in [MAX_NESTING_DEPTH + 1, MAX_NESTING_DEPTH + 2] {
        // http.rs:1882-1925 carries a `MAX_NESTING_DEPTH + 1` chain under `ResourceLimit`.
        let failure =
            StatementFailure::with_partial_plan(ErrorCode::ResourceLimit, public_chain(depth));
        let mut wire_failure = convert_failure(&failure);
        let plan = wire_failure
            .partial_plan
            .clone()
            .expect("the plan is carried");
        assert_eq!(plan, WirePlanDocument::from(public_chain(depth)));
        assert_eq!(to_json(&plan), Err(WireError::NestingTooDeep));
        assert_eq!(to_json(&wire_failure), Err(WireError::NestingTooDeep));
        // The consumer drops only the plan, keeping the real code and message (http.rs:1550-1555).
        wire_failure.partial_plan = None;
        assert_eq!(
            to_json(&wire_failure).unwrap(),
            format!(
                r#"{{"format_version":3,"code":"RESOURCE_LIMIT","message":{}}}"#,
                to_json(&ErrorCode::ResourceLimit.public_message()).unwrap()
            )
        );

        let wire = convert_outcome(
            StatementOutcome::Plan {
                plan: public_chain(depth),
            },
            &NoNames,
        )
        .expect("depth is checked by encoding, not conversion");
        assert_eq!(to_json(&wire), Err(WireError::NestingTooDeep));
    }

    let at_limit = StatementFailure::with_partial_plan(
        ErrorCode::ResourceLimit,
        public_chain(MAX_NESTING_DEPTH),
    );
    assert!(to_json(&convert_failure(&at_limit)).is_ok());
    let wire = convert_outcome(
        StatementOutcome::Plan {
            plan: public_chain(MAX_NESTING_DEPTH),
        },
        &NoNames,
    )
    .unwrap();
    assert!(to_json(&wire).is_ok());
}
