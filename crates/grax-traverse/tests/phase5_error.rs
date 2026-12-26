//! Criterion 2: `TraverseError` semantics, each variant's code and display text. Reproduces the
//! consumer assertions that pin it (`grax-query/tests/phase5_error.rs:394-560`, `:2350-2790`;
//! `phase6b_slice4b_privacy.rs:395-440`; `grax-cli/src/embedded_backend.rs:1585-1597`).

use std::collections::BTreeSet;
use std::error::Error;

use grax_core::{EdgeId, ErrorCode, LabelId, MemoryOwner, NodeId, PropKeyId, ResourceLimit};
use grax_storage::{CommitOutcome, IndexJobId, MaintenanceProgress, StorageError};
use grax_topology::TopologyError;
use grax_traverse::{map_write_error, TraverseError};

const BUSY_SECRET: &str = "SECRET-v1-busy-41c7";
const CORRUPT_SECRET: &str = "SECRET-v1-corrupt-9e02";
const WTL_SECRET: &str = "SECRET-v1-write-too-large-5d3a";
const IAE_LABEL: LabelId = LabelId(17);
const IAE_PROP: PropKeyId = PropKeyId(23);
const LIMIT: ResourceLimit = ResourceLimit {
    owner: MemoryOwner::DetachStaging,
    requested: 424_242,
    in_use: 131_313,
    cap: 999_999,
};

/// The variant name; exhaustive with no wildcard, so a new `StorageError` variant breaks this test
/// as it breaks `map_write_error`.
fn storage_variant(e: &StorageError) -> &'static str {
    match e {
        StorageError::PartialCompletion { .. } => "PartialCompletion",
        StorageError::Io(_) => "Io",
        StorageError::Codec(_) => "Codec",
        StorageError::Corrupt(_) => "Corrupt",
        StorageError::UnsupportedFile => "UnsupportedFile",
        StorageError::MigrationRequired { .. } => "MigrationRequired",
        StorageError::TargetExists { .. } => "TargetExists",
        StorageError::MissingEndpoint(_) => "MissingEndpoint",
        StorageError::MissingNode(_) => "MissingNode",
        StorageError::MissingEdge(_) => "MissingEdge",
        StorageError::NodeHasEdges(_) => "NodeHasEdges",
        StorageError::CounterOverflow(_) => "CounterOverflow",
        StorageError::DatabaseBusy { .. } => "DatabaseBusy",
        StorageError::Busy { .. } => "Busy",
        StorageError::BulkIngestActive => "BulkIngestActive",
        StorageError::Cancelled => "Cancelled",
        StorageError::DeadlineExceeded => "DeadlineExceeded",
        StorageError::SchedulerAlreadyRunning => "SchedulerAlreadyRunning",
        StorageError::MemoryConfigInvalid { .. } => "MemoryConfigInvalid",
        StorageError::WriteTooLarge { .. } => "WriteTooLarge",
        StorageError::InvalidArgument { .. } => "InvalidArgument",
        StorageError::IndexEncodingError { .. } => "IndexEncodingError",
        StorageError::IndexAlreadyExists { .. } => "IndexAlreadyExists",
        StorageError::IndexNotFound { .. } => "IndexNotFound",
        StorageError::IndexJobNotFound { .. } => "IndexJobNotFound",
        StorageError::Resource(_) => "Resource",
        StorageError::NoSpace => "NoSpace",
        StorageError::BackgroundFailure(_) => "BackgroundFailure",
        StorageError::WriteStopped => "WriteStopped",
        StorageError::CommitSequenceExhausted => "CommitSequenceExhausted",
        StorageError::WriteRefused { .. } => "WriteRefused",
        StorageError::CommitUnknown { .. } => "CommitUnknown",
    }
}

fn every_storage_error() -> Vec<StorageError> {
    vec![
        StorageError::PartialCompletion {
            done: MaintenanceProgress::Pruned(0),
            outcome: CommitOutcome::Unknown,
            cause: Box::new(StorageError::Io("cause".to_owned())),
        },
        StorageError::Io("io".to_owned()),
        StorageError::Codec("codec".to_owned()),
        StorageError::Corrupt(CORRUPT_SECRET.to_owned()),
        StorageError::UnsupportedFile,
        StorageError::migration_required_for_test(1, 2),
        StorageError::target_exists_for_test(),
        StorageError::MissingEndpoint(NodeId(1)),
        StorageError::MissingNode(NodeId(2)),
        StorageError::MissingEdge(EdgeId(3)),
        StorageError::NodeHasEdges(NodeId(4)),
        StorageError::CounterOverflow("counter"),
        StorageError::DatabaseBusy { path: "db".into() },
        StorageError::Busy {
            reason: BUSY_SECRET.to_owned(),
        },
        StorageError::BulkIngestActive,
        StorageError::Cancelled,
        StorageError::DeadlineExceeded,
        StorageError::SchedulerAlreadyRunning,
        StorageError::MemoryConfigInvalid {
            reason: "config".to_owned(),
        },
        StorageError::WriteTooLarge {
            reason: WTL_SECRET.to_owned(),
        },
        StorageError::InvalidArgument { reason: "size" },
        StorageError::IndexEncodingError {
            label: IAE_LABEL,
            prop: IAE_PROP,
            node: NodeId(5),
            reason: "encoding".to_owned(),
        },
        StorageError::IndexAlreadyExists {
            label: IAE_LABEL,
            prop: IAE_PROP,
        },
        StorageError::IndexNotFound {
            label: IAE_LABEL,
            prop: IAE_PROP,
        },
        StorageError::IndexJobNotFound {
            job_id: IndexJobId(6),
        },
        StorageError::Resource(LIMIT),
        StorageError::NoSpace,
        StorageError::BackgroundFailure("compaction"),
        StorageError::WriteStopped,
        StorageError::CommitSequenceExhausted,
        StorageError::WriteRefused {
            cause: Box::new(StorageError::NoSpace),
        },
        StorageError::CommitUnknown {
            cause: Box::new(StorageError::NoSpace),
        },
    ]
}

/// The consumer's five canonical cases (`grax-query/tests/phase5_error.rs`), each a distinct code.
fn five_cases() -> [StorageError; 5] {
    [
        StorageError::Busy {
            reason: BUSY_SECRET.to_owned(),
        },
        StorageError::Cancelled,
        StorageError::IndexAlreadyExists {
            label: IAE_LABEL,
            prop: IAE_PROP,
        },
        StorageError::Corrupt(CORRUPT_SECRET.to_owned()),
        StorageError::Resource(LIMIT),
    ]
}

/// The payload-identity check the consumer's `assert_storage_matches` makes.
fn assert_same_storage(found: &StorageError, expected: &StorageError) {
    assert_eq!(storage_variant(found), storage_variant(expected));
    match (found, expected) {
        (StorageError::Busy { reason: a }, StorageError::Busy { reason: b }) => assert_eq!(a, b),
        (StorageError::Corrupt(a), StorageError::Corrupt(b)) => assert_eq!(a, b),
        (
            StorageError::IndexAlreadyExists { label, prop },
            StorageError::IndexAlreadyExists { .. },
        ) => assert_eq!((*label, *prop), (IAE_LABEL, IAE_PROP)),
        (StorageError::Resource(a), StorageError::Resource(b)) => assert_eq!(a, b),
        (StorageError::Cancelled, StorageError::Cancelled) => {}
        (found, _) => panic!("unexpected case {found:?}"),
    }
}

fn traverse_variant(e: &TraverseError) -> &'static str {
    match e {
        TraverseError::Cancelled => "Cancelled",
        TraverseError::DeadlineExceeded => "DeadlineExceeded",
        TraverseError::Cap(_) => "Cap",
        TraverseError::Resource(_) => "Resource",
        TraverseError::Storage(_) => "Storage",
        TraverseError::Topology(_) => "Topology",
        TraverseError::WriteTooLarge(_) => "WriteTooLarge",
        TraverseError::Dangling(_) => "Dangling",
        TraverseError::DanglingNode(_) => "DanglingNode",
        TraverseError::DanglingEdge(_) => "DanglingEdge",
        TraverseError::NodeHasEdges(_) => "NodeHasEdges",
        TraverseError::SlotNotNode(_) => "SlotNotNode",
        TraverseError::SlotNotEntity(_) => "SlotNotEntity",
        TraverseError::NotAnEntity(_) => "NotAnEntity",
        TraverseError::NotAPropertyValue(_) => "NotAPropertyValue",
        TraverseError::Arithmetic(_) => "Arithmetic",
        TraverseError::DivisionByZero => "DivisionByZero",
        TraverseError::OperandType(_) => "OperandType",
    }
}

/// Every variant with its code and exact Display.
fn every_traverse_error() -> Vec<(TraverseError, ErrorCode, String)> {
    vec![
        (
            TraverseError::Cancelled,
            ErrorCode::Cancelled,
            "execution cancelled".to_owned(),
        ),
        (
            TraverseError::DeadlineExceeded,
            ErrorCode::DeadlineExceeded,
            "execution deadline exceeded".to_owned(),
        ),
        (
            TraverseError::Cap("max_rows"),
            ErrorCode::ResourceLimit,
            "resource cap exceeded: max_rows".to_owned(),
        ),
        (
            TraverseError::Resource(LIMIT),
            ErrorCode::ResourceLimit,
            format!("resource limit: {LIMIT}"),
        ),
        (
            TraverseError::Storage(StorageError::Corrupt(CORRUPT_SECRET.to_owned())),
            ErrorCode::Corruption,
            format!("storage error: corrupt record for {CORRUPT_SECRET}"),
        ),
        (
            TraverseError::Topology(TopologyError::MissingNode(NodeId(9))),
            ErrorCode::NodeNotFound,
            "topology error: node 9 does not exist".to_owned(),
        ),
        (
            TraverseError::WriteTooLarge(WTL_SECRET.to_owned()),
            ErrorCode::WriteTooLarge,
            format!("write too large: {WTL_SECRET}"),
        ),
        (
            TraverseError::Dangling("index"),
            ErrorCode::InternalError,
            "dangling reference: index".to_owned(),
        ),
        (
            TraverseError::NodeHasEdges(NodeId(7_654_321)),
            ErrorCode::NodeHasEdges,
            "node 7654321 still has relationships; use DETACH DELETE".to_owned(),
        ),
        (
            TraverseError::SlotNotNode(3),
            ErrorCode::TypeError,
            "slot 3 is not bound to a node".to_owned(),
        ),
        (
            TraverseError::SlotNotEntity(4),
            ErrorCode::TypeError,
            "slot 4 is not bound to a node or relationship".to_owned(),
        ),
        (
            TraverseError::NotAnEntity("integer"),
            ErrorCode::TypeError,
            "expected a node or relationship, found integer".to_owned(),
        ),
        (
            TraverseError::NotAPropertyValue("a node"),
            ErrorCode::TypeError,
            "a node cannot be stored as a property value".to_owned(),
        ),
        (
            TraverseError::Arithmetic("sum"),
            ErrorCode::ArithmeticOverflow,
            "arithmetic overflow in sum".to_owned(),
        ),
        (
            TraverseError::DivisionByZero,
            ErrorCode::ArithmeticOverflow,
            "division by zero".to_owned(),
        ),
        (
            TraverseError::OperandType("NOT"),
            ErrorCode::TypeError,
            "a value of the wrong type for NOT".to_owned(),
        ),
    ]
}

#[test]
fn codes_follow_the_variant_table() {
    let table = every_traverse_error();
    let names: BTreeSet<_> = table.iter().map(|(e, _, _)| traverse_variant(e)).collect();
    assert_eq!(names.len(), 16, "every variant is in the table once");
    for (error, code, _) in &table {
        assert_eq!(error.code(), *code, "{error:?}");
    }
}

#[test]
fn code_is_usable_in_const_context() {
    const CODE: ErrorCode = TraverseError::Cancelled.code();
    assert_eq!(CODE, ErrorCode::Cancelled);
}

#[test]
fn storage_and_topology_delegate_the_inner_code() {
    for route in ["storage", "topology"] {
        let mut codes = BTreeSet::new();
        for inner in five_cases() {
            let expected = inner.code();
            let outer = match route {
                "storage" => TraverseError::Storage(inner),
                _ => TraverseError::Topology(TopologyError::Storage(inner)),
            };
            assert_eq!(outer.code(), expected, "{route}: {outer:?}");
            codes.insert(format!("{expected:?}"));
        }
        assert_eq!(
            codes.len(),
            5,
            "{route}: the five codes are pairwise distinct"
        );
    }
}

#[test]
fn from_conversions_pick_the_typed_variant() {
    let storage: TraverseError = StorageError::Cancelled.into();
    assert!(matches!(
        storage,
        TraverseError::Storage(StorageError::Cancelled)
    ));

    let topology: TraverseError = TopologyError::MissingNode(NodeId(1)).into();
    assert!(matches!(
        topology,
        TraverseError::Topology(TopologyError::MissingNode(NodeId(1)))
    ));

    let resource: TraverseError = LIMIT.into();
    assert!(matches!(resource, TraverseError::Resource(r) if r == LIMIT));

    let storage_resource: TraverseError = StorageError::Resource(LIMIT).into();
    assert!(
        matches!(storage_resource, TraverseError::Storage(StorageError::Resource(r)) if r == LIMIT),
        "a storage-level limit stays a storage error, never `Resource`"
    );
}

#[test]
fn storage_is_one_source_hop() {
    for (inner, expected) in five_cases().into_iter().zip(five_cases()) {
        let outer = TraverseError::from(inner);
        let source = outer.source().expect("Storage has a source");
        let storage = source
            .downcast_ref::<StorageError>()
            .expect("the first hop is the StorageError");
        assert_same_storage(storage, &expected);
    }
}

#[test]
fn topology_is_two_source_hops() {
    for (inner, expected) in five_cases().into_iter().zip(five_cases()) {
        let outer = TraverseError::from(TopologyError::from(inner));
        let topology = outer
            .source()
            .expect("Topology has a source")
            .downcast_ref::<TopologyError>()
            .expect("the first hop is the TopologyError");
        assert!(matches!(topology, TopologyError::Storage(_)));
        let storage = topology
            .source()
            .expect("TopologyError::Storage has a source")
            .downcast_ref::<StorageError>()
            .expect("the second hop is the StorageError");
        assert_same_storage(storage, &expected);
        // `StorageError::Resource` is transparent, so every leaf here ends the chain.
        assert!(storage.source().is_none(), "{storage:?}");
    }
}

#[test]
fn resource_is_one_hop_to_the_limit() {
    let outer = TraverseError::from(LIMIT);
    let limit = outer
        .source()
        .expect("Resource has a source")
        .downcast_ref::<ResourceLimit>()
        .expect("the hop is the ResourceLimit");
    assert_eq!(*limit, LIMIT);
    assert!(limit.source().is_none());
}

#[test]
fn leaves_have_no_source() {
    for (error, _, _) in every_traverse_error() {
        let hop = matches!(
            error,
            TraverseError::Storage(_) | TraverseError::Topology(_) | TraverseError::Resource(_)
        );
        assert_eq!(error.source().is_some(), hop, "{error:?}");
    }
}

#[test]
fn display_follows_the_variant_table() {
    for (error, _, text) in every_traverse_error() {
        assert_eq!(error.to_string(), text, "{error:?}");
    }
    assert_eq!(TraverseError::Cancelled.to_string(), "execution cancelled");
}

#[test]
fn payloads_appear_in_display() {
    let cases = [
        (
            TraverseError::Cap("max_unwind_list_len"),
            "max_unwind_list_len",
        ),
        (
            TraverseError::WriteTooLarge(WTL_SECRET.to_owned()),
            WTL_SECRET,
        ),
        (TraverseError::NodeHasEdges(NodeId(7_654_321)), "7654321"),
        (TraverseError::SlotNotNode(41), "41"),
        (TraverseError::SlotNotEntity(42), "42"),
        (TraverseError::Dangling("edge"), "edge"),
        (TraverseError::NotAnEntity("string"), "string"),
        (TraverseError::NotAPropertyValue("a path"), "a path"),
        (TraverseError::Arithmetic("avg"), "avg"),
    ];
    for (error, payload) in cases {
        assert!(error.to_string().contains(payload), "{error:?}");
    }
    assert!(!TraverseError::NodeHasEdges(NodeId(1))
        .to_string()
        .contains("NodeId("));
}

#[test]
fn nested_cancellations_render_differently() {
    let direct = TraverseError::Cancelled;
    let storage = TraverseError::Storage(StorageError::Cancelled);
    let topology = TraverseError::Topology(TopologyError::Storage(StorageError::Cancelled));
    let texts: BTreeSet<String> = [&direct, &storage, &topology]
        .iter()
        .map(|e| {
            assert_eq!(e.code(), ErrorCode::Cancelled, "{e:?}");
            e.to_string()
        })
        .collect();
    assert_eq!(texts.len(), 3, "{texts:?}");
    assert_eq!(direct.to_string(), "execution cancelled");
}

#[test]
fn nested_errors_render_their_inner_text() {
    for wrap in [
        TraverseError::Storage as fn(StorageError) -> TraverseError,
        |e| TraverseError::Topology(TopologyError::Storage(e)),
    ] {
        for (inner, secret) in [
            (
                StorageError::Busy {
                    reason: BUSY_SECRET.to_owned(),
                },
                BUSY_SECRET,
            ),
            (
                StorageError::Corrupt(CORRUPT_SECRET.to_owned()),
                CORRUPT_SECRET,
            ),
        ] {
            let outer = wrap(inner);
            assert!(outer.to_string().contains(secret), "{outer}");
            assert!(!outer.code().public_message().contains(secret));
        }
    }
}

#[test]
fn limit_and_control_errors_carry_no_parameter_value() {
    // A parameter value a caller might have bound; none of these variants can hold it.
    const SENTINEL: &str = "PARAM-SENTINEL-8f2c";
    let parameter = SENTINEL.to_owned();
    let errors = [
        TraverseError::Cap("max_unwind_list_len"),
        TraverseError::Resource(ResourceLimit {
            owner: MemoryOwner::Unwind,
            requested: parameter.len(),
            in_use: 0,
            cap: 1,
        }),
        TraverseError::Cancelled,
        TraverseError::DeadlineExceeded,
    ];
    for error in errors {
        let rendered = format!("{error} {error:?}");
        assert!(!rendered.contains(SENTINEL), "{rendered}");
        assert!(!rendered.contains("PARAM"), "{rendered}");
    }
}

#[test]
fn map_write_error_keeps_write_too_large_structured() {
    let mapped = map_write_error(StorageError::WriteTooLarge {
        reason: WTL_SECRET.to_owned(),
    });
    assert_eq!(mapped.code(), ErrorCode::WriteTooLarge);
    match mapped {
        TraverseError::WriteTooLarge(reason) => assert_eq!(reason, WTL_SECRET),
        other => panic!("expected WriteTooLarge, got {other:?}"),
    }
}

#[test]
fn map_write_error_wraps_every_other_variant_in_storage() {
    let all = every_storage_error();
    let names: BTreeSet<_> = all.iter().map(storage_variant).collect();
    assert_eq!(
        names.len(),
        32,
        "every StorageError variant is constructed once"
    );

    let mut wrapped = 0;
    for input in all {
        let name = storage_variant(&input);
        if name == "WriteTooLarge" {
            continue;
        }
        let (code, text) = (input.code(), input.to_string());
        match map_write_error(input) {
            TraverseError::Storage(inner) => {
                assert_eq!(storage_variant(&inner), name);
                assert_eq!((inner.code(), inner.to_string()), (code, text));
            }
            other => panic!("{name}: expected Storage, got {other:?}"),
        }
        wrapped += 1;
    }
    assert_eq!(wrapped, 31);
}

#[test]
fn traverse_error_is_a_send_sync_static_error() {
    fn assert_error<T: Error + Send + Sync + 'static>() {}
    assert_error::<TraverseError>();
}
