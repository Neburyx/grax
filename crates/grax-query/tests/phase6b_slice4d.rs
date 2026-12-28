use std::collections::{BTreeSet, HashMap};

use grax_core::{
    CancellationToken, Deadline, EdgeId, ErrorCode, MemoryGovernor, NodeId, PropMap, ResultCell,
    Value,
};
use grax_query::{
    execute_logged_controlled, execute_write, parse_statement, prepare_statement, render_plan,
    PlanNode, PrepareError, QueryLogCtx,
};
use grax_storage::{
    Catalog, Database, RefCatalog, TopologyReadProduct, TraversalScanProduct, WriteLimits,
};
use grax_testkit::{
    arb_unwind_case, ClausePosition, OwnedTemporaryDatabase, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget, UnwindBoundary, UnwindCase, UnwindConsumer, UnwindScope, UnwindSource,
    UnwindValueShape,
};
use grax_topology::StoreProductTopology;
use grax_traverse::{control_test, Caps};
use proptest::prelude::*;

fn seed(db: &Database) {
    let write = db.begin_write().unwrap();
    let anchor = write.intern_label("Anchor").unwrap();
    let target = write.intern_label("Target").unwrap();
    let key = write.intern_propkey("key").unwrap();
    let base = write.intern_reltype("BASE").unwrap();
    write.intern_reltype("OUT").unwrap();
    write.intern_propkey("value").unwrap();
    write.intern_label("Mark").unwrap();
    write.intern_label("Out").unwrap();

    let mut a_props = PropMap::new();
    a_props.insert(key, Value::Str("a".to_owned()));
    let a = write.create_node(vec![anchor], a_props).unwrap();
    let mut b_props = PropMap::new();
    b_props.insert(key, Value::Str("b".to_owned()));
    let b = write.create_node(vec![anchor], b_props).unwrap();
    write.create_edge(a, b, base, PropMap::new()).unwrap();
    let mut target_props = PropMap::new();
    target_props.insert(key, Value::Str("t".to_owned()));
    write.create_node(vec![target], target_props).unwrap();
    write.commit().unwrap();
}

fn consumer_suffix(case: &UnwindCase) -> &'static str {
    match case.consumer {
        UnwindConsumer::Return => "RETURN r AS value",
        UnwindConsumer::With => "WITH r AS value RETURN value",
        UnwindConsumer::MatchInline => "MATCH (n:Target {key: r}) RETURN n",
        UnwindConsumer::MatchWhere => "MATCH (n:Target) WHERE n.key = r RETURN n",
        UnwindConsumer::CreateNodeProperty => "CREATE (:Out {value: r})",
        UnwindConsumer::CreateRelationshipProperty => {
            if case.source == UnwindSource::Parameter && case.position == ClausePosition::AfterWith
            {
                "MATCH (b:Anchor {key: r.d}) CREATE (anchor)-[:OUT {value: r.w}]->(b)"
            } else {
                "MATCH (a:Anchor {key: r.s}) MATCH (b:Anchor {key: r.d}) CREATE (a)-[:OUT {value: r.w}]->(b)"
            }
        }
        UnwindConsumer::SetPropertyValue => "CREATE (n:Out) SET n.value = r",
        UnwindConsumer::DeleteTarget => "DELETE r",
        UnwindConsumer::DetachDeleteTarget => "DETACH DELETE r",
        UnwindConsumer::SetTargetProperty => "SET r.value = 1",
        UnwindConsumer::SetTargetReplace => "SET r = {value: 1}",
        UnwindConsumer::SetTargetMerge => "SET r += {value: 1}",
        UnwindConsumer::SetTargetEmptyMerge => "SET r += {}",
        UnwindConsumer::SetTargetLabel => "SET r:Mark",
        UnwindConsumer::RemoveTargetProperty => "REMOVE r.value",
        UnwindConsumer::RemoveTargetLabel => "REMOVE r:Mark",
    }
}

fn is_write(consumer: UnwindConsumer) -> bool {
    !matches!(
        consumer,
        UnwindConsumer::Return
            | UnwindConsumer::With
            | UnwindConsumer::MatchInline
            | UnwindConsumer::MatchWhere
    )
}

fn unwind_prefix(case: &UnwindCase) -> String {
    if case.source == UnwindSource::Parameter {
        return match case.position {
            ClausePosition::Leading => "UNWIND $rows AS r".to_owned(),
            ClausePosition::AfterWith => {
                "MATCH (anchor:Anchor {key: 'a'}) WITH anchor UNWIND $rows AS r".to_owned()
            }
        };
    }

    match case.scope {
        UnwindScope::Direct => "UNWIND $rows AS o WITH o UNWIND o.items AS r".to_owned(),
        UnwindScope::AliasChain(1) => {
            "UNWIND $rows AS o WITH o AS q UNWIND q.items AS r".to_owned()
        }
        UnwindScope::AliasChain(_) => {
            "UNWIND $rows AS o WITH o AS q WITH q AS s UNWIND s.items AS r".to_owned()
        }
        UnwindScope::ComputedAlias => {
            "UNWIND $rows AS o WITH o + 1 AS q UNWIND q.items AS r".to_owned()
        }
        UnwindScope::AggregateSource => {
            "UNWIND $rows AS o WITH o AS q UNWIND collect(q.items) AS r".to_owned()
        }
        UnwindScope::ShadowAttempt => "UNWIND $rows AS o WITH o UNWIND o.items AS o".to_owned(),
    }
}

fn unwind_statement(case: &UnwindCase) -> String {
    format!("{} {}", unwind_prefix(case), consumer_suffix(case))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureStage {
    Parse,
    Bind,
    Plan,
    Execute,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Terminal {
    Success,
    Error {
        stage: FailureStage,
        code: ErrorCode,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SequenceMode {
    PerItem,
    ExplicitEmpty,
    ExpectedBindRejection,
    AdmissionContract,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BreadthObservation {
    write: bool,
    modeled_items: usize,
    statements_attempted: usize,
    terminal: Terminal,
    completed: bool,
    committed: bool,
    sequence_mode: Option<SequenceMode>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum NormalizedValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(u64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<NormalizedValue>),
    Map(Vec<(String, NormalizedValue)>),
}

fn normalize_value(value: &Value) -> NormalizedValue {
    match value {
        Value::Null => NormalizedValue::Null,
        Value::Bool(value) => NormalizedValue::Bool(*value),
        Value::Int(value) => NormalizedValue::Int(*value),
        Value::Float(value) => NormalizedValue::Float(value.to_bits()),
        Value::Str(value) => NormalizedValue::Str(value.clone()),
        Value::Bytes(value) => NormalizedValue::Bytes(value.clone()),
        Value::List(values) => NormalizedValue::List(values.iter().map(normalize_value).collect()),
        Value::Map(values) => NormalizedValue::Map(
            values
                .iter()
                .map(|(key, value)| (key.clone(), normalize_value(value)))
                .collect(),
        ),
    }
}

fn normalize_rows(rows: &[Vec<ResultCell>]) -> Vec<Vec<NormalizedValue>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|cell| match cell {
                    ResultCell::Value(value) => normalize_value(value),
                    other => {
                        panic!("semantic witness unexpectedly returned an entity cell: {other:?}")
                    }
                })
                .collect()
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct NormalizedNode {
    labels: Vec<String>,
    props: Vec<(String, NormalizedValue)>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct NormalizedEdge {
    rel_type: String,
    source: NormalizedNode,
    target: NormalizedNode,
    props: Vec<(String, NormalizedValue)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NormalizedState {
    commit_seq: u64,
    node_count: u64,
    edge_count: u64,
    nodes: Vec<NormalizedNode>,
    edges: Vec<NormalizedEdge>,
    dictionaries: Vec<(String, bool)>,
    label_counts: Vec<(String, u64)>,
    reltype_counts: Vec<(String, u64)>,
    max_degree_upper_bound: u64,
}

const FIXTURE_LABELS: [&str; 4] = ["Anchor", "Target", "Out", "Mark"];
const FIXTURE_REL_TYPES: [&str; 2] = ["BASE", "OUT"];
const FIXTURE_PROP_KEYS: [&str; 2] = ["key", "value"];

fn normalize_props(props: &PropMap, catalog: &impl Catalog) -> Vec<(String, NormalizedValue)> {
    let mut normalized = props
        .iter()
        .map(|(key, value)| {
            let name = catalog
                .propkey_name(*key)
                .unwrap()
                .unwrap_or_else(|| panic!("unresolved property key {key:?}"));
            assert!(
                FIXTURE_PROP_KEYS.contains(&name.as_str()),
                "unexpected property name {name:?}"
            );
            (name, normalize_value(value))
        })
        .collect::<Vec<_>>();
    normalized.sort();
    normalized
}

fn normalize_state(db: &Database) -> NormalizedState {
    let view = db.snapshot_read().unwrap();
    let catalog = RefCatalog::new(&view);
    let mut by_id = BTreeSet::new();
    let mut nodes_by_id = std::collections::BTreeMap::new();
    for raw_id in view.all_nodes_cursor(None).unwrap() {
        let raw_id = raw_id.unwrap();
        assert!(by_id.insert(raw_id), "node cursor repeated id {raw_id}");
        let node = view
            .node(NodeId(raw_id), db.database_id())
            .unwrap()
            .unwrap_or_else(|| panic!("cursor returned missing node {raw_id}"));
        let mut labels = node
            .labels
            .iter()
            .map(|label| {
                let name = catalog
                    .label_name(*label)
                    .unwrap()
                    .unwrap_or_else(|| panic!("unresolved label {label:?}"));
                assert!(
                    FIXTURE_LABELS.contains(&name.as_str()),
                    "unexpected label name {name:?}"
                );
                name
            })
            .collect::<Vec<_>>();
        labels.sort();
        nodes_by_id.insert(
            raw_id,
            NormalizedNode {
                labels,
                props: normalize_props(&node.props, &catalog),
            },
        );
    }
    let mut nodes = nodes_by_id.values().cloned().collect::<Vec<_>>();
    nodes.sort();
    let descriptor_counts = nodes.iter().fold(
        std::collections::BTreeMap::<NormalizedNode, usize>::new(),
        |mut counts, node| {
            *counts.entry(node.clone()).or_default() += 1;
            counts
        },
    );

    let mut edges = Vec::new();
    for raw_node in &by_id {
        for edge in view.out_cursor(*raw_node, None, None).unwrap() {
            let (raw_edge, _, _) = edge.unwrap();
            let edge = view
                .edge(EdgeId(raw_edge), db.database_id())
                .unwrap()
                .unwrap_or_else(|| panic!("adjacency returned missing edge {raw_edge}"));
            let rel_type = catalog
                .reltype_name(edge.ty)
                .unwrap()
                .unwrap_or_else(|| panic!("unresolved relationship type {:?}", edge.ty));
            assert!(
                FIXTURE_REL_TYPES.contains(&rel_type.as_str()),
                "unexpected relationship type {rel_type:?}"
            );
            let source = nodes_by_id
                .get(&edge.src.get())
                .unwrap_or_else(|| panic!("missing source {:?}", edge.src))
                .clone();
            let target = nodes_by_id
                .get(&edge.dst.get())
                .unwrap_or_else(|| panic!("missing target {:?}", edge.dst))
                .clone();
            assert_eq!(
                descriptor_counts.get(&source),
                Some(&1),
                "edge source descriptor is not injective"
            );
            assert_eq!(
                descriptor_counts.get(&target),
                Some(&1),
                "edge target descriptor is not injective"
            );
            edges.push(NormalizedEdge {
                rel_type,
                source,
                target,
                props: normalize_props(&edge.props, &catalog),
            });
        }
    }
    edges.sort();

    let mut dictionaries = Vec::new();
    let mut label_counts = Vec::new();
    for name in FIXTURE_LABELS {
        let id = catalog.label_id(name).unwrap();
        dictionaries.push((format!("label:{name}"), id.is_some()));
        label_counts.push((
            name.to_owned(),
            id.map_or(0, |id| view.label_cardinality(id).unwrap()),
        ));
    }
    let mut reltype_counts = Vec::new();
    for name in FIXTURE_REL_TYPES {
        let id = catalog.reltype_id(name).unwrap();
        dictionaries.push((format!("reltype:{name}"), id.is_some()));
        reltype_counts.push((
            name.to_owned(),
            id.map_or(0, |id| view.reltype_count(id).unwrap()),
        ));
    }
    for name in FIXTURE_PROP_KEYS {
        dictionaries.push((
            format!("propkey:{name}"),
            catalog.propkey_id(name).unwrap().is_some(),
        ));
    }

    NormalizedState {
        commit_seq: view.commit_seq().unwrap(),
        node_count: view.node_count().unwrap(),
        edge_count: view.edge_count().unwrap(),
        nodes,
        edges,
        dictionaries,
        label_counts,
        reltype_counts,
        max_degree_upper_bound: view.max_degree_upper_bound().unwrap(),
    }
}

fn sequence_mode(case: &UnwindCase) -> SequenceMode {
    if matches!(
        case.scope,
        UnwindScope::AggregateSource | UnwindScope::ShadowAttempt
    ) {
        return SequenceMode::ExpectedBindRejection;
    }
    if matches!(
        case.consumer,
        UnwindConsumer::MatchInline
            | UnwindConsumer::MatchWhere
            | UnwindConsumer::CreateRelationshipProperty
    ) {
        return SequenceMode::AdmissionContract;
    }
    if case.emitted_values().is_empty() {
        SequenceMode::ExplicitEmpty
    } else {
        SequenceMode::PerItem
    }
}

fn expected_bind_rejection(case: &UnwindCase) -> Terminal {
    let code = match case.scope {
        UnwindScope::AggregateSource => ErrorCode::InvalidQuery,
        UnwindScope::ShadowAttempt => ErrorCode::InvalidQuery,
        UnwindScope::Direct | UnwindScope::AliasChain(_) | UnwindScope::ComputedAlias => {
            panic!("not a modeled bind rejection: {case:?}")
        }
    };
    Terminal::Error {
        stage: FailureStage::Bind,
        code,
    }
}

fn collect_plan_names(node: &PlanNode, names: &mut BTreeSet<String>) {
    names.insert(node.name.clone());
    for child in &node.children {
        collect_plan_names(child, names);
    }
}

fn assert_admission_contract(db: &Database, case: &UnwindCase) {
    let parsed = parse_statement(&unwind_statement(case)).expect("admission case parses");
    let view = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parsed, &view)
        .unwrap_or_else(|error| panic!("admission case must bind and plan: {case:?}: {error:?}"));
    let mut names = BTreeSet::new();
    for segment in &render_plan(&prepared.physical).segments {
        collect_plan_names(segment, &mut names);
    }
    assert!(names.contains("ApplyUnwind"), "missing generator: {case:?}");
    assert!(
        names.contains("Unsupported"),
        "missing admission marker: {case:?}"
    );
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SemanticExecution {
    statements_attempted: usize,
    terminal: Terminal,
    columns: Vec<String>,
    rows: Vec<Vec<NormalizedValue>>,
    committed: bool,
    commit_seq: (u64, u64),
    node_count: (u64, u64),
    edge_count: (u64, u64),
}

fn semantic_baseline(db: &Database) -> (u64, u64, u64) {
    (
        db.commit_seq().unwrap(),
        db.node_count().unwrap(),
        db.edge_count().unwrap(),
    )
}

fn semantic_execution(
    db: &Database,
    before: (u64, u64, u64),
    statements_attempted: usize,
    terminal: Terminal,
    columns: Vec<String>,
    rows: Vec<Vec<NormalizedValue>>,
    committed: bool,
) -> SemanticExecution {
    SemanticExecution {
        statements_attempted,
        terminal,
        columns,
        rows,
        committed,
        commit_seq: (before.0, db.commit_seq().unwrap()),
        node_count: (before.1, db.node_count().unwrap()),
        edge_count: (before.2, db.edge_count().unwrap()),
    }
}

#[derive(Clone, Copy)]
struct DriveConfig<'a> {
    caps: Caps,
    governor_bytes: usize,
    cancel: Option<&'a CancellationToken>,
    deadline: Option<Deadline>,
    consumer_suffix: Option<&'a str>,
    sequence_prefix: Option<&'a str>,
    omit_source_parameter: bool,
    create_failure_after_successes: Option<usize>,
}

impl Default for DriveConfig<'_> {
    fn default() -> Self {
        Self {
            caps: Caps::default(),
            governor_bytes: 1 << 20,
            cancel: None,
            deadline: None,
            consumer_suffix: None,
            sequence_prefix: None,
            omit_source_parameter: false,
            create_failure_after_successes: None,
        }
    }
}

fn configured_unwind_statement(case: &UnwindCase, config: DriveConfig<'_>) -> String {
    format!(
        "{} {}",
        unwind_prefix(case),
        config
            .consumer_suffix
            .unwrap_or_else(|| consumer_suffix(case))
    )
}

fn configured_sequence_statement(case: &UnwindCase, config: DriveConfig<'_>) -> String {
    format!(
        "{} {}",
        config.sequence_prefix.unwrap_or("WITH $item AS r"),
        config
            .consumer_suffix
            .unwrap_or_else(|| consumer_suffix(case))
    )
}

fn modeled_unwind_source(case: &UnwindCase) -> Value {
    let emitted = case.emitted_values();
    if case.scope == UnwindScope::ComputedAlias {
        return Value::Null;
    }
    match case.value_shape {
        UnwindValueShape::Null
        | UnwindValueShape::MissingField
        | UnwindValueShape::NonMapFieldBase => Value::Null,
        UnwindValueShape::EmptyList
        | UnwindValueShape::HomogeneousList
        | UnwindValueShape::HeterogeneousList
        | UnwindValueShape::NestedList => Value::List(emitted),
        UnwindValueShape::Scalar | UnwindValueShape::Bytes | UnwindValueShape::Map => emitted
            .into_iter()
            .next()
            .expect("a scalar-shaped source emits exactly one value"),
    }
}

fn configured_params(case: &UnwindCase, config: DriveConfig<'_>) -> HashMap<String, Value> {
    if config.omit_source_parameter {
        HashMap::new()
    } else {
        HashMap::from([("rows".to_owned(), case.source_parameter_value())])
    }
}

fn modeled_value_heap(value: &Value) -> usize {
    match value {
        Value::Str(value) => value.len(),
        Value::Bytes(value) => value.len(),
        Value::List(values) => values.iter().fold(
            values.len().saturating_mul(std::mem::size_of::<Value>()),
            |total, value| total.saturating_add(modeled_value_heap(value)),
        ),
        Value::Map(values) => values.iter().fold(
            values.len().saturating_mul(std::mem::size_of::<Value>()),
            |total, (key, value)| {
                total
                    .saturating_add(key.len())
                    .saturating_add(modeled_value_heap(value))
            },
        ),
        _ => 0,
    }
}

fn modeled_unwind_value_bytes(value: &Value) -> usize {
    std::mem::size_of::<Value>()
        .saturating_add(modeled_value_heap(value))
        .saturating_mul(2)
        .max(std::mem::size_of::<u64>())
}

fn modeled_result_value_extra(value: &Value) -> usize {
    match value {
        Value::Str(value) => value.len(),
        Value::Bytes(value) => value.len(),
        Value::List(values) => values.iter().fold(
            values.len().saturating_mul(std::mem::size_of::<Value>()),
            |total, value| total.saturating_add(modeled_result_value_extra(value)),
        ),
        Value::Map(values) => values.iter().fold(0usize, |total, (key, value)| {
            total
                .saturating_add(std::mem::size_of::<String>())
                .saturating_add(key.len())
                .saturating_add(std::mem::size_of::<Value>())
                .saturating_add(modeled_result_value_extra(value))
        }),
        _ => 0,
    }
}

fn modeled_unwind_peak_bytes(case: &UnwindCase, source: &Value) -> usize {
    let source_bytes = modeled_unwind_value_bytes(source);
    if !matches!(case.consumer, UnwindConsumer::Return | UnwindConsumer::With) {
        return source_bytes;
    }
    let items = match source {
        Value::Null => &[][..],
        Value::List(items) => items.as_slice(),
        other => std::slice::from_ref(other),
    };
    let row_bytes =
        std::mem::size_of::<Vec<ResultCell>>().saturating_add(std::mem::size_of::<ResultCell>());
    let output_bytes = items
        .iter()
        .fold(items.len().saturating_mul(row_bytes), |total, item| {
            total.saturating_add(modeled_result_value_extra(item))
        });
    // The projected row's own copy: the next row's is evaluated while the frame still holds it.
    let sizes: Vec<usize> = items.iter().map(modeled_result_value_extra).collect();
    let row_bytes_held = sizes
        .windows(2)
        .map(|pair| pair[0].saturating_add(pair[1]))
        .chain(sizes.iter().copied())
        .max()
        .unwrap_or(0);
    source_bytes
        .saturating_add(output_bytes)
        .saturating_add(row_bytes_held)
}

fn sequence_admission_failure(case: &UnwindCase, config: DriveConfig<'_>) -> Option<Terminal> {
    if config.omit_source_parameter {
        return Some(Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::UnknownParameter,
        });
    }
    let source = modeled_unwind_source(case);
    let cardinality = match &source {
        Value::Null => 0,
        Value::List(items) => u64::try_from(items.len()).unwrap_or(u64::MAX),
        _ => 1,
    };
    if cardinality > config.caps.max_unwind_list_len
        || modeled_unwind_peak_bytes(case, &source) > config.governor_bytes
    {
        return Some(Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::ResourceLimit,
        });
    }
    // A writing statement refuses a property taken from a number, and arithmetic on a map, where a
    // reading one finds nothing.
    if is_write(case.consumer)
        && (case.value_shape == UnwindValueShape::NonMapFieldBase
            || case.scope == UnwindScope::ComputedAlias)
        && matches!(sequence_mode(case), SequenceMode::ExplicitEmpty)
    {
        return Some(Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::TypeError,
        });
    }
    None
}

fn prepare_terminal(error: PrepareError) -> Terminal {
    Terminal::Error {
        stage: match error {
            PrepareError::Bind(_) => FailureStage::Bind,
            PrepareError::Storage(_) => FailureStage::Plan,
        },
        code: error.code(),
    }
}

fn run_unwind_semantic_with(
    db: &Database,
    case: &UnwindCase,
    config: DriveConfig<'_>,
) -> SemanticExecution {
    let before = semantic_baseline(db);
    let statement = configured_unwind_statement(case, config);
    let parsed = match parse_statement(&statement) {
        Ok(parsed) => parsed,
        Err(error) => {
            return semantic_execution(
                db,
                before,
                1,
                Terminal::Error {
                    stage: FailureStage::Parse,
                    code: error.code(),
                },
                Vec::new(),
                Vec::new(),
                false,
            );
        }
    };
    let governor = MemoryGovernor::new(config.governor_bytes);
    if is_write(case.consumer) {
        let write = db.begin_write().unwrap();
        let prepared = {
            let view = write.local_read();
            match prepare_statement(&parsed, &view) {
                Ok(prepared) => prepared,
                Err(error) => {
                    write.rollback();
                    return semantic_execution(
                        db,
                        before,
                        1,
                        prepare_terminal(error),
                        Vec::new(),
                        Vec::new(),
                        false,
                    );
                }
            }
        };
        let result = {
            let topology = StoreProductTopology::new(write.local_read());
            let catalog = write.catalog();
            execute_write(
                &prepared.physical,
                &prepared.scopes,
                &topology,
                &catalog,
                &write,
                &configured_params(case, config),
                db.database_id(),
                &governor,
                config.caps,
                config.cancel,
                config.deadline,
            )
        };
        match result {
            Ok(result) => {
                let columns = result.columns;
                let rows = normalize_rows(&result.rows);
                write.commit().unwrap();
                semantic_execution(db, before, 1, Terminal::Success, columns, rows, true)
            }
            Err(error) => {
                write.rollback();
                semantic_execution(
                    db,
                    before,
                    1,
                    Terminal::Error {
                        stage: FailureStage::Execute,
                        code: error.code(),
                    },
                    Vec::new(),
                    Vec::new(),
                    false,
                )
            }
        }
    } else {
        let view = db.snapshot_read().unwrap();
        let prepared = match prepare_statement(&parsed, &view) {
            Ok(prepared) => prepared,
            Err(error) => {
                return semantic_execution(
                    db,
                    before,
                    1,
                    prepare_terminal(error),
                    Vec::new(),
                    Vec::new(),
                    false,
                );
            }
        };
        let topology = StoreProductTopology::new(view);
        let catalog = RefCatalog::new(topology.read());
        match execute_logged_controlled(
            &statement,
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &catalog,
            &configured_params(case, config),
            db.database_id(),
            &governor,
            config.caps,
            QueryLogCtx::default(),
            config.cancel,
            config.deadline,
        ) {
            Ok(result) => semantic_execution(
                db,
                before,
                1,
                Terminal::Success,
                result.columns,
                normalize_rows(&result.rows),
                false,
            ),
            Err(error) => semantic_execution(
                db,
                before,
                1,
                Terminal::Error {
                    stage: FailureStage::Execute,
                    code: error.code(),
                },
                Vec::new(),
                Vec::new(),
                false,
            ),
        }
    }
}

fn run_unwind_semantic(db: &Database, case: &UnwindCase) -> SemanticExecution {
    run_unwind_semantic_with(db, case, DriveConfig::default())
}

fn run_read_sequence_semantic(
    db: &Database,
    case: &UnwindCase,
    config: DriveConfig<'_>,
) -> SemanticExecution {
    let before = semantic_baseline(db);
    if let Some(terminal) = sequence_admission_failure(case, config) {
        return semantic_execution(db, before, 0, terminal, Vec::new(), Vec::new(), false);
    }
    match sequence_mode(case) {
        SequenceMode::ExplicitEmpty => semantic_execution(
            db,
            before,
            0,
            Terminal::Success,
            match case.consumer {
                UnwindConsumer::Return | UnwindConsumer::With => vec!["value".to_owned()],
                _ => panic!("unexpected empty read consumer: {case:?}"),
            },
            Vec::new(),
            false,
        ),
        SequenceMode::ExpectedBindRejection => semantic_execution(
            db,
            before,
            0,
            expected_bind_rejection(case),
            Vec::new(),
            Vec::new(),
            false,
        ),
        SequenceMode::AdmissionContract => {
            assert_admission_contract(db, case);
            semantic_execution(
                db,
                before,
                0,
                Terminal::Error {
                    stage: FailureStage::Execute,
                    code: ErrorCode::UnsupportedStatement,
                },
                Vec::new(),
                Vec::new(),
                false,
            )
        }
        SequenceMode::PerItem => {
            let statement = configured_sequence_statement(case, config);
            let mut columns = None;
            let mut rows = Vec::new();
            let mut terminal = Terminal::Success;
            let mut attempted = 0;
            for item in case.emitted_values() {
                if u64::try_from(attempted).unwrap_or(u64::MAX) >= config.caps.max_rows {
                    terminal = Terminal::Error {
                        stage: FailureStage::Execute,
                        code: ErrorCode::ResourceLimit,
                    };
                    break;
                }
                attempted += 1;
                let item_params = HashMap::from([("item".to_owned(), item)]);
                let parsed = match parse_statement(&statement) {
                    Ok(parsed) => parsed,
                    Err(error) => {
                        terminal = Terminal::Error {
                            stage: FailureStage::Parse,
                            code: error.code(),
                        };
                        break;
                    }
                };
                let view = db.snapshot_read().unwrap();
                let prepared = match prepare_statement(&parsed, &view) {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        terminal = prepare_terminal(error);
                        break;
                    }
                };
                let topology = StoreProductTopology::new(view);
                let catalog = RefCatalog::new(topology.read());
                let governor = MemoryGovernor::new(config.governor_bytes);
                match execute_logged_controlled(
                    &statement,
                    &prepared.physical,
                    &prepared.scopes,
                    &topology,
                    &catalog,
                    &item_params,
                    db.database_id(),
                    &governor,
                    config.caps,
                    QueryLogCtx::default(),
                    config.cancel,
                    config.deadline,
                ) {
                    Ok(result) => {
                        let next_columns = result.columns;
                        if let Some(columns) = &columns {
                            assert_eq!(columns, &next_columns);
                        } else {
                            columns = Some(next_columns);
                        }
                        rows.extend(normalize_rows(&result.rows));
                        control_test::on_mutation();
                    }
                    Err(error) => {
                        terminal = Terminal::Error {
                            stage: FailureStage::Execute,
                            code: error.code(),
                        };
                        break;
                    }
                }
            }
            let failed = terminal != Terminal::Success;
            semantic_execution(
                db,
                before,
                attempted,
                terminal,
                if failed {
                    Vec::new()
                } else {
                    columns.unwrap_or_default()
                },
                if failed { Vec::new() } else { rows },
                false,
            )
        }
    }
}

fn run_write_sequence_semantic(
    db: &Database,
    case: &UnwindCase,
    config: DriveConfig<'_>,
) -> SemanticExecution {
    let before = semantic_baseline(db);
    if let Some(terminal) = sequence_admission_failure(case, config) {
        return semantic_execution(db, before, 0, terminal, Vec::new(), Vec::new(), false);
    }
    match sequence_mode(case) {
        SequenceMode::ExplicitEmpty => {
            db.begin_write().unwrap().commit().unwrap();
            semantic_execution(
                db,
                before,
                0,
                Terminal::Success,
                Vec::new(),
                Vec::new(),
                true,
            )
        }
        SequenceMode::ExpectedBindRejection => semantic_execution(
            db,
            before,
            0,
            expected_bind_rejection(case),
            Vec::new(),
            Vec::new(),
            false,
        ),
        SequenceMode::AdmissionContract => {
            assert_admission_contract(db, case);
            semantic_execution(
                db,
                before,
                0,
                Terminal::Error {
                    stage: FailureStage::Execute,
                    code: ErrorCode::UnsupportedStatement,
                },
                Vec::new(),
                Vec::new(),
                false,
            )
        }
        SequenceMode::PerItem => {
            let statement = configured_sequence_statement(case, config);
            let write = db.begin_write().unwrap();
            let governor = MemoryGovernor::new(config.governor_bytes);
            let mut columns = None;
            let mut rows = Vec::new();
            let mut terminal = Terminal::Success;
            let mut attempted = 0;
            for item in case.emitted_values() {
                if u64::try_from(attempted).unwrap_or(u64::MAX) >= config.caps.max_rows {
                    terminal = Terminal::Error {
                        stage: FailureStage::Execute,
                        code: ErrorCode::ResourceLimit,
                    };
                    break;
                }
                attempted += 1;
                let parsed = match parse_statement(&statement) {
                    Ok(parsed) => parsed,
                    Err(error) => {
                        terminal = Terminal::Error {
                            stage: FailureStage::Parse,
                            code: error.code(),
                        };
                        break;
                    }
                };
                let prepared = {
                    let view = write.local_read();
                    match prepare_statement(&parsed, &view) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            let stage = match error {
                                PrepareError::Bind(_) => FailureStage::Bind,
                                PrepareError::Storage(_) => FailureStage::Plan,
                            };
                            terminal = Terminal::Error {
                                stage,
                                code: error.code(),
                            };
                            break;
                        }
                    }
                };
                let item_params = HashMap::from([("item".to_owned(), item)]);
                let result = {
                    let topology = StoreProductTopology::new(write.local_read());
                    let catalog = write.catalog();
                    execute_write(
                        &prepared.physical,
                        &prepared.scopes,
                        &topology,
                        &catalog,
                        &write,
                        &item_params,
                        db.database_id(),
                        &governor,
                        config.caps,
                        config.cancel,
                        config.deadline,
                    )
                };
                match result {
                    Ok(result) => {
                        if let Some(columns) = &columns {
                            assert_eq!(columns, &result.columns);
                        } else {
                            columns = Some(result.columns.clone());
                        }
                        rows.extend(normalize_rows(&result.rows));
                        control_test::on_mutation();
                    }
                    Err(error) => {
                        terminal = Terminal::Error {
                            stage: FailureStage::Execute,
                            code: error.code(),
                        };
                        break;
                    }
                }
            }
            let committed = terminal == Terminal::Success;
            if committed {
                write.commit().unwrap();
            } else {
                write.rollback();
            }
            semantic_execution(
                db,
                before,
                attempted,
                terminal,
                if committed {
                    columns.unwrap_or_default()
                } else {
                    Vec::new()
                },
                if committed { rows } else { Vec::new() },
                committed,
            )
        }
    }
}

fn run_sequence_semantic_with(
    db: &Database,
    case: &UnwindCase,
    config: DriveConfig<'_>,
) -> SemanticExecution {
    if is_write(case.consumer) {
        run_write_sequence_semantic(db, case, config)
    } else {
        run_read_sequence_semantic(db, case, config)
    }
}

fn run_sequence_semantic(db: &Database, case: &UnwindCase) -> SemanticExecution {
    run_sequence_semantic_with(db, case, DriveConfig::default())
}

fn observe_execution(
    case: &UnwindCase,
    execution: &SemanticExecution,
    sequence_mode: Option<SequenceMode>,
) -> BreadthObservation {
    BreadthObservation {
        write: is_write(case.consumer),
        modeled_items: case.emitted_values().len(),
        statements_attempted: execution.statements_attempted,
        terminal: execution.terminal,
        completed: true,
        committed: execution.committed,
        sequence_mode,
    }
}

fn drive_case(case: &UnwindCase, tag: &str) -> (BreadthObservation, BreadthObservation) {
    let unwind_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-unwind")).unwrap(),
    );
    let sequence_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-sequence")).unwrap(),
    );
    let unwind_owned =
        OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path)).unwrap();
    let sequence_owned =
        OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::create(path)).unwrap();
    seed(unwind_owned.handle());
    seed(sequence_owned.handle());
    let observations = drive_case_on(unwind_owned.handle(), sequence_owned.handle(), case);
    unwind_owned.close().unwrap();
    sequence_owned.close().unwrap();
    observations
}

fn drive_case_on(
    unwind_db: &Database,
    sequence_db: &Database,
    case: &UnwindCase,
) -> (BreadthObservation, BreadthObservation) {
    let unwind_baseline = normalize_state(unwind_db);
    let sequence_baseline = normalize_state(sequence_db);
    assert_eq!(unwind_baseline, sequence_baseline, "baseline: {case:?}");
    let unwind = run_unwind_semantic(unwind_db, case);
    let sequence = run_sequence_semantic(sequence_db, case);
    compare_pair_on(
        unwind_db,
        sequence_db,
        case,
        &unwind,
        &sequence,
        &unwind_baseline,
        &sequence_baseline,
    );
    (
        observe_execution(case, &unwind, None),
        observe_execution(case, &sequence, Some(sequence_mode(case))),
    )
}

#[test]
fn phase6b_slice4d_complete_surface_drives_both_differential_arms() {
    let cases = UnwindCase::coverage_cases();
    let expected_cases = cases.iter().cloned().collect::<BTreeSet<_>>();
    let mut observed_cases = BTreeSet::new();
    let mut sources = BTreeSet::new();
    let mut positions = BTreeSet::new();
    let mut values = BTreeSet::new();
    let mut scopes = BTreeSet::new();
    let mut consumers = BTreeSet::new();
    let mut boundaries = BTreeSet::new();

    // Bound state-normalization cost without weakening the exhaustive ledger: every tuple still
    // compares rich per-case execution/state, and every bounded batch gets its own reopen proof.
    for (batch_index, batch) in cases.chunks(48).enumerate() {
        let unwind_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("coverage-{batch_index}-unwind")).unwrap(),
        );
        let sequence_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("coverage-{batch_index}-sequence")).unwrap(),
        );
        let unwind_owned =
            OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path))
                .unwrap();
        let sequence_owned =
            OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::create(path))
                .unwrap();
        let unwind_db = unwind_owned.handle();
        let sequence_db = sequence_owned.handle();
        seed(unwind_db);
        seed(sequence_db);

        for case in batch {
            let (unwind, sequence) = drive_case_on(unwind_db, sequence_db, case);
            assert!(
                unwind.completed && sequence.completed,
                "case skipped: {case:?}"
            );
            assert_eq!(unwind.write, sequence.write, "lane mismatch: {case:?}");
            assert_eq!(unwind.modeled_items, sequence.modeled_items);
            assert_eq!(unwind.statements_attempted, 1);
            assert_eq!(unwind.terminal, sequence.terminal, "terminal: {case:?}");
            let expected_mode = sequence_mode(case);
            assert_eq!(sequence.sequence_mode, Some(expected_mode));
            match expected_mode {
                SequenceMode::PerItem => {
                    assert!(
                        (1..=case.emitted_values().len()).contains(&sequence.statements_attempted),
                        "non-empty sequence made no progress: {case:?}"
                    );
                    assert_eq!(unwind.committed, sequence.committed, "commit: {case:?}");
                }
                SequenceMode::ExplicitEmpty => {
                    assert_eq!(sequence.statements_attempted, 0);
                    assert_eq!(unwind.committed, sequence.committed, "commit: {case:?}");
                }
                SequenceMode::ExpectedBindRejection | SequenceMode::AdmissionContract => {
                    assert_eq!(
                        sequence.statements_attempted, 0,
                        "modeled case ran SQL: {case:?}"
                    );
                }
            }
            observed_cases.insert(case.clone());
            sources.insert(case.source);
            positions.insert(case.position);
            values.insert(case.value_shape);
            scopes.insert(case.scope);
            consumers.insert(case.consumer);
            boundaries.insert(case.boundary);
        }

        let unwind_immediate = normalize_state(unwind_db);
        let sequence_immediate = normalize_state(sequence_db);
        assert_eq!(unwind_immediate, sequence_immediate);
        drop(unwind_owned);
        drop(sequence_owned);
        let unwind_owned =
            OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::open(path)).unwrap();
        let sequence_owned =
            OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::open(path))
                .unwrap();
        let unwind_reopened = unwind_owned.handle();
        let sequence_reopened = sequence_owned.handle();
        assert_eq!(normalize_state(unwind_reopened), unwind_immediate);
        assert_eq!(normalize_state(sequence_reopened), sequence_immediate);
        assert_eq!(
            normalize_state(unwind_reopened),
            normalize_state(sequence_reopened)
        );
        unwind_owned.close().unwrap();
        sequence_owned.close().unwrap();
    }

    assert_eq!(sources, UnwindSource::ALL.into_iter().collect());
    assert_eq!(positions, ClausePosition::ALL.into_iter().collect());
    assert_eq!(values, UnwindValueShape::ALL.into_iter().collect());
    assert_eq!(scopes, UnwindScope::COVERAGE.into_iter().collect());
    assert_eq!(consumers, UnwindConsumer::ALL.into_iter().collect());
    assert_eq!(boundaries, UnwindBoundary::ALL.into_iter().collect());
    assert_eq!(observed_cases, expected_cases);
}

fn semantic_witnesses() -> Vec<UnwindCase> {
    let all = UnwindCase::coverage_cases();
    let mut selected = BTreeSet::new();
    let mut select = |predicate: &dyn Fn(&UnwindCase) -> bool| {
        selected.insert(
            all.iter()
                .find(|case| predicate(case))
                .unwrap_or_else(|| panic!("canonical inventory lacks a semantic witness"))
                .clone(),
        );
    };

    for value_shape in UnwindValueShape::ALL {
        select(&|case| {
            case.source == UnwindSource::NestedMapField
                && case.position == ClausePosition::AfterWith
                && case.value_shape == value_shape
                && case.scope == UnwindScope::Direct
                && case.consumer == UnwindConsumer::Return
                && case.boundary == UnwindBoundary::Below
        });
    }
    for position in ClausePosition::ALL {
        select(&|case| {
            case.source == UnwindSource::Parameter
                && case.position == position
                && case.value_shape == UnwindValueShape::HomogeneousList
                && case.scope == UnwindScope::Direct
                && case.consumer == UnwindConsumer::Return
                && case.boundary == UnwindBoundary::Below
        });
    }
    for scope in UnwindScope::COVERAGE {
        select(&|case| {
            case.source == UnwindSource::NestedMapField
                && case.position == ClausePosition::AfterWith
                && case.value_shape == UnwindValueShape::HomogeneousList
                && case.scope == scope
                && case.consumer == UnwindConsumer::Return
                && case.boundary == UnwindBoundary::Below
        });
    }
    for consumer in UnwindConsumer::ALL {
        select(&|case| {
            case.source == UnwindSource::NestedMapField
                && case.position == ClausePosition::AfterWith
                && case.value_shape == UnwindValueShape::HomogeneousList
                && case.scope == UnwindScope::Direct
                && case.consumer == consumer
                && case.boundary == UnwindBoundary::Exact
        });
    }
    select(&|case| {
        case.source == UnwindSource::NestedMapField
            && case.position == ClausePosition::AfterWith
            && case.value_shape == UnwindValueShape::EmptyList
            && case.scope == UnwindScope::Direct
            && case.consumer == UnwindConsumer::CreateNodeProperty
            && case.boundary == UnwindBoundary::Below
    });

    let canonical = all.into_iter().collect::<BTreeSet<_>>();
    assert!(selected.iter().all(|case| canonical.contains(case)));
    selected.into_iter().collect()
}

#[test]
fn phase6b_slice4d_ordinary_semantics_and_reopened_state_match_the_sequence() {
    let witnesses = semantic_witnesses();
    let mut saw_nested_order = false;
    let mut saw_heterogeneous_order = false;
    let mut saw_multi_mutation = false;
    let mut saw_empty_read = false;
    let mut saw_empty_write = false;

    for (index, case) in witnesses.iter().enumerate() {
        let unwind_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("semantic-{index}-unwind")).unwrap(),
        );
        let sequence_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("semantic-{index}-sequence")).unwrap(),
        );
        let unwind_owned =
            OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path))
                .unwrap();
        let sequence_owned =
            OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::create(path))
                .unwrap();
        let unwind_db = unwind_owned.handle();
        let sequence_db = sequence_owned.handle();
        seed(unwind_db);
        seed(sequence_db);
        let unwind_baseline = normalize_state(unwind_db);
        let sequence_baseline = normalize_state(sequence_db);
        assert_eq!(unwind_baseline, sequence_baseline);

        let unwind = run_unwind_semantic(unwind_db, case);
        let sequence = run_sequence_semantic(sequence_db, case);
        assert_eq!(unwind.terminal, sequence.terminal, "terminal: {case:?}");
        assert_eq!(unwind.columns, sequence.columns, "columns: {case:?}");
        assert_eq!(unwind.rows, sequence.rows, "ordered rows: {case:?}");
        assert_eq!(unwind.committed, sequence.committed, "commit: {case:?}");
        assert_eq!(
            unwind.commit_seq, sequence.commit_seq,
            "commit seq: {case:?}"
        );
        assert_eq!(unwind.node_count, sequence.node_count, "nodes: {case:?}");
        assert_eq!(unwind.edge_count, sequence.edge_count, "edges: {case:?}");

        let unwind_immediate = normalize_state(unwind_db);
        let sequence_immediate = normalize_state(sequence_db);
        assert_eq!(unwind_immediate, sequence_immediate, "state: {case:?}");
        if matches!(unwind.terminal, Terminal::Error { .. }) {
            assert_eq!(
                unwind_immediate, unwind_baseline,
                "negative wrote: {case:?}"
            );
            assert_eq!(
                sequence_immediate, sequence_baseline,
                "oracle wrote: {case:?}"
            );
            assert!(!unwind.committed && !sequence.committed);
        }
        if case.emitted_values().is_empty() && unwind.terminal == Terminal::Success {
            assert!(unwind.rows.is_empty() && sequence.rows.is_empty());
            assert_eq!(unwind.node_count.0, unwind.node_count.1);
            assert_eq!(unwind.edge_count.0, unwind.edge_count.1);
            if is_write(case.consumer) {
                assert!(unwind.committed && sequence.committed);
                saw_empty_write = true;
            } else {
                assert!(!unwind.committed && !sequence.committed);
                saw_empty_read = true;
            }
        }
        if case.consumer == UnwindConsumer::Return && unwind.terminal == Terminal::Success {
            let expected = case
                .emitted_values()
                .iter()
                .map(|value| vec![normalize_value(value)])
                .collect::<Vec<_>>();
            assert_eq!(unwind.rows, expected, "source order: {case:?}");
            saw_nested_order |= case.value_shape == UnwindValueShape::NestedList;
            saw_heterogeneous_order |= case.value_shape == UnwindValueShape::HeterogeneousList;
        }
        if case.consumer == UnwindConsumer::CreateNodeProperty
            && case.boundary == UnwindBoundary::Exact
            && unwind.terminal == Terminal::Success
        {
            assert_eq!(unwind.node_count.1 - unwind.node_count.0, 2);
            saw_multi_mutation = true;
        }

        drop(unwind_owned);
        drop(sequence_owned);
        let unwind_owned =
            OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::open(path)).unwrap();
        let sequence_owned =
            OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::open(path))
                .unwrap();
        let unwind_durable = normalize_state(unwind_owned.handle());
        let sequence_durable = normalize_state(sequence_owned.handle());
        assert_eq!(unwind_durable, unwind_immediate, "reopen: {case:?}");
        assert_eq!(
            sequence_durable, sequence_immediate,
            "oracle reopen: {case:?}"
        );
        assert_eq!(unwind_durable, sequence_durable, "durable parity: {case:?}");
        unwind_owned.close().unwrap();
        sequence_owned.close().unwrap();
    }

    assert!(saw_nested_order);
    assert!(saw_heterogeneous_order);
    assert!(saw_multi_mutation);
    assert!(saw_empty_read);
    assert!(saw_empty_write);
}

fn controlled_case(consumer: UnwindConsumer, boundary: UnwindBoundary) -> UnwindCase {
    let case = UnwindCase {
        source: UnwindSource::Parameter,
        position: ClausePosition::Leading,
        value_shape: UnwindValueShape::HomogeneousList,
        scope: UnwindScope::Direct,
        consumer,
        boundary,
        payload: 1,
    };
    assert!(case.is_legal());
    assert!(UnwindCase::coverage_cases().contains(&case));
    case
}

fn compare_pair_on(
    unwind_db: &Database,
    sequence_db: &Database,
    case: &UnwindCase,
    unwind: &SemanticExecution,
    sequence: &SemanticExecution,
    unwind_baseline: &NormalizedState,
    sequence_baseline: &NormalizedState,
) -> (NormalizedState, NormalizedState) {
    assert_eq!(unwind.terminal, sequence.terminal, "terminal: {case:?}");
    assert_eq!(unwind.columns, sequence.columns, "columns: {case:?}");
    assert_eq!(unwind.rows, sequence.rows, "ordered rows: {case:?}");
    assert_eq!(unwind.committed, sequence.committed, "commit: {case:?}");
    assert_eq!(
        unwind.commit_seq, sequence.commit_seq,
        "commit seq: {case:?}"
    );
    assert_eq!(unwind.node_count, sequence.node_count, "nodes: {case:?}");
    assert_eq!(unwind.edge_count, sequence.edge_count, "edges: {case:?}");
    let unwind_state = normalize_state(unwind_db);
    let sequence_state = normalize_state(sequence_db);
    assert_eq!(unwind_state, sequence_state, "state: {case:?}");
    if unwind.terminal != Terminal::Success {
        assert_eq!(
            &unwind_state, unwind_baseline,
            "failed UNWIND wrote: {case:?}"
        );
        assert_eq!(
            &sequence_state, sequence_baseline,
            "failed sequence wrote: {case:?}"
        );
        assert!(unwind.rows.is_empty() && sequence.rows.is_empty());
        assert!(!unwind.committed && !sequence.committed);
    }
    (unwind_state, sequence_state)
}

fn assert_pair_with_config(
    tag: &str,
    case: &UnwindCase,
    config: DriveConfig<'_>,
) -> (SemanticExecution, SemanticExecution) {
    let unwind_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-unwind")).unwrap(),
    );
    let sequence_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-sequence")).unwrap(),
    );
    let unwind_owned =
        OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path)).unwrap();
    let sequence_owned =
        OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::create(path)).unwrap();
    let unwind_db = unwind_owned.handle();
    let sequence_db = sequence_owned.handle();
    seed(unwind_db);
    seed(sequence_db);
    let unwind_baseline = normalize_state(unwind_db);
    let sequence_baseline = normalize_state(sequence_db);
    assert_eq!(unwind_baseline, sequence_baseline);
    control_test::set_create_failure_after_successes(config.create_failure_after_successes);
    let unwind = run_unwind_semantic_with(unwind_db, case, config);
    control_test::set_create_failure_after_successes(config.create_failure_after_successes);
    let sequence = run_sequence_semantic_with(sequence_db, case, config);
    control_test::set_create_failure_after_successes(None);
    let (unwind_immediate, sequence_immediate) = compare_pair_on(
        unwind_db,
        sequence_db,
        case,
        &unwind,
        &sequence,
        &unwind_baseline,
        &sequence_baseline,
    );
    drop(unwind_owned);
    drop(sequence_owned);
    let unwind_owned =
        OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::open(path)).unwrap();
    let sequence_owned =
        OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::open(path)).unwrap();
    assert_eq!(normalize_state(unwind_owned.handle()), unwind_immediate);
    assert_eq!(normalize_state(sequence_owned.handle()), sequence_immediate);
    assert_eq!(
        normalize_state(unwind_owned.handle()),
        normalize_state(sequence_owned.handle())
    );
    unwind_owned.close().unwrap();
    sequence_owned.close().unwrap();
    (unwind, sequence)
}

fn assert_pair_with_write_limits(
    tag: &str,
    case: &UnwindCase,
    config: DriveConfig<'_>,
    limits: WriteLimits,
) -> (SemanticExecution, SemanticExecution) {
    let unwind_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-unwind")).unwrap(),
    );
    let sequence_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("{tag}-sequence")).unwrap(),
    );
    for authority in [&unwind_authority, &sequence_authority] {
        let owned =
            OwnedTemporaryDatabase::create(authority, |path| Database::create(path)).unwrap();
        seed(owned.handle());
        drop(owned);
    }
    let unwind_owned = OwnedTemporaryDatabase::create(&unwind_authority, |path| {
        Database::open_with_limits(path, limits)
    })
    .unwrap();
    let sequence_owned = OwnedTemporaryDatabase::create(&sequence_authority, |path| {
        Database::open_with_limits(path, limits)
    })
    .unwrap();
    let unwind_db = unwind_owned.handle();
    let sequence_db = sequence_owned.handle();
    let unwind_baseline = normalize_state(unwind_db);
    let sequence_baseline = normalize_state(sequence_db);
    assert_eq!(unwind_baseline, sequence_baseline);
    control_test::set_create_failure_after_successes(config.create_failure_after_successes);
    let unwind = run_unwind_semantic_with(unwind_db, case, config);
    control_test::set_create_failure_after_successes(config.create_failure_after_successes);
    let sequence = run_sequence_semantic_with(sequence_db, case, config);
    control_test::set_create_failure_after_successes(None);
    let (unwind_immediate, sequence_immediate) = compare_pair_on(
        unwind_db,
        sequence_db,
        case,
        &unwind,
        &sequence,
        &unwind_baseline,
        &sequence_baseline,
    );
    drop(unwind_owned);
    drop(sequence_owned);
    let unwind_owned =
        OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::open(path)).unwrap();
    let sequence_owned =
        OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::open(path)).unwrap();
    assert_eq!(normalize_state(unwind_owned.handle()), unwind_immediate);
    assert_eq!(normalize_state(sequence_owned.handle()), sequence_immediate);
    assert_eq!(
        normalize_state(unwind_owned.handle()),
        normalize_state(sequence_owned.handle())
    );
    unwind_owned.close().unwrap();
    sequence_owned.close().unwrap();
    (unwind, sequence)
}

#[test]
fn phase6b_slice4d_finite_admission_boundaries_match_the_sequence_model() {
    let exact = controlled_case(UnwindConsumer::Return, UnwindBoundary::Exact);
    let one_past = controlled_case(UnwindConsumer::Return, UnwindBoundary::OnePast);

    let list_config = DriveConfig {
        caps: Caps {
            max_unwind_list_len: 2,
            ..Caps::default()
        },
        ..DriveConfig::default()
    };
    let (unwind, sequence) = assert_pair_with_config("list-exact", &exact, list_config);
    assert_eq!(unwind.terminal, Terminal::Success);
    assert_eq!(sequence.statements_attempted, 2);
    let (unwind, sequence) = assert_pair_with_config("list-one-past", &one_past, list_config);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::ResourceLimit,
        }
    );
    assert_eq!(sequence.statements_attempted, 0);

    let row_config = DriveConfig {
        caps: Caps {
            max_rows: 2,
            ..Caps::default()
        },
        ..DriveConfig::default()
    };
    let (unwind, sequence) = assert_pair_with_config("rows-exact", &exact, row_config);
    assert_eq!(unwind.terminal, Terminal::Success);
    assert_eq!(sequence.statements_attempted, 2);
    let (unwind, sequence) = assert_pair_with_config("rows-one-past", &one_past, row_config);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::ResourceLimit,
        }
    );
    assert_eq!(sequence.statements_attempted, 2);

    let byte_case = UnwindCase {
        value_shape: UnwindValueShape::Bytes,
        boundary: UnwindBoundary::Below,
        ..controlled_case(UnwindConsumer::Return, UnwindBoundary::Below)
    };
    let byte_source = byte_case.source_parameter_value();
    let exact_bytes = modeled_unwind_peak_bytes(&byte_case, &byte_source);
    let exact_byte_config = DriveConfig {
        governor_bytes: exact_bytes,
        ..DriveConfig::default()
    };
    let (unwind, _) = assert_pair_with_config("bytes-exact", &byte_case, exact_byte_config);
    assert_eq!(unwind.terminal, Terminal::Success);
    let one_byte_short = DriveConfig {
        governor_bytes: exact_bytes - 1,
        ..DriveConfig::default()
    };
    let (unwind, sequence) = assert_pair_with_config("bytes-one-past", &byte_case, one_byte_short);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::ResourceLimit,
        }
    );
    assert_eq!(sequence.statements_attempted, 0);

    let write_exact = controlled_case(UnwindConsumer::CreateNodeProperty, UnwindBoundary::Exact);
    let write_one_past =
        controlled_case(UnwindConsumer::CreateNodeProperty, UnwindBoundary::OnePast);
    let (unwind, _) = assert_pair_with_config("write-rows-exact", &write_exact, row_config);
    assert_eq!(unwind.terminal, Terminal::Success);
    assert_eq!(unwind.node_count.1 - unwind.node_count.0, 2);
    let (unwind, sequence) =
        assert_pair_with_config("write-rows-one-past", &write_one_past, row_config);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::ResourceLimit,
        }
    );
    assert_eq!(sequence.statements_attempted, 2);
}

#[test]
fn phase6b_slice4d_mutation_work_and_late_downstream_failure_roll_back_both_arms() {
    let exact = controlled_case(UnwindConsumer::CreateNodeProperty, UnwindBoundary::Exact);
    let exact_limits = WriteLimits {
        max_write_mutations: 8,
        ..WriteLimits::default()
    };
    let (unwind, sequence) = assert_pair_with_write_limits(
        "mutation-work-exact",
        &exact,
        DriveConfig::default(),
        exact_limits,
    );
    assert_eq!(unwind.terminal, Terminal::Success);
    assert_eq!(sequence.terminal, Terminal::Success);
    assert_eq!(unwind.node_count.1 - unwind.node_count.0, 2);

    let one_past_limits = WriteLimits {
        max_write_mutations: 7,
        ..WriteLimits::default()
    };
    // Each generated row costs four mutations. The sequence reaches item two, proving the first
    // row completed inside the shared transaction before cumulative accounting refuses the second.
    let (unwind, sequence) = assert_pair_with_write_limits(
        "mutation-work-one-past",
        &exact,
        DriveConfig::default(),
        one_past_limits,
    );
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::WriteTooLarge,
        }
    );
    assert_eq!(unwind.terminal, sequence.terminal);
    assert_eq!(sequence.statements_attempted, 2);

    let _reset = control_test::ResetGuard::new();
    let downstream = DriveConfig {
        // The shared feature-gated countdown permits item one's real CREATE, then returns the same
        // public type-error category only after item two has staged its own CREATE mutation.
        create_failure_after_successes: Some(1),
        ..DriveConfig::default()
    };
    let staged_failure = UnwindCase {
        ..controlled_case(UnwindConsumer::CreateNodeProperty, UnwindBoundary::Exact)
    };
    let (unwind, sequence) =
        assert_pair_with_config("downstream-staged-failure", &staged_failure, downstream);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::TypeError,
        }
    );
    assert_eq!(unwind.terminal, sequence.terminal);
    assert_eq!(sequence.statements_attempted, 2);
}

#[test]
fn phase6b_slice4d_missing_source_parameter_matches_typed_zero_effect_sequence() {
    let case = controlled_case(UnwindConsumer::Return, UnwindBoundary::Below);
    let config = DriveConfig {
        omit_source_parameter: true,
        ..DriveConfig::default()
    };
    let (unwind, sequence) = assert_pair_with_config("missing-source-param", &case, config);
    assert_eq!(
        unwind.terminal,
        Terminal::Error {
            stage: FailureStage::Execute,
            code: ErrorCode::UnknownParameter,
        }
    );
    assert_eq!(sequence.statements_attempted, 0);
}

#[derive(Clone, Copy, Debug)]
enum ControlTrip {
    Cancel,
    Deadline,
    Both,
}

fn run_armed_control(
    db: &Database,
    case: &UnwindCase,
    sequence: bool,
    trip: ControlTrip,
) -> (SemanticExecution, usize) {
    use std::cell::Cell;
    use std::rc::Rc;

    let _reset = control_test::ResetGuard::new();
    let checkpoints = Rc::new(Cell::new(0usize));
    let observed = Rc::clone(&checkpoints);
    let token = CancellationToken::new();
    let armed_token = token.clone();
    control_test::set_on_mutation(Some(Box::new(move || {
        let next = observed.get() + 1;
        observed.set(next);
        if next == 1 {
            if matches!(trip, ControlTrip::Cancel | ControlTrip::Both) {
                armed_token.cancel();
            }
            if matches!(trip, ControlTrip::Deadline | ControlTrip::Both) {
                control_test::set_deadline_forced(true);
            }
        }
    })));
    let deadline = matches!(trip, ControlTrip::Deadline | ControlTrip::Both)
        .then(|| Deadline::after(std::time::Duration::from_secs(3600)));
    let config = DriveConfig {
        cancel: matches!(trip, ControlTrip::Cancel | ControlTrip::Both).then_some(&token),
        deadline,
        ..DriveConfig::default()
    };
    let execution = if sequence {
        run_sequence_semantic_with(db, case, config)
    } else {
        run_unwind_semantic_with(db, case, config)
    };
    (execution, checkpoints.get())
}

#[test]
fn phase6b_slice4d_controlled_terminals_and_cancel_first_precedence_match() {
    for consumer in [UnwindConsumer::Return, UnwindConsumer::CreateNodeProperty] {
        for trip in [
            ControlTrip::Cancel,
            ControlTrip::Deadline,
            ControlTrip::Both,
        ] {
            let case = controlled_case(consumer, UnwindBoundary::Exact);
            let tag = format!("control-{consumer:?}-{trip:?}");
            let unwind_authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("{tag}-unwind")).unwrap(),
            );
            let sequence_authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("{tag}-sequence")).unwrap(),
            );
            let unwind_owned =
                OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path))
                    .unwrap();
            let sequence_owned =
                OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::create(path))
                    .unwrap();
            let unwind_db = unwind_owned.handle();
            let sequence_db = sequence_owned.handle();
            seed(unwind_db);
            seed(sequence_db);
            let unwind_baseline = normalize_state(unwind_db);
            let sequence_baseline = normalize_state(sequence_db);
            let (unwind, unwind_checkpoints) = run_armed_control(unwind_db, &case, false, trip);
            let (sequence, sequence_checkpoints) =
                run_armed_control(sequence_db, &case, true, trip);
            assert_eq!(unwind_checkpoints, 1);
            assert_eq!(sequence_checkpoints, 1);
            let expected = Terminal::Error {
                stage: FailureStage::Execute,
                code: if matches!(trip, ControlTrip::Deadline) {
                    ErrorCode::DeadlineExceeded
                } else {
                    ErrorCode::Cancelled
                },
            };
            assert_eq!(unwind.terminal, expected);
            assert_eq!(sequence.terminal, expected);
            let (unwind_immediate, sequence_immediate) = compare_pair_on(
                unwind_db,
                sequence_db,
                &case,
                &unwind,
                &sequence,
                &unwind_baseline,
                &sequence_baseline,
            );
            drop(unwind_owned);
            drop(sequence_owned);
            let unwind_owned =
                OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::open(path))
                    .unwrap();
            let sequence_owned =
                OwnedTemporaryDatabase::create(&sequence_authority, |path| Database::open(path))
                    .unwrap();
            assert_eq!(normalize_state(unwind_owned.handle()), unwind_immediate);
            assert_eq!(normalize_state(sequence_owned.handle()), sequence_immediate);
            unwind_owned.close().unwrap();
            sequence_owned.close().unwrap();
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn phase6b_slice4d_generated_cases_never_skip_an_arm(case in arb_unwind_case()) {
        let tag = format!("prop-{:?}", case.consumer).to_ascii_lowercase();
        let (unwind, sequence) = drive_case(&case, &tag);
        prop_assert!(unwind.completed);
        prop_assert!(sequence.completed);
        prop_assert_eq!(unwind.write, sequence.write);
        prop_assert_eq!(unwind.modeled_items, sequence.modeled_items);
        prop_assert_eq!(unwind.terminal, sequence.terminal);
        if matches!(
            sequence.sequence_mode,
            Some(SequenceMode::PerItem | SequenceMode::ExplicitEmpty)
        ) {
            prop_assert_eq!(unwind.committed, sequence.committed);
            if sequence.sequence_mode == Some(SequenceMode::PerItem) {
                prop_assert!(sequence.statements_attempted >= 1);
            } else {
                prop_assert_eq!(sequence.statements_attempted, 0);
            }
        } else {
            prop_assert_eq!(sequence.statements_attempted, 0);
        }
    }
}
