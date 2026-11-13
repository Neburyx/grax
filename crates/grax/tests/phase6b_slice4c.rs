use std::collections::{BTreeSet, HashMap};

use grax::{capabilities, CancellationToken, Database, Error, PropMap, Value};
use grax_core::StatementOutcome;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn find_unwind(nodes: &[grax_core::PublicPlanNode]) -> Option<&grax_core::PublicPlanNode> {
    nodes.iter().find_map(|node| {
        (node.name == "ApplyUnwind")
            .then_some(node)
            .or_else(|| find_unwind(&node.children))
    })
}

fn unwind_args_resolving_without_private_data(
    plan: &grax_core::PublicPlanDocument,
) -> Vec<grax_core::PublicPlanArg> {
    let unwind = find_unwind(&plan.segments).expect("ApplyUnwind plan node");
    let matrix_ids = capabilities()
        .expect("valid embedded capability snapshot")
        .entries()
        .iter()
        .map(|entry| entry.id().as_str())
        .collect::<BTreeSet<_>>();
    let refs = unwind
        .args
        .iter()
        .find(|arg| arg.name == "capability_refs")
        .expect("stable capability references");
    for capability_id in refs.value.split(',') {
        assert!(
            matrix_ids.contains(capability_id),
            "plan reference must resolve through grax::capabilities: {capability_id}"
        );
    }
    let matrix = capabilities().expect("valid embedded capability snapshot");
    let entry_with = |key: &str| {
        matrix
            .entries()
            .iter()
            .find(|entry| entry.metadata().entries().contains_key(key))
            .expect("matrix role")
    };
    let subset = entry_with("source_shapes").id().as_str();
    let limits = entry_with("max_rows");
    let plan_shape = entry_with("operator").id().as_str();
    let expected_refs = format!("{subset},{},{plan_shape}", limits.id().as_str());
    assert_eq!(
        unwind
            .args
            .iter()
            .map(|arg| (arg.name.as_str(), arg.value.as_str()))
            .collect::<Vec<_>>(),
        [
            ("slot", "Slot(1)"),
            ("source_shape", "parameter"),
            ("capability_refs", expected_refs.as_str()),
            (
                "max_rows",
                limits
                    .metadata()
                    .entries()
                    .get("max_rows")
                    .map(String::as_str)
                    .expect("matrix row bound"),
            ),
            (
                "max_unwind_list_len",
                limits
                    .metadata()
                    .entries()
                    .get("max_unwind_list_len")
                    .map(String::as_str)
                    .expect("matrix list bound"),
            ),
            ("byte_policy_ref", limits.id().as_str()),
            ("work_policy_ref", limits.id().as_str()),
        ]
    );
    let rendered = format!("{plan:?}");
    assert!(!rendered.contains("private_rows"));
    assert!(!rendered.contains("private_value"));
    unwind.args.clone()
}

#[test]
fn phase6b_slice4c_embedded_inspection_resolves_explain_profile_and_partial_profile() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("projection").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create database");
    let db = owned.handle();
    let write = db.storage().begin_write().expect("begin seed write");
    let person = write.intern_label("Person").expect("intern label");
    let name = write.intern_propkey("name").expect("intern property");
    let mut person_props = PropMap::new();
    person_props.insert(name, Value::Str("private_value".to_owned()));
    write
        .create_node(vec![person], person_props)
        .expect("seed person");
    write.commit().expect("commit seed");

    let mut params = HashMap::new();
    params.insert(
        "private_rows".to_owned(),
        Value::List(vec![Value::Str("private_value".to_owned())]),
    );
    let token = CancellationToken::new();

    let inspected = capabilities().expect("valid embedded capability snapshot");
    assert_eq!(
        inspected.entries().len(),
        4,
        "R14 is exactly four shipped rows"
    );
    assert_eq!(
        inspected,
        grax_query::production_capability_matrix().expect("valid query producer"),
        "grax::capabilities is a direct projection, never a second matrix"
    );

    let successful_body = "MATCH (a:Person) WITH a UNWIND $private_rows AS item CREATE (x:Ghost {ok: item})-[:KNOWS]->(y:Ghost {also_ok: item})";

    let explain = db
        .session()
        .run_statement_controlled(
            &format!("EXPLAIN {successful_body}"),
            params.clone(),
            &token,
            None,
        )
        .expect("EXPLAIN succeeds");
    let StatementOutcome::Plan { plan: explain } = explain else {
        panic!("EXPLAIN must return a plan");
    };
    let explain_args = unwind_args_resolving_without_private_data(&explain);

    let profile = db
        .session()
        .run_statement_controlled(
            &format!("PROFILE {successful_body}"),
            params.clone(),
            &token,
            None,
        )
        .expect("PROFILE succeeds");
    let StatementOutcome::Plan { plan: profile } = profile else {
        panic!("PROFILE must return a plan");
    };
    let profile_args = unwind_args_resolving_without_private_data(&profile);
    assert_eq!(profile_args, explain_args);

    let partial = db.session().run_statement_controlled(
        "PROFILE MATCH (a:Person) WITH a UNWIND $private_rows AS item CREATE (x:Ghost {ok: item})-[:KNOWS]->(y:Ghost {bad: a})",
        params,
        &token,
        None,
    );
    let failure = match partial.expect_err("PROFILE must fail during execution") {
        Error::ProfileFailed(failure) => failure,
        other => panic!("execution failure must retain its partial profile, got {other:?}"),
    };
    let partial_plan = failure
        .partial_plan
        .as_ref()
        .unwrap_or_else(|| panic!("partial PROFILE retains the plan: {failure:?}"));
    let partial_args = unwind_args_resolving_without_private_data(partial_plan);
    assert_eq!(partial_args, explain_args);

    drop(failure);
    owned.close().unwrap();
}
