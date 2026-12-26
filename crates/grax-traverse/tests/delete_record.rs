//! Which reads of a missing entity a recording `Delete` reports as not found: only those of what
//! the statement deleted. A row that names an entity with no record for another reason stays a
//! broken invariant, under `DETACH DELETE` too.

use std::mem::size_of;

use grax_core::{EdgeId, ErrorCode, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId};
use grax_storage::{Database, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Caps, Delete, EvalCell, ExecCtx, Frame, MaterializeResults, NoProfile, NodesByIds, OpId,
    Operator, Project, ProjectFn, TraverseError,
};

/// The relationship `cell` holds, inside a path or a map or by itself; else `cell`.
fn held(cell: &EvalCell) -> EvalCell {
    match cell {
        EvalCell::PathRef { edges, .. } => EvalCell::EdgeRef(edges[0]),
        EvalCell::Map(map) => map["r"].clone(),
        other => other.clone(),
    }
}

/// The error from returning what `cell` holds after `DETACH DELETE a`, where `a` has the one
/// relationship `r` and every row carries `cell` across the delete.
fn returned_after_the_delete(cell: fn(NodeId, EdgeId) -> EvalCell) -> TraverseError {
    let target = TemporaryDatabaseTarget::reserve("delete-record").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let node = || db.create_node(Vec::new(), PropMap::new()).expect("node");
    let (a, b) = (node(), node());
    let r = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("edge");

    let write = db.begin_write().expect("write");
    let local = write.local_read();
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let bound: ProjectFn<'_> = Box::new(move |_| Ok(cell(a, r)));
    let rows = Project::new(
        OpId(1),
        Box::new(NodesByIds::new(OpId(0), vec![a], 0)),
        vec![(1, bound)],
    );
    let targets: Vec<ProjectFn<'_>> = vec![Box::new(|frame| Ok(frame.get(0).clone()))];
    let delete = Delete::new(OpId(2), Box::new(rows), true, targets, &write)
        .recording(&local, db.database_id());
    let taken: ProjectFn<'_> = Box::new(|frame| Ok(held(frame.get(1))));
    let taken = Project::new(OpId(3), Box::new(delete), vec![(2, taken)]);
    let returned = MaterializeResults::from_product(
        OpId(4),
        Box::new(taken),
        &local,
        db.database_id(),
        vec![2],
        Frame::new(3, 0),
    );
    let error = returned.into_batch(&ctx).err().expect("no record");
    drop(ctx);
    assert_eq!(gov.in_use(), 0, "released with the context");
    error
}

#[test]
fn only_what_the_statement_deleted_is_reported_missing() {
    let error = returned_after_the_delete(|a, _| EvalCell::NodeRef(a));
    assert!(
        matches!(error, TraverseError::Storage(StorageError::MissingNode(_))),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::NodeNotFound);
    // No item names the relationship: `DETACH DELETE` removes it with its node.
    let error = returned_after_the_delete(|_, r| EvalCell::EdgeRef(r));
    assert!(
        matches!(error, TraverseError::Storage(StorageError::MissingEdge(_))),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::EdgeNotFound);
    // Also where only a path or a map names it.
    let in_path = returned_after_the_delete(|a, r| EvalCell::PathRef {
        nodes: vec![a],
        edges: vec![r],
    });
    let in_map = returned_after_the_delete(|_, r| {
        EvalCell::Map([("r".to_owned(), EvalCell::EdgeRef(r))].into())
    });
    for error in [in_path, in_map] {
        assert!(
            matches!(error, TraverseError::Storage(StorageError::MissingEdge(_))),
            "{error:?}"
        );
    }

    let error = returned_after_the_delete(|_, _| EvalCell::NodeRef(NodeId(9_999)));
    assert!(
        matches!(error, TraverseError::DanglingNode(NodeId(9_999))),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::InternalError);
    let error = returned_after_the_delete(|_, _| EvalCell::EdgeRef(EdgeId(9_999)));
    assert!(
        matches!(error, TraverseError::DanglingEdge(EdgeId(9_999))),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::InternalError);
}

/// The ids stay charged while the rows are replayed and for as long as the context lives, past the
/// rows' own charge.
#[test]
fn recorded_ids_stay_charged_as_long_as_the_context() {
    let target = TemporaryDatabaseTarget::reserve("delete-record-charge").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let node = || db.create_node(Vec::new(), PropMap::new()).expect("node");
    let (a, b) = (node(), node());
    let r = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("edge");
    // One node an item names, one relationship only the row names.
    let ids = size_of::<NodeId>() + size_of::<EdgeId>();

    let write = db.begin_write().expect("write");
    let local = write.local_read();
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let bound: ProjectFn<'_> = Box::new(move |_| Ok(EvalCell::EdgeRef(r)));
    let rows = Project::new(
        OpId(1),
        Box::new(NodesByIds::new(OpId(0), vec![a], 0)),
        vec![(1, bound)],
    );
    let targets: Vec<ProjectFn<'_>> = vec![Box::new(|frame| Ok(frame.get(0).clone()))];
    let mut delete = Delete::new(OpId(2), Box::new(rows), true, targets, &write)
        .recording(&local, db.database_id());
    let mut frame = Frame::new(2, 0);
    assert!(delete.next(&mut frame, &ctx).expect("the row"));
    assert!(
        gov.in_use_by(MemoryOwner::EagerFrontier) > ids,
        "with the row"
    );
    assert!(!delete.next(&mut frame, &ctx).expect("the end"));
    assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), ids);
    drop(delete);
    assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), ids);
    drop(ctx);
    assert_eq!(gov.in_use(), 0);
}
