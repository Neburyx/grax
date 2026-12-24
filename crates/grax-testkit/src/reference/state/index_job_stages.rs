//! An index built and dropped in small segments, read after each stage.

use grax_core::{MemoryOwner, PropMap, Value};
use grax_storage::{Database, IndexJobId, SegmentOutcome, StorageError};

use super::dump_indexes;
use crate::TemporaryDatabaseTarget;

/// Small enough that the build and the cleanup each take several segments.
const SEGMENT: u64 = 2;

pub fn index_job_stages() -> Vec<String> {
    let mut target = TemporaryDatabaseTarget::reserve("reference-state").expect("reserve target");
    let db = Database::create(target.path()).expect("create");
    let lines = run(&db).expect("index job stages");
    drop(db);
    target.cleanup().expect("cleanup");
    lines
}

fn run(db: &Database) -> Result<Vec<String>, StorageError> {
    let w = db.begin_write()?;
    let person = w.intern_label("Person")?;
    let rank = w.intern_propkey("rank")?;
    for n in [1, 2, 2, 3, 4, 4, 5] {
        w.create_node(vec![person], PropMap::from([(rank, Value::Int(n))]))?;
    }
    // Neither of these belongs in the index.
    w.create_node(vec![person], PropMap::new())?;
    w.create_node(vec![], PropMap::from([(rank, Value::Int(6))]))?;
    w.commit()?;

    let mut lines = Vec::new();
    let build = db.create_index(person, rank)?;
    stage(db, "registered", &mut lines)?;
    finish(db, build)?;
    stage(db, "built", &mut lines)?;
    let cleanup = db.drop_index(person, rank)?;
    stage(db, "drop registered", &mut lines)?;
    let outcome = db.run_index_job_segment(cleanup, SEGMENT)?;
    lines.push(format!("first cleanup segment {outcome:?}"));
    stage(db, "partly cleaned", &mut lines)?;
    finish(db, cleanup)?;
    stage(db, "removed", &mut lines)?;
    Ok(lines)
}

fn finish(db: &Database, job: IndexJobId) -> Result<(), StorageError> {
    for _ in 0..32 {
        match db.run_index_job_segment(job, SEGMENT)? {
            SegmentOutcome::Progressed => {}
            SegmentOutcome::Completed => return Ok(()),
            SegmentOutcome::NoOp => panic!("{job:?} had nothing to do"),
        }
    }
    panic!("{job:?} did not complete")
}

fn stage(db: &Database, name: &str, lines: &mut Vec<String>) -> Result<(), StorageError> {
    let view = db.snapshot_read()?;
    let mut reservation = db.governor().try_reserve(MemoryOwner::Query, 0)?;
    lines.push(format!("stage {name}"));
    dump_indexes(&view, &mut reservation, lines)
}
