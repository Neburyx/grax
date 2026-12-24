//! Fixtures shared by the segment sizing tests: a store seeded under default limits and reopened
//! under the limits being tested, and a scheduler driven to a stop.

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{
    Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexScheduler, JobStatus,
    SchedulerConfig, SegmentOutcome, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub type Rows = [(Vec<u8>, Vec<u8>)];
pub type StoreRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

pub const LABEL: LabelId = LabelId(1);
pub const PROP: PropKeyId = PropKeyId(1);
#[allow(dead_code)] // not every test binary using this module needs it
pub const DEFAULT_MUTATIONS: u64 = 1_000_000;
#[allow(dead_code)] // not every test binary using this module needs it
pub const DEFAULT_BYTES: u64 = 268_435_456;
/// The rows two stores that did the same work must agree on.
pub const WORK_FAMILIES: [&str; 7] = [
    "prop_index",
    "index_catalog",
    "index_jobs",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "stat_index_value_count",
    "nodes",
];

#[derive(Clone, Copy)]
#[allow(dead_code)] // not every test binary using this module needs every kind
pub enum Kind {
    Backfill,
    Cleanup,
}

#[allow(dead_code)] // not every test binary using this module needs it
pub struct Fixture {
    pub owned: OwnedTemporaryDatabase<Arc<Database>>,
    pub job: IndexJobId,
    pub index: IndexId,
    pub generation: Generation,
}

impl Fixture {
    pub fn db(&self) -> &Arc<Database> {
        self.owned.handle()
    }

    #[allow(dead_code)] // not every test binary using this module needs it
    pub fn rows(&self) -> StoreRows {
        self.db().store_rows_for_test().unwrap()
    }

    pub fn status(&self) -> Option<JobStatus> {
        self.db()
            .snapshot_read()
            .unwrap()
            .index_job(self.job.get())
            .unwrap()
            .map(|job| job.status)
    }
}

pub fn family<'a>(rows: &'a StoreRows, name: &str) -> &'a Rows {
    &rows
        .iter()
        .find(|(family, _)| *family == name)
        .unwrap_or_else(|| panic!("no family {name}"))
        .1
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn limits(mutations: u64, bytes: u64) -> WriteLimits {
    WriteLimits {
        max_write_mutations: mutations,
        max_write_bytes: bytes,
        ..WriteLimits::default()
    }
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn ints(n: i64) -> Vec<Option<Value>> {
    (0..n).map(|i| Some(Value::Int(i))).collect()
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn big_strings(n: usize) -> Vec<Option<Value>> {
    (0..n)
        .map(|i| Some(Value::Str(format!("{i:03}{}", "x".repeat(300)))))
        .collect()
}

/// Seeds under default limits (a node per value; `None` is a node without the property), then
/// reopens under `limits`. A cleanup fixture has a finished backfill and a pending drop; a backfill
/// fixture has a pending build.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn fixture(tag: &str, limits: WriteLimits, values: Vec<Option<Value>>, kind: Kind) -> Fixture {
    fixture_with_job_error(tag, limits, values, kind, None)
}

/// [`fixture`] whose pending job record also carries `error`, persisted before the reopen.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn fixture_with_job_error(
    tag: &str,
    limits: WriteLimits,
    values: Vec<Option<Value>>,
    kind: Kind,
    error: Option<String>,
) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut ids = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for value in values {
            let mut props = BTreeMap::new();
            props.extend(value.map(|value| (PROP, value)));
            db.create_node(vec![LABEL], props)?;
        }
        let mut job = db.create_index(LABEL, PROP)?;
        let (index, generation) = db
            .snapshot_read()?
            .index_definition(LABEL.get(), PROP.get())?
            .unwrap();
        if let Kind::Cleanup = kind {
            finish(&db, job);
            job = db.drop_index(LABEL, PROP)?;
        }
        if let Some(error) = error {
            let mut record = db.snapshot_read()?.index_job(job.get())?.unwrap();
            record.error = Some(error);
            let w = db.begin_write()?;
            w.set_index_job(job, &record)?;
            w.commit()?;
        }
        ids = Some((job, index, generation));
        drop(db);
        Database::open_with_limits(path, limits).map(|db| {
            db.arm_segment_log_for_test(4096);
            Arc::new(db)
        })
    })
    .unwrap();
    let (job, index, generation) = ids.unwrap();
    Fixture {
        owned,
        job,
        index,
        generation,
    }
}

/// Two jobs of one kind: `big` over `nodes` long string keys (label 1, first in catalog order) and
/// `small` over `nodes` small ints (label 2), seeded under default limits and reopened under
/// `limits`; `long` false makes both small.
#[allow(dead_code)] // not every test binary using this module needs it
pub struct Pair {
    pub owned: OwnedTemporaryDatabase<Arc<Database>>,
    pub big: IndexJobId,
    pub small: IndexJobId,
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn pair_of(tag: &str, limits: WriteLimits, kind: Kind, nodes: i64, long: bool) -> Pair {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut jobs = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for i in 0..nodes {
            let big = if long {
                Value::Str(format!("{i}{}", "k".repeat(2000)))
            } else {
                Value::Int(i)
            };
            db.create_node(vec![LabelId(1)], BTreeMap::from([(PROP, big)]))?;
            db.create_node(vec![LabelId(2)], BTreeMap::from([(PROP, Value::Int(i))]))?;
        }
        let (mut big, mut small) = (
            db.create_index(LabelId(1), PROP)?,
            db.create_index(LabelId(2), PROP)?,
        );
        if let Kind::Cleanup = kind {
            finish(&db, big);
            finish(&db, small);
            big = db.drop_index(LabelId(1), PROP)?;
            small = db.drop_index(LabelId(2), PROP)?;
        }
        jobs = Some((big, small));
        drop(db);
        Database::open_with_limits(path, limits).map(Arc::new)
    })
    .unwrap();
    let (big, small) = jobs.unwrap();
    Pair { owned, big, small }
}

/// Three long keys and three small ints.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn pair(tag: &str, limits: WriteLimits, kind: Kind) -> Pair {
    pair_of(tag, limits, kind, 3, true)
}

/// Two backfills over `nodes` small ints each, under default limits.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn small_pair(tag: &str, nodes: i64) -> Pair {
    pair_of(tag, WriteLimits::default(), Kind::Backfill, nodes, false)
}

/// Reopens the store under `limits` once every other handle to it is gone.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn reopen_with(owned: &mut OwnedTemporaryDatabase<Arc<Database>>, limits: WriteLimits) {
    let path = owned.borrow().path().to_owned();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("held").unwrap());
    let holder =
        OwnedTemporaryDatabase::create(&authority, |p| Database::create(p).map(Arc::new)).unwrap();
    drop(std::mem::replace(
        owned.handle_mut(),
        holder.handle().clone(),
    ));
    *owned.handle_mut() = Arc::new(Database::open_with_limits(&path, limits).unwrap());
}

/// A scheduler configuration that runs its first tick and then parks, so a test sees exactly one.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn parked() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 100,
        poll_interval: Duration::from_secs(3600),
        base_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
    }
}

pub fn finish(db: &Database, job: IndexJobId) {
    while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
}

pub fn wait_until(cond: impl FnMut() -> bool) -> bool {
    wait_until_within(Duration::from_secs(60), cond)
}

/// Polls `cond` until it holds or `limit` passes.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn wait_until_within(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    false
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn config(batch_size: u64) -> SchedulerConfig {
    SchedulerConfig {
        batch_size,
        poll_interval: Duration::from_millis(10),
        base_backoff: Duration::from_millis(2),
        max_backoff: Duration::from_millis(10),
    }
}

/// Runs a scheduler of `batch_size` until `done`, stops it, and returns the committed segments'
/// accounting, oldest first.
pub fn run_scheduler(
    fx: &Fixture,
    batch_size: u64,
    done: impl Fn(&IndexScheduler) -> bool,
) -> Vec<(u64, u64)> {
    fx.db().take_segment_log_for_test().unwrap();
    let scheduler = IndexScheduler::spawn_with_config(fx.db().clone(), config(batch_size)).unwrap();
    assert!(
        wait_until(|| done(&scheduler)),
        "the scheduler did not settle"
    );
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
    fx.db().take_segment_log_for_test().unwrap()
}

/// Runs a scheduler until the job reaches a terminal status.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn run_to_end(fx: &Fixture, batch_size: u64) -> Vec<(u64, u64)> {
    run_scheduler(fx, batch_size, |_| {
        fx.status().is_some_and(|s| s.is_terminal())
    })
}

/// Runs a scheduler until one of its ticks has failed.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn run_until_refused(fx: &Fixture, batch_size: u64) -> Vec<(u64, u64)> {
    run_scheduler(fx, batch_size, |s| s.consecutive_failures() > 0)
}

/// Asserts `fx` holds the same work as `reference` in every `WORK_FAMILIES` row.
#[allow(dead_code)] // not every test binary using this module needs it
pub fn assert_same_work(fx: &Fixture, reference: &StoreRows, what: &str) {
    assert_rows_match(&fx.rows(), reference, what);
}

#[allow(dead_code)] // not every test binary using this module needs it
pub fn assert_rows_match(rows: &StoreRows, reference: &StoreRows, what: &str) {
    for name in WORK_FAMILIES {
        assert_eq!(
            family(rows, name),
            family(reference, name),
            "{what}: {name}"
        );
    }
}
