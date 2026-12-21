//! The observation names every class of memory with its category, bound, use and availability.
#![forbid(unsafe_code)]

use grax_core::{MemoryOwner, Value};
use grax_storage::{
    Availability, BoundKind, BoundUnit, ClassUse, CommitEffects, Database, EffectsSink,
    MemoryCategory, MemoryClass, MemoryClassName, MemoryConfig, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::collections::BTreeMap;

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

const MIB: usize = 1 << 20;

fn config(budget: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling: 1 << 30,
        store_cache: budget,
        ..MemoryConfig::default()
    }
}

fn create(target: &TemporaryDatabaseTarget, budget: usize) -> Database {
    Database::create_with_config(
        target.path(),
        WriteLimits::default(),
        config(budget),
        Box::new(Discard),
    )
    .unwrap()
}

fn class(classes: &[MemoryClass], name: MemoryClassName) -> &MemoryClass {
    classes
        .iter()
        .find(|c| c.name == name)
        .expect("class named")
}

fn names(db: &Database) -> Vec<MemoryClassName> {
    db.memory_accounting()
        .unwrap()
        .classes
        .iter()
        .map(|c| c.name)
        .collect()
}

#[test]
fn each_bound_is_the_configured_figure_and_each_use_the_figure_it_names() {
    for budget in [16 * MIB, 64 * MIB] {
        let target = TemporaryDatabaseTarget::reserve("memory-classes-bounds").unwrap();
        let db = create(&target, budget);
        let accounting = db.memory_accounting().unwrap();
        let classes = &accounting.classes;
        assert_eq!(classes.len(), 7);

        let cache = class(classes, MemoryClassName::SharedCache);
        assert_eq!(cache.category, MemoryCategory::Charged);
        assert_eq!(cache.bound.kind, BoundKind::Capacity);
        assert_eq!(cache.bound.value, Some(budget as u64));
        assert_eq!(
            cache.used,
            ClassUse::Available(accounting.engine.shared_cache.usage as u64)
        );

        let buffers = class(classes, MemoryClassName::WriteBuffers);
        assert_eq!(buffers.bound.kind, BoundKind::SoftThreshold);
        assert_eq!(
            buffers.bound.value,
            Some(accounting.engine.write_buffers.configured_limit as u64)
        );
        assert_eq!(buffers.bound.value, Some((budget / 4) as u64));
        assert_eq!(
            buffers.used,
            ClassUse::Available(accounting.engine.write_buffers.usage as u64)
        );

        let live = |label: &str| {
            buffers
                .context
                .iter()
                .find(|c| c.label == label)
                .unwrap_or_else(|| panic!("{label}"))
                .value
                .clone()
        };
        assert_eq!(
            live("overshoot"),
            ClassUse::Available(accounting.engine.write_buffers.overshoot as u64)
        );
        for (label, figure) in [
            ("active memtables", &accounting.engine.memtable_active),
            (
                "active and unflushed memtables",
                &accounting.engine.memtable_unflushed,
            ),
            (
                "memtables including flushed ones kept for conflict checking",
                &accounting.engine.memtable_retained,
            ),
        ] {
            let expected = match figure {
                Ok(Availability::Available(bytes)) => ClassUse::Available(*bytes),
                other => panic!("{other:?}"),
            };
            assert_eq!(live(label), expected, "{label}");
        }

        let batches = class(classes, MemoryClassName::ForegroundWriteBatches);
        assert_eq!(
            batches.bound.value,
            Some(WriteLimits::default().max_write_bytes)
        );
        assert_eq!(batches.bound.unit, BoundUnit::Bytes);

        let pinned = class(classes, MemoryClassName::PinnedCachePressure);
        assert_eq!(pinned.category, MemoryCategory::Pinned);
        assert_eq!(pinned.bound.kind, BoundKind::SoftCapacity);
        assert_eq!(pinned.bound.value, Some(budget as u64));
        assert_eq!(
            pinned.used,
            ClassUse::Partial(
                accounting.engine.shared_cache.pinned_usage as u64,
                "block-only and read-only pinned bytes are not exposed"
            )
        );

        let reads = class(classes, MemoryClassName::GovernedReadReservations);
        assert_eq!(reads.bound.kind, BoundKind::CountLimit);
        assert_eq!(reads.bound.unit, BoundUnit::Count);
        assert_eq!(
            reads.bound.value,
            Some(WriteLimits::default().max_open_read_txns)
        );
        assert!(matches!(reads.used, ClassUse::NotExposed(_)));

        for name in [
            MemoryClassName::CompactionWork,
            MemoryClassName::NativeOverhead,
        ] {
            let row = class(classes, name);
            assert_eq!(row.category, MemoryCategory::NativeOverhead);
            assert!(matches!(row.bound.kind, BoundKind::None(_)));
            assert_eq!(row.bound.value, None);
        }
        assert!(matches!(
            class(classes, MemoryClassName::CompactionWork).used,
            ClassUse::NotExposed(_)
        ));
        db.close().unwrap();
    }
}

#[test]
fn the_foreground_row_follows_a_write_transaction_and_returns_to_zero() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-writes").unwrap();
    let db = create(&target, 16 * MIB);
    let used = |db: &Database| match class(
        &db.memory_accounting().unwrap().classes,
        MemoryClassName::ForegroundWriteBatches,
    )
    .used
    .clone()
    {
        ClassUse::Available(bytes) => bytes,
        other => panic!("{other:?}"),
    };
    assert_eq!(used(&db), 0);
    let w = db.begin_write().unwrap();
    for _ in 0..200 {
        w.create_node(
            vec![],
            BTreeMap::from([(grax_core::PropKeyId(1), Value::Bytes(vec![7u8; 512]))]),
        )
        .unwrap();
    }
    let held = used(&db);
    assert!(held > 0, "a growing write transaction is charged");
    assert_eq!(
        held as usize,
        db.governor().in_use_by(MemoryOwner::WriteOverlay)
    );
    w.commit().unwrap();
    assert_eq!(used(&db), 0);
    db.close().unwrap();
}

#[test]
fn the_read_row_stays_a_gap_while_its_context_follows_a_held_snapshot() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-reads").unwrap();
    let db = create(&target, 16 * MIB);
    let open_reads = |db: &Database| {
        let accounting = db.memory_accounting().unwrap();
        let row = class(
            &accounting.classes,
            MemoryClassName::GovernedReadReservations,
        );
        assert!(matches!(row.used, ClassUse::NotExposed(_)));
        let count = row
            .context
            .iter()
            .find(|c| c.label == "open read transactions")
            .unwrap();
        assert_eq!(count.unit, BoundUnit::Count);
        let query = row
            .context
            .iter()
            .find(|c| c.label == "query bytes in use")
            .unwrap();
        assert_eq!(
            query.value,
            ClassUse::Available(db.governor().in_use_by(MemoryOwner::Query) as u64)
        );
        count.value.clone()
    };
    assert_eq!(open_reads(&db), ClassUse::Available(0));
    let read = db.begin_read().unwrap();
    assert_eq!(open_reads(&db), ClassUse::Available(1));
    drop(read);
    assert_eq!(open_reads(&db), ClassUse::Available(0));
    db.close().unwrap();
}

#[test]
fn a_reopened_database_reports_the_same_classes() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-reopen").unwrap();
    let db = create(&target, 16 * MIB);
    let before = names(&db);
    db.close().unwrap();
    let db = Database::open_with_config(
        target.path(),
        WriteLimits::default(),
        config(16 * MIB),
        Box::new(Discard),
    )
    .unwrap();
    assert_eq!(names(&db), before);
    assert_eq!(before.len(), 7);
    db.close().unwrap();
}

#[test]
fn non_default_limits_and_a_live_query_charge_are_reported() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-limits").unwrap();
    let limits = WriteLimits {
        max_write_bytes: 4 * MIB as u64,
        max_open_read_txns: 7,
        ..WriteLimits::default()
    };
    let db =
        Database::create_with_config(target.path(), limits, config(16 * MIB), Box::new(Discard))
            .unwrap();
    let before = db.memory_accounting().unwrap();
    let batches = class(&before.classes, MemoryClassName::ForegroundWriteBatches);
    assert_eq!(batches.bound.value, Some(4 * MIB as u64));
    let reads = class(&before.classes, MemoryClassName::GovernedReadReservations);
    assert_eq!(reads.bound.value, Some(7));

    let charge = db
        .governor()
        .try_reserve(MemoryOwner::Query, 300_000)
        .unwrap();
    let after = db.memory_accounting().unwrap();
    let reads = class(&after.classes, MemoryClassName::GovernedReadReservations);
    assert!(matches!(reads.used, ClassUse::NotExposed(_)));
    let query = reads
        .context
        .iter()
        .find(|c| c.label == "query bytes in use")
        .unwrap();
    assert_eq!(query.value, ClassUse::Available(300_000));
    drop(charge);
    db.close().unwrap();
}

/// Every class except `skipped` keeps its expected availability, with all context entries read.
fn assert_unaffected_rows(accounting: &grax_storage::MemoryAccounting, skipped: MemoryClassName) {
    let mut names: Vec<_> = accounting
        .classes
        .iter()
        .map(|c| format!("{:?}", c.name))
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "CompactionWork",
            "ForegroundWriteBatches",
            "GovernedReadReservations",
            "NativeOverhead",
            "PinnedCachePressure",
            "SharedCache",
            "WriteBuffers",
        ]
    );
    let labels = |name: MemoryClassName| -> Vec<&'static str> {
        class(&accounting.classes, name)
            .context
            .iter()
            .map(|c| c.label)
            .collect()
    };
    assert_eq!(
        labels(MemoryClassName::WriteBuffers),
        [
            "overshoot",
            "active memtables",
            "active and unflushed memtables",
            "memtables including flushed ones kept for conflict checking",
        ]
    );
    assert_eq!(
        labels(MemoryClassName::GovernedReadReservations),
        ["query bytes in use", "open read transactions"]
    );
    for row in &accounting.classes {
        if row.name == skipped {
            continue;
        }
        match row.name {
            MemoryClassName::SharedCache | MemoryClassName::ForegroundWriteBatches => {
                assert!(matches!(row.used, ClassUse::Available(_)), "{:?}", row.name)
            }
            MemoryClassName::WriteBuffers => {
                assert!(matches!(row.used, ClassUse::Available(_)))
            }
            MemoryClassName::PinnedCachePressure => {
                assert!(matches!(row.used, ClassUse::Partial(..)))
            }
            MemoryClassName::GovernedReadReservations | MemoryClassName::CompactionWork => {
                assert!(
                    matches!(row.used, ClassUse::NotExposed(_)),
                    "{:?}",
                    row.name
                )
            }
            MemoryClassName::NativeOverhead => {
                assert!(matches!(row.used, ClassUse::Partial(..)))
            }
            _ => panic!("an unclassified row {:?}", row.name),
        }
        if row.name != MemoryClassName::WriteBuffers || skipped != MemoryClassName::WriteBuffers {
            assert!(
                row.context
                    .iter()
                    .all(|c| matches!(c.value, ClassUse::Available(_))),
                "{:?}",
                row.name
            );
        }
    }
}

#[test]
fn an_unreadable_engine_figure_fails_only_the_rows_that_use_it() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-failure").unwrap();
    let db = create(&target, 16 * MIB);

    let accounting = db
        .memory_accounting_overriding_for_test(
            "edges",
            "rocksdb.estimate-table-readers-mem",
            Err("injected".to_owned()),
        )
        .unwrap();
    match &class(&accounting.classes, MemoryClassName::NativeOverhead).used {
        ClassUse::Failed { code, detail } => {
            assert_eq!(*code, grax_core::ErrorCode::IoError);
            assert_eq!(detail, "io error: injected");
        }
        other => panic!("{other:?}"),
    }
    assert_unaffected_rows(&accounting, MemoryClassName::NativeOverhead);

    let accounting = db
        .memory_accounting_overriding_for_test(
            "meta",
            "rocksdb.cur-size-all-mem-tables",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert_unaffected_rows(&accounting, MemoryClassName::WriteBuffers);
    let buffers = class(&accounting.classes, MemoryClassName::WriteBuffers);
    assert!(matches!(buffers.used, ClassUse::Available(_)));
    let state = |label: &str| {
        buffers
            .context
            .iter()
            .find(|c| c.label == label)
            .unwrap()
            .value
            .clone()
    };
    match state("active and unflushed memtables") {
        ClassUse::Failed { code, detail } => {
            assert_eq!(code, grax_core::ErrorCode::IoError);
            assert_eq!(detail, "io error: injected");
        }
        other => panic!("{other:?}"),
    }
    for label in ["overshoot", "active memtables"] {
        assert!(matches!(state(label), ClassUse::Available(_)), "{label}");
    }
    assert!(matches!(
        state("memtables including flushed ones kept for conflict checking"),
        ClassUse::Available(_)
    ));
    assert!(matches!(
        class(&accounting.classes, MemoryClassName::NativeOverhead).used,
        ClassUse::Partial(..)
    ));
    db.close().unwrap();
}

#[test]
fn a_non_default_write_buffer_percent_moves_the_class_bound_with_the_engine_limit() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-percent").unwrap();
    let db = Database::create_with_config(
        target.path(),
        WriteLimits::default(),
        MemoryConfig {
            write_buffer_percent: 50,
            ..config(32 * MIB)
        },
        Box::new(Discard),
    )
    .unwrap();
    let accounting = db.memory_accounting().unwrap();
    assert_eq!(accounting.engine.write_buffers.configured_limit, 16 * MIB);
    let buffers = class(&accounting.classes, MemoryClassName::WriteBuffers);
    assert_eq!(buffers.bound.value, Some(16 * MIB as u64));
    let native = class(&accounting.classes, MemoryClassName::NativeOverhead);
    let readers = match &accounting.engine.table_readers {
        Ok(Availability::Available(bytes)) => *bytes,
        other => panic!("{other:?}"),
    };
    assert!(matches!(&native.used, ClassUse::Partial(bytes, _) if *bytes == readers));
    db.close().unwrap();
}

#[test]
fn the_foreground_row_includes_the_bulk_ingest_accumulator_charge() {
    let target = TemporaryDatabaseTarget::reserve("memory-classes-ingest").unwrap();
    let db = create(&target, 16 * MIB);
    let foreground = |db: &Database| match class(
        &db.memory_accounting().unwrap().classes,
        MemoryClassName::ForegroundWriteBatches,
    )
    .used
    .clone()
    {
        ClassUse::Available(bytes) => bytes as usize,
        other => panic!("{other:?}"),
    };
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], BTreeMap::new()).unwrap();
    let b = w.create_node(vec![], BTreeMap::new()).unwrap();
    let before = foreground(&db);
    let logical_before = w.mutation_progress().1 as usize;
    assert_eq!(before, logical_before);
    w.ingest(|batch| {
        batch.create_edge(a, b, grax_core::RelTypeId(0), BTreeMap::new())?;
        let logical = w.mutation_progress().1 as usize;
        let during = foreground(&db);
        assert_eq!(during, db.governor().in_use_by(MemoryOwner::WriteOverlay));
        assert!(
            during > logical,
            "the row holds the accumulator's charge beyond the logical charge: {during} vs {logical}"
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(foreground(&db), w.mutation_progress().1 as usize);
    w.commit().unwrap();
    assert_eq!(foreground(&db), 0);
    db.close().unwrap();
}
