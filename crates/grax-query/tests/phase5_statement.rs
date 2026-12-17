mod phase5_statement {
    //! Phase 5 Slice 05a — snapshot-free syntactic statement classification.
    //!
    //! Proves [`grax_query::ParsedStatement::class`] derives [`grax_query::StatementClass`] from the
    //! parsed AST alone. Each case is parsed exactly once with `parse_statement`; no database, catalog,
    //! transaction, parameter map, planner, or executor is touched. The rules under test (ADR-004/005,
    //! ADR-029, ADR-064):
    //!
    //! - a query with no write clause in any segment → `Read`;
    //! - a query with any `CREATE`/`SET`/`REMOVE`/`DELETE` clause (final part *or* an earlier `WITH`
    //!   segment) → `Write`;
    //! - `CREATE INDEX`/`DROP INDEX` → `Ddl`;
    //! - `EXPLAIN <anything>` → `Read` (it plans without executing); and
    //! - `PROFILE <statement>` inherits the wrapped statement's class.
    //!
    //! Slice 05b adds [`binding_and_planning_use_selected_transaction_view`], which proves the canonical
    //! [`grax_query::prepare_statement`] entrypoint runs the whole bind → plan pipeline against **one**
    //! caller-selected read product (an old `SnapshotRead` vs. an uncommitted `LocalRead` own-view),
    //! opening no hidden second snapshot and returning an owned plan.

    use std::cell::Cell;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::fmt;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use grax_core::{
        CancellationToken, CoreError, Deadline, ErrorCode, IndexJobState, LabelId, MemoryGovernor,
        MemoryOwner, NodeId, PropKeyId, PublicPlanArg, PublicPlanDocument, PublicPlanNode,
        PublicPlanProfile, RelTypeId, ResourceLimit, ResultCell, StatementFailure,
        StatementOutcome, Value,
    };
    use grax_index::{Index, IndexError, IndexKey, PropIndex};
    use grax_query::{
        dispatch_parsed_statement, dispatch_statement, execute_dispatched_statement,
        execute_logged, execute_statement, execute_write, normalize, parse_statement, plan_hash,
        prepare_statement, render_plan, result_set_into_rows_outcome,
        result_set_into_write_outcome, BindError, DdlOutcome, DispatchError, DispatchedStatement,
        ExecError, LexError, ParseError, PhysicalOp, PhysicalPlan, PhysicalStatement, PlanDocument,
        PlanNode, PrepareError, PreparedStatement, ProfiledNode, ProfiledPlanDocument, QueryLogCtx,
        QueryLogOpts, ResultSet, SeekAtom, SeekSource, Span, StatementClass, StatementModifier,
        ValueSource,
    };
    use grax_storage::{
        order_key, Catalog, CatalogRow, CommitEffects, Database, DictKind, EffectsSink, FaultPlan,
        Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobKind, JobRecord,
        JobStatus, RefCatalog, SchedulerJoinError, StorageError, WriteLimits,
    };
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::{StoreProductTopology, TopologyError};
    use grax_traverse::{Caps, TraverseError};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    #[test]
    fn profile_inherits_wrapped_statement_class() {
        // (readable label, source, expected class). The label names the syntax/rule so a failure points
        // straight at the offending case. Unknown label/property names appear in several rows so a
        // passing run also proves classification consults no catalog.
        let cases: &[(&str, &str, StatementClass)] = &[
            // -- plain reads --
            ("plain RETURN literal", "RETURN 1", StatementClass::Read),
            (
                "ordinary MATCH/WHERE/RETURN",
                "MATCH (a:Person) WHERE a.age >= 21 RETURN a",
                StatementClass::Read,
            ),
            (
                "read across a WITH boundary, no writes",
                "MATCH (a) WITH a WHERE a.age > 1 RETURN a",
                StatementClass::Read,
            ),
            // -- plain writes on the final part, one per write-clause kind --
            (
                "final-part CREATE",
                "CREATE (n:Person {name: 'Ada'})",
                StatementClass::Write,
            ),
            (
                "final-part SET property",
                "MATCH (a) SET a.x = 1",
                StatementClass::Write,
            ),
            (
                "final-part REMOVE property",
                "MATCH (a) REMOVE a.x",
                StatementClass::Write,
            ),
            (
                "final-part DELETE",
                "MATCH (a) DELETE a",
                StatementClass::Write,
            ),
            (
                "final-part DETACH DELETE",
                "MATCH (a) DETACH DELETE a",
                StatementClass::Write,
            ),
            // -- a write in a non-final segment before WITH, with a read-only final part: the whole
            //    query is still Write (this is the case a final-segment-only classifier would miss) --
            (
                "write before WITH, read-only final part",
                "MATCH (a) CREATE (a)-[:KNOWS]->(b) WITH a RETURN a",
                StatementClass::Write,
            ),
            // -- DDL, including unknown names to prove no catalog is consulted --
            (
                "CREATE INDEX",
                "CREATE INDEX ON :Person(age)",
                StatementClass::Ddl,
            ),
            (
                "DROP INDEX",
                "DROP INDEX ON :Person(age)",
                StatementClass::Ddl,
            ),
            (
                "CREATE INDEX on unknown label/prop",
                "CREATE INDEX ON :NoSuchLabel(no_such_prop)",
                StatementClass::Ddl,
            ),
            // -- EXPLAIN is always Read: it plans without executing (ADR-064) --
            (
                "EXPLAIN wrapping a read",
                "EXPLAIN MATCH (a) RETURN a",
                StatementClass::Read,
            ),
            (
                "EXPLAIN wrapping a CREATE write",
                "EXPLAIN CREATE (n:Person {name: 'Ada'})",
                StatementClass::Read,
            ),
            (
                "EXPLAIN wrapping a SET write",
                "EXPLAIN MATCH (a) SET a.x = 1",
                StatementClass::Read,
            ),
            (
                "EXPLAIN wrapping a write before WITH",
                "EXPLAIN MATCH (a) CREATE (a)-[:R]->(b) WITH a RETURN a",
                StatementClass::Read,
            ),
            (
                "EXPLAIN wrapping CREATE INDEX",
                "EXPLAIN CREATE INDEX ON :Person(age)",
                StatementClass::Read,
            ),
            (
                "EXPLAIN wrapping CREATE INDEX on unknown name",
                "EXPLAIN CREATE INDEX ON :Ghost(mystery)",
                StatementClass::Read,
            ),
            // -- PROFILE inherits the wrapped statement's class (executes, unlike EXPLAIN) --
            (
                "PROFILE wrapping a read",
                "PROFILE MATCH (a) RETURN a",
                StatementClass::Read,
            ),
            (
                "PROFILE wrapping a CREATE write",
                "PROFILE CREATE (n:Person {name: 'Ada'})",
                StatementClass::Write,
            ),
            (
                "PROFILE wrapping a SET write",
                "PROFILE MATCH (a) SET a.x = 1",
                StatementClass::Write,
            ),
            (
                "PROFILE wrapping a DETACH DELETE write",
                "PROFILE MATCH (a) DETACH DELETE a",
                StatementClass::Write,
            ),
            (
                "PROFILE wrapping a write before WITH",
                "PROFILE MATCH (a) CREATE (a)-[:R]->(b) WITH a RETURN a",
                StatementClass::Write,
            ),
            (
                "PROFILE wrapping CREATE INDEX",
                "PROFILE CREATE INDEX ON :Person(age)",
                StatementClass::Ddl,
            ),
            (
                "PROFILE wrapping DROP INDEX",
                "PROFILE DROP INDEX ON :Person(age)",
                StatementClass::Ddl,
            ),
            (
                "PROFILE wrapping CREATE INDEX on unknown name",
                "PROFILE CREATE INDEX ON :Unknown(prop)",
                StatementClass::Ddl,
            ),
        ];

        for (label, src, expected) in cases {
            // Parse exactly once, from source, with no database or fixture of any kind.
            let parsed = parse_statement(src).unwrap_or_else(|e| {
                panic!("case `{label}`: fixture `{src}` must parse, got {e:?}")
            });
            let got = parsed.class();
            assert_eq!(
                got, *expected,
                "case `{label}`: `{src}` classified as {got:?}, expected {expected:?}",
            );
        }
    }

    // ---- Slice 05b: preparation over one selected transaction view -----------------------------------

    /// The seed scan of a single-segment query plan: descend the plan's wrapper operators
    /// (`Projection`/`Selection`/…) to the pattern `Scan`, then its `child` links to the seed-scan leaf
    /// (`EmptyScan`/`IndexSeekScan`/`LabelScan`/…). Inspects the real returned physical plan — no
    /// test-local classifier.
    fn seed_scan_of(prepared: &PreparedStatement) -> &PhysicalOp {
        let plan = match &prepared.physical.statement {
            PhysicalStatement::Query(q) => {
                assert_eq!(q.segments.len(), 1, "fixture query has exactly one segment");
                &q.segments[0]
            }
            _ => panic!("fixture is a query, not DDL"),
        };
        seed_scan_in_plan(plan)
    }

    fn seed_scan_in_plan(plan: &PhysicalPlan) -> &PhysicalOp {
        match plan {
            PhysicalPlan::Scan(op) => seed_scan_in_op(op),
            PhysicalPlan::Selection { input, .. }
            | PhysicalPlan::Projection { input, .. }
            | PhysicalPlan::Aggregate { input, .. }
            | PhysicalPlan::OrderBy { input, .. }
            | PhysicalPlan::Skip { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Create { input, .. }
            | PhysicalPlan::SetProp { input, .. }
            | PhysicalPlan::Remove { input, .. }
            | PhysicalPlan::Delete { input, .. } => seed_scan_in_plan(input),
        }
    }

    fn seed_scan_in_op(op: &PhysicalOp) -> &PhysicalOp {
        match op {
            PhysicalOp::ResidualFilter { child, .. }
            | PhysicalOp::Expand { child, .. }
            | PhysicalOp::ExpandInto { child, .. }
            | PhysicalOp::VarLengthExpand { child, .. } => seed_scan_in_op(child),
            leaf => leaf,
        }
    }

    /// The 05b acceptance test: preparation binds and plans through exactly the one caller-selected
    /// transaction view, opens no hidden snapshot, and returns an owned plan that outlives the
    /// transaction. Deterministic (state/cap barriers only — no threads, sleeps, or counters).
    #[test]
    fn binding_and_planning_use_selected_transaction_view() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("selected-view").unwrap(),
        );
        // A single read-admission slot makes "no hidden snapshot" observable: any extra snapshot
        // preparation might open would be refused as Busy.
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(
                path,
                WriteLimits {
                    max_open_read_txns: 1,
                    ..WriteLimits::default()
                },
            )
        })
        .unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        // (1) Open one ReadTxn BEFORE the names/index exist; it saturates the single read slot.
        let old_read = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1, "the one read slot is now held");

        // (2) Open a WriteTxn and, WITHOUT committing, intern a distinct label + property key and
        // register a matching Online index generation. The old snapshot must see none of this; the
        // write own-view must see all of it (read-your-own-writes, ADR-065).
        let w = db.begin_write().unwrap();
        let sel_label = w.intern_label("SelectedLabel").unwrap();
        let sel_prop = w.intern_propkey("selected_prop").unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        w.set_index_definition(sel_label, sel_prop, index_id, generation)
            .unwrap();
        w.set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
        let enc = order_key::encode(&Value::Int(7)).unwrap();
        for n in 0..3u64 {
            w.prop_index_insert(index_id, generation, &enc, NodeId(n))
                .unwrap();
        }

        // (3) Parse the query OUTSIDE preparation (prepare_statement never parses).
        let parsed = parse_statement("MATCH (n:SelectedLabel {selected_prop: 7}) RETURN n")
            .expect("fixture must parse");

        // (4) Prepare the SAME parsed value against the old snapshot and against the write own-view.
        let old_prepared = prepare_statement(&parsed, old_read.snapshot().unwrap())
            .expect("prepare over the old read snapshot");
        let write_prepared = {
            let wv = w.local_read();
            prepare_statement(&parsed, &wv).expect("prepare over the uncommitted write view")
            // `wv` (a borrow of `w`) drops here; `write_prepared` owns its plan and keeps no borrow.
        };

        // (5) The old snapshot never saw the schema -> provably-empty EmptyScan. The write own-view saw
        // its own uncommitted interning + Online generation -> IndexSeekScan on the exact new ids.
        assert!(
            matches!(seed_scan_of(&old_prepared), PhysicalOp::EmptyScan { .. }),
            "old snapshot sees unknown schema; expected EmptyScan, got {:?}",
            seed_scan_of(&old_prepared),
        );
        match seed_scan_of(&write_prepared) {
            PhysicalOp::IndexSeekScan { key, seek, .. } => {
                assert_eq!(
                    key.label, sel_label,
                    "index seek must use the newly interned label id"
                );
                assert_eq!(
                    key.prop, sel_prop,
                    "index seek must use the newly interned property-key id"
                );
                assert!(
                    matches!(
                        seek,
                        SeekSource::Conjuncts(atoms)
                            if matches!(
                                atoms.as_slice(),
                                [SeekAtom::Eq(ValueSource::Literal(Value::Int(7)))]
                            )
                    ),
                    "seek source is the inline equality on 7, got {seek:?}"
                );
            }
            other => panic!(
            "write view should select IndexSeekScan for the uncommitted Online index, got {other:?}"
        ),
        }

        // (6) No hidden snapshot: preparation borrowed the caller's views only. The single read slot is
        // still exactly the one held `old_read`; a direct second read snapshot is refused (Busy).
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "preparation opened no hidden read snapshot"
        );
        assert!(
            matches!(db.begin_read(), Err(StorageError::Busy { .. })),
            "the read cap is saturated by the one held snapshot, so a second open must be Busy"
        );

        // (7) Roll back the write txn and drop the old read snapshot, then keep inspecting both prepared
        // outputs -- proving they own their plans/scopes and hold no view/transaction borrow.
        w.rollback();
        drop(old_read);
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "dropping the read handle frees the slot"
        );
        assert!(
            matches!(seed_scan_of(&old_prepared), PhysicalOp::EmptyScan { .. }),
            "the owned old-view plan is still EmptyScan after its transaction is gone"
        );
        assert!(
            matches!(
                seed_scan_of(&write_prepared),
                PhysicalOp::IndexSeekScan { .. }
            ),
            "the owned write-view plan is still IndexSeekScan after its transaction is gone"
        );
        assert_eq!(
            old_prepared.scopes.len(),
            1,
            "one owned scope per query segment"
        );
        // Compile-time proof the prepared output owns everything (no borrow, no `!Send` guard).
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<PreparedStatement>();

        // (8) Neither preparation committed or mutated anything: a fresh snapshot after rollback sees no
        // such label/prop (durably absent) and no such Online index, and the same query prepares back to
        // EmptyScan.
        let fresh = db.snapshot_read().unwrap();
        let fresh_catalog = RefCatalog::new(&fresh);
        assert!(
            fresh_catalog.label_id("SelectedLabel").unwrap().is_none(),
            "the rolled-back label must be durably absent"
        );
        assert!(
            fresh_catalog.propkey_id("selected_prop").unwrap().is_none(),
            "the rolled-back property key must be durably absent"
        );
        assert!(
            !PropIndex::new(&fresh).is_online(IndexKey {
                label: sel_label,
                prop: sel_prop,
            }),
            "the rolled-back Online index generation must be absent"
        );
        let after_rollback =
            prepare_statement(&parsed, &fresh).expect("prepare over fresh snapshot");
        assert!(
            matches!(seed_scan_of(&after_rollback), PhysicalOp::EmptyScan { .. }),
            "with the names rolled back, the same query prepares to EmptyScan again"
        );
        drop(fresh);

        drop(borrowed);
        owned.close().unwrap();
    }

    // ---- Slice 05c: parse-once, class-driven lane dispatch -------------------------------------------

    /// Test-local parse-counting wrapper. Slice 05c adds **no** production parse counter/hook/callback,
    /// so counting lives entirely here: increment, parse exactly once with the real `parse_statement`,
    /// then hand the owned AST to the production `dispatch_parsed_statement`. Because that dispatcher
    /// takes a `ParsedStatement` (never a source string), a downstream reparse is structurally
    /// impossible — this wrapper is the only place a parse can happen.
    fn counting_dispatch<'db>(
        count: &Cell<usize>,
        db: &'db Database,
        src: &str,
    ) -> Result<DispatchedStatement<'db>, DispatchError> {
        count.set(count.get() + 1);
        let parsed = parse_statement(src).map_err(DispatchError::Parse)?;
        dispatch_parsed_statement(db, parsed)
    }

    /// Extract the error from a dispatch result. `Result::unwrap_err` needs the `Ok` type to be `Debug`,
    /// but `DispatchedStatement` deliberately isn't (it owns live transaction handles), so match instead.
    fn expect_dispatch_err(r: Result<DispatchedStatement<'_>, DispatchError>) -> DispatchError {
        match r {
            Ok(_) => panic!("expected dispatch to fail, but it produced a routed statement"),
            Err(e) => e,
        }
    }

    #[test]
    fn statement_is_parsed_once_before_lane_dispatch() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parse-once").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let count = Cell::new(0);

        // Invariants that must hold across every successful dispatch: dispatch never commits or wakes.
        let base_seq = db.commit_seq().unwrap();
        let base_wakes = db.post_commit_wake_count();

        // ---- success matrix: source -> class-selected variant, each with exactly one parse ----------

        // Read class: plain read, EXPLAIN-wrapped write, EXPLAIN-wrapped DDL, PROFILE-wrapped read.
        // EXPLAIN/PROFILE routing is entirely `class()`-driven, so EXPLAIN never reaches a write/DDL lane.
        for src in [
            "RETURN 1",
            "EXPLAIN CREATE (n:Person {name: 'Ada'})",
            "EXPLAIN CREATE INDEX ON :Person(age)",
            "PROFILE MATCH (n) RETURN n",
        ] {
            let before = count.get();
            let d = counting_dispatch(&count, db, src)
                .unwrap_or_else(|e| panic!("`{src}` should dispatch, got {e:?}"));
            assert_eq!(count.get(), before + 1, "`{src}` parsed exactly once");
            assert!(
                matches!(d.lane(), StatementClass::Read),
                "`{src}` must route to Read"
            );
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "`{src}` Read retains exactly one registered read snapshot"
            );
            assert!(!db.write_txn_active(), "`{src}` Read holds no WriteTxn");
            drop(d);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "`{src}` dropping Read releases its snapshot"
            );
            assert_eq!(db.commit_seq().unwrap(), base_seq, "`{src}` never commits");
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "`{src}` never wakes the scheduler"
            );
        }

        // Write class: plain write, and PROFILE-wrapped write.
        for src in [
            "CREATE (n:Person {name: 'Ada'})",
            "PROFILE CREATE (n:Person)",
        ] {
            let before = count.get();
            let d = counting_dispatch(&count, db, src)
                .unwrap_or_else(|e| panic!("`{src}` should dispatch, got {e:?}"));
            assert_eq!(count.get(), before + 1, "`{src}` parsed exactly once");
            assert!(
                matches!(d.lane(), StatementClass::Write),
                "`{src}` must route to Write"
            );
            assert!(
                db.write_txn_active(),
                "`{src}` Write retains the acquired WriteTxn"
            );
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "`{src}` Write holds no read snapshot"
            );
            drop(d);
            assert!(
                !db.write_txn_active(),
                "`{src}` dropping an unexecuted Write aborts and releases the write permit"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "`{src}` dispatch never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "`{src}` dispatch never wakes the scheduler"
            );
        }

        // Ddl class: plain CREATE/DROP INDEX (unknown names), and PROFILE-wrapped DDL. Ddl holds neither
        // a read snapshot nor a WriteTxn on return, and prepares without interning/executing anything.
        for src in [
            "CREATE INDEX ON :Ghost(gx)",
            "DROP INDEX ON :Ghost(gx)",
            "PROFILE CREATE INDEX ON :Ghost(gx)",
        ] {
            let before = count.get();
            let d = counting_dispatch(&count, db, src)
                .unwrap_or_else(|e| panic!("`{src}` should dispatch, got {e:?}"));
            assert_eq!(count.get(), before + 1, "`{src}` parsed exactly once");
            assert!(
                matches!(d.lane(), StatementClass::Ddl),
                "`{src}` must route to Ddl"
            );
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "`{src}` Ddl retains no read snapshot (its temp snapshot was released)"
            );
            assert!(!db.write_txn_active(), "`{src}` Ddl holds no WriteTxn");
            drop(d);
            // Unknown DDL names remain durably absent: preparation never interned or executed.
            let view = db.snapshot_read().unwrap();
            assert!(
                RefCatalog::new(&view).label_id("Ghost").unwrap().is_none(),
                "`{src}` prepared but must not have interned :Ghost"
            );
            drop(view);
            assert_eq!(db.commit_seq().unwrap(), base_seq, "`{src}` never commits");
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "`{src}` never wakes the scheduler"
            );
        }

        // After every success + drop, both lanes acquire normally again.
        drop(db.begin_read().unwrap());
        drop(db.begin_write().unwrap());

        // ---- error matrix: each still exactly one parse, each cleans up its lane --------------------

        // Malformed source -> Parse, with no transaction acquired at all.
        {
            let before = count.get();
            let e = expect_dispatch_err(counting_dispatch(&count, db, "MATCH (a"));
            assert_eq!(
                count.get(),
                before + 1,
                "malformed source parsed exactly once"
            );
            assert!(
                matches!(&e, DispatchError::Parse(_)),
                "malformed source -> Parse, got {e:?}"
            );
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "a parse failure acquires no read snapshot"
            );
            assert!(
                !db.write_txn_active(),
                "a parse failure acquires no write transaction"
            );
        }

        // A read statement that fails binding -> Prepare(Bind); its read slot is released by RAII.
        {
            let before = count.get();
            let e = expect_dispatch_err(counting_dispatch(&count, db, "RETURN missing"));
            assert_eq!(count.get(), before + 1, "parsed exactly once");
            assert!(
                matches!(&e, DispatchError::Prepare(PrepareError::Bind(_))),
                "read bind failure -> Prepare(Bind), got {e:?}"
            );
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the read slot was released on bind failure"
            );
        }

        // A write statement that fails binding -> Prepare(Bind); the write permit is released, and
        // nothing was mutated/committed/woken.
        {
            let before = count.get();
            let e =
                expect_dispatch_err(counting_dispatch(&count, db, "MATCH (a) SET a.x = missing"));
            assert_eq!(count.get(), before + 1, "parsed exactly once");
            assert!(
                matches!(&e, DispatchError::Prepare(PrepareError::Bind(_))),
                "write bind failure -> Prepare(Bind), got {e:?}"
            );
            assert!(
                !db.write_txn_active(),
                "the write permit was released on bind failure"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a failed write dispatch never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a failed write dispatch never wakes the scheduler"
            );
            // The write lane is free again.
            drop(db.begin_write().unwrap());
        }

        drop(borrowed);
        owned.close().unwrap();

        // DDL preparation whose temporary read acquisition deterministically fails: hold the only allowed
        // read slot (max_open_read_txns = 1) so the DDL temp snapshot returns typed Busy. DDL has
        // no ordinary semantic bind failure, so this is the required failing DDL-preparation case.
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("ddl-busy").unwrap(),
            );
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create_with_limits(
                    path,
                    WriteLimits {
                        max_open_read_txns: 1,
                        ..WriteLimits::default()
                    },
                )
            })
            .unwrap();
            let borrowed = owned.borrow();
            let db2 = borrowed.handle();
            let count2 = Cell::new(0);

            // Baseline commit/wake state, recorded BEFORE the sole read slot is held (with the slot held,
            // commit_seq() -- which opens its own snapshot -- would itself be refused Busy).
            let base_seq2 = db2.commit_seq().unwrap();
            let base_wakes2 = db2.post_commit_wake_count();

            let held = db2.begin_read().unwrap();
            assert_eq!(db2.open_read_txn_count(), 1, "the one read slot is held");

            let e = expect_dispatch_err(counting_dispatch(
                &count2,
                db2,
                "CREATE INDEX ON :Ghost(gx)",
            ));
            assert_eq!(
                count2.get(),
                1,
                "the failing DDL acquisition still parsed exactly once"
            );
            assert!(
                matches!(&e, DispatchError::Storage(StorageError::Busy { .. })),
                "DDL temp read acquisition is refused with Busy, got {e:?}"
            );
            assert!(!db2.write_txn_active(), "DDL never opened a WriteTxn");
            assert_eq!(
                db2.open_read_txn_count(),
                1,
                "still just the one held snapshot; the refused temp acquisition left no slot"
            );

            // Release the held reader so the slot (and self-snapshotting reads below) are available again.
            drop(held);

            // The refused DDL preparation mutated nothing: no commit, no scheduler wake ...
            assert_eq!(
                db2.commit_seq().unwrap(),
                base_seq2,
                "a Busy-refused DDL preparation never commits"
            );
            assert_eq!(
                db2.post_commit_wake_count(),
                base_wakes2,
                "a Busy-refused DDL preparation never wakes the scheduler"
            );
            // ... and neither the label nor the property key it named was durably interned.
            {
                let view = db2.snapshot_read().unwrap();
                let cat = RefCatalog::new(&view);
                assert!(
                    cat.label_id("Ghost").unwrap().is_none(),
                    "the refused DDL must not have interned label :Ghost"
                );
                assert!(
                    cat.propkey_id("gx").unwrap().is_none(),
                    "the refused DDL must not have interned property key gx"
                );
            }

            // Retry now that the slot is free: it prepares and routes to Ddl, with exactly one further
            // parse (local count 1 -> 2).
            let ok = counting_dispatch(&count2, db2, "CREATE INDEX ON :Ghost(gx)")
                .expect("DDL prepares once the read slot is free");
            assert!(matches!(ok.lane(), StatementClass::Ddl));
            assert_eq!(
                count2.get(),
                2,
                "the successful retry parsed exactly once more (1 -> 2)"
            );

            // Dropping the (unexecuted) successful Ddl still leaves commit/wake state and the durable
            // dictionary untouched -- preparation routes only, it never executes the CREATE INDEX.
            drop(ok);
            assert_eq!(
                db2.commit_seq().unwrap(),
                base_seq2,
                "a prepared-but-unexecuted DDL never commits"
            );
            assert_eq!(
                db2.post_commit_wake_count(),
                base_wakes2,
                "a prepared-but-unexecuted DDL never wakes the scheduler"
            );
            {
                let view = db2.snapshot_read().unwrap();
                let cat = RefCatalog::new(&view);
                assert!(
                    cat.label_id("Ghost").unwrap().is_none(),
                    "preparing DDL must not have interned label :Ghost"
                );
                assert!(
                    cat.propkey_id("gx").unwrap().is_none(),
                    "preparing DDL must not have interned property key gx"
                );
            }

            drop(borrowed);
            owned.close().unwrap();
        }
    }

    // ---- Slice 05d: core-owned public outcome + plan model, pure query conversions ------------------

    /// Compile-time proof that a type is fully owned and thread-safe (no borrow, guard, or `!Send` field).
    fn assert_send_static<T: Send + 'static>() {}

    /// Exhaustive four-arm inspection of a `StatementOutcome`, destructuring every field by name with no
    /// wildcard — so adding a variant or renaming a field breaks this proof.
    fn outcome_tag(o: &StatementOutcome) -> &'static str {
        match o {
            StatementOutcome::Rows { columns, rows } => {
                let _ = (columns, rows);
                "rows"
            }
            StatementOutcome::Plan { plan } => {
                let _ = plan;
                "plan"
            }
            StatementOutcome::Write { columns, rows } => {
                let _ = (columns, rows);
                "write"
            }
            StatementOutcome::Ddl {
                job_id,
                index_id,
                generation,
                state,
            } => {
                let _ = (job_id, index_id, generation, state);
                "ddl"
            }
        }
    }

    /// Exhaustive six-arm match on the core lifecycle enum with no wildcard — a future state addition
    /// must break this until consciously handled.
    fn job_state_tag(s: IndexJobState) -> &'static str {
        match s {
            IndexJobState::Building => "building",
            IndexJobState::Online => "online",
            IndexJobState::Failed => "failed",
            IndexJobState::Cancelled => "cancelled",
            IndexJobState::Dropping => "dropping",
            IndexJobState::Removed => "removed",
        }
    }

    #[test]
    fn statement_outcome_variants_have_stable_fields() {
        // ---- compile-time ownership: every public model is Send + 'static (owned, no borrow) --------
        assert_send_static::<StatementOutcome>();
        assert_send_static::<PublicPlanDocument>();
        assert_send_static::<PublicPlanNode>();
        assert_send_static::<PublicPlanArg>();
        assert_send_static::<PublicPlanProfile>();
        assert_send_static::<IndexJobState>();

        // ---- construct + destructure all four StatementOutcome variants (non-empty, real cells) -----
        let rows_outcome = StatementOutcome::Rows {
            columns: vec!["x".to_string()],
            rows: vec![vec![ResultCell::Value(Value::Int(1))]],
        };
        let plan_outcome = StatementOutcome::Plan {
            plan: PublicPlanDocument {
                segments: vec![PublicPlanNode {
                    id: 0,
                    name: "Root".to_string(),
                    args: vec![],
                    children: vec![],
                    profile: None,
                }],
            },
        };
        let write_outcome = StatementOutcome::Write {
            columns: vec!["y".to_string()],
            rows: vec![vec![ResultCell::Value(Value::Int(2))]],
        };
        let ddl_outcome = StatementOutcome::Ddl {
            job_id: 11,
            index_id: 22,
            generation: 33,
            state: IndexJobState::Online,
        };
        assert_eq!(outcome_tag(&rows_outcome), "rows");
        assert_eq!(outcome_tag(&plan_outcome), "plan");
        assert_eq!(outcome_tag(&write_outcome), "write");
        assert_eq!(outcome_tag(&ddl_outcome), "ddl");

        // Every IndexJobState is reachable through the exhaustive helper.
        for s in [
            IndexJobState::Building,
            IndexJobState::Online,
            IndexJobState::Failed,
            IndexJobState::Cancelled,
            IndexJobState::Dropping,
            IndexJobState::Removed,
        ] {
            assert!(!job_state_tag(s).is_empty());
        }

        // ---- construct + destructure plan nodes: EXPLAIN (profile None) and PROFILE (profile Some) ---
        let explain_node = PublicPlanNode {
            id: 42,
            name: "Explained".to_string(),
            args: vec![
                PublicPlanArg {
                    name: "lo".to_string(),
                    value: "1".to_string(),
                },
                PublicPlanArg {
                    name: "hi".to_string(),
                    value: "9".to_string(),
                },
            ],
            children: vec![PublicPlanNode {
                id: 43,
                name: "Kid".to_string(),
                args: vec![],
                children: vec![],
                profile: None,
            }],
            profile: None,
        };
        let PublicPlanNode {
            id,
            name,
            args,
            children,
            profile,
        } = &explain_node;
        assert_eq!(*id, 42);
        assert_eq!(name, "Explained");
        assert_eq!(args.len(), 2, "args are ordered and preserved");
        assert_eq!(args[0].name, "lo");
        assert_eq!(args[0].value, "1");
        assert_eq!(args[1].name, "hi");
        assert_eq!(children.len(), 1, "at least one child");
        assert_eq!(children[0].id, 43);
        assert!(profile.is_none(), "EXPLAIN node has no profile");

        let profile_node = PublicPlanNode {
            id: 100,
            name: "Profiled".to_string(),
            args: vec![PublicPlanArg {
                name: "k".to_string(),
                value: "v".to_string(),
            }],
            children: vec![],
            profile: Some(PublicPlanProfile {
                rows: 7,
                work: 3,
                time_coarse: Duration::from_millis(5),
            }),
        };
        match &profile_node.profile {
            Some(PublicPlanProfile {
                rows,
                work,
                time_coarse,
            }) => {
                assert_eq!(*rows, 7);
                assert_eq!(*work, 3);
                assert_eq!(*time_coarse, Duration::from_millis(5));
            }
            None => panic!("PROFILE node must carry Some metrics"),
        }

        // ---- real conversion 1: ResultSet -> Rows and -> Write (explicit, order-preserving) ----------
        let make_result_set = || ResultSet {
            columns: vec!["a".to_string(), "b".to_string()],
            rows: vec![
                vec![
                    ResultCell::Value(Value::Int(1)),
                    ResultCell::List(vec![ResultCell::Value(Value::Int(10))]),
                ],
                vec![
                    ResultCell::Value(Value::Int(2)),
                    ResultCell::List(vec![ResultCell::Value(Value::Int(20))]),
                ],
            ],
        };
        for (outcome, tag) in [
            (result_set_into_rows_outcome(make_result_set()), "rows"),
            (result_set_into_write_outcome(make_result_set()), "write"),
        ] {
            assert_eq!(outcome_tag(&outcome), tag);
            let (columns, rows) = match outcome {
                StatementOutcome::Rows { columns, rows }
                | StatementOutcome::Write { columns, rows } => (columns, rows),
                _ => panic!("tabular conversion must yield Rows/Write"),
            };
            assert_eq!(columns, vec!["a".to_string(), "b".to_string()]);
            assert_eq!(rows.len(), 2);
            assert!(matches!(rows[0][0], ResultCell::Value(Value::Int(1))));
            assert!(
                matches!(&rows[0][1], ResultCell::List(l) if matches!(l[0], ResultCell::Value(Value::Int(10)))),
                "nested ResultCell rows are preserved"
            );
            assert!(matches!(rows[1][0], ResultCell::Value(Value::Int(2))));
            assert!(
                matches!(&rows[1][1], ResultCell::List(l) if matches!(l[0], ResultCell::Value(Value::Int(20)))),
                "row order is preserved"
            );
        }

        // ---- real conversion 2: PlanDocument -> PublicPlanDocument (EXPLAIN, profile None) -----------
        let plan_doc = PlanDocument {
            modifier: Some(StatementModifier::Explain), // dropped by conversion; no core field for it
            segments: vec![
                PlanNode {
                    id: 0,
                    name: "Seg0".to_string(),
                    args: vec![
                        ("k1".to_string(), "v1".to_string()),
                        ("k2".to_string(), "v2".to_string()),
                    ],
                    children: vec![PlanNode {
                        id: 1,
                        name: "Child".to_string(),
                        args: vec![],
                        children: vec![],
                    }],
                },
                PlanNode {
                    id: 2,
                    name: "Seg1".to_string(),
                    args: vec![],
                    children: vec![],
                },
            ],
        };
        let public_plan = PublicPlanDocument::from(plan_doc);
        assert_eq!(
            public_plan.segments.len(),
            2,
            "segment order/count preserved"
        );
        let seg0 = &public_plan.segments[0];
        assert_eq!(seg0.id, 0u64);
        assert_eq!(seg0.name, "Seg0");
        assert_eq!(
            seg0.args,
            vec![
                PublicPlanArg {
                    name: "k1".to_string(),
                    value: "v1".to_string()
                },
                PublicPlanArg {
                    name: "k2".to_string(),
                    value: "v2".to_string()
                },
            ],
            "args stay ordered and become named public structs"
        );
        assert!(seg0.profile.is_none(), "EXPLAIN nodes are unprofiled");
        assert_eq!(seg0.children.len(), 1);
        assert_eq!(seg0.children[0].id, 1u64);
        assert_eq!(seg0.children[0].name, "Child");
        assert!(seg0.children[0].profile.is_none());
        assert_eq!(public_plan.segments[1].id, 2u64);
        assert_eq!(public_plan.segments[1].name, "Seg1");

        // ---- real conversion 3: ProfiledPlanDocument -> PublicPlanDocument (every node Some) ---------
        let profiled_doc = ProfiledPlanDocument {
            modifier: Some(StatementModifier::Profile),
            segments: vec![ProfiledNode {
                id: 0,
                name: "P0".to_string(),
                args: vec![("a".to_string(), "b".to_string())],
                rows: 5,
                work: 12,
                time_coarse: Duration::from_micros(250),
                children: vec![ProfiledNode {
                    id: 1,
                    name: "ZeroNode".to_string(),
                    args: vec![],
                    rows: 0,
                    work: 0,
                    time_coarse: Duration::ZERO,
                    children: vec![],
                }],
            }],
        };
        let public_profiled = PublicPlanDocument::from(profiled_doc);
        let root = &public_profiled.segments[0];
        let root_p = root
            .profile
            .as_ref()
            .expect("every profiled node carries Some metrics");
        assert_eq!(root_p.rows, 5);
        assert_eq!(root_p.work, 12);
        assert_eq!(root_p.time_coarse, Duration::from_micros(250));
        let zero = &root.children[0];
        let zero_p = zero
            .profile
            .as_ref()
            .expect("an all-zero node is still Some, not None");
        assert_eq!(zero_p.rows, 0);
        assert_eq!(zero_p.work, 0);
        assert_eq!(zero_p.time_coarse, Duration::ZERO);

        // ---- real conversion 4: every storage JobStatus -> Ddl outcome + core IndexJobState ----------
        for (status, expected_state) in [
            (JobStatus::Building, IndexJobState::Building),
            (JobStatus::Online, IndexJobState::Online),
            (JobStatus::Failed, IndexJobState::Failed),
            (JobStatus::Cancelled, IndexJobState::Cancelled),
            (JobStatus::Dropping, IndexJobState::Dropping),
            (JobStatus::Removed, IndexJobState::Removed),
        ] {
            // Give the non-public JobRecord fields representative values (an error string, a progress
            // watermark, a kind, a label/prop) so the conversion demonstrably ignores them and needs no
            // follow-up read.
            let ddl = DdlOutcome {
                job_id: IndexJobId(7),
                job: JobRecord {
                    kind: JobKind::Create,
                    index_id: IndexId(3),
                    generation: Generation(2),
                    label: LabelId(5),
                    prop: PropKeyId(6),
                    status,
                    error: Some("raw error to be sanitized in 05e".to_string()),
                    progress: Some(42),
                },
            };
            let outcome = StatementOutcome::from(ddl);
            match outcome {
                StatementOutcome::Ddl {
                    job_id,
                    index_id,
                    generation,
                    state,
                } => {
                    assert_eq!(job_id, 7);
                    assert_eq!(index_id, 3);
                    assert_eq!(generation, 2);
                    assert_eq!(state, expected_state);
                    assert_eq!(job_state_tag(state), job_state_tag(expected_state));
                }
                _ => panic!("a DdlOutcome must convert to StatementOutcome::Ddl"),
            }
        }
    }

    // ---- Slice 05e3g: the canonical exhaustive/stable ErrorCode acceptance gate -----------------------
    //
    // Test-only closeout of Slice 05e/05e3: this is the single gate that samples every
    // already-accepted owner-local `code()` mapping (core/storage/topology/index/traverse/query),
    // proves nested Prepare/Dispatch/Exec delegation without flattening, and drives one real default
    // `execute_logged` failure through the public production seams to prove the query-log path never
    // leaks a secret. It does not duplicate every variant test already accepted in `phase5_error.rs`.

    /// Independent, no-wildcard tagging of every `ErrorCode` variant -- exhaustive by construction, so
    /// a future variant addition breaks this match until consciously updated.
    fn error_code_tag(code: ErrorCode) -> &'static str {
        match code {
            ErrorCode::SyntaxError => "SyntaxError",
            ErrorCode::UnsupportedStatement => "UnsupportedStatement",
            ErrorCode::UnsupportedVersion => "UnsupportedVersion",
            ErrorCode::ResourceLimit => "ResourceLimit",
            ErrorCode::UndefinedVariable => "UndefinedVariable",
            ErrorCode::UnknownFunction => "UnknownFunction",
            ErrorCode::InvalidQuery => "InvalidQuery",
            ErrorCode::UnknownParameter => "UnknownParameter",
            ErrorCode::InvalidArgument => "InvalidArgument",
            ErrorCode::TypeError => "TypeError",
            ErrorCode::DdlRequiresAutoCommit => "DdlRequiresAutoCommit",
            ErrorCode::RequestTooLarge => "RequestTooLarge",
            ErrorCode::WriteTooLarge => "WriteTooLarge",
            ErrorCode::ArithmeticOverflow => "ArithmeticOverflow",
            ErrorCode::CapacityError => "CapacityError",
            ErrorCode::Cancelled => "Cancelled",
            ErrorCode::DeadlineExceeded => "DeadlineExceeded",
            ErrorCode::Busy => "Busy",
            ErrorCode::DatabaseBusy => "DatabaseBusy",
            ErrorCode::SchedulerAlreadyRunning => "SchedulerAlreadyRunning",
            ErrorCode::SchedulerPanicked => "SchedulerPanicked",
            ErrorCode::AlreadyServing => "AlreadyServing",
            ErrorCode::InvalidConfiguration => "InvalidConfiguration",
            ErrorCode::UnsupportedFile => "UnsupportedFile",
            ErrorCode::MigrationRequired => "MigrationRequired",
            ErrorCode::IoError => "IoError",
            ErrorCode::CodecError => "CodecError",
            ErrorCode::Corruption => "Corruption",
            ErrorCode::NodeNotFound => "NodeNotFound",
            ErrorCode::EdgeNotFound => "EdgeNotFound",
            ErrorCode::MissingEndpoint => "MissingEndpoint",
            ErrorCode::NodeHasEdges => "NodeHasEdges",
            ErrorCode::IndexEncodingError => "IndexEncodingError",
            ErrorCode::IndexAlreadyExists => "IndexAlreadyExists",
            ErrorCode::IndexNotFound => "IndexNotFound",
            ErrorCode::IndexJobNotFound => "IndexJobNotFound",
            ErrorCode::InternalError => "InternalError",
            ErrorCode::ResponseBufferOverflow => "ResponseBufferOverflow",
            ErrorCode::SchedulerStopped => "SchedulerStopped",
        }
    }

    /// Positive-then-negative redaction teeth: `raw` must contain `marker` (else the proof has no
    /// teeth), then `public` must not.
    fn assert_redacted(raw: &str, public: &str, marker: &str, context: &str) {
        assert!(
            raw.contains(marker),
            "{context}: raw Display must contain marker `{marker}` (else this test has no teeth), \
         got `{raw}`"
        );
        assert!(
            !public.contains(marker),
            "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
        );
    }

    // ---- A minimal capturing tracing::Subscriber, local to this file (Part C only) --------------------

    /// One captured `tracing` event: its metadata target plus every emitted field's rendered value.
    #[derive(Clone, Debug, Default)]
    struct CapturedQueryLogEvent {
        target: String,
        fields: BTreeMap<String, String>,
    }

    struct QueryLogFieldVisitor<'a>(&'a mut BTreeMap<String, String>);

    impl Visit for QueryLogFieldVisitor<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_i64(&mut self, field: &Field, value: i64) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_bool(&mut self, field: &Field, value: bool) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    #[derive(Clone, Default)]
    struct QueryLogCaptureSubscriber {
        events: Arc<Mutex<Vec<CapturedQueryLogEvent>>>,
    }

    impl Subscriber for QueryLogCaptureSubscriber {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _span: &Id, _values: &Record<'_>) {}
        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut QueryLogFieldVisitor(&mut fields));
            self.events.lock().unwrap().push(CapturedQueryLogEvent {
                target: event.metadata().target().to_string(),
                fields,
            });
        }
        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    /// Run `f` under a fresh, test-local `tracing::Subscriber` (`tracing::subscriber::with_default`,
    /// never a process-global one) and return every event it captured.
    fn capture_query_log_events(f: impl FnOnce()) -> Vec<CapturedQueryLogEvent> {
        let sub = QueryLogCaptureSubscriber::default();
        let events = sub.events.clone();
        tracing::subscriber::with_default(sub, f);
        let captured = events.lock().unwrap().clone();
        captured
    }

    /// The proof that every `ErrorCode` variant is covered and stable (Slice 05e). Not run under
    /// Miri: Part C opens a real temporary `Database` and drives a real `tracing` subscriber. The seven
    /// pure owner/delegation proofs in `phase5_error.rs` remain the Miri-compatible gates.
    #[test]
    fn error_code_variants_are_exhaustive_and_stable() {
        // ================================================================================================
        // Part A: exhaustive 39-code proof.
        // ================================================================================================
        let all_codes: [ErrorCode; 39] = [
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
        ];
        assert_eq!(
            all_codes.len(),
            39,
            "the taxonomy must have exactly 39 codes"
        );

        let tags: HashSet<&'static str> = all_codes.iter().map(|c| error_code_tag(*c)).collect();
        assert_eq!(
        tags.len(),
        39,
        "all 39 tags must be pairwise unique -- a duplicate/missing entry would collapse this set"
    );

        for code in all_codes {
            assert!(
                !code.public_message().is_empty(),
                "{code:?}: public_message() must be non-empty"
            );
        }

        // ================================================================================================
        // Part B: every error-owning family and nested delegation. Every expected code below is a
        // literal, never derived from another `code()` call, `Display`, `Debug`, or payload text.
        // ================================================================================================

        // ---- ResourceLimit: non-default owner/requested/in_use/cap -> ResourceLimit ------------------
        const RES_OWNER: MemoryOwner = MemoryOwner::WriteWaiter;
        const RES_REQUESTED: usize = 734_829;
        const RES_IN_USE: usize = 182_736;
        const RES_CAP: usize = 918_273;
        let resource_limit = ResourceLimit {
            owner: RES_OWNER,
            requested: RES_REQUESTED,
            in_use: RES_IN_USE,
            cap: RES_CAP,
        };
        assert_eq!(resource_limit.code(), ErrorCode::ResourceLimit);
        let ResourceLimit {
            owner,
            requested,
            in_use,
            cap,
        } = &resource_limit;
        assert_eq!(*owner, RES_OWNER);
        assert_eq!(*requested, RES_REQUESTED);
        assert_eq!(*in_use, RES_IN_USE);
        assert_eq!(*cap, RES_CAP);
        {
            let raw = resource_limit.to_string();
            let public = resource_limit.code().public_message();
            for marker in [
                RES_REQUESTED.to_string(),
                RES_IN_USE.to_string(),
                RES_CAP.to_string(),
            ] {
                assert_redacted(&raw, public, &marker, "ResourceLimit");
            }
        }

        // ---- CoreError::ArithmeticOverflow -> ArithmeticOverflow --------------------------------------
        let core_err = CoreError::ArithmeticOverflow;
        assert_eq!(core_err.code(), ErrorCode::ArithmeticOverflow);
        match &core_err {
            CoreError::ArithmeticOverflow => {}
            other => panic!("expected CoreError::ArithmeticOverflow, got {other:?}"),
        }

        // ---- StorageError::Busy { secret reason } -> Busy ---------------------------------------------
        const SECRET_STORAGE: &str = "SECRET-05e3g-storage-busy-4f1a";
        let storage_err = StorageError::Busy {
            reason: SECRET_STORAGE.to_string(),
        };
        assert_eq!(storage_err.code(), ErrorCode::Busy);
        match &storage_err {
            StorageError::Busy { reason } => assert_eq!(reason, SECRET_STORAGE),
            other => panic!("expected StorageError::Busy, got {other:?}"),
        }
        assert_redacted(
            &storage_err.to_string(),
            storage_err.code().public_message(),
            SECRET_STORAGE,
            "StorageError::Busy",
        );

        // ---- OrderKeyError::NotIndexable(secret kind) -> IndexEncodingError --------------------------
        const SECRET_ORDERKEY: &str = "SECRET-05e3g-orderkey-kind-9b3e";
        let orderkey_err = order_key::OrderKeyError::NotIndexable(SECRET_ORDERKEY);
        assert_eq!(orderkey_err.code(), ErrorCode::IndexEncodingError);
        match &orderkey_err {
            order_key::OrderKeyError::NotIndexable(kind) => assert_eq!(*kind, SECRET_ORDERKEY),
            other => panic!("expected OrderKeyError::NotIndexable, got {other:?}"),
        }
        assert_redacted(
            &orderkey_err.to_string(),
            orderkey_err.code().public_message(),
            SECRET_ORDERKEY,
            "OrderKeyError::NotIndexable",
        );

        // ---- SchedulerJoinError (unit value) -> SchedulerPanicked -------------------------------------
        let scheduler_err = SchedulerJoinError;
        assert_eq!(scheduler_err.code(), ErrorCode::SchedulerPanicked);

        // ---- TopologyError::MissingNode(distinct NodeId) -> NodeNotFound -----------------------------
        const TOPO_NODE_ID: NodeId = NodeId(864_213_579);
        let topology_err = TopologyError::MissingNode(TOPO_NODE_ID);
        assert_eq!(topology_err.code(), ErrorCode::NodeNotFound);
        match &topology_err {
            TopologyError::MissingNode(id) => assert_eq!(*id, TOPO_NODE_ID),
            other => panic!("expected TopologyError::MissingNode, got {other:?}"),
        }
        let topo_marker = TOPO_NODE_ID.0.to_string();
        assert_redacted(
            &topology_err.to_string(),
            topology_err.code().public_message(),
            &topo_marker,
            "TopologyError::MissingNode",
        );

        // ---- IndexError::Encoding(secret text) -> IndexEncodingError ----------------------------------
        const SECRET_INDEX: &str = "SECRET-05e3g-index-encoding-2d77";
        let index_err = IndexError::Encoding(SECRET_INDEX.to_string());
        assert_eq!(index_err.code(), ErrorCode::IndexEncodingError);
        match &index_err {
            IndexError::Encoding(text) => assert_eq!(text, SECRET_INDEX),
            other => panic!("expected IndexError::Encoding, got {other:?}"),
        }
        assert_redacted(
            &index_err.to_string(),
            index_err.code().public_message(),
            SECRET_INDEX,
            "IndexError::Encoding",
        );

        // ---- TraverseError::WriteTooLarge(secret text) -> WriteTooLarge ------------------------------
        const SECRET_TRAVERSE: &str = "SECRET-05e3g-traverse-write-too-large-8a02";
        let traverse_err = TraverseError::WriteTooLarge(SECRET_TRAVERSE.to_string());
        assert_eq!(traverse_err.code(), ErrorCode::WriteTooLarge);
        match &traverse_err {
            TraverseError::WriteTooLarge(text) => assert_eq!(text, SECRET_TRAVERSE),
            other => panic!("expected TraverseError::WriteTooLarge, got {other:?}"),
        }
        assert_redacted(
            &traverse_err.to_string(),
            traverse_err.code().public_message(),
            SECRET_TRAVERSE,
            "TraverseError::WriteTooLarge",
        );

        // ---- LexError::InvalidNumber { span, secret reason } -> SyntaxError --------------------------
        const LEX_SPAN: Span = Span::new(9001, 9008);
        const SECRET_LEX: &str = "SECRET-05e3g-lex-invalid-number-7c1d";
        let lex_err = LexError::InvalidNumber {
            span: LEX_SPAN,
            reason: SECRET_LEX.to_string(),
        };
        assert_eq!(lex_err.code(), ErrorCode::SyntaxError);
        match &lex_err {
            LexError::InvalidNumber { span, reason } => {
                assert_eq!(*span, LEX_SPAN);
                assert_eq!(reason, SECRET_LEX);
            }
            other => panic!("expected LexError::InvalidNumber, got {other:?}"),
        }
        assert_redacted(
            &lex_err.to_string(),
            lex_err.code().public_message(),
            SECRET_LEX,
            "LexError::InvalidNumber",
        );

        // ---- ParseError::UnsupportedClause { keyword, distinct span } -> UnsupportedStatement --------
        const PARSE_KEYWORD: &str = "MERGE";
        const PARSE_SPAN: Span = Span::new(9011, 9017);
        let parse_err = ParseError::UnsupportedClause {
            keyword: PARSE_KEYWORD,
            span: PARSE_SPAN,
        };
        assert_eq!(parse_err.code(), ErrorCode::UnsupportedStatement);
        match &parse_err {
            ParseError::UnsupportedClause { keyword, span } => {
                assert_eq!(*keyword, PARSE_KEYWORD);
                assert_eq!(*span, PARSE_SPAN);
            }
            other => panic!("expected ParseError::UnsupportedClause, got {other:?}"),
        }
        assert_redacted(
            &parse_err.to_string(),
            parse_err.code().public_message(),
            PARSE_KEYWORD,
            "ParseError::UnsupportedClause",
        );

        // ---- BindError::UndefinedVariable { secret name, span } -> UndefinedVariable -----------------
        const BIND_SPAN: Span = Span::new(9021, 9027);
        const SECRET_BIND: &str = "SECRET-05e3g-bind-undefined-variable-1a2b";
        let bind_err = BindError::UndefinedVariable {
            name: SECRET_BIND.to_string(),
            span: BIND_SPAN,
        };
        assert_eq!(bind_err.code(), ErrorCode::UndefinedVariable);
        match &bind_err {
            BindError::UndefinedVariable { name, span } => {
                assert_eq!(name, SECRET_BIND);
                assert_eq!(*span, BIND_SPAN);
            }
            other => panic!("expected BindError::UndefinedVariable, got {other:?}"),
        }
        assert_redacted(
            &bind_err.to_string(),
            bind_err.code().public_message(),
            SECRET_BIND,
            "BindError::UndefinedVariable",
        );

        // ---- PrepareError::Bind(Storage(Corrupt(secret))) -> Corruption (nested, complete path) ------
        const SECRET_PREPARE_NESTED: &str = "SECRET-05e3g-nested-prepare-corrupt-3c4d";
        let prepare_err = PrepareError::Bind(BindError::Storage(StorageError::Corrupt(
            SECRET_PREPARE_NESTED.to_string(),
        )));
        assert_eq!(prepare_err.code(), ErrorCode::Corruption);
        match &prepare_err {
            PrepareError::Bind(BindError::Storage(StorageError::Corrupt(payload))) => {
                assert_eq!(payload, SECRET_PREPARE_NESTED);
            }
            other => panic!(
            "expected PrepareError::Bind(BindError::Storage(StorageError::Corrupt)), got {other:?}"
        ),
        }
        assert_redacted(
            &prepare_err.to_string(),
            prepare_err.code().public_message(),
            SECRET_PREPARE_NESTED,
            "PrepareError::Bind(Storage(Corrupt))",
        );

        // ---- DispatchError::Prepare(Bind(UnknownFunction { secret name, span })) -> UnknownFunction --
        const DISPATCH_SPAN: Span = Span::new(9031, 9039);
        const SECRET_DISPATCH_NESTED: &str = "SECRET-05e3g-nested-dispatch-unknown-function-5e6f";
        let dispatch_err = DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction {
            name: SECRET_DISPATCH_NESTED.to_string(),
            span: DISPATCH_SPAN,
        }));
        assert_eq!(dispatch_err.code(), ErrorCode::UnknownFunction);
        match &dispatch_err {
            DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction {
                name,
                span,
            })) => {
                assert_eq!(name, SECRET_DISPATCH_NESTED);
                assert_eq!(*span, DISPATCH_SPAN);
            }
            other => panic!(
                "expected DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction)), \
             got {other:?}"
            ),
        }
        assert_redacted(
            &dispatch_err.to_string(),
            dispatch_err.code().public_message(),
            SECRET_DISPATCH_NESTED,
            "DispatchError::Prepare(Bind(UnknownFunction))",
        );

        // ---- ExecError::Traverse(Topology(Storage(Busy { unique secret }))) -> Busy (deepest path) ---
        const SECRET_EXEC_NESTED: &str = "SECRET-05e3g-nested-exec-busy-7a8b";
        let exec_err = ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(
            StorageError::Busy {
                reason: SECRET_EXEC_NESTED.to_string(),
            },
        )));
        assert_eq!(exec_err.code(), ErrorCode::Busy);
        match &exec_err {
            ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(
                StorageError::Busy { reason },
            ))) => {
                assert_eq!(reason, SECRET_EXEC_NESTED);
            }
            other => panic!(
                "expected ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(\
             StorageError::Busy))), got {other:?}"
            ),
        }
        assert_redacted(
            &exec_err.to_string(),
            exec_err.code().public_message(),
            SECRET_EXEC_NESTED,
            "ExecError::Traverse(Topology(Storage(Busy)))",
        );

        // ================================================================================================
        // Part C: a real default logged failure, using production seams only.
        // ================================================================================================
        const SECRET_LOGGED: &str = "SECRET-05e3g-logged-invalid-skip-9c1d";

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("canonical-error-acceptance").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        // (1) parse once.
        let parsed = parse_statement("RETURN 1 SKIP $n").expect("fixture must parse");

        let mut params: HashMap<String, Value> = HashMap::new();
        params.insert("n".to_string(), Value::Str(SECRET_LOGGED.to_string()));

        // (2)/(3)/(4)/(5): one real selected read product backs BOTH preparation and execution -- prepare
        // first (its borrow ends when it returns an owned PreparedStatement), then move the SAME view
        // into the topology and borrow it straight back out for the catalog, so execution reads the
        // one live snapshot preparation itself just read through. Scoped so the read product, topology,
        // catalog, and every other snapshot holder leave scope -- and release their leases -- before
        // `db` is dropped below.
        let (err, captured) = {
            let view = db.snapshot_read().unwrap();
            let prepared = prepare_statement(&parsed, &view).expect("fixture must prepare");
            let topo = StoreProductTopology::new(view);
            let catalog = RefCatalog::new(topo.read());

            // The real public execute_logged, default Caps, a bounded MemoryGovernor.
            let governor = MemoryGovernor::new(1 << 20);
            let mut outcome: Option<Result<ResultSet, ExecError>> = None;
            // Capture with the test-local subscriber only -- never a process-global one.
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_logged(
                    "RETURN 1 SKIP $n",
                    &prepared.physical,
                    &prepared.scopes,
                    &topo,
                    &catalog,
                    &params,
                    db.database_id(),
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let err = match outcome.expect("execute_logged must have run exactly once") {
                Ok(rs) => panic!("expected InvalidSkipLimit, got a successful ResultSet: {rs:?}"),
                Err(e) => e,
            };
            (err, captured)
            // `view`, `prepared`, `topo`, `catalog`, and `governor` all go out of scope here, before
            // `db` is dropped below.
        };

        // ---- Required assertion 1/2/3: the typed payload, raw leak teeth, and literal code ----------
        match &err {
            ExecError::InvalidSkipLimit(Value::Str(value)) => {
                assert_eq!(
                    value, SECRET_LOGGED,
                    "the returned error must carry the exact secret parameter value"
                );
            }
            other => panic!("expected ExecError::InvalidSkipLimit(Value::Str), got {other:?}"),
        }
        let raw_err = err.to_string();
        assert!(
        raw_err.contains(SECRET_LOGGED),
        "the raw returned error's Display must contain the secret (else this test has no teeth), \
         got `{raw_err}`"
    );
        assert_eq!(
            err.code(),
            ErrorCode::InvalidArgument,
            "InvalidSkipLimit must classify as the literal InvalidArgument"
        );
        let public_err = err.code().public_message();
        assert!(
            !public_err.contains(SECRET_LOGGED),
            "public_message() must not leak the secret, got `{public_err}`"
        );

        // ---- Required assertion 4/5/6/7: exactly one grax_query::querylog event, the fixed
        // error-kind label, disabled debug opt-ins, and no field leaking the secret ----------------
        let querylog_events: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            querylog_events.len(),
            1,
            "expected exactly one grax_query::querylog event, got {querylog_events:?}"
        );
        let event = querylog_events[0];
        assert_eq!(
            event.fields.get("status").map(String::as_str),
            Some("error")
        );
        assert_eq!(
            event.fields.get("error_kind").map(String::as_str),
            Some("invalid_skip_limit"),
            "a fixed static label, never the error's own Display text: {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_statement").map(String::as_str),
            Some("None"),
            "raw_statement must remain disabled by default: {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_params").map(String::as_str),
            Some("None"),
            "raw_params must remain disabled by default: {event:?}"
        );
        assert!(
            event.fields.get("param_names").unwrap().contains('n'),
            "the safe parameter name `n` may appear: {event:?}"
        );
        for field in [
            "normalized_statement",
            "param_names",
            "plan_hash",
            "duration_us",
            "status",
            "error_kind",
            "raw_statement",
            "raw_params",
        ] {
            assert!(
                event.fields.contains_key(field),
                "expected field `{field}` in the captured event, got {event:?}"
            );
        }
        // Scan EVERY captured event (not just the single grax_query::querylog one) -- each event's
        // target and every one of its field values must exclude the secret.
        for captured_event in &captured {
            assert!(
                !captured_event.target.contains(SECRET_LOGGED),
                "event with target {:?} leaked the secret in its target",
                captured_event.target
            );
            for (field, value) in &captured_event.fields {
                assert!(
                    !value.contains(SECRET_LOGGED),
                    "event with target {:?}: field {field:?} leaked the secret: {value:?}",
                    captured_event.target
                );
            }
        }

        // (8) drop the database borrow after its snapshot holders have already left scope above.
        drop(borrowed);
        owned.close().unwrap();

        // ================================================================================================
        // Final aggregate (Part A requirement): none of the Part B/C secrets/markers appears in ANY of
        // the 35 public messages.
        // ================================================================================================
        let secrets: [&str; 12] = [
            SECRET_STORAGE,
            SECRET_ORDERKEY,
            topo_marker.as_str(),
            SECRET_INDEX,
            SECRET_TRAVERSE,
            SECRET_LEX,
            PARSE_KEYWORD,
            SECRET_BIND,
            SECRET_PREPARE_NESTED,
            SECRET_DISPATCH_NESTED,
            SECRET_EXEC_NESTED,
            SECRET_LOGGED,
        ];
        for code in all_codes {
            let msg = code.public_message();
            for secret in secrets {
                assert!(
                    !msg.contains(secret),
                    "{code:?}: public_message() `{msg}` must not contain secret/marker `{secret}`"
                );
            }
        }
    }

    // ---- Slice 05f1: the core-owned sanitized StatementFailure data contract --------------------------

    /// Phase 5 Slice 05f1 gate: `grax_core::StatementFailure` is the smallest fully owned,
    /// transport-neutral public failure shape -- a stable `ErrorCode` plus, only for ADR-064's partial
    /// `PROFILE` failure, an already-collected owned plan. This is a pure owned-data contract test: no
    /// database, transaction, subscriber, global counter, sleep, or thread, so it is Miri-suitable.
    #[test]
    fn statement_failure_is_owned_sanitized_and_preserves_partial_profile() {
        // Requirement 1: owned and thread-safe, using the existing compile-time helper.
        assert_send_static::<StatementFailure>();

        // Requirement 2/3: an ordinary failure built with a non-default literal code has no plan, and
        // its public_message() is exactly that code's own static message (non-empty).
        const ORDINARY_CODE: ErrorCode = ErrorCode::UnsupportedStatement;
        let ordinary_failure = StatementFailure::new(ORDINARY_CODE);
        assert_eq!(
            ordinary_failure.public_message(),
            ORDINARY_CODE.public_message(),
            "public_message() must delegate directly to the code's own static message"
        );
        assert!(!ordinary_failure.public_message().is_empty());

        // Requirement 4: a partial failure carries a non-empty, nested PublicPlanDocument -- at least
        // one node, ordered arguments, a child, and profile: Some(PublicPlanProfile {..}).
        const PARTIAL_CODE: ErrorCode = ErrorCode::WriteTooLarge;
        let partial_plan = PublicPlanDocument {
            segments: vec![PublicPlanNode {
                id: 7,
                name: "PartialRoot".to_string(),
                args: vec![
                    PublicPlanArg {
                        name: "lo".to_string(),
                        value: "1".to_string(),
                    },
                    PublicPlanArg {
                        name: "hi".to_string(),
                        value: "9".to_string(),
                    },
                ],
                children: vec![PublicPlanNode {
                    id: 8,
                    name: "PartialChild".to_string(),
                    args: vec![],
                    children: vec![],
                    profile: Some(PublicPlanProfile {
                        rows: 3,
                        work: 11,
                        time_coarse: Duration::from_millis(2),
                    }),
                }],
                profile: Some(PublicPlanProfile {
                    rows: 5,
                    work: 21,
                    time_coarse: Duration::from_millis(7),
                }),
            }],
        };
        let partial_failure = StatementFailure::with_partial_plan(PARTIAL_CODE, partial_plan);

        // Requirement 7: exhaustive, no-`..` destructure of both shapes by field name.
        let StatementFailure { code, partial_plan } = &ordinary_failure;
        assert_eq!(*code, ORDINARY_CODE);
        assert!(
            partial_plan.is_none(),
            "an ordinary failure must carry no partial plan"
        );

        let StatementFailure { code, partial_plan } = &partial_failure;
        assert_eq!(*code, PARTIAL_CODE);
        match partial_plan {
            Some(plan) => {
                assert_eq!(plan.segments.len(), 1, "at least one segment/node");
                let root = &plan.segments[0];
                assert_eq!(root.id, 7);
                assert_eq!(root.name, "PartialRoot");
                assert_eq!(root.args.len(), 2, "args are ordered and preserved");
                assert_eq!(root.args[0].name, "lo");
                assert_eq!(root.args[0].value, "1");
                assert_eq!(root.args[1].name, "hi");
                assert_eq!(root.args[1].value, "9");
                assert_eq!(root.children.len(), 1, "at least one child");
                let root_profile = root
                    .profile
                    .as_ref()
                    .expect("the partial root node must carry Some(profile)");
                assert_eq!(root_profile.rows, 5);
                assert_eq!(root_profile.work, 21);
                assert_eq!(root_profile.time_coarse, Duration::from_millis(7));
                let child = &root.children[0];
                assert_eq!(child.id, 8);
                assert_eq!(child.name, "PartialChild");
                let child_profile = child
                    .profile
                    .as_ref()
                    .expect("the partial child node must carry Some(profile)");
                assert_eq!(child_profile.rows, 3);
                assert_eq!(child_profile.work, 11);
                assert_eq!(child_profile.time_coarse, Duration::from_millis(2));
            }
            None => panic!("a partial-profile failure must carry Some(plan)"),
        }

        // Requirement 5: Clone/PartialEq/Hash honesty -- exercised, not merely compiled.
        assert_eq!(
            ordinary_failure,
            ordinary_failure.clone(),
            "cloning an ordinary failure must compare equal"
        );
        assert_eq!(
            partial_failure,
            partial_failure.clone(),
            "cloning a partial failure must compare equal"
        );
        assert_ne!(
            ordinary_failure, partial_failure,
            "the two distinct shapes must not compare equal"
        );
        let mut failures: HashSet<StatementFailure> = HashSet::new();
        failures.insert(ordinary_failure.clone());
        failures.insert(partial_failure.clone());
        assert_eq!(
            failures.len(),
            2,
            "two distinct failures must hash/compare as two distinct set entries"
        );
        failures.insert(ordinary_failure.clone());
        assert_eq!(
            failures.len(),
            2,
            "re-inserting an equal clone must not grow the set"
        );

        // Requirement 6: redaction has positive teeth without StatementFailure ever holding a raw
        // field. Construct a real typed raw error carrying a unique secret, prove its own raw Display
        // contains the secret, then prove the corresponding StatementFailure -- built from the literal
        // code, never from the raw error's payload -- leaks it nowhere (public_message() nor Debug).
        const SECRET_RAW: &str = "SECRET-05f1-unknown-parameter-6a1e";
        const REDACTION_CODE: ErrorCode = ErrorCode::UnknownParameter;
        let raw_err = ExecError::UnknownParameter(SECRET_RAW.to_string());
        assert_eq!(raw_err.code(), REDACTION_CODE);
        let raw_display = raw_err.to_string();
        assert!(
            raw_display.contains(SECRET_RAW),
            "the raw typed error's Display must contain the secret (else this test has no teeth), \
         got `{raw_display}`"
        );
        let redacted_failure = StatementFailure::new(REDACTION_CODE);
        assert!(
            !redacted_failure.public_message().contains(SECRET_RAW),
            "public_message() must not leak the secret"
        );
        let failure_debug = format!("{redacted_failure:?}");
        assert!(
            !failure_debug.contains(SECRET_RAW),
            "Debug of the failure must not leak the secret, got `{failure_debug}`"
        );
    }

    // ---- Slice 05f3: outcome-producing dispatched execution -------------------------------------------

    /// Every node in `doc`, recursively across every segment and every descendant, must carry
    /// `profile.is_some() == profiled` -- proves an EXPLAIN document is uniformly unprofiled and a
    /// PROFILE document is uniformly profiled all the way down, not just at a root/sampled node.
    fn assert_plan_profile_state(doc: &PublicPlanDocument, profiled: bool) {
        fn walk(node: &PublicPlanNode, profiled: bool) {
            assert_eq!(
                node.profile.is_some(),
                profiled,
                "node `{}` profile state mismatch (expected profiled={profiled}), got {:?}",
                node.name,
                node.profile
            );
            for child in &node.children {
                walk(child, profiled);
            }
        }
        assert!(
            !doc.segments.is_empty(),
            "a rendered plan document always has at least one segment"
        );
        for seg in &doc.segments {
            walk(seg, profiled);
        }
    }

    fn plan_of(outcome: StatementOutcome) -> PublicPlanDocument {
        match outcome {
            StatementOutcome::Plan { plan } => plan,
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }
    }

    /// The 05f3 acceptance test: real production
    /// `dispatch_statement` output driven through the new production `execute_dispatched_statement`
    /// populates every `StatementOutcome` success shape, through the exact selected transaction/view,
    /// with exactly one sanitized query-log event per rendered/executed statement and no leaked
    /// read/write owner.
    #[test]
    fn dispatched_execution_populates_success_outcomes() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("dispatched-success").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        // One durable Person node the read/EXPLAIN-read/PROFILE-read fixtures scan. Its name is also the
        // positive-redaction marker for those cases: it is a literal embedded directly in the raw
        // source, so the default query log must never let it leak (ADR-038).
        let seed_marker = "Seed05f3Ada";
        {
            let w = db.begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            let name_key = w.intern_propkey("name").unwrap();
            w.commit().unwrap();
            db.create_node(
                vec![person],
                [(name_key, Value::Str(seed_marker.to_string()))]
                    .into_iter()
                    .collect(),
            )
            .unwrap();
        }

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();

        // Parse -> real production `dispatch_statement` -> the new production
        // `execute_dispatched_statement`, captured under the test-local querylog subscriber
        // (`tracing::subscriber::with_default`, never a process-global one).
        let run = |src: &str| -> (
            Result<StatementOutcome, StatementFailure>,
            Vec<CapturedQueryLogEvent>,
        ) {
            let dispatched = dispatch_statement(db, src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            (
                outcome.expect("execute_dispatched_statement must have run exactly once"),
                captured,
            )
        };

        // Exactly one `grax_query::querylog` event, and no captured event's target/field leaks `marker`
        // -- a literal actually present in that scenario's own raw source, so this has real teeth.
        let assert_one_clean_log_event = |captured: &[CapturedQueryLogEvent], marker: &str| {
            let matching: Vec<&CapturedQueryLogEvent> = captured
                .iter()
                .filter(|e| e.target == "grax_query::querylog")
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "expected exactly one grax_query::querylog event, got {matching:?}"
            );
            for event in captured {
                assert!(
                    !event.target.contains(marker),
                    "event target leaked marker `{marker}`: {event:?}"
                );
                for (field, value) in &event.fields {
                    assert!(
                        !value.contains(marker),
                        "field `{field}` leaked marker `{marker}`: {value:?}"
                    );
                }
            }
        };

        // Same event-count check with no redaction-marker teeth, for a scenario whose raw source has no
        // literal value at all to leak (`CREATE INDEX ON :Label(prop)` names a label/property, never a
        // literal -- ADR-038 redacts literal values, not schema identifiers).
        let assert_one_log_event = |captured: &[CapturedQueryLogEvent]| {
            let matching: Vec<&CapturedQueryLogEvent> = captured
                .iter()
                .filter(|e| e.target == "grax_query::querylog")
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "expected exactly one grax_query::querylog event, got {matching:?}"
            );
        };

        let assert_clean_after = || {
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "no retained read snapshot after a returned success"
            );
            assert!(
                !db.write_txn_active(),
                "no retained write permit after a returned success"
            );
        };

        // ---- StatementOutcome::Rows: a plain read ----------------------------------------------------
        {
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let src = format!("MATCH (n:Person {{name: '{seed_marker}'}}) RETURN n.name");
            let (outcome, captured) = run(&src);
            match outcome.unwrap_or_else(|e| panic!("plain read must succeed, got {e:?}")) {
                StatementOutcome::Rows { columns, rows } => {
                    assert_eq!(columns, vec!["n.name".to_string()]);
                    assert_eq!(rows.len(), 1, "exactly the one seeded node matches");
                    assert!(
                        matches!(&rows[0][0], ResultCell::Value(Value::Str(s)) if s == seed_marker),
                        "expected the seeded node's own name, got {:?}",
                        rows[0]
                    );
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            assert_clean_after();
            assert_one_clean_log_event(&captured, seed_marker);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a plain read never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a plain read never wakes the scheduler"
            );
        }

        // ---- StatementOutcome::Write: a plain write, durably mutating exactly once ---------------------
        {
            let write_marker = "Marker05f3PlainWrite";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("CREATE (n:Person {{name: '{write_marker}'}})");
            let (outcome, captured) = run(&src);
            assert!(
                matches!(
                    outcome.unwrap_or_else(|e| panic!("plain write must succeed, got {e:?}")),
                    StatementOutcome::Write { .. }
                ),
                "plain write must return StatementOutcome::Write"
            );
            assert_clean_after();
            assert_one_clean_log_event(&captured, write_marker);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq + 1,
                "a plain write commits exactly once"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes + 1,
                "a plain write durably creates exactly the one node"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a plain write never wakes the scheduler (only DDL does)"
            );
        }

        // ---- StatementOutcome::Ddl: plain CREATE INDEX, commits + wakes exactly once -------------------
        {
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let (outcome, captured) = run("CREATE INDEX ON :Person(name)");
            match outcome.unwrap_or_else(|e| panic!("plain DDL must succeed, got {e:?}")) {
                StatementOutcome::Ddl {
                    job_id: _,
                    index_id: _,
                    generation: _,
                    state,
                } => {
                    assert_eq!(
                        state,
                        IndexJobState::Building,
                        "a freshly registered CREATE INDEX starts Building"
                    );
                }
                other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
            }
            assert_clean_after();
            assert_one_log_event(&captured);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq + 1,
                "DDL registration commits exactly once"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes + 1,
                "DDL registration wakes the scheduler exactly once"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "DDL registration never touches graph data"
            );
        }

        // ---- StatementOutcome::Plan (unprofiled): EXPLAIN over a read, a write, and DDL -----------------
        {
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("EXPLAIN MATCH (n:Person {{name: '{seed_marker}'}}) RETURN n.name");
            let (outcome, captured) = run(&src);
            let plan =
                plan_of(outcome.unwrap_or_else(|e| panic!("EXPLAIN read must succeed, got {e:?}")));
            assert_plan_profile_state(&plan, false);
            assert_clean_after();
            assert_one_clean_log_event(&captured, seed_marker);
            assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "EXPLAIN never wakes the scheduler"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "EXPLAIN never mutates graph data"
            );
        }
        {
            let explain_write_label = "ExplainGhostLabel05f3";
            let explain_write_prop = "explainghostprop05f3";
            let explain_write_marker = "ExplainWriteMarker05f3";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!(
            "EXPLAIN CREATE (n:{explain_write_label} {{{explain_write_prop}: '{explain_write_marker}'}})"
        );
            let (outcome, captured) = run(&src);
            let plan = plan_of(
                outcome.unwrap_or_else(|e| panic!("EXPLAIN write must succeed, got {e:?}")),
            );
            assert_plan_profile_state(&plan, false);
            assert_clean_after();
            assert_one_clean_log_event(&captured, explain_write_marker);
            assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "EXPLAIN never wakes the scheduler"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "EXPLAIN never mutates graph data, even for a CREATE it wraps"
            );
            let fresh = db.snapshot_read().unwrap();
            let cat = RefCatalog::new(&fresh);
            assert!(
                cat.label_id(explain_write_label).unwrap().is_none(),
                "EXPLAIN must never intern the label it renders"
            );
            assert!(
                cat.propkey_id(explain_write_prop).unwrap().is_none(),
                "EXPLAIN must never intern the property key it renders"
            );
        }
        {
            let explain_ddl_label = "ExplainDdlGhost05f3";
            let explain_ddl_prop = "explainddlprop05f3";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("EXPLAIN CREATE INDEX ON :{explain_ddl_label}({explain_ddl_prop})");
            let (outcome, captured) = run(&src);
            let plan =
                plan_of(outcome.unwrap_or_else(|e| panic!("EXPLAIN DDL must succeed, got {e:?}")));
            assert_plan_profile_state(&plan, false);
            assert_clean_after();
            assert_one_log_event(&captured);
            assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "EXPLAIN never wakes the scheduler, even for the DDL it wraps"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "EXPLAIN never mutates graph data"
            );
            let fresh = db.snapshot_read().unwrap();
            let cat = RefCatalog::new(&fresh);
            assert!(
                cat.label_id(explain_ddl_label).unwrap().is_none(),
                "EXPLAIN CREATE INDEX must never intern its label"
            );
            assert!(
                cat.propkey_id(explain_ddl_prop).unwrap().is_none(),
                "EXPLAIN CREATE INDEX must never intern its property key"
            );
        }

        // ---- StatementOutcome::Plan (profiled): PROFILE read, PROFILE write -----------------------------
        {
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let src = format!("PROFILE MATCH (n:Person {{name: '{seed_marker}'}}) RETURN n.name");
            let (outcome, captured) = run(&src);
            let plan =
                plan_of(outcome.unwrap_or_else(|e| panic!("PROFILE read must succeed, got {e:?}")));
            assert_plan_profile_state(&plan, true);
            assert_clean_after();
            assert_one_clean_log_event(&captured, seed_marker);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "PROFILE of a read never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "PROFILE of a read never wakes the scheduler"
            );
        }
        {
            let profile_write_marker = "Marker05f3ProfileWrite";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("PROFILE CREATE (n:Person {{name: '{profile_write_marker}'}})");
            let (outcome, captured) = run(&src);
            let plan = plan_of(
                outcome.unwrap_or_else(|e| panic!("PROFILE write must succeed, got {e:?}")),
            );
            assert_plan_profile_state(&plan, true);
            assert_clean_after();
            assert_one_clean_log_event(&captured, profile_write_marker);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq + 1,
                "PROFILE write commits exactly once"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes + 1,
                "PROFILE write's mutation happens exactly once (no double-run)"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a write never wakes the scheduler"
            );
        }

        drop(borrowed);
        owned.close().unwrap();
    }

    // ---- Slice 05f3 review correction: closing the identified proof gaps -----------------------------

    /// Review correction proof gap: dispatch admits its read snapshot at prepare time (`ReadTxn`,
    /// counted against `max_open_read_txns`); the adapter must consume that *exact* already-admitted
    /// snapshot at execute time (`ReadTxn::into_view`, 05f2) rather than re-opening a fresh
    /// `Database::read_view`/`begin_read`. This proves the distinction with real, distinguishable data:
    /// commit new data on the live `Database` *after* dispatch but *before* execution, and prove the
    /// stale dispatched value still sees only what was visible when it was admitted -- one snapshot,
    /// held only across that window, then fully released.
    #[test]
    fn dispatched_read_executes_against_the_originally_admitted_snapshot() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("retained-snapshot-interleave").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let person = {
            let w = db.begin_write().unwrap();
            let p = w.intern_label("Interleave05f3").unwrap();
            w.commit().unwrap();
            p
        };
        let tag_key = {
            let w = db.begin_write().unwrap();
            let k = w.intern_propkey("tag").unwrap();
            w.commit().unwrap();
            k
        };
        let original_marker = "InterleaveOriginal05f3";
        db.create_node(
            vec![person],
            [(tag_key, Value::Str(original_marker.to_string()))]
                .into_iter()
                .collect(),
        )
        .unwrap();

        let src = "MATCH (n:Interleave05f3) RETURN n.tag";
        let dispatched = dispatch_statement(db, src)
            .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "the dispatched Read retains exactly its one admitted snapshot before execution"
        );
        let admitted_seq = db.commit_seq().unwrap();

        // Commit distinguishable data on the live `Database` after dispatch admitted its snapshot but
        // before the dispatched value is executed.
        let interleaved_marker = "InterleaveAfterDispatch05f3";
        db.create_node(
            vec![person],
            [(tag_key, Value::Str(interleaved_marker.to_string()))]
                .into_iter()
                .collect(),
        )
        .unwrap();
        assert!(
            db.commit_seq().unwrap() > admitted_seq,
            "the interleaved commit must actually advance commit_seq (else this test has no teeth)"
        );

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let outcome = execute_dispatched_statement(
            src,
            dispatched,
            &params,
            &governor,
            Caps::default(),
            QueryLogCtx::default(),
        );

        match outcome
            .unwrap_or_else(|e| panic!("the stale dispatched read must still succeed, got {e:?}"))
        {
            StatementOutcome::Rows { columns, rows } => {
                assert_eq!(columns, vec!["n.tag".to_string()]);
                assert_eq!(
                    rows.len(),
                    1,
                    "must see exactly the one node visible at the originally admitted snapshot, \
                 got {rows:?}"
                );
                assert!(
                    matches!(&rows[0][0], ResultCell::Value(Value::Str(s)) if s == original_marker),
                    "expected only the pre-dispatch node (never the interleaved commit), got {:?}",
                    rows[0]
                );
            }
            other => panic!("expected StatementOutcome::Rows, got {other:?}"),
        }
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "the admitted snapshot was released after execution -- one snapshot, then cleanup"
        );

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Review correction proof gap: `PROFILE`-wrapped `CREATE INDEX` is real, reachable public dispatch
    /// (`PROFILE` inherits its wrapped statement's `Ddl` class, per
    /// `profile_inherits_wrapped_statement_class`) -- the accepted `profile_on_ddl_is_failed` contract
    /// (ADR-064) must hold through the *dispatched* path too: no mutation, no commit/wake, exactly one
    /// sanitized log event, and no leaked read/write owner.
    #[test]
    fn dispatched_profile_ddl_is_failed_without_mutation_or_leak() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("dispatched-profile-ddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let label = "GhostProfileDdl05f3";
        let prop = "ghostprofileprop05f3";
        let src = format!("PROFILE CREATE INDEX ON :{label}({prop})");

        let base_seq = db.commit_seq().unwrap();
        let base_wakes = db.post_commit_wake_count();

        let dispatched = dispatch_statement(db, &src)
            .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
        assert!(
            matches!(dispatched.lane(), StatementClass::Ddl),
            "PROFILE CREATE INDEX must dispatch to the Ddl lane"
        );

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let mut outcome = None;
        let captured = capture_query_log_events(|| {
            outcome = Some(execute_dispatched_statement(
                &src,
                dispatched,
                &params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            ));
        });

        let failure = match outcome.expect("the adapter must run exactly once") {
            Ok(o) => panic!("PROFILE CREATE INDEX must fail (profile_on_ddl_is_failed), got {o:?}"),
            Err(f) => f,
        };
        assert_eq!(
            failure.code,
            ErrorCode::UnsupportedStatement,
            "PROFILE-wrapped DDL reports the stable non-DDL-entrypoint code"
        );
        assert!(
            failure.partial_plan.is_none(),
            "a DDL profile failure has no plan to report, got {:?}",
            failure.partial_plan
        );

        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );

        assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "no commit on a DDL profile failure"
        );
        assert_eq!(
            db.post_commit_wake_count(),
            base_wakes,
            "no scheduler wake on a DDL profile failure"
        );
        assert_eq!(db.open_read_txn_count(), 0, "no leaked read snapshot");
        assert!(!db.write_txn_active(), "no leaked write permit");

        let view = db.snapshot_read().unwrap();
        let cat = RefCatalog::new(&view);
        assert!(
            cat.label_id(label).unwrap().is_none(),
            "must not intern the label it named"
        );
        assert!(
            cat.propkey_id(prop).unwrap().is_none(),
            "must not intern the property key it named"
        );
        drop(view);

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Every node in `nodes`, recursively, checked for at least one node with `profile.rows > 0`.
    fn any_public_node_has_rows(nodes: &[PublicPlanNode]) -> bool {
        nodes.iter().any(|n| {
            let has_rows = matches!(&n.profile, Some(p) if p.rows > 0);
            has_rows || any_public_node_has_rows(&n.children)
        })
    }

    /// Review correction proof gap: ADR-064's "a run that trips the resource contract yields a partial
    /// profile + the error" must hold through the *dispatched* path too -- a `max_rows` breach
    /// mid-drive still hands back the real, already-collected annotated plan (rows/work accumulated
    /// before the cap tripped) inside `StatementFailure::partial_plan`, never a discarded/empty one,
    /// with the dispatched read's retained snapshot fully released and exactly one sanitized log event.
    #[test]
    fn dispatched_profile_read_on_a_resource_cap_breach_preserves_the_partial_profile() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("dispatched-profile-cap-breach").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let (person, knows) = {
            let w = db.begin_write().unwrap();
            let p = w.intern_label("CapBreach05f3").unwrap();
            let k = w.intern_reltype("KNOWS05F3").unwrap();
            w.commit().unwrap();
            (p, k)
        };
        let a = db.create_node(vec![person], BTreeMap::new()).unwrap();
        for _ in 0..5 {
            let leaf = db.create_node(vec![person], BTreeMap::new()).unwrap();
            db.create_edge(a, leaf, knows, BTreeMap::new()).unwrap();
        }

        let src = "PROFILE MATCH (a:CapBreach05f3)-[:KNOWS05F3]->(b:CapBreach05f3) RETURN b";
        let dispatched = dispatch_statement(db, src)
            .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let caps = Caps {
            max_rows: 2,
            ..Caps::default()
        };

        let mut outcome = None;
        let captured = capture_query_log_events(|| {
            outcome = Some(execute_dispatched_statement(
                src,
                dispatched,
                &params,
                &governor,
                caps,
                QueryLogCtx::default(),
            ));
        });

        let failure = match outcome.expect("the adapter must run exactly once") {
            Ok(o) => panic!("expected a resource-cap failure, got {o:?}"),
            Err(f) => f,
        };
        assert_eq!(
            failure.code,
            ErrorCode::ResourceLimit,
            "a max_rows breach classifies as ResourceLimit"
        );
        let plan = failure.partial_plan.clone().unwrap_or_else(|| {
            panic!("a cap-breached PROFILE must preserve its partial plan, got {failure:?}")
        });
        assert!(
        any_public_node_has_rows(&plan.segments),
        "the partial profile must show at least one node with rows already produced, got {plan:?}"
    );

        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );

        assert_eq!(
            db.open_read_txn_count(),
            0,
            "the retained read snapshot was released on a cap-breach failure"
        );
        assert!(
            !db.write_txn_active(),
            "no write permit was ever opened for a read PROFILE"
        );

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Exactly one `grax_query::querylog` event, and no captured event's target/field leaks `secret` --
    /// shared by both cases of `dispatched_execution_default_logging_excludes_parameter_values`.
    fn assert_no_leaked_secret(captured: &[CapturedQueryLogEvent], secret: &str) {
        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );
        for event in captured {
            assert!(
                !event.target.contains(secret),
                "event target leaked secret `{secret}`: {event:?}"
            );
            for (field, value) in &event.fields {
                assert!(
                    !value.contains(secret),
                    "field `{field}` leaked secret `{secret}`: {value:?}"
                );
            }
        }
    }

    /// Review correction proof gap: the existing 05f3 canonical test never bound a real parameter
    /// (`params` stayed empty throughout) -- so default redaction of a *bound parameter value* flowing
    /// through the dispatched path (as opposed to a literal embedded in source text) was unproven.
    /// Binds a non-empty, unique secret through `$secret` in both a read (`WHERE`) and a write
    /// (`CREATE` property) and scans every captured event's target and every field for it.
    #[test]
    fn dispatched_execution_default_logging_excludes_parameter_values() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("dispatched-param-secret").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();

        let secret_read = "SECRET05f3ParamRead-e6f1a9";
        let secret_write = "SECRET05f3ParamWrite-b2c7d4";

        let (seed_label, tag_key) = {
            let w = db.begin_write().unwrap();
            let l = w.intern_label("ParamSecretSeed05f3").unwrap();
            let k = w.intern_propkey("tag").unwrap();
            w.commit().unwrap();
            (l, k)
        };
        db.create_node(
            vec![seed_label],
            [(tag_key, Value::Str(secret_read.to_string()))]
                .into_iter()
                .collect(),
        )
        .unwrap();

        let governor = MemoryGovernor::new(1 << 20);

        // ---- Read: a WHERE clause bound to a real, non-empty secret parameter ----------------------
        {
            let src = "MATCH (n:ParamSecretSeed05f3) WHERE n.tag = $secret RETURN n.tag";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("secret".to_string(), Value::Str(secret_read.to_string()));

            let dispatched = dispatch_statement(db, src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            match outcome
                .expect("the adapter must run exactly once")
                .unwrap_or_else(|e| panic!("the parameterized read must succeed, got {e:?}"))
            {
                StatementOutcome::Rows { rows, .. } => {
                    assert_eq!(
                        rows.len(),
                        1,
                        "the bound parameter must still correctly match the seeded row"
                    );
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            assert_no_leaked_secret(&captured, secret_read);
        }

        // ---- Write: a CREATE property bound to a real, non-empty secret parameter ------------------
        {
            let src = "CREATE (n:ParamSecretWrite05f3 {tag: $secret})";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("secret".to_string(), Value::Str(secret_write.to_string()));

            let dispatched = dispatch_statement(db, src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            assert!(
                matches!(
                    outcome.expect("the adapter must run exactly once"),
                    Ok(StatementOutcome::Write { .. })
                ),
                "the parameterized write must succeed"
            );
            assert_no_leaked_secret(&captured, secret_write);
        }

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Review correction proof gap (P1): `execute_dispatched_statement` no longer accepts a second,
    /// independently suppliable `&Database` -- the exact backend a statement was dispatched against
    /// travels with the opaque `DispatchedStatement` value itself, so there is no argument through which
    /// one database's DDL or entity lineage could be stamped onto another's records. This proves the
    /// resulting isolation with two live, independent databases: dispatch a `CREATE ... RETURN` and a
    /// `CREATE INDEX` against each (interleaving the DDL dispatch -- both are dispatched, i.e. prepared,
    /// before either executes -- and then executing in swapped order, to stress that nothing conflates
    /// the two pending dispatched values while both are live), and shows every returned entity/job/index
    /// identity resolves correctly against its *own* database's durable catalog/dictionary -- and never
    /// leaks into the other's -- both immediately and after both databases are dropped and reopened from
    /// disk.
    #[test]
    fn dispatched_execution_binds_each_statement_to_its_own_database() {
        let authority_a = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("two-db-isolation-a").unwrap(),
        );
        let authority_b = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("two-db-isolation-b").unwrap(),
        );
        let owned_a =
            OwnedTemporaryDatabase::create(&authority_a, |path| Database::create(path)).unwrap();
        let owned_b =
            OwnedTemporaryDatabase::create(&authority_b, |path| Database::create(path)).unwrap();
        let borrowed_a = owned_a.borrow();
        let borrowed_b = owned_b.borrow();
        let db_a = borrowed_a.handle();
        let db_b = borrowed_b.handle();
        assert_ne!(
            db_a.database_id(),
            db_b.database_id(),
            "two freshly created databases must have distinct lineage ids"
        );

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();

        // ---- entity lineage: CREATE ... RETURN against each database independently -----------------
        let create_and_get_node = |db: &Database, src: &str| {
            let dispatched = dispatch_statement(db, src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let outcome = execute_dispatched_statement(
                src,
                dispatched,
                &params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            )
            .unwrap_or_else(|e| panic!("`{src}` must succeed, got {e:?}"));
            match outcome {
                StatementOutcome::Write { rows, .. } => match &rows[0][0] {
                    ResultCell::Node(n) => n.clone(),
                    other => panic!("expected ResultCell::Node, got {other:?}"),
                },
                other => panic!("expected StatementOutcome::Write, got {other:?}"),
            }
        };

        let node_a =
            create_and_get_node(db_a, "CREATE (n:EntityA05f3 {tag: 'MarkerA05f3'}) RETURN n");
        let node_b =
            create_and_get_node(db_b, "CREATE (n:EntityB05f3 {tag: 'MarkerB05f3'}) RETURN n");
        assert_eq!(
            node_a.db,
            db_a.database_id(),
            "the node created on db_a must carry db_a's lineage"
        );
        assert_eq!(
            node_b.db,
            db_b.database_id(),
            "the node created on db_b must carry db_b's lineage"
        );
        assert_ne!(
            node_a.db, node_b.db,
            "the two entities must never share lineage"
        );

        // ---- two-database DDL: both dispatched (prepared) before either executes --------------------
        let dispatched_ddl_a =
            dispatch_statement(db_a, "CREATE INDEX ON :EntityA05f3(tag)").unwrap();
        let dispatched_ddl_b =
            dispatch_statement(db_b, "CREATE INDEX ON :EntityB05f3(tag)").unwrap();

        // Execute in swapped order (b before a).
        let (job_id_b, index_id_b, generation_b) = match execute_dispatched_statement(
            "CREATE INDEX ON :EntityB05f3(tag)",
            dispatched_ddl_b,
            &params,
            &governor,
            Caps::default(),
            QueryLogCtx::default(),
        )
        .unwrap_or_else(|e| panic!("db_b's CREATE INDEX must succeed, got {e:?}"))
        {
            StatementOutcome::Ddl {
                job_id,
                index_id,
                generation,
                ..
            } => (job_id, index_id, generation),
            other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
        };
        let (job_id_a, index_id_a, generation_a) = match execute_dispatched_statement(
            "CREATE INDEX ON :EntityA05f3(tag)",
            dispatched_ddl_a,
            &params,
            &governor,
            Caps::default(),
            QueryLogCtx::default(),
        )
        .unwrap_or_else(|e| panic!("db_a's CREATE INDEX must succeed, got {e:?}"))
        {
            StatementOutcome::Ddl {
                job_id,
                index_id,
                generation,
                ..
            } => (job_id, index_id, generation),
            other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
        };

        // ---- verify each returned identity against the CORRECT database's durable records ----------
        let verify = |db: &Database,
                      job_id: u32,
                      index_id: u32,
                      generation: u32,
                      label: &str,
                      prop: &str| {
            let view = db.snapshot_read().unwrap();
            let rec = view
                .index_job(job_id)
                .unwrap()
                .unwrap_or_else(|| panic!("job {job_id} must durably exist on its own database"));
            assert_eq!(rec.index_id, IndexId(index_id));
            assert_eq!(rec.generation, Generation(generation));
            let cat = RefCatalog::new(&view);
            assert_eq!(cat.label_name(rec.label).unwrap(), Some(label.to_string()));
            assert_eq!(cat.propkey_name(rec.prop).unwrap(), Some(prop.to_string()));
            assert_eq!(
                view.index_definition(rec.label.get(), rec.prop.get())
                    .unwrap(),
                Some((IndexId(index_id), Generation(generation)))
            );
        };
        verify(
            db_a,
            job_id_a,
            index_id_a,
            generation_a,
            "EntityA05f3",
            "tag",
        );
        verify(
            db_b,
            job_id_b,
            index_id_b,
            generation_b,
            "EntityB05f3",
            "tag",
        );

        // ---- cross-database dictionary non-leakage: neither database ever interned the other's label
        {
            let view_a = db_a.snapshot_read().unwrap();
            assert!(
                RefCatalog::new(&view_a)
                    .label_id("EntityB05f3")
                    .unwrap()
                    .is_none(),
                "db_a must never have interned db_b's label"
            );
            let view_b = db_b.snapshot_read().unwrap();
            assert!(
                RefCatalog::new(&view_b)
                    .label_id("EntityA05f3")
                    .unwrap()
                    .is_none(),
                "db_b must never have interned db_a's label"
            );
        }

        // ---- durability: drop and reopen both databases, re-verify everything survives correctly ----
        drop(borrowed_a);
        drop(borrowed_b);
        drop(owned_a);
        drop(owned_b);
        let reopened_owned_a =
            OwnedTemporaryDatabase::create(&authority_a, |path| Database::open(path)).unwrap();
        let reopened_owned_b =
            OwnedTemporaryDatabase::create(&authority_b, |path| Database::open(path)).unwrap();
        let reopened_borrowed_a = reopened_owned_a.borrow();
        let reopened_borrowed_b = reopened_owned_b.borrow();
        let reopened_a = reopened_borrowed_a.handle();
        let reopened_b = reopened_borrowed_b.handle();
        assert_eq!(
            reopened_a.node_count().unwrap(),
            1,
            "db_a must durably retain exactly its one node"
        );
        assert_eq!(
            reopened_b.node_count().unwrap(),
            1,
            "db_b must durably retain exactly its one node"
        );
        verify(
            reopened_a,
            job_id_a,
            index_id_a,
            generation_a,
            "EntityA05f3",
            "tag",
        );
        verify(
            reopened_b,
            job_id_b,
            index_id_b,
            generation_b,
            "EntityB05f3",
            "tag",
        );
        {
            let view_a = reopened_a.snapshot_read().unwrap();
            assert!(RefCatalog::new(&view_a)
                .label_id("EntityB05f3")
                .unwrap()
                .is_none());
            let view_b = reopened_b.snapshot_read().unwrap();
            assert!(RefCatalog::new(&view_b)
                .label_id("EntityA05f3")
                .unwrap()
                .is_none());
        }

        drop(reopened_borrowed_a);
        drop(reopened_borrowed_b);
        reopened_owned_a.close().unwrap();
        reopened_owned_b.close().unwrap();
    }

    // ====================================================================================================
    // Slice 05f4 -- the canonical PROFILE/error/commit/logging hardening matrix.
    // Every leg below drives real production
    // `dispatch_statement` + `execute_dispatched_statement` and proves the exact stable `ErrorCode`,
    // Partial-vs-Failed `partial_plan` semantics, atomicity/cleanup, and default-logging redaction for a
    // materially distinct non-happy-path shape. No case is replaced by a lower-level executor call.
    // ====================================================================================================

    /// Schema/redaction proof for one canonical `grax_query::querylog` error event. `secrets` lists
    /// every distinct raw value a given leg injected (a bound parameter's value, and -- for the
    /// durable-commit legs -- the actual unique injected backend I/O payload string too, never just an
    /// unrelated parameter). Every one of them is scanned against **every** captured event (not merely
    /// the filtered query-log event, in case some other code path ever emits a second, differently
    /// targeted event), and against both each field's *name* and its *value* -- a secret could just as
    /// easily leak as a fabricated field key as it could a value.
    fn assert_one_error_log(
        captured: &[CapturedQueryLogEvent],
        expected_error_kind: &str,
        secrets: &[&str],
    ) {
        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );
        let event = matching[0];
        assert_eq!(
            event.fields.get("status").map(String::as_str),
            Some("error"),
            "a failed statement must log status=\"error\": {event:?}"
        );
        assert_eq!(
            event.fields.get("error_kind").map(String::as_str),
            Some(expected_error_kind),
            "expected the fixed error_kind label {expected_error_kind:?}: {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_statement").map(String::as_str),
            Some("None"),
            "raw_statement must remain disabled by default: {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_params").map(String::as_str),
            Some("None"),
            "raw_params must remain disabled by default: {event:?}"
        );
        for secret in secrets {
            for captured_event in captured {
                assert!(
                    !captured_event.target.contains(secret),
                    "event with target {:?} leaked the secret {secret:?} in its target",
                    captured_event.target
                );
                for (field, value) in &captured_event.fields {
                    assert!(
                        !field.contains(secret),
                        "event with target {:?}: field name {field:?} itself leaked the secret \
                     {secret:?}",
                        captured_event.target
                    );
                    assert!(
                        !value.contains(secret),
                        "event with target {:?}: field {field:?} leaked the secret {secret:?}: \
                     {value:?}",
                        captured_event.target
                    );
                }
            }
        }
    }

    /// Every node in `nodes`, recursively, checked for at least one node with `profile.work > 0`.
    fn any_public_node_has_work(nodes: &[PublicPlanNode]) -> bool {
        nodes.iter().any(|n| {
            let has_work = matches!(&n.profile, Some(p) if p.work > 0);
            has_work || any_public_node_has_work(&n.children)
        })
    }

    /// After a failed durable commit the write lane's permit was released: a deadline-bounded
    /// `begin_write_controlled` is never left waiting for it (mirrors
    /// `grax-storage/tests/phase5_ddl.rs::run_commit_backend_failure_scenario`). What that next write
    /// then meets is the engine's. redb poisons the handle, so it is refused with `Io`. RocksDB does
    /// not, so it succeeds, sees none of `labels` or `propkeys` and only `nodes` nodes, and commits.
    /// Returns the `commit_seq` a reopened database must show.
    #[cfg_attr(feature = "backend-redb", allow(unused_variables))]
    fn assert_write_lane_after_failed_commit(
        db: &Database,
        base_seq: u64,
        nodes: u64,
        labels: &[&str],
        propkeys: &[&str],
    ) -> u64 {
        let token = CancellationToken::new();
        let deadline = Deadline::after(Duration::from_secs(5));
        let next = db.begin_write_controlled(&token, Some(deadline));
        if matches!(next, Err(StorageError::DeadlineExceeded)) {
            panic!(
                "the failed transaction leaked its write-gate permit (begin_write_controlled timed \
                 out acquiring the lane)"
            );
        }
        #[cfg(feature = "backend-redb")]
        match next {
            Err(StorageError::Io(_)) => base_seq,
            Ok(w) => {
                w.rollback();
                panic!("begin_write unexpectedly succeeded on a poisoned handle");
            }
            Err(other) => panic!("expected Io from the poisoned redb handle, got {other:?}"),
        }
        #[cfg(feature = "backend-rocksdb")]
        {
            let w = next.unwrap_or_else(|error| panic!("the next write must succeed: {error:?}"));
            {
                let cat = w.catalog();
                for label in labels {
                    assert!(cat.label_id(label).unwrap().is_none(), "{label}");
                }
                for propkey in propkeys {
                    assert!(cat.propkey_id(propkey).unwrap().is_none(), "{propkey}");
                }
            }
            assert_eq!(db.node_count().unwrap(), nodes);
            assert_eq!(
                w.commit().unwrap(),
                base_seq + 1,
                "the next write is the first commit since the failed one"
            );
            base_seq + 1
        }
    }

    /// The in-process handle invariants that must hold after any failed attempt, poisoned or not: no
    /// scheduler wake, no leaked write-txn registration, no queued-waiter permit/reservation.
    fn assert_no_wake_or_leaked_writer_05f4(db: &Database, before_wakes: u64) {
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes,
            "a failed statement never wakes the scheduler"
        );
        assert!(
            !db.write_txn_active(),
            "the failed write txn was unregistered (no leaked registry entry)"
        );
        assert_eq!(
            db.write_waiter_count(),
            0,
            "no writer left queued on the shared lane"
        );
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            0,
            "no queued-waiter reservation left charged on the governor"
        );
    }

    /// Every [`MemoryOwner`] variant, fixed and elastic -- used to snapshot the *whole* caller-supplied
    /// [`MemoryGovernor`], not just its grand total, before and after each leg.
    const ALL_MEMORY_OWNERS: [MemoryOwner; 14] = [
        MemoryOwner::StoreCache,
        MemoryOwner::Dictionaries,
        MemoryOwner::Logging,
        MemoryOwner::ServerChannels,
        MemoryOwner::Query,
        MemoryOwner::OutputChannel,
        MemoryOwner::CacheBuild,
        MemoryOwner::WriteOverlay,
        MemoryOwner::EffectSet,
        MemoryOwner::EagerFrontier,
        MemoryOwner::DetachStaging,
        MemoryOwner::JobStaging,
        MemoryOwner::WriteWaiter,
        MemoryOwner::Unwind,
    ];

    /// A full point-in-time reading of `governor`: its grand total plus every per-owner counter.
    fn governor_snapshot(governor: &MemoryGovernor) -> (usize, [usize; 14]) {
        (
            governor.in_use(),
            std::array::from_fn(|i| governor.in_use_by(ALL_MEMORY_OWNERS[i])),
        )
    }

    /// Assert `governor` reads back exactly as it did at `baseline` -- every owner, not merely the
    /// grand total (which could stay flat while two owners simultaneously over- and under-count).
    fn assert_governor_restored(
        governor: &MemoryGovernor,
        baseline: (usize, [usize; 14]),
        context: &str,
    ) {
        let now = governor_snapshot(governor);
        assert_eq!(
        now.0, baseline.0,
        "{context}: MemoryGovernor total bytes must be exactly restored after the failed attempt"
    );
        for (i, owner) in ALL_MEMORY_OWNERS.iter().enumerate() {
            assert_eq!(
            now.1[i], baseline.1[i],
            "{context}: MemoryOwner::{owner:?} bytes must be exactly restored after the failed \
             attempt"
        );
        }
    }

    /// Forward-direction proof for a partial-write rollback leg: none of the names a failed statement
    /// provisionally (and abortively) interned resolve to an id, checked against `cat` -- a caller
    /// picks a fresh catalog or a retained pre-attempt one, per the call site. Takes every staged
    /// reltype name (not just one) so a multi-edge fixture can be checked in one call.
    fn assert_staged_dictionary_absent(
        cat: &impl Catalog,
        ghost_label: &str,
        ghost_rels: &[&str],
        ghost_props: &[&str],
        context: &str,
    ) {
        assert_eq!(
            cat.label_id(ghost_label).unwrap(),
            None,
            "{context}: the staged label `{ghost_label}` must not be durably interned"
        );
        for rel in ghost_rels {
            assert_eq!(
                cat.reltype_id(rel).unwrap(),
                None,
                "{context}: the staged reltype `{rel}` must not be durably interned"
            );
        }
        for prop in ghost_props {
            assert_eq!(
                cat.propkey_id(prop).unwrap(),
                None,
                "{context}: the staged propkey `{prop}` must not be durably interned"
            );
        }
    }

    /// Reverse-direction cache proof (05f4 review correction, finding 2): none of the *exact* candidate
    /// ids a failed statement's namespace-fresh interns would have received -- derived below from the
    /// known pre-attempt counter state plus the exact count of new names each fixture stages (read off
    /// `execute.rs`'s `Compiler::resolve_label`/`resolve_rel_type`/`resolve_prop_key` call order, never
    /// guessed) -- resolve to a name through `cat`. This is the reverse (id -> name) half;
    /// `assert_staged_dictionary_absent` above is the forward (name -> id) half, and the two are not
    /// interchangeable: a cache defect that only ever populates the reverse map on a would-be-rolled-back
    /// publish is invisible to a forward-only check. Callers must invoke this with a pre-attempt-retained
    /// (or otherwise not-yet-refreshed) `cat` *before* any later sentinel intern is allowed to durably
    /// reuse and republish over these same candidate ids -- see the call sites' own comments for why a
    /// check performed only afterward would be masked.
    fn assert_staged_reverse_dictionary_absent(
        cat: &impl Catalog,
        label_ids: &[LabelId],
        reltype_ids: &[RelTypeId],
        propkey_ids: &[PropKeyId],
        context: &str,
    ) {
        for id in label_ids {
            assert_eq!(
                cat.label_name(*id).unwrap(),
                None,
                "{context}: candidate label id {id:?} must not resolve to a name"
            );
        }
        for id in reltype_ids {
            assert_eq!(
                cat.reltype_name(*id).unwrap(),
                None,
                "{context}: candidate reltype id {id:?} must not resolve to a name"
            );
        }
        for id in propkey_ids {
            assert_eq!(
                cat.propkey_name(*id).unwrap(),
                None,
                "{context}: candidate propkey id {id:?} must not resolve to a name"
            );
        }
    }

    /// No-id-burn proof for a staged relationship (05f4 review correction, finding 3). Unlike the
    /// dictionary counters above, this needs no interning-*order* reasoning: `NodeId`/`EdgeId`
    /// allocation (`grax-storage/src/db.rs`'s `alloc` on `M_NEXT_NODE`/`M_NEXT_EDGE`) is one strictly
    /// sequential, never-reused counter per namespace, so "the very next id any real commit receives"
    /// is `durable_next_node`/`durable_next_edge` regardless of how many nodes/edges the failed attempt
    /// tried to stage or in what order. A real sentinel commit landing anywhere past that value would
    /// mean the failed attempt's rolled-back node id(s) and/or its one staged edge id were durably
    /// burned rather than released back to the allocator.
    fn assert_entity_ids_not_burned(
        db: &Database,
        sentinel_rel_name: &str,
        durable_next_node: u64,
        durable_next_edge: u64,
        context: &str,
    ) {
        let w = db.begin_write().unwrap();
        let rel = w.intern_reltype(sentinel_rel_name).unwrap();
        let a = w.create_node(vec![], BTreeMap::new()).unwrap();
        let b = w.create_node(vec![], BTreeMap::new()).unwrap();
        let e = w.create_edge(a, b, rel, BTreeMap::new()).unwrap();
        w.commit().unwrap();
        assert_eq!(
            a.get(),
            durable_next_node,
            "{context}: the rolled-back staged node(s) must not have durably burned a node id"
        );
        assert_eq!(
        e.get(),
        durable_next_edge,
        "{context}: the rolled-back staged relationship must not have durably burned an edge id"
    );
    }

    /// Reverse-direction / no-id-burn proof: `M_NEXT_LABEL`/`M_NEXT_RELTYPE`/`M_NEXT_PROPKEY` each live
    /// in the same `META` table as every other mutation the failed statement staged
    /// (`grax-storage/src/db.rs::intern_label_raw` et al.), so a whole-transaction rollback reverts them
    /// too -- the very next *real*, committed intern in each namespace must land on exactly
    /// `durable_next_label`/`0`/`0` (reltype/propkey were untouched in this fresh database before the
    /// leg ran), never one past it. Also checks the sentinel's own reverse mapping, tying the id back to
    /// its name rather than trusting the returned id alone.
    fn assert_dictionary_counters_not_burned(
        db: &Database,
        durable_next_label: u32,
        sentinel_label: &str,
        sentinel_rel: &str,
        sentinel_prop: &str,
        context: &str,
    ) {
        let w = db.begin_write().unwrap();
        let next_label = w.intern_label(sentinel_label).unwrap();
        let next_rel = w.intern_reltype(sentinel_rel).unwrap();
        let next_prop = w.intern_propkey(sentinel_prop).unwrap();
        w.commit().unwrap();
        assert_eq!(
        next_label.get(),
        durable_next_label,
        "{context}: the rolled-back provisional label intern must not have durably burned an id"
    );
        assert_eq!(
        next_rel.get(),
        0,
        "{context}: the rolled-back provisional reltype intern must not have durably burned an id"
    );
        assert_eq!(
        next_prop.get(),
        0,
        "{context}: the rolled-back provisional propkey intern(s) must not have durably burned an id"
    );
        let cat = db.catalog().unwrap();
        assert_eq!(
            cat.label_name(next_label).unwrap(),
            Some(sentinel_label.to_string()),
            "{context}: the sentinel label's own reverse mapping must resolve"
        );
        assert_eq!(
            cat.reltype_name(next_rel).unwrap(),
            Some(sentinel_rel.to_string()),
            "{context}: the sentinel reltype's own reverse mapping must resolve"
        );
        assert_eq!(
            cat.propkey_name(next_prop).unwrap(),
            Some(sentinel_prop.to_string()),
            "{context}: the sentinel propkey's own reverse mapping must resolve"
        );
    }

    /// Depth-first search for the first [`PublicPlanNode`] named `name`, across every segment and every
    /// descendant -- the exact node a leg's "exactly-once" profile-counter assertion targets.
    fn find_node_by_name<'a>(
        nodes: &'a [PublicPlanNode],
        name: &str,
    ) -> Option<&'a PublicPlanNode> {
        for n in nodes {
            if n.name == name {
                return Some(n);
            }
            if let Some(found) = find_node_by_name(&n.children, name) {
                return Some(found);
            }
        }
        None
    }

    /// Execute one write through the typed executor and return its raw error, always rolling the
    /// transaction back. The canonical matrix still proves the public dispatched/sanitized boundary;
    /// this companion probe exists only where that boundary intentionally erases the distinction
    /// between `NotAPropertyValue("an edge")` and `NotAPropertyValue("an unbound value")`. Matching the
    /// former gives the relationship-staging assertion teeth: deleting the preceding `create_edge`
    /// call leaves the relationship slot empty and makes this exact match fail.
    fn raw_rolled_back_write_error(
        db: &Database,
        src: &str,
        params: &HashMap<String, Value>,
    ) -> ExecError {
        let parsed = parse_statement(src).unwrap_or_else(|e| panic!("`{src}` must parse: {e:?}"));
        let write = db.begin_write().unwrap();
        let prepared = {
            let view = write.local_read();
            prepare_statement(&parsed, &view)
                .unwrap_or_else(|e| panic!("`{src}` must prepare in the write view: {e:?}"))
        };
        let topo = StoreProductTopology::new(write.local_read());
        let catalog = write.catalog();
        let governor = MemoryGovernor::new(1 << 20);
        let result = execute_write(
            &prepared.physical,
            &prepared.scopes,
            &topo,
            &catalog,
            &write,
            params,
            db.database_id(),
            &governor,
            Caps::default(),
            None,
            None,
        );
        drop(catalog);
        drop(topo);
        write.rollback();
        match result {
            Err(error) => error,
            Ok(result) => panic!("`{src}` unexpectedly succeeded: {result:?}"),
        }
    }

    /// The sole FI-04 neutral-constructor call site, shared by every commit-failure leg below (each
    /// arms the returned plan with its own unique payload via `arm_next_commit_failure_with_payload`).
    fn open_backend_05f4(
        authority: &TemporaryCleanupAuthority,
    ) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
        let plan = FaultPlan::new();
        let owned = OwnedTemporaryDatabase::create(authority, |path| {
            Database::create_with_fault_plan_for_test(path, plan.clone())
        })
        .unwrap();
        (owned, plan)
    }

    /// An effects sink that reports entering `consume` and then waits to be released, which holds the
    /// statement between its durable commit and its scheduler wake.
    struct BlockingSink {
        arrived: std::sync::mpsc::SyncSender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
        consumed: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl EffectsSink for BlockingSink {
        fn consume(&self, _effects: CommitEffects) {
            self.consumed
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let _ = self.arrived.try_send(());
            // The timeout only bounds a test that never releases.
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
    }

    #[test]
    fn create_index_statement_publishes_before_its_effects_are_consumed_and_wakes_once() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("statement-publish-order").unwrap(),
        );
        let (arrived_tx, arrived_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let consumed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink = Box::new(BlockingSink {
            arrived: arrived_tx,
            release: Mutex::new(release_rx),
            consumed: Arc::clone(&consumed),
        });
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits_and_sink(path, WriteLimits::default(), sink)
        })
        .unwrap();
        let db = owned.handle();

        // Its snapshot predates the statement, so it can only resolve a name through the shared
        // dictionary cache.
        let retained = db.catalog().unwrap();
        let same_age = db.snapshot_read().unwrap();
        assert_eq!(retained.label_id("Published").unwrap(), None);
        assert_eq!(retained.propkey_id("field").unwrap(), None);
        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        let worker_db = db.clone();
        let worker = std::thread::spawn(move || {
            execute_statement(
                &worker_db,
                "CREATE INDEX ON :Published(field)",
                &HashMap::new(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
                QueryLogCtx::default(),
            )
        });
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the statement must reach the effects sink");

        assert_eq!(db.commit_seq().unwrap(), before_seq + 1);
        let rows = db.index_ddl_rows_for_test().unwrap();
        assert_eq!((rows.definitions.len(), rows.jobs.len()), (1, 1));
        assert!(retained.label_id("Published").unwrap().is_some());
        assert!(retained.propkey_id("field").unwrap().is_some());
        // A snapshot of that age holds no dictionary row, so the answer came from the cache.
        assert_eq!(
            same_age.dict_id_raw(DictKind::Label, "Published").unwrap(),
            None
        );
        assert_eq!(db.post_commit_wake_count(), before_wakes);

        release_tx.send(()).unwrap();
        drop(release_tx);
        let outcome = worker.join().unwrap();
        assert!(
            matches!(outcome, Ok(StatementOutcome::Ddl { .. })),
            "got {outcome:?}"
        );
        assert_eq!(db.post_commit_wake_count(), before_wakes + 1);
        assert_eq!(consumed.load(std::sync::atomic::Ordering::Acquire), 1);
        assert_eq!(db.commit_seq().unwrap(), before_seq + 1);

        drop(same_age);
        drop(retained);
        owned.close().unwrap();
    }

    /// Releases a held commit, also when the test unwinds, so a failed assertion cannot strand the
    /// writer.
    struct ReleaseHeldCommit(FaultPlan);

    impl Drop for ReleaseHeldCommit {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }

    #[test]
    fn create_index_statement_publishes_nothing_while_its_commit_is_held() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("statement-held-commit").unwrap(),
        );
        let (owned, plan) = open_backend_05f4(&authority);
        let db = owned.handle();
        let retained = db.catalog().unwrap();
        assert_eq!(retained.label_id("Held").unwrap(), None);
        assert_eq!(retained.propkey_id("field").unwrap(), None);
        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        plan.arm_blocked_commit();
        let held = ReleaseHeldCommit(plan.clone());
        let worker_db = db.clone();
        let worker = std::thread::spawn(move || {
            execute_statement(
                &worker_db,
                "CREATE INDEX ON :Held(field)",
                &HashMap::new(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
                QueryLogCtx::default(),
            )
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while plan.blocked_commit_arrivals() == 0 {
            assert!(
                !worker.is_finished() && std::time::Instant::now() < deadline,
                "the statement's commit must reach the barrier"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(db.commit_seq().unwrap(), before_seq);
        assert_eq!(retained.label_id("Held").unwrap(), None);
        assert_eq!(retained.propkey_id("field").unwrap(), None);
        assert_names_unresolved(db, "Held", "field");
        assert_nothing_stored(db);
        assert_eq!(db.post_commit_wake_count(), before_wakes);

        drop(held);
        let outcome = worker.join().unwrap();
        assert!(
            matches!(outcome, Ok(StatementOutcome::Ddl { .. })),
            "got {outcome:?}"
        );
        assert_eq!(db.commit_seq().unwrap(), before_seq + 1);
        assert!(retained.label_id("Held").unwrap().is_some());
        assert!(retained.propkey_id("field").unwrap().is_some());
        assert_eq!(db.post_commit_wake_count(), before_wakes + 1);

        drop(retained);
        owned.close().unwrap();
    }

    fn assert_names_unresolved(db: &Database, label: &str, propkey: &str) {
        let catalog = db.catalog().unwrap();
        assert_eq!(catalog.label_id(label).unwrap(), None);
        assert_eq!(catalog.propkey_id(propkey).unwrap(), None);
    }

    fn assert_nothing_stored(db: &Database) {
        assert_eq!(db.node_count().unwrap(), 0);
        let rows = db.index_ddl_rows_for_test().unwrap();
        assert!(rows.definitions.is_empty(), "no index definition");
        assert!(rows.jobs.is_empty(), "no index job");
    }

    #[test]
    fn failed_statement_commit_publishes_no_name_and_wakes_nothing() {
        // The first would wake the scheduler; the second would store a node.
        for src in [
            "CREATE INDEX ON :Unpublished(field)",
            "CREATE (n:Unpublished {field: 1})",
        ] {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("statement-failed-commit").unwrap(),
            );
            let (owned, plan) = open_backend_05f4(&authority);
            let db = owned.handle();
            let retained = db.catalog().unwrap();
            assert_eq!(retained.label_id("Unpublished").unwrap(), None);
            assert_eq!(retained.propkey_id("field").unwrap(), None);
            let before_seq = db.commit_seq().unwrap();
            let before_wakes = db.post_commit_wake_count();

            plan.arm_next_commit_failure();
            let outcome = execute_statement(
                db,
                src,
                &HashMap::new(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
                QueryLogCtx::default(),
            );
            let failure = match outcome {
                Ok(outcome) => panic!("`{src}` must fail at commit, got {outcome:?}"),
                Err(failure) => failure,
            };
            assert_eq!(failure.code, ErrorCode::IoError, "`{src}`");

            assert_eq!(retained.label_id("Unpublished").unwrap(), None, "`{src}`");
            assert_eq!(retained.propkey_id("field").unwrap(), None, "`{src}`");
            assert_names_unresolved(db, "Unpublished", "field");
            assert_no_wake_or_leaked_writer_05f4(db, before_wakes);
            assert_eq!(db.commit_seq().unwrap(), before_seq, "`{src}`");
            assert_nothing_stored(db);

            drop(retained);
            drop(owned);
            let reopened =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let db = reopened.handle();
            assert_eq!(db.commit_seq().unwrap(), before_seq, "`{src}`");
            assert_names_unresolved(db, "Unpublished", "field");
            assert_nothing_stored(db);
            reopened.close().unwrap();
        }
    }

    /// The 05f4 acceptance test: the ten materially
    /// distinct ordinary/PROFILE, read/write, and DDL failure legs, plus both durable-commit-failure
    /// legs, all driven through real production `dispatch_statement` + `execute_dispatched_statement`.
    #[test]
    fn dispatched_execution_failures_are_atomic_and_sanitized() {
        let governor = MemoryGovernor::new(1 << 20);

        // ================================================================================================
        // A1. Plain read failure: a real owner-local `ExecError::code()` (`InvalidSkipLimit` ->
        // `InvalidArgument`) driven by a bound secret parameter value, through the plain Read lane.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg1-plain-read-fail").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let secret = "SECRET05f4Leg1PlainReadFail";
            let src = "RETURN 1 SKIP $leg1Secret";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg1Secret".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            assert!(matches!(dispatched.lane(), StatementClass::Read));

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected a read failure, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::InvalidArgument,
                "InvalidSkipLimit must classify as the literal InvalidArgument"
            );
            assert!(
                failure.partial_plan.is_none(),
                "an ordinary read failure has no plan to report"
            );
            assert!(
                !failure.public_message().contains(secret),
                "public_message() must not leak the secret parameter value"
            );
            assert_one_error_log(&captured, "invalid_skip_limit", &[secret]);

            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the retained read snapshot was released on failure"
            );
            assert!(
                !db.write_txn_active(),
                "a plain read never opens a WriteTxn"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a failed read never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a failed read never wakes the scheduler"
            );
            assert_governor_restored(&governor, base_gov, "leg1 plain read failure");

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // A2. Plain write partial, non-poisoning failure. The first CREATE stages x, y, and their bound
        // relationship; the following CREATE consumes that exact relationship variable as a property
        // value and fails. The public failure deliberately exposes only TypeError, so the companion raw
        // probe pins the typed cause to `NotAPropertyValue("an edge")`: skipping the first Create's
        // `create_edge` leaves the slot empty and changes the cause to "an unbound value".
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg2-plain-write-partial").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let person_label = "PersonLeg205f4";
            let ghost_label = "GhostLeg205f4";
            let rel = "KNOWSLEG205F4";
            {
                let w = db.begin_write().unwrap();
                w.intern_label(person_label).unwrap();
                w.commit().unwrap();
            }
            let person = {
                let cat = db.catalog().unwrap();
                cat.label_id(person_label).unwrap().unwrap()
            };
            let person_node = db.create_node(vec![person], BTreeMap::new()).unwrap();

            let secret = "SECRET05f4Leg2PlainWritePartial";
            let src = format!(
                "MATCH (a:{person_label}) CREATE (x:{ghost_label} {{ok: 1, secret: $leg2Secret}})\
             -[staged:{rel}]->(y:{ghost_label} {{ok2: 1}}) \
             CREATE (z:{ghost_label} {{bad: staged, ok3: 1}})"
            );
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg2Secret".to_string(), Value::Str(secret.to_string()));

            let raw_error = raw_rolled_back_write_error(db, &src, &params);
            assert!(
                matches!(
                    raw_error,
                    ExecError::Traverse(TraverseError::NotAPropertyValue("an edge"))
                ),
                "leg2's later failure must consume the relationship that was really staged, got \
             {raw_error:?}"
            );

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let base_edges = db.edge_count().unwrap();
            let base_gov = governor_snapshot(&governor);
            // Retained *before* the attempt -- `StoreCatalog` holds a `&DictCache` reference, not a
            // value copy, so a handle retained across the attempt observes the exact same shared cache
            // a freshly-fetched one would; checked below alongside a fresh catalog so a future change
            // that made the catalog own a private snapshot instead wouldn't quietly stop covering this.
            let pre_attempt_cat = db.catalog().unwrap();
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "leg2 retains exactly one pre-attempt catalog snapshot"
            );

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            assert!(matches!(dispatched.lane(), StatementClass::Write));

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected NotAPropertyValue, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::TypeError,
                "NotAPropertyValue must classify as the literal TypeError"
            );
            assert!(
                failure.partial_plan.is_none(),
                "an ordinary write failure has no plan to report"
            );
            assert_one_error_log(&captured, "traverse", &[secret]);

            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "the successfully-staged x/y nodes must not survive rollback"
            );
            assert_eq!(
                db.edge_count().unwrap(),
                base_edges,
                "the successfully-staged x-[:REL]->y edge must not survive rollback"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a rolled-back write never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a rolled-back write never wakes the scheduler"
            );
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg2 plain write partial");

            // Forward direction, live handle, both a fresh catalog and the retained pre-attempt one:
            // none of the staged (rolled-back) label/reltype/propkey names are interned anywhere.
            assert_staged_dictionary_absent(
                &db.catalog().unwrap(),
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "bad", "ok3"],
                "leg2 fresh post-attempt catalog",
            );
            assert_staged_dictionary_absent(
                &pre_attempt_cat,
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "bad", "ok3"],
                "leg2 retained pre-attempt catalog",
            );
            // Reverse direction, checked BEFORE either sentinel-commit proof below reuses these exact
            // ids (05f4 review correction, finding 2): `pre_attempt_cat` shares the Database's one
            // `DictCache` by reference (see its declaration above), so this is live testimony, not a
            // frozen snapshot -- it proves nothing published an id->name entry for any candidate id this
            // failed statement's fresh interns would have received. Candidates are derived, not guessed:
            // `ghost_label` is the statement's one new label (`person.get() + 1`, the next `M_NEXT_LABEL`
            // value); `rel` is the first reltype ever interned in this fresh database
            // (`M_NEXT_RELTYPE` starts at 0, confirmed by `assert_dictionary_counters_not_burned`'s own
            // `next_rel.get() == 0` check below); and `ok`/`secret`/`ok2`/`bad`/`ok3` are the five new
            // propkeys, interned in exactly that order by `Compiler::compile_create`/`compile_create_node`
            // (`crates/grax-query/src/execute.rs`). `DictCache::publish` (`grax-storage/src/catalog.rs`)
            // is only ever called from `WriteTxn::commit` on that txn's own overlay, and a rollback drops
            // the overlay untouched -- so today this can only pass, but it is the only check that would
            // catch a regression publishing eagerly (e.g. at `intern_*` time): an eager publish would
            // leave a real id->name entry here, and the sentinel commits just below would then silently
            // overwrite those same ids with their own names, permanently masking the defect from any
            // check performed only afterward.
            assert_staged_reverse_dictionary_absent(
                &pre_attempt_cat,
                &[LabelId(person.get() + 1)],
                &[RelTypeId(0)],
                &[
                    PropKeyId(0),
                    PropKeyId(1),
                    PropKeyId(2),
                    PropKeyId(3),
                    PropKeyId(4),
                ],
                "leg2 pre-sentinel reverse cache",
            );
            // person's own mapping is untouched in both directions.
            {
                let cat = db.catalog().unwrap();
                assert_eq!(cat.label_id(person_label).unwrap(), Some(person));
                assert_eq!(
                    cat.label_name(person).unwrap(),
                    Some(person_label.to_string())
                );
            }
            // Reverse direction / no-id-burn proof: the rolled-back provisional interns never durably
            // advanced any of the three counters -- the very next real, committed intern in each
            // namespace lands exactly where it would have if this failed statement had never run at all.
            assert_dictionary_counters_not_burned(
                db,
                person.get() + 1,
                "Leg2PostRollbackSentinelLabel",
                "Leg2PostRollbackSentinelRel",
                "Leg2PostRollbackSentinelProp",
                "leg2 post-rollback counter proof",
            );
            // Same proof, for the staged relationship: the very next real node/edge id lands exactly
            // where `x`/the staged edge would have if this failed statement had never run.
            assert_entity_ids_not_burned(
                db,
                "Leg2PostRollbackSentinelEdgeType",
                person_node.get() + 1,
                0,
                "leg2 post-rollback entity id proof",
            );
            // The two proofs just above each committed real sentinel entities of their own (a node/edge
            // pair here, three dictionary names above) -- track their effect separately so the reopen
            // check below isn't fooled into treating that intentional, real growth as a rollback defect.
            let post_sentinel_nodes = db.node_count().unwrap();
            let post_sentinel_edges = db.edge_count().unwrap();

            // The unpoisoned lane is immediately reusable.
            let w = db.begin_write().unwrap();
            w.rollback();
            assert!(!db.write_txn_active());

            assert_eq!(
                db.open_read_txn_count(),
                1,
                "leg2's retained pre-attempt catalog is the sole remaining read owner"
            );
            drop(pre_attempt_cat);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "dropping leg2's retained catalog releases its exact read-slot baseline"
            );
            drop(borrowed);
            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened_borrowed = reopened_owned.borrow();
            let reopened = reopened_borrowed.handle();
            assert_eq!(
            reopened.node_count().unwrap(),
            post_sentinel_nodes,
            "zero durable trace of the partial write survives reopen, beyond the real sentinel \
             entities this test itself committed"
        );
            assert_eq!(
                reopened.edge_count().unwrap(),
                post_sentinel_edges,
                "zero durable edge trace of the partial write survives reopen, beyond the real \
             sentinel edge this test itself committed"
            );
            assert_staged_dictionary_absent(
                &reopened.catalog().unwrap(),
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "bad", "ok3"],
                "leg2 after normal-backend reopen",
            );
            {
                let cat = reopened.catalog().unwrap();
                assert_eq!(cat.label_id(person_label).unwrap(), Some(person));
                assert_eq!(
                    cat.label_name(person).unwrap(),
                    Some(person_label.to_string())
                );
            }
            drop(reopened_borrowed);
            reopened_owned.close().unwrap();
        }

        // ================================================================================================
        // B3. PROFILE Partial, read: a deterministic `Caps::max_rows` breach after at least one operator
        // produced rows preserves the real, already-collected annotated plan.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg3-profile-partial-read").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let label = "CapBreach05f4Leg3";
            let rel = "KNOWS05F4LEG3";
            let (person, knows) = {
                let w = db.begin_write().unwrap();
                let p = w.intern_label(label).unwrap();
                let k = w.intern_reltype(rel).unwrap();
                w.commit().unwrap();
                (p, k)
            };
            let a = db.create_node(vec![person], BTreeMap::new()).unwrap();
            for _ in 0..5 {
                let leaf = db.create_node(vec![person], BTreeMap::new()).unwrap();
                db.create_edge(a, leaf, knows, BTreeMap::new()).unwrap();
            }

            let secret = "SECRET05f4Leg3ProfilePartialRead";
            let src = format!(
                "PROFILE MATCH (a:{label})-[:{rel}]->(b:{label}) WHERE $leg3Secret = $leg3Secret \
             RETURN b"
            );
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg3Secret".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let caps = Caps {
                max_rows: 2,
                ..Caps::default()
            };

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    caps,
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected a resource-cap failure, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::ResourceLimit,
                "a max_rows breach classifies as ResourceLimit"
            );
            let plan = failure.partial_plan.clone().unwrap_or_else(|| {
                panic!("a cap-breached PROFILE must preserve its partial plan, got {failure:?}")
            });
            assert!(
                !plan.segments.is_empty(),
                "the preserved plan must be the real annotated tree, not empty"
            );
            assert!(
                any_public_node_has_rows(&plan.segments),
                "the partial profile must show at least one node with rows already produced"
            );
            assert!(
                any_public_node_has_work(&plan.segments),
                "the partial profile must show at least one node with collected work"
            );
            assert_one_error_log(&captured, "traverse", &[secret]);

            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the retained read snapshot was released on failure"
            );
            assert!(
                !db.write_txn_active(),
                "no write permit was ever opened for a read PROFILE"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "PROFILE of a read never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "PROFILE of a read never wakes the scheduler"
            );
            assert_governor_restored(&governor, base_gov, "leg3 profile partial read");

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // B4. PROFILE Failed, read: a failure before any compiled operator tree exists (an unbound
        // parameter name). A *separately bound* secret parameter value proves default redaction still
        // holds on this early-failure path -- the unbound name itself is not a secret (ADR-038 logs
        // parameter *names*, never values, so `param_names` legitimately shows it either way).
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg4-profile-failed-read").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let secret = "SECRET05f4Leg4BoundParamValue";
            let missing_param = "leg4MissingParamNeverBound";
            let src = format!("PROFILE RETURN 1, $leg4Bound, ${missing_param}");
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg4Bound".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected UnknownParameter, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::UnknownParameter);
            assert!(
                failure.partial_plan.is_none(),
                "a failure before compilation has no plan to report"
            );
            assert_one_error_log(&captured, "unknown_parameter", &[secret]);

            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the retained read snapshot was released on failure"
            );
            assert!(!db.write_txn_active());
            assert_eq!(db.commit_seq().unwrap(), base_seq);
            assert_eq!(db.post_commit_wake_count(), base_wakes);
            assert_governor_restored(&governor, base_gov, "leg4 profile failed read");

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // B5. PROFILE Partial, write: the first CREATE stages x, y, extra, and a bound relationship; the
        // following CREATE consumes that relationship variable and fails. As in A2, a companion typed
        // probe distinguishes the required "an edge" cause from the "an unbound value" produced if the
        // first Create's edge write is skipped.
        //
        // 05f4 review correction, finding 1: the original leg only checked the *returned* collector's
        // seed `LabelScan` rows/work, which cannot distinguish "executed once" from "executed twice with
        // two separate fresh `CollectProfile`s, the first discarded" -- a second drive's brand-new
        // collector would report identical rows/work to the first, because nothing about the *scanned
        // state* would differ between drives... unless the first drive's own mutations are visible to it
        // (read-your-own-writes on the one shared, still-uncommitted `WriteTxn`). So this leg's `CREATE`
        // clause also stages `extra`, a second `{person_label}`-labeled node, in the same (first, real)
        // drive, before the later failure -- exactly the extra state a hypothetical second drive's fresh
        // `LabelScan` would then see, and a lone drive's own `LabelScan` (which necessarily runs before
        // `Create` -- `Eager` fully buffers the match phase first, `execute.rs::compile_create`'s doc)
        // never does. Verified: temporarily editing `execute_profile_and_commit`
        // (`crates/grax-query/src/execute.rs`) to call `execute_profile` a second time and use its
        // (fresh-collector) outcome instead -- exactly the regression this guards against -- makes the
        // seed `LabelScan`'s `rows`/`work` assertions below fail (2, not 1); reverted before this commit.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg5-profile-partial-write").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let person_label = "PersonLeg505f4";
            let ghost_label = "GhostLeg505f4";
            let rel = "KNOWSLEG505F4";
            {
                let w = db.begin_write().unwrap();
                w.intern_label(person_label).unwrap();
                w.commit().unwrap();
            }
            let person = {
                let cat = db.catalog().unwrap();
                cat.label_id(person_label).unwrap().unwrap()
            };
            let person_node = db.create_node(vec![person], BTreeMap::new()).unwrap();

            let secret = "SECRET05f4Leg5ProfilePartialWrite";
            let write_src = format!(
                "MATCH (a:{person_label}) CREATE (x:{ghost_label} {{ok: 1, secret: \
             $leg5Secret}})-[staged:{rel}]->(y:{ghost_label} {{ok2: 1}}), \
             (extra:{person_label} {{extraLeg5: 1}}) \
             CREATE (z:{ghost_label} {{bad: staged, ok3: 1}})"
            );
            let src = format!("PROFILE {write_src}");
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg5Secret".to_string(), Value::Str(secret.to_string()));

            let raw_error = raw_rolled_back_write_error(db, &write_src, &params);
            assert!(
                matches!(
                    raw_error,
                    ExecError::Traverse(TraverseError::NotAPropertyValue("an edge"))
                ),
                "leg5's later failure must consume the relationship that was really staged, got \
             {raw_error:?}"
            );

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let base_edges = db.edge_count().unwrap();
            let base_gov = governor_snapshot(&governor);
            let pre_attempt_cat = db.catalog().unwrap();
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "leg5 retains exactly one pre-attempt catalog snapshot"
            );

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected NotAPropertyValue, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::TypeError);
            let plan = failure.partial_plan.clone().unwrap_or_else(|| {
                panic!(
                "PROFILE write's execution-time failure must preserve the annotated partial plan, \
                 got {failure:?}"
            )
            });
            assert!(
                !plan.segments.is_empty(),
                "the preserved plan must be the real annotated tree, not empty"
            );
            assert_plan_profile_state(&plan, true);
            assert!(
                any_public_node_has_rows(&plan.segments),
                "the partial profile must show at least one node with rows already produced"
            );
            assert!(
                any_public_node_has_work(&plan.segments),
                "the seed LabelScan must have charged real work before the later failure"
            );
            // Exactly-once signal with teeth against a fresh-collector retry (see the leg's header
            // comment): a hypothetical second drive over the same still-uncommitted `WriteTxn` would see
            // this leg's own `extra` node (staged by THIS drive, read-your-own-writes) and report 2, not
            // 1 -- unlike a bare rows/work check, which a same-input second drive would also pass.
            let seed_scan = find_node_by_name(&plan.segments, "LabelScan").unwrap_or_else(|| {
                panic!("expected a `LabelScan` node in the annotated partial plan, got {plan:?}")
            });
            let seed_profile = seed_scan
                .profile
                .clone()
                .expect("checked profiled above by assert_plan_profile_state");
            assert_eq!(
            seed_profile.rows, 1,
            "exactly-once signal: the seed LabelScan matched exactly one row, got {seed_profile:?}"
        );
            assert_eq!(
            seed_profile.work, 1,
            "exactly-once signal: the seed LabelScan charged exactly one db-hit, got {seed_profile:?}"
        );
            assert_one_error_log(&captured, "traverse", &[secret]);

            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "the staged x/y/extra nodes must not survive rollback -- no double-run either"
            );
            assert_eq!(
                db.edge_count().unwrap(),
                base_edges,
                "the staged x-[:REL]->y edge must not survive rollback"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a rolled-back PROFILE write never commits"
            );
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg5 profile partial write");

            assert_staged_dictionary_absent(
                &db.catalog().unwrap(),
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "extraLeg5", "bad", "ok3"],
                "leg5 fresh post-attempt catalog",
            );
            assert_staged_dictionary_absent(
                &pre_attempt_cat,
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "extraLeg5", "bad", "ok3"],
                "leg5 retained pre-attempt catalog",
            );
            // Reverse direction, checked BEFORE either sentinel-commit proof below reuses these exact
            // ids -- same rationale/derivation as leg2's identical check above, extended with the sixth
            // new propkey (`extraLeg5`, on the extra person-labeled node in the first segment).
            assert_staged_reverse_dictionary_absent(
                &pre_attempt_cat,
                &[LabelId(person.get() + 1)],
                &[RelTypeId(0)],
                &[
                    PropKeyId(0),
                    PropKeyId(1),
                    PropKeyId(2),
                    PropKeyId(3),
                    PropKeyId(4),
                    PropKeyId(5),
                ],
                "leg5 pre-sentinel reverse cache",
            );
            {
                let cat = db.catalog().unwrap();
                assert_eq!(cat.label_id(person_label).unwrap(), Some(person));
                assert_eq!(
                    cat.label_name(person).unwrap(),
                    Some(person_label.to_string())
                );
            }
            assert_dictionary_counters_not_burned(
                db,
                person.get() + 1,
                "Leg5PostRollbackSentinelLabel",
                "Leg5PostRollbackSentinelRel",
                "Leg5PostRollbackSentinelProp",
                "leg5 post-rollback counter proof",
            );
            assert_entity_ids_not_burned(
                db,
                "Leg5PostRollbackSentinelEdgeType",
                person_node.get() + 1,
                0,
                "leg5 post-rollback entity id proof",
            );
            // See leg2's identical comment above: the two proofs just above committed real sentinel
            // entities of their own, so the reopen check below must compare against a baseline taken
            // after them, not the pre-attempt one.
            let post_sentinel_nodes = db.node_count().unwrap();
            let post_sentinel_edges = db.edge_count().unwrap();

            let w = db.begin_write().unwrap();
            w.rollback();
            assert!(!db.write_txn_active());

            assert_eq!(
                db.open_read_txn_count(),
                1,
                "leg5's retained pre-attempt catalog is the sole remaining read owner"
            );
            drop(pre_attempt_cat);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "dropping leg5's retained catalog releases its exact read-slot baseline"
            );
            drop(borrowed);
            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened_borrowed = reopened_owned.borrow();
            let reopened = reopened_borrowed.handle();
            assert_eq!(
                reopened.node_count().unwrap(),
                post_sentinel_nodes,
                "zero durable trace survives reopen, beyond the real sentinel entities this test \
             itself committed"
            );
            assert_eq!(
                reopened.edge_count().unwrap(),
                post_sentinel_edges,
                "zero durable edge trace survives reopen, beyond the real sentinel edge this test \
             itself committed"
            );
            assert_staged_dictionary_absent(
                &reopened.catalog().unwrap(),
                ghost_label,
                &[rel],
                &["ok", "secret", "ok2", "extraLeg5", "bad", "ok3"],
                "leg5 after normal-backend reopen",
            );
            {
                let cat = reopened.catalog().unwrap();
                assert_eq!(cat.label_id(person_label).unwrap(), Some(person));
                assert_eq!(
                    cat.label_name(person).unwrap(),
                    Some(person_label.to_string())
                );
            }
            drop(reopened_borrowed);
            reopened_owned.close().unwrap();
        }

        // ================================================================================================
        // B6. PROFILE Failed, write: compilation fails (an unbound parameter) before any operator runs;
        // no mutation, commit, or wake, and full writer cleanup. A *separately bound* secret parameter
        // value proves default redaction still holds on this early-failure path -- the unbound name
        // itself is not a secret (ADR-038 logs parameter *names*, never values).
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg6-profile-failed-write").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let secret = "SECRET05f4Leg6BoundParamValue";
            let missing_param = "leg6MissingParamNeverBound";
            let label = "Leg6ProfileFailedWrite05f4";
            let src =
                format!("PROFILE CREATE (n:{label} {{tag: $leg6Bound, other: ${missing_param}}})");
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg6Bound".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected UnknownParameter, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::UnknownParameter);
            assert!(
                failure.partial_plan.is_none(),
                "a failure before compilation has no plan to report"
            );
            assert_one_error_log(&captured, "unknown_parameter", &[secret]);

            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "no mutation before compilation fails"
            );
            assert_eq!(db.commit_seq().unwrap(), base_seq);
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg6 profile failed write");

            {
                let cat = db.catalog().unwrap();
                assert!(
                    cat.label_id(label).unwrap().is_none(),
                    "a compile-time failure must not intern the label it never reached"
                );
            }
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "leg6 releases every read owner before returning"
            );

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // C7. Plain write commit failure: the statement completes logically, but the durable storage commit
        // fails (an armed neutral fault plan). The returned code is the exact delegated stable storage
        // code, never a success outcome.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg7-plain-write-commit-fail").unwrap(),
            );
            let (owned, plan) = open_backend_05f4(&authority);
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let io_payload = "INJECTEDIOPAYLOAD05f4Leg7PlainWriteCommit-2b9e6d".to_string();

            let secret = "SECRET05f4Leg7PlainWriteCommit";
            let label = "Leg7CommitFail05f4";
            let src = format!("CREATE (n:{label} {{tag: $leg7Secret}})");
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg7Secret".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

            plan.arm_next_commit_failure_with_payload(io_payload.clone());
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected a durable commit failure, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::IoError,
                "a failed durable commit reports the delegated stable storage code"
            );
            assert!(
                failure.partial_plan.is_none(),
                "a plain write commit failure has no plan to report"
            );
            assert!(
                !failure.public_message().contains(secret),
                "public_message() must not leak the secret parameter value"
            );
            assert!(
                !failure.public_message().contains(io_payload.as_str()),
                "public_message() must not leak the actual injected backend I/O payload text"
            );
            // Scans both the bound parameter secret *and* the actual unique injected backend I/O
            // payload string -- not just an unrelated parameter value -- since the real defect this
            // leg guards against is the raw `std::io::Error` text (not a fabricated placeholder)
            // reaching a log field.
            assert_one_error_log(&captured, "storage", &[secret, &io_payload]);

            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "leg7 releases every read owner even when the backend commit fails"
            );
            let durable_seq =
                assert_write_lane_after_failed_commit(db, base_seq, 0, &[label], &["tag"]);
            assert_governor_restored(&governor, base_gov, "leg7 plain write commit failure");

            drop(borrowed);
            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened_borrowed = reopened_owned.borrow();
            let reopened = reopened_borrowed.handle();
            assert_eq!(
                reopened.commit_seq().unwrap(),
                durable_seq,
                "the failed commit advanced no durable commit_seq"
            );
            assert_eq!(
                reopened.node_count().unwrap(),
                0,
                "no durable node from the failed commit survives reopen"
            );
            {
                let cat = reopened.catalog().unwrap();
                assert!(
                    cat.label_id(label).unwrap().is_none(),
                    "the failed commit must not durably intern its label"
                );
            }
            drop(reopened_borrowed);
            reopened_owned.close().unwrap();
        }

        // ================================================================================================
        // C8. PROFILE write commit failure: `execute_profile_and_commit`'s `Complete` -> `Partial`
        // downgrade on a post-execution commit failure must surface through the dispatched boundary as
        // the exact commit-error code plus the fully annotated plan, never a successful plan.
        //
        // 05f4 review correction, finding 1 ("both PROFILE write failure legs"): adds the identical
        // `MATCH`-plus-same-label-`CREATE` retry-teeth shape B5 above uses, for the identical reason -- a
        // bare `CREATE`'s `Create` rows count can never distinguish one real drive from a fresh-collector
        // retry (every single drive of a bare `CREATE` yields exactly one `Create` row, retried or not).
        // Adding a `MATCH (a:{person_label})` plus a same-labeled `extra` node this `CREATE` also stages
        // makes the seed `LabelScan`'s rows/work sensitive to a hypothetical second drive over the same
        // still-uncommitted `WriteTxn` preceding the real commit attempt, exactly like B5.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg8-profile-write-commit-fail").unwrap(),
            );
            let (owned, plan) = open_backend_05f4(&authority);
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let io_payload = "INJECTEDIOPAYLOAD05f4Leg8ProfileWriteCommit-7f4a31".to_string();

            let person_label = "PersonLeg805f4";
            {
                let w = db.begin_write().unwrap();
                w.intern_label(person_label).unwrap();
                w.commit().unwrap();
            }
            let person = {
                let cat = db.catalog().unwrap();
                cat.label_id(person_label).unwrap().unwrap()
            };
            db.create_node(vec![person], BTreeMap::new()).unwrap();

            let secret = "SECRET05f4Leg8ProfileWriteCommit";
            let label = "Leg8CommitFail05f4";
            let src = format!(
                "PROFILE MATCH (a:{person_label}) CREATE (n:{label} {{tag: $leg8Secret}}), \
             (extra:{person_label} {{extraLeg8: 1}})"
            );
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("leg8Secret".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));

            plan.arm_next_commit_failure_with_payload(io_payload.clone());
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("expected a durable commit failure, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::IoError,
                "PROFILE write's commit failure reports the exact delegated storage code"
            );
            let plan = failure.partial_plan.clone().unwrap_or_else(|| {
                panic!(
                    "a commit failure after ProfileOutcome::Complete must preserve the fully \
                 annotated plan, got {failure:?}"
                )
            });
            assert!(
                !plan.segments.is_empty(),
                "the preserved plan must be the real annotated tree, not empty"
            );
            assert_plan_profile_state(&plan, true);
            assert!(
                any_public_node_has_rows(&plan.segments),
                "the completed-then-downgraded plan must show rows that were actually produced"
            );
            // Deterministic exactly-once execution signal: exactly one row (the single matched `a`) ever
            // flows through the `Create` operator here -- 0 would mean it never ran (a fabricated/zeroed
            // plan masquerading as `Complete`), 2+ would mean it was driven more than once before the
            // downstream commit failure downgraded it to `Partial`.
            let create_node = find_node_by_name(&plan.segments, "Create").unwrap_or_else(|| {
                panic!("expected a `Create` node in the annotated partial plan, got {plan:?}")
            });
            let create_profile = create_node
                .profile
                .clone()
                .expect("checked profiled above by assert_plan_profile_state");
            assert_eq!(
                create_profile.rows, 1,
                "exactly-once signal: exactly one row must have flowed through Create, got \
             {create_profile:?}"
            );
            // Exactly-once signal with teeth against a fresh-collector retry (see the leg's header
            // comment, and B5's identical rationale above): a hypothetical second drive over the same
            // still-uncommitted `WriteTxn`, before the real commit attempt, would see this leg's own
            // `extra` node (staged by THIS drive, read-your-own-writes) and report 2, not 1.
            let seed_scan = find_node_by_name(&plan.segments, "LabelScan").unwrap_or_else(|| {
                panic!("expected a `LabelScan` node in the annotated partial plan, got {plan:?}")
            });
            let seed_profile = seed_scan
                .profile
                .clone()
                .expect("checked profiled above by assert_plan_profile_state");
            assert_eq!(
            seed_profile.rows, 1,
            "exactly-once signal: the seed LabelScan matched exactly one row, got {seed_profile:?}"
        );
            assert_eq!(
            seed_profile.work, 1,
            "exactly-once signal: the seed LabelScan charged exactly one db-hit, got {seed_profile:?}"
        );
            assert!(
                !failure.public_message().contains(secret),
                "public_message() must not leak the secret parameter value"
            );
            assert!(
                !failure.public_message().contains(io_payload.as_str()),
                "public_message() must not leak the actual injected backend I/O payload text"
            );
            assert_one_error_log(&captured, "storage", &[secret, &io_payload]);

            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "leg8 releases every read owner even when PROFILE commit fails"
            );
            let durable_seq = assert_write_lane_after_failed_commit(
                db,
                base_seq,
                base_nodes,
                &[label],
                &["tag", "extraLeg8"],
            );
            assert_governor_restored(&governor, base_gov, "leg8 profile write commit failure");

            drop(borrowed);
            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened_borrowed = reopened_owned.borrow();
            let reopened = reopened_borrowed.handle();
            assert_eq!(
                reopened.commit_seq().unwrap(),
                durable_seq,
                "the failed commit advanced no durable commit_seq"
            );
            assert_eq!(
            reopened.node_count().unwrap(),
            base_nodes,
            "no durable node from the failed commit survives reopen beyond the pre-existing person"
        );
            {
                let cat = reopened.catalog().unwrap();
                assert!(
                    cat.label_id(label).unwrap().is_none(),
                    "the failed commit must not durably intern its label"
                );
                assert_eq!(
                    cat.label_id(person_label).unwrap(),
                    Some(person),
                    "the pre-existing person label survives (it was committed before arming)"
                );
            }
            drop(reopened_borrowed);
            reopened_owned.close().unwrap();
        }

        // ================================================================================================
        // D9. Duplicate `CREATE INDEX`: an already-registered definition returns the exact
        // `IndexAlreadyExists` code with no extra commit/wake and an unchanged durable definition.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg9-duplicate-create-index").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let label = "Leg9Dup05f4";
            let prop = "leg9prop05f4";
            let src = format!("CREATE INDEX ON :{label}({prop})");
            let secret = "SECRET05f4Leg9UnusedDdlParam";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert(
                "leg9UnusedSecret".to_string(),
                Value::Str(secret.to_string()),
            );

            let first = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let (orig_index_id, orig_generation) = match execute_dispatched_statement(
                &src,
                first,
                &params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            )
            .unwrap_or_else(|e| panic!("the first CREATE INDEX must succeed, got {e:?}"))
            {
                StatementOutcome::Ddl {
                    index_id,
                    generation,
                    ..
                } => (index_id, generation),
                other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
            };

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("a duplicate CREATE INDEX must fail, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::IndexAlreadyExists);
            assert!(failure.partial_plan.is_none());
            assert_one_error_log(&captured, "storage", &[secret]);

            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a duplicate CREATE INDEX commits nothing extra"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a duplicate CREATE INDEX wakes nothing extra"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg9 duplicate CREATE INDEX");

            let view = db.snapshot_read().unwrap();
            let cat = RefCatalog::new(&view);
            let label_id = cat.label_id(label).unwrap().unwrap();
            let prop_id = cat.propkey_id(prop).unwrap().unwrap();
            assert_eq!(
                view.index_definition(label_id.get(), prop_id.get())
                    .unwrap(),
                Some((IndexId(orig_index_id), Generation(orig_generation))),
                "the durable definition must be unchanged by the rejected duplicate"
            );
            drop(view);

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // D10. `DROP INDEX` for a never-seen (label, prop): the exact `IndexNotFound` mapping with no
        // dictionary publication, commit, wake, job, or snapshot leak.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg10-drop-index-absent").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let label = "Leg10Absent05f4";
            let prop = "leg10prop05f4";
            let src = format!("DROP INDEX ON :{label}({prop})");
            let secret = "SECRET05f4Leg10UnusedDdlParam";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert(
                "leg10UnusedSecret".to_string(),
                Value::Str(secret.to_string()),
            );

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!("a DROP INDEX for an absent definition must fail, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::IndexNotFound);
            assert!(failure.partial_plan.is_none());
            assert_one_error_log(&captured, "storage", &[secret]);

            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "an absent DROP INDEX commits nothing"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "an absent DROP INDEX wakes nothing"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg10 drop index never-seen name");

            let view = db.snapshot_read().unwrap();
            let cat = RefCatalog::new(&view);
            assert!(
                cat.label_id(label).unwrap().is_none(),
                "must not durably intern the never-seen label"
            );
            assert!(
                cat.propkey_id(prop).unwrap().is_none(),
                "must not durably intern the never-seen prop key"
            );
            drop(view);

            drop(borrowed);
            owned.close().unwrap();
        }

        // ================================================================================================
        // D11. `DROP INDEX` for an already-interned (label, prop) with no index definition: the exact
        // `IndexNotFound` mapping through the *other* production path -- `resolve_names_for_drop`
        // short-circuits on `(BoundLabel::Known, BoundPropKey::Known)` (`grax-query/src/ddl.rs`) with no
        // provisional `WriteTxn`/rollback, so the failure comes straight out of
        // `Database::drop_index`'s own auto-commit `WriteTxn` instead. Materially distinct from D10 (whose
        // never-seen names force the provisional-intern-then-rollback branch) -- both legs are required,
        // neither replaces the other.
        // ================================================================================================
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f4-leg11-drop-index-known-no-definition")
                    .unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            let label = "Leg11Known05f4";
            let prop = "leg11prop05f4";
            {
                let w = db.begin_write().unwrap();
                w.intern_label(label).unwrap();
                w.intern_propkey(prop).unwrap();
                w.commit().unwrap();
            }
            let (label_id, prop_id) = {
                let cat = db.catalog().unwrap();
                (
                    cat.label_id(label).unwrap().unwrap(),
                    cat.propkey_id(prop).unwrap().unwrap(),
                )
            };
            {
                let view = db.snapshot_read().unwrap();
                assert_eq!(
                    view.index_definition(label_id.get(), prop_id.get())
                        .unwrap(),
                    None,
                    "the fixture must not itself have an index definition yet"
                );
            }

            let src = format!("DROP INDEX ON :{label}({prop})");
            let secret = "SECRET05f4Leg11UnusedDdlParam";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert(
                "leg11UnusedSecret".to_string(),
                Value::Str(secret.to_string()),
            );

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let dispatched = dispatch_statement(db, &src)
                .unwrap_or_else(|e| panic!("`{src}` must dispatch, got {e:?}"));
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_dispatched_statement(
                    &src,
                    dispatched,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("the adapter must run exactly once") {
                Ok(o) => panic!(
                "a DROP INDEX for an already-interned but indexless definition must fail, got {o:?}"
            ),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::IndexNotFound);
            assert!(failure.partial_plan.is_none());
            assert_one_error_log(&captured, "storage", &[secret]);

            assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "a DROP INDEX with no definition commits nothing beyond the fixture's own interning"
        );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a DROP INDEX with no definition wakes nothing"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());
            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_governor_restored(&governor, base_gov, "leg11 drop index known no definition");

            let view = db.snapshot_read().unwrap();
            assert_eq!(
                view.index_definition(label_id.get(), prop_id.get())
                    .unwrap(),
                None,
                "still no index definition after the rejected DROP"
            );
            let cat = RefCatalog::new(&view);
            assert_eq!(
                cat.label_id(label).unwrap(),
                Some(label_id),
                "the already-interned label id is unchanged, not re-allocated"
            );
            assert_eq!(
                cat.propkey_id(prop).unwrap(),
                Some(prop_id),
                "the already-interned prop id is unchanged, not re-allocated"
            );
            drop(view);

            drop(borrowed);
            owned.close().unwrap();
        }
    }

    // ====================================================================================================
    // Slice 05f5 -- raw-source composition and final Slice 05 acceptance.
    // Every case below drives the new public
    // `execute_statement` convenience directly, never a manual `dispatch_statement` +
    // `execute_dispatched_statement` pairing (the accepted 05f3/05f4 tests above already cover that
    // lower seam) -- this test has teeth against a broken or bypassed composition specifically.
    // ====================================================================================================

    /// Slice 05f5 review correction, finding 1: a structural, test-local source audit proving
    /// `execute_statement`'s own function body -- isolated by brace-matching from its doc comment and
    /// from every other function in the file, never merely grepped across the whole source where
    /// documentation/other functions would make a raw count meaningless -- is *exactly* the accepted
    /// one-dispatch, one-execute composition, modulo ASCII whitespace.
    ///
    /// A call-substring count alone is bypassable: aliasing the function before calling it --
    /// `let hidden_dispatch = dispatch_statement; drop(hidden_dispatch(db, src));` -- parses/prepares a
    /// source a second time while containing the literal substring `"dispatch_statement("` only once (the
    /// alias's own call site reads `hidden_dispatch(`, not `dispatch_statement(`), so a pure occurrence
    /// count would miss it entirely. Pinning the *whole* isolated body against the exact accepted text
    /// instead rejects any executable addition of any kind -- an alias, a second binding, an extra
    /// statement, a reorder -- while still accepting the exact accepted composition regardless of
    /// incidental formatting (hence the whitespace-insensitive comparison). Reads the real committed
    /// source via `include_str!`, so it cannot drift from what actually ships; adds no production
    /// counter/hook/callback/global of any kind.
    fn assert_execute_statement_dispatches_and_executes_exactly_once() {
        const DISPATCH_SRC: &str = include_str!("../src/dispatch.rs");
        const SIGNATURE: &str = "pub fn execute_statement(";
        const EXPECTED_BODY: &str = "{
    let dispatched = dispatch_statement(db, src).map_err(|e| StatementFailure::new(e.code()))?;
    execute_dispatched_statement(src, dispatched, params, governor, caps, ctx)
}";

        assert_eq!(
            DISPATCH_SRC.matches(SIGNATURE).count(),
            1,
            "expected exactly one `{SIGNATURE}` definition in dispatch.rs"
        );
        let sig_start = DISPATCH_SRC
            .find(SIGNATURE)
            .expect("`execute_statement`'s signature must be present in dispatch.rs");
        let after_sig = &DISPATCH_SRC[sig_start..];
        let body_start = after_sig
            .find('{')
            .expect("`execute_statement`'s signature must be followed by a `{` body");

        // Brace-match from the function's own opening `{` to its own closing `}` -- isolating exactly
        // this function's body, never a following function or a coincidental substring elsewhere.
        let mut depth: i32 = 0;
        let mut body_end = None;
        for (i, c) in after_sig[body_start..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        body_end = Some(body_start + i + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let body_end =
            body_end.expect("unbalanced braces while isolating execute_statement's body");
        let body = &after_sig[body_start..body_end];

        fn strip_ascii_whitespace(s: &str) -> String {
            s.chars().filter(|c| !c.is_ascii_whitespace()).collect()
        }

        assert_eq!(
            strip_ascii_whitespace(body),
            strip_ascii_whitespace(EXPECTED_BODY),
            "execute_statement's body must be exactly the accepted one-dispatch, one-execute \
         composition (whitespace-insensitive) -- no alias, extra statement, or reorder is \
         permitted; got:\n{body}"
        );
    }

    /// Slice 05f5 review correction, finding 1: the shared exact-event core `run_capturing_one_success_log`
    /// and the 05f5 exact-error helper below both build on. Requires **total** cardinality --
    /// `captured.len() == 1`, not merely one event after filtering by target, so a second, differently
    /// targeted event (e.g. an accidental `grax_query::shadow` emission) cannot hide behind the filter --
    /// the one captured event's target exactly `"grax_query::querylog"`, its field-key set exactly
    /// `expected_keys` (no missing key, and critically no *extra* one: `unexpected_schema_field` sneaking
    /// in must fail this), `normalized_statement` exactly [`normalize`]`(src)`, `param_names` exactly the
    /// `Debug` rendering of `params`' sorted names, both raw opt-ins still `"None"`, and `duration_us`/
    /// `plan_hash` at least parseable as `u64` (their exact values are runtime-dependent, so equality
    /// isn't meaningful; parseability alone still rejects a garbled/missing field). Every one of `secrets`
    /// is then scanned against **every** captured event (not just the one matched), and against both each
    /// field's name and its value. Returns the one matched event so success/error callers can assert
    /// their own remaining fields (`status`/`row_count` vs. `status`/`error_kind`).
    fn assert_exact_single_event(
        captured: &[CapturedQueryLogEvent],
        src: &str,
        params: &HashMap<String, Value>,
        expected_keys: &[&str],
        secrets: &[&str],
    ) -> CapturedQueryLogEvent {
        assert_eq!(
            captured.len(),
            1,
            "expected exactly one captured event of any target, got {captured:?}"
        );
        let event = captured[0].clone();
        assert_eq!(
            event.target, "grax_query::querylog",
            "the one captured event must target grax_query::querylog, got {event:?}"
        );

        let mut actual_keys: Vec<&str> = event.fields.keys().map(String::as_str).collect();
        actual_keys.sort_unstable();
        let mut expected_sorted: Vec<&str> = expected_keys.to_vec();
        expected_sorted.sort_unstable();
        assert_eq!(
            actual_keys, expected_sorted,
            "exact field-key set mismatch (no missing or extra key permitted): {event:?}"
        );

        assert_eq!(
            event.fields.get("normalized_statement").map(String::as_str),
            Some(normalize(src).as_str()),
            "normalized_statement must be exactly normalize(src): {event:?}"
        );
        let mut sorted_names: Vec<&str> = params.keys().map(String::as_str).collect();
        sorted_names.sort_unstable();
        assert_eq!(
        event.fields.get("param_names").map(String::as_str),
        Some(format!("{sorted_names:?}").as_str()),
        "param_names must be exactly the Debug rendering of the sorted parameter names: {event:?}"
    );
        assert_eq!(
            event.fields.get("raw_statement").map(String::as_str),
            Some("None"),
            "raw_statement must remain disabled by default: {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_params").map(String::as_str),
            Some("None"),
            "raw_params must remain disabled by default: {event:?}"
        );
        event
            .fields
            .get("duration_us")
            .unwrap()
            .parse::<u64>()
            .unwrap_or_else(|e| panic!("duration_us must parse as u64: {e}, event {event:?}"));
        event
            .fields
            .get("plan_hash")
            .unwrap()
            .parse::<u64>()
            .unwrap_or_else(|e| panic!("plan_hash must parse as u64: {e}, event {event:?}"));

        for secret in secrets {
            for captured_event in captured {
                assert!(
                    !captured_event.target.contains(secret),
                    "event with target {:?} leaked the secret {secret:?} in its target",
                    captured_event.target
                );
                for (field, value) in &captured_event.fields {
                    assert!(
                        !field.contains(secret),
                        "event with target {:?}: field name {field:?} itself leaked the secret \
                     {secret:?}",
                        captured_event.target
                    );
                    assert!(
                        !value.contains(secret),
                        "event with target {:?}: field {field:?} leaked the secret {secret:?}: \
                     {value:?}",
                        captured_event.target
                    );
                }
            }
        }

        event
    }

    /// The exact default-success field-key set (`grax_query::querylog::log_query`'s `Ok` arm) -- no more,
    /// no fewer. Includes the Slice 16a `request_id` correlation field (empty when no id was supplied).
    const SUCCESS_LOG_KEYS: [&str; 9] = [
        "duration_us",
        "normalized_statement",
        "param_names",
        "plan_hash",
        "raw_params",
        "raw_statement",
        "request_id",
        "row_count",
        "status",
    ];

    /// The exact default-error field-key set (`grax_query::querylog::log_query`'s `Err` arm) -- no more,
    /// no fewer. Includes the Slice 16a `request_id` correlation field (empty when no id was supplied).
    const ERROR_LOG_KEYS: [&str; 9] = [
        "duration_us",
        "error_kind",
        "normalized_statement",
        "param_names",
        "plan_hash",
        "raw_params",
        "raw_statement",
        "request_id",
        "status",
    ];

    /// Slice 05f5 review correction, finding 1: run one successful `execute_statement` call under the
    /// test-local query-log capturing subscriber, and assert it produced *exactly* the accepted default
    /// success shape via [`assert_exact_single_event`] -- total event cardinality one, the exact fixed
    /// key set, `status = "ok"`, and `row_count` exactly `expected_row_count` -- before handing the owned
    /// outcome back to the caller for its own outcome-specific assertions. `src`/`params` must be the
    /// exact source/parameters `f` dispatches (so `normalized_statement`/`param_names` can be checked
    /// against them independently of the mapping under test); `secrets` lists every genuine literal value
    /// (an inline literal in the source, or a bound parameter value) this call's fixture actually embeds
    /// -- never a schema identifier (a label/reltype/property-key name), which a normalized statement
    /// legitimately retains.
    fn run_capturing_one_success_log(
        f: impl FnOnce() -> Result<StatementOutcome, StatementFailure>,
        src: &str,
        params: &HashMap<String, Value>,
        expected_row_count: u64,
        secrets: &[&str],
    ) -> Result<StatementOutcome, StatementFailure> {
        let mut outcome = None;
        let captured = capture_query_log_events(|| {
            outcome = Some(f());
        });
        let outcome = outcome.expect("execute_statement must run exactly once");
        assert!(
            outcome.is_ok(),
            "run_capturing_one_success_log is for successful calls only, got {outcome:?}"
        );

        let event = assert_exact_single_event(&captured, src, params, &SUCCESS_LOG_KEYS, secrets);
        assert_eq!(
            event.fields.get("status").map(String::as_str),
            Some("ok"),
            "a successful statement must log status=\"ok\": {event:?}"
        );
        assert_eq!(
            event.fields.get("row_count").map(String::as_str),
            Some(expected_row_count.to_string().as_str()),
            "row_count must be exactly {expected_row_count}: {event:?}"
        );

        outcome
    }

    /// Slice 05f5 review correction, finding 1: a narrowly named 05f5 exact-error helper -- distinct from
    /// the accepted 05f4 `assert_one_error_log` (which this leaves untouched) -- that asserts *exactly*
    /// the default error shape via [`assert_exact_single_event`]: total event cardinality one, the exact
    /// fixed error key set, `status = "error"`, and `error_kind` exactly `expected_error_kind`. Callers
    /// must capture their `execute_statement` call under [`capture_query_log_events`] themselves (rather
    /// than this helper driving the call), since some 05f5 error legs need additional pre-attempt setup
    /// under the same subscriber scope.
    fn assert_exact_one_error_log_05f5(
        captured: &[CapturedQueryLogEvent],
        src: &str,
        params: &HashMap<String, Value>,
        expected_error_kind: &str,
        secrets: &[&str],
    ) {
        let event = assert_exact_single_event(captured, src, params, &ERROR_LOG_KEYS, secrets);
        assert_eq!(
            event.fields.get("status").map(String::as_str),
            Some("error"),
            "a failed statement must log status=\"error\": {event:?}"
        );
        assert_eq!(
            event.fields.get("error_kind").map(String::as_str),
            Some(expected_error_kind),
            "expected the fixed error_kind label {expected_error_kind:?}: {event:?}"
        );
    }

    /// Slice 05f5 review correction, finding 2A: a test-local [`EffectsSink`] that records every
    /// [`CommitEffects`] it consumes, in commit order, behind a shared `Arc<Mutex<Vec<_>>>` a test can
    /// inspect independently of the [`Database`] it is wired into via the existing public
    /// `Database::create_with_limits_and_sink` constructor -- no backend-plus-sink production
    /// constructor or other production hook is added; this is exactly the accepted P7 test/extension seam
    /// `EffectsSink` already exists for.
    struct RecordingEffectsSink05f5(Arc<Mutex<Vec<CommitEffects>>>);

    impl EffectsSink for RecordingEffectsSink05f5 {
        fn consume(&self, effects: CommitEffects) {
            self.0.lock().unwrap().push(effects);
        }
    }

    /// Slice 05f5 review correction, finding 2B: a narrow, test-local source-order proof over the real
    /// storage terminal boundary (never a loose whole-file grep). Phase R 1c keeps the public
    /// `WriteTxn::commit` shape, funnels it through `commit_inner`, and moves the redb commit itself into
    /// the selected adapter. Brace-isolate both production bodies, then require the selected-session
    /// commit, dictionary publication, effects consumption, and scheduler wake exactly once and in that
    /// source order, with exactly one real redb commit in the adapter (ADR-041/048).
    /// This rejects both "effects consumed before/without a durable commit" and "effects published more
    /// than once" -- either would let a failed durable commit still reach effects consumption, or publish
    /// one commit's effects twice -- without adding any production hook: it reads and reasons about the
    /// real source text, never instruments it.
    #[cfg(feature = "backend-redb")]
    fn assert_write_txn_commit_publishes_in_order() {
        const DB_SRC: &str = include_str!("../../grax-storage/src/db.rs");
        const REDB_SRC: &str = include_str!("../../grax-storage/src/kv/redb/mod.rs");

        fn function_body<'a>(source: &'a str, signature: &str) -> &'a str {
            assert_eq!(
                source.matches(signature).count(),
                1,
                "expected exactly one `{signature}` definition"
            );
            let sig_start = source
                .find(signature)
                .unwrap_or_else(|| panic!("`{signature}` must be present"));
            let after_sig = &source[sig_start..];
            let body_start = after_sig
                .find('{')
                .unwrap_or_else(|| panic!("`{signature}` must be followed by a `{{` body"));

            let mut depth: i32 = 0;
            let mut body_end = None;
            for (i, c) in after_sig[body_start..].char_indices() {
                match c {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            body_end = Some(body_start + i + 1);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            &after_sig[body_start..body_end.expect("unbalanced function braces")]
        }

        const COMMIT_SIGNATURE: &str = "pub fn commit(mut self) -> Result<u64, StorageError>";
        let wrapper = function_body(DB_SRC, COMMIT_SIGNATURE);
        assert_eq!(wrapper.matches("self.commit_inner(|| Ok(()))").count(), 1);

        let body = function_body(DB_SRC, "fn commit_inner(");

        const SELECTED_COMMIT: &str = ".commit()?;";
        const DICT_PUBLISH: &str = "self.dict.publish(";
        const EFFECTS_CONSUME: &str = ".consume(";
        const SCHEDULER_WAKE: &str = "self.core.publish_scheduler_wake()";

        for (label, needle) in [
            ("selected-session commit", SELECTED_COMMIT),
            ("dictionary publication", DICT_PUBLISH),
            ("effects consumption", EFFECTS_CONSUME),
            ("scheduler wake", SCHEDULER_WAKE),
        ] {
            let count = body.matches(needle).count();
            assert_eq!(
                count, 1,
                "WriteTxn::commit_inner's body must contain exactly one {label} call ({needle:?}), got \
             {count} in:\n{body}"
            );
        }

        let commit_pos = body.find(SELECTED_COMMIT).unwrap();
        let publish_pos = body.find(DICT_PUBLISH).unwrap();
        let consume_pos = body.find(EFFECTS_CONSUME).unwrap();
        let wake_pos = body.find(SCHEDULER_WAKE).unwrap();

        assert!(
        commit_pos < publish_pos && publish_pos < consume_pos && consume_pos < wake_pos,
        "WriteTxn::commit_inner must run selected-session commit -> dictionary publication -> effects \
         consumption -> scheduler wake, in exactly that source order; got offsets \
         commit={commit_pos} publish={publish_pos} consume={consume_pos} wake={wake_pos} in:\n{body}"
        );

        let adapter_commit =
            function_body(REDB_SRC, "fn commit(self) -> Result<u64, StorageError>");
        assert_eq!(
            adapter_commit
                .matches("self.txn.commit().map_err(io)?;")
                .count(),
            1,
            "selected redb adapter must contain exactly one real durable commit"
        );
    }

    /// Total table cardinality for `index_by_definition`/`index_jobs` after one successful `CREATE
    /// INDEX` (or a rejected duplicate that must leave that exact state unchanged) -- not merely that
    /// the intended definition/job exists, and not merely that `due_index_jobs()`/the next
    /// densely-allocated id are clean. Neither of those typed proofs would catch a real extra durable
    /// row that bypasses both: an `Online` terminal orphan job at a non-adjacent id (never returned by
    /// `due_index_jobs()`, whose state filter is `Building`/`Dropping` only) or an unrelated
    /// `index_by_definition` row for a different `(label, prop)` pair. Reads both families, unfiltered,
    /// through the neutral `Database::index_ddl_rows_for_test` seam from a fresh snapshot of the
    /// committed state; the caller must hold no open read view.
    /// Key/value shapes are the exact durable schema (`grax-storage/src/tables.rs`):
    /// `index_by_definition: (LabelId,PropKeyId) -> (IndexId,Generation)`, both `[u8;8]` big-endian pairs;
    /// `index_jobs: IndexJobId(u32) -> postcard(JobRecord)` (only the job id is inspected here -- the
    /// existing typed read-product/`JobRecord` assertions already cover value contents).
    fn assert_exact_ddl_table_contents(
        db: &Database,
        expected_label: u32,
        expected_prop: u32,
        expected_index_id: u32,
        expected_generation: u32,
        expected_job_id: u32,
        context: &str,
    ) {
        let rows = db
            .index_ddl_rows_for_test()
            .unwrap_or_else(|e| panic!("{context}: listing the DDL table rows failed: {e}"));
        let definitions = rows.definitions;
        let job_ids: Vec<u32> = rows.jobs.iter().map(|(id, _)| *id).collect();

        let expected_key = {
            let mut k = [0u8; 8];
            k[0..4].copy_from_slice(&expected_label.to_be_bytes());
            k[4..8].copy_from_slice(&expected_prop.to_be_bytes());
            k
        };
        let expected_value = {
            let mut v = [0u8; 8];
            v[0..4].copy_from_slice(&expected_index_id.to_be_bytes());
            v[4..8].copy_from_slice(&expected_generation.to_be_bytes());
            v
        };

        assert_eq!(
            definitions,
            vec![(expected_key, expected_value)],
            "{context}: index_by_definition must contain exactly one row -- the intended \
         (label,prop)->(index_id,generation) mapping and nothing else (no unrelated definition, no \
         orphan)"
        );
        assert_eq!(
        job_ids,
        vec![expected_job_id],
        "{context}: index_jobs must contain exactly one row -- the intended job_id and nothing \
         else (no terminal orphan, no adjacent or non-adjacent extra row)"
    );
    }

    /// Slice 05f5 review correction, finding 2: a structural, test-local source proof over the real
    /// committed `grax-query/src/dispatch.rs` (never a loose whole-file grep) that the **read** lane's
    /// `Some(StatementModifier::Explain)` arm inside `execute_dispatched_statement` is *exactly*
    /// render-and-drop. A hidden read execution whose result is simply discarded is itself
    /// side-effect-free (no mutation/commit/wake to observe), so no existing behavioral assertion can
    /// catch it -- only a structural proof over the exact arm body can. Brace-isolates
    /// `execute_dispatched_statement`'s own body from every other function in the file (the same
    /// technique `assert_execute_statement_dispatches_and_executes_exactly_once` uses), requires the read
    /// lane to enter its modifier match directly (an inserted block between `=>` and `match` would break
    /// the exact marker below), brace-isolates that lane's own `Some(StatementModifier::Explain)` arm, and
    /// requires its complete body -- modulo line comments and ASCII whitespace -- to equal exactly
    /// `{ drop(txn); Ok(render_and_log(src, &prepared.physical, params, caps, ctx)) }`. Also rejects any
    /// direct call to `parse_statement(`/`dispatch_statement(`/`crate::execute::execute(`/a bare
    /// `execute(` anywhere in the isolated function body -- the only ways a hidden reparse/redispatch/
    /// re-execution could reach a lower reader. Adds no production hook of any kind.
    fn assert_read_explain_arm_is_render_only() {
        const DISPATCH_SRC: &str = include_str!("../src/dispatch.rs");
        const SIGNATURE: &str = "pub fn execute_dispatched_statement<'db>(";

        assert_eq!(
            DISPATCH_SRC.matches(SIGNATURE).count(),
            1,
            "expected exactly one `{SIGNATURE}` definition in dispatch.rs"
        );
        let sig_start = DISPATCH_SRC
            .find(SIGNATURE)
            .expect("`execute_dispatched_statement`'s signature must be present in dispatch.rs");
        let after_sig = &DISPATCH_SRC[sig_start..];
        let body_start = after_sig
            .find('{')
            .expect("`execute_dispatched_statement`'s signature must be followed by a `{` body");

        // Brace-match from `s[open_at]` (which must itself be `{`) to its own matching `}` -- isolating
        // exactly one balanced block, never a following one or a coincidental substring elsewhere.
        fn brace_isolate(s: &str, open_at: usize) -> &str {
            let mut depth: i32 = 0;
            let mut end = None;
            for (i, c) in s[open_at..].char_indices() {
                match c {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            end = Some(open_at + i + 1);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let end = end.expect("unbalanced braces while brace-isolating a block");
            &s[open_at..end]
        }

        let full_body = brace_isolate(after_sig, body_start);

        // Requirement: no direct call to a lower parser/dispatcher/executor anywhere in this function's
        // own body. The plain `execute(` needle cannot falsely match `execute_logged(`/
        // `execute_profile_logged(`/`execute_write_and_commit_logged(`/
        // `execute_profile_and_commit_logged(`/`execute_ddl(` -- none of those has `execute` immediately
        // followed by `(` (they all continue with `_`), so `execute(` only ever matches a direct,
        // unqualified call to a function literally named `execute`.
        for forbidden in [
            "parse_statement(",
            "dispatch_statement(",
            "crate::execute::execute(",
            "execute(",
        ] {
            assert_eq!(
            full_body.matches(forbidden).count(),
            0,
            "execute_dispatched_statement's body must not directly call `{forbidden}`; got:\n{full_body}"
        );
        }

        // The read lane must enter its modifier match directly -- no block interposed between `=>` and
        // `match`. This exact literal (arrow immediately followed by `match`) is the marker; an inserted
        // block of any kind breaks this exact substring.
        const READ_LANE_MARKER: &str =
            "DispatchedInner::Read { snapshot, prepared } => match prepared.physical.modifier {";
        assert_eq!(
            full_body.matches(READ_LANE_MARKER).count(),
            1,
            "expected exactly one direct `{READ_LANE_MARKER}` read-lane entry in \
         execute_dispatched_statement; got:\n{full_body}"
        );
        let read_lane_start = full_body.find(READ_LANE_MARKER).unwrap();
        // The marker's own last character is the modifier match's opening `{`.
        let read_match_open = read_lane_start + READ_LANE_MARKER.len() - 1;
        let read_modifier_match = brace_isolate(full_body, read_match_open);

        const EXPLAIN_ARM_MARKER: &str = "Some(StatementModifier::Explain) => {";
        assert_eq!(
        read_modifier_match.matches(EXPLAIN_ARM_MARKER).count(),
        1,
        "expected exactly one read-lane `{EXPLAIN_ARM_MARKER}` arm; got:\n{read_modifier_match}"
    );
        let explain_arm_start = read_modifier_match.find(EXPLAIN_ARM_MARKER).unwrap();
        let explain_body_open = explain_arm_start + EXPLAIN_ARM_MARKER.len() - 1;
        let explain_arm_body = brace_isolate(read_modifier_match, explain_body_open);

        // Strip `//`-line comments, then ASCII whitespace, before the exact-body comparison -- the
        // accepted arm carries an explanatory comment the expected literal below does not.
        fn normalized(s: &str) -> String {
            s.lines()
                .map(|line| line.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("")
                .chars()
                .filter(|c| !c.is_ascii_whitespace())
                .collect()
        }

        const EXPECTED_EXPLAIN_ARM_BODY: &str = "{
    drop(snapshot);
    Ok(render_and_log(src, &prepared.physical, params, caps, ctx))
}";

        assert_eq!(
            normalized(explain_arm_body),
            normalized(EXPECTED_EXPLAIN_ARM_BODY),
            "the read lane's Some(StatementModifier::Explain) arm must be exactly render-and-drop \
         (modulo comments/whitespace) -- no hidden executor, topology/catalog construction, fresh \
         transaction, retry, or discarded result may be added; got:\n{explain_arm_body}"
        );
    }

    /// The 05f5 acceptance test: `execute_statement` reproduces every success and failure shape the
    /// accepted lower engine (`dispatch_statement` + `execute_dispatched_statement`) already produces,
    /// through the one raw-source entrypoint, with no second parse/branch/policy layer of its own.
    #[test]
    fn statement_dispatch_populates_every_outcome_variant() {
        // Compile-time ownership proof: the public boundary's `Result` is fully owned (no borrow tied to
        // `db`/`src`/`params`/`governor`/a transaction/view/catalog).
        assert_send_static::<Result<StatementOutcome, StatementFailure>>();

        // Slice 05f5 review correction, finding 1: prove `execute_statement` itself dispatches and
        // executes exactly once, structurally, before any behavioral assertion below -- see this
        // function's own doc comment for why the structural proof is necessary at all.
        assert_execute_statement_dispatches_and_executes_exactly_once();

        // Slice 05f5 review correction, finding 2B: prove `WriteTxn::commit` durably commits before
        // ever publishing dictionary entries, consuming effects, or waking the scheduler, structurally,
        // before any behavioral assertion below.
        #[cfg(feature = "backend-redb")]
        assert_write_txn_commit_publishes_in_order();

        // Slice 05f5 review correction, finding 2: prove the read lane's `EXPLAIN` arm is exactly
        // render-and-drop -- no hidden execution of the read whose discarded result would otherwise be
        // invisible to every behavioral assertion below -- structurally, before any of them.
        assert_read_explain_arm_is_render_only();

        let governor = MemoryGovernor::new(1 << 20);
        let empty_params: HashMap<String, Value> = HashMap::new();

        // ---- Success 1: plain read -> Rows, returned across a dropped-`Database` block boundary ------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-read").unwrap(),
            );
            let label = "Person05f5Read";
            let seed_marker = "Seed05f5Read";
            let src = format!("MATCH (n:{label} {{name: '{seed_marker}'}}) RETURN n.name");

            let outcome = {
                let owned =
                    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
                        .unwrap();
                let borrowed = owned.borrow();
                let db = borrowed.handle();
                let w = db.begin_write().unwrap();
                let person = w.intern_label(label).unwrap();
                let name_key = w.intern_propkey("name").unwrap();
                w.commit().unwrap();
                db.create_node(
                    vec![person],
                    [(name_key, Value::Str(seed_marker.to_string()))]
                        .into_iter()
                        .collect(),
                )
                .unwrap();

                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let result = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    1,
                    &[seed_marker],
                );
                assert_eq!(
                    db.open_read_txn_count(),
                    0,
                    "a returned Rows success retains no read snapshot"
                );
                assert!(!db.write_txn_active());
                assert_eq!(
                    db.commit_seq().unwrap(),
                    base_seq,
                    "a plain read never commits"
                );
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "a plain read never wakes the scheduler"
                );
                drop(borrowed);
                drop(owned);
                result
                // `db` is dropped above; `result` is returned owning everything it needs.
            };
            match outcome.unwrap_or_else(|e| panic!("plain read must succeed, got {e:?}")) {
                StatementOutcome::Rows { columns, rows } => {
                    assert_eq!(columns, vec!["n.name".to_string()]);
                    assert_eq!(rows.len(), 1, "exactly the one seeded node matches");
                    assert!(
                        matches!(&rows[0][0], ResultCell::Value(Value::Str(s)) if s == seed_marker),
                        "expected the seeded node's own name, got {:?}",
                        rows[0]
                    );
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            authority.checked_cleanup().unwrap();
        }

        // ---- Success 2: plain write -> Write, durable mutation + commit exactly once, writer released -
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-write").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let label = "Person05f5Write";
            let write_marker = "Marker05f5PlainWrite";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("CREATE (n:{label} {{name: '{write_marker}'}}) RETURN n.name");

            let outcome = run_capturing_one_success_log(
                || {
                    execute_statement(
                        db,
                        &src,
                        &empty_params,
                        &governor,
                        Caps::default(),
                        QueryLogCtx::default(),
                    )
                },
                &src,
                &empty_params,
                1,
                &[write_marker],
            );
            match outcome.unwrap_or_else(|e| panic!("plain write must succeed, got {e:?}")) {
                StatementOutcome::Write { columns, rows } => {
                    assert_eq!(columns, vec!["n.name".to_string()]);
                    assert_eq!(
                        rows.len(),
                        1,
                        "exactly the one intended row for the created node"
                    );
                    assert!(
                        matches!(&rows[0][0], ResultCell::Value(Value::Str(s)) if s == write_marker),
                        "expected the just-created node's own name, got {:?}",
                        rows[0]
                    );
                }
                other => panic!("expected StatementOutcome::Write, got {other:?}"),
            }
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(
                !db.write_txn_active(),
                "the writer is released after a returned success"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq + 1,
                "a plain write advances commit_seq exactly once"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes + 1,
                "a plain write durably creates exactly the intended node"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a plain write never wakes the scheduler"
            );

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Success 3: plain CREATE INDEX -> Ddl, one durable definition/job, commit + wake once -----
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-ddl").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let label = "Person05f5Ddl";
            let prop = "name05f5";
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_nodes = db.node_count().unwrap();
            let src = format!("CREATE INDEX ON :{label}({prop})");

            let outcome = run_capturing_one_success_log(
                || {
                    execute_statement(
                        db,
                        &src,
                        &empty_params,
                        &governor,
                        Caps::default(),
                        QueryLogCtx::default(),
                    )
                },
                &src,
                &empty_params,
                0,
                &[], // no literal value: :{label}({prop}) names schema identifiers only
            );
            let (job_id, index_id, generation) =
                match outcome.unwrap_or_else(|e| panic!("plain DDL must succeed, got {e:?}")) {
                    StatementOutcome::Ddl {
                        job_id,
                        index_id,
                        generation,
                        state,
                    } => {
                        assert_eq!(
                            state,
                            IndexJobState::Building,
                            "a freshly registered CREATE INDEX starts Building"
                        );
                        (job_id, index_id, generation)
                    }
                    other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
                };
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq + 1,
                "DDL registration commits exactly once"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes + 1,
                "DDL registration wakes the scheduler exactly once"
            );
            assert_eq!(
                db.node_count().unwrap(),
                base_nodes,
                "DDL registration never touches graph data"
            );

            let view = db.snapshot_read().unwrap();
            let rec = view
                .index_job(job_id)
                .unwrap()
                .expect("the registered job must durably exist");
            let cat = RefCatalog::new(&view);
            let label_id = cat
                .label_id(label)
                .unwrap()
                .expect("the DDL's label must be durably interned");
            let prop_id = cat
                .propkey_id(prop)
                .unwrap()
                .expect("the DDL's property key must be durably interned");
            assert_eq!(rec.index_id, IndexId(index_id));
            assert_eq!(rec.generation, Generation(generation));
            assert_eq!(
                rec.kind,
                JobKind::Create,
                "a plain CREATE INDEX registers a Create job"
            );
            assert_eq!(
                rec.status,
                JobStatus::Building,
                "a freshly registered job's own record starts Building"
            );
            assert_eq!(
                rec.label, label_id,
                "the job record names exactly this DDL's label"
            );
            assert_eq!(
                rec.prop, prop_id,
                "the job record names exactly this DDL's property key"
            );
            assert_eq!(
                view.index_definition(label_id.get(), prop_id.get())
                    .unwrap(),
                Some((IndexId(index_id), Generation(generation))),
                "one durable index definition must exist for exactly this DDL"
            );

            // Slice 05f5 review correction, finding 2A: total job cardinality, not merely "this job
            // exists" -- exactly the one durable due job this DDL registered, and no candidate row at
            // the very next densely-allocated id (a second, extra `Building` row registered alongside
            // the returned one would otherwise go unnoticed).
            assert_eq!(
                db.due_index_jobs().unwrap(),
                vec![IndexJobId(job_id)],
                "exactly one durable due job must exist after one successful CREATE INDEX"
            );
            let next_job_id = job_id
                .checked_add(1)
                .expect("job_id + 1 must not overflow u32 in this fixture");
            assert_eq!(
                view.index_job(next_job_id).unwrap(),
                None,
                "no job must exist at the very next densely-allocated candidate id"
            );
            drop(view);

            // Total table cardinality, not merely "the intended row exists" -- exactly one
            // index_by_definition row and one index_jobs row, and nothing else, immediately after one
            // successful CREATE INDEX.
            assert_exact_ddl_table_contents(
                db,
                label_id.get(),
                prop_id.get(),
                index_id,
                generation,
                job_id,
                "05f5 success-ddl",
            );
            drop(borrowed);
            drop(owned);
        }

        // ---- Success 4: EXPLAIN over a read, a write, and DDL -> unprofiled Plan, never mutating ------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-explain").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let seed_label = "Person05f5Explain";
            let seed_marker = "Seed05f5Explain";
            {
                let w = db.begin_write().unwrap();
                let person = w.intern_label(seed_label).unwrap();
                let name_key = w.intern_propkey("name").unwrap();
                w.commit().unwrap();
                db.create_node(
                    vec![person],
                    [(name_key, Value::Str(seed_marker.to_string()))]
                        .into_iter()
                        .collect(),
                )
                .unwrap();
            }

            // EXPLAIN over a read.
            {
                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let base_nodes = db.node_count().unwrap();
                let src = format!(
                    "EXPLAIN MATCH (n:{seed_label} {{name: '{seed_marker}'}}) RETURN n.name"
                );
                let outcome = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    0,
                    &[seed_marker],
                );
                let plan = plan_of(
                    outcome.unwrap_or_else(|e| panic!("EXPLAIN read must succeed, got {e:?}")),
                );
                assert_plan_profile_state(&plan, false);
                assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "EXPLAIN never wakes the scheduler"
                );
                assert_eq!(
                    db.node_count().unwrap(),
                    base_nodes,
                    "EXPLAIN never mutates graph data"
                );
                assert_eq!(db.open_read_txn_count(), 0);
                assert!(!db.write_txn_active());
            }

            // EXPLAIN over a write: no mutation, no provisional/durable dictionary entry, no commit/wake.
            {
                let ghost_label = "ExplainGhost05f5";
                let ghost_prop = "explainghostprop05f5";
                let ghost_marker = "ExplainWriteMarker05f5";
                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let base_nodes = db.node_count().unwrap();
                let src =
                    format!("EXPLAIN CREATE (n:{ghost_label} {{{ghost_prop}: '{ghost_marker}'}})");
                let outcome = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    0,
                    &[ghost_marker],
                );
                let plan = plan_of(
                    outcome.unwrap_or_else(|e| panic!("EXPLAIN write must succeed, got {e:?}")),
                );
                assert_plan_profile_state(&plan, false);
                assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "EXPLAIN never wakes the scheduler"
                );
                assert_eq!(
                    db.node_count().unwrap(),
                    base_nodes,
                    "EXPLAIN never mutates graph data, even for a CREATE it wraps"
                );
                assert_eq!(db.open_read_txn_count(), 0);
                assert!(!db.write_txn_active());
                let view = db.snapshot_read().unwrap();
                let cat = RefCatalog::new(&view);
                assert!(
                    cat.label_id(ghost_label).unwrap().is_none(),
                    "EXPLAIN must never intern the label it renders"
                );
                assert!(
                    cat.propkey_id(ghost_prop).unwrap().is_none(),
                    "EXPLAIN must never intern the property key it renders"
                );
                drop(view);
            }

            // EXPLAIN over DDL: no index/job, no dictionary entry, no commit/wake.
            {
                let ghost_label = "ExplainDdlGhost05f5";
                let ghost_prop = "explainddlprop05f5";
                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let src = format!("EXPLAIN CREATE INDEX ON :{ghost_label}({ghost_prop})");
                let outcome = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    0,
                    &[], // no literal value: :{ghost_label}({ghost_prop}) names schema identifiers only
                );
                let plan = plan_of(
                    outcome.unwrap_or_else(|e| panic!("EXPLAIN DDL must succeed, got {e:?}")),
                );
                assert_plan_profile_state(&plan, false);
                assert_eq!(db.commit_seq().unwrap(), base_seq, "EXPLAIN never commits");
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "EXPLAIN never wakes the scheduler, even for the DDL it wraps"
                );
                assert_eq!(db.open_read_txn_count(), 0);
                assert!(!db.write_txn_active());
                let view = db.snapshot_read().unwrap();
                let cat = RefCatalog::new(&view);
                assert!(
                    cat.label_id(ghost_label).unwrap().is_none(),
                    "EXPLAIN CREATE INDEX must never intern its label"
                );
                assert!(
                    cat.propkey_id(ghost_prop).unwrap().is_none(),
                    "EXPLAIN CREATE INDEX must never intern its property key"
                );
                drop(view);
            }

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Success 5: PROFILE read and write -> profiled Plan; write mutates + commits exactly once -
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-profile").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let seed_label = "Person05f5Profile";
            let seed_marker = "Seed05f5Profile";
            {
                let w = db.begin_write().unwrap();
                let person = w.intern_label(seed_label).unwrap();
                let name_key = w.intern_propkey("name").unwrap();
                w.commit().unwrap();
                db.create_node(
                    vec![person],
                    [(name_key, Value::Str(seed_marker.to_string()))]
                        .into_iter()
                        .collect(),
                )
                .unwrap();
            }

            // PROFILE read.
            {
                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let src = format!(
                    "PROFILE MATCH (n:{seed_label} {{name: '{seed_marker}'}}) RETURN n.name"
                );
                let outcome = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    1,
                    &[seed_marker],
                );
                let plan = plan_of(
                    outcome.unwrap_or_else(|e| panic!("PROFILE read must succeed, got {e:?}")),
                );
                assert_plan_profile_state(&plan, true);
                assert_eq!(
                    db.commit_seq().unwrap(),
                    base_seq,
                    "PROFILE of a read never commits"
                );
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "PROFILE of a read never wakes the scheduler"
                );
                assert_eq!(db.open_read_txn_count(), 0);
                assert!(!db.write_txn_active());
            }

            // PROFILE write: distinguishable mutation + commit exactly once, no double-drive, no leak.
            {
                let profile_marker = "Marker05f5ProfileWrite";
                let base_seq = db.commit_seq().unwrap();
                let base_wakes = db.post_commit_wake_count();
                let base_nodes = db.node_count().unwrap();
                let src = format!("PROFILE CREATE (n:{seed_label} {{name: '{profile_marker}'}})");
                let outcome = run_capturing_one_success_log(
                    || {
                        execute_statement(
                            db,
                            &src,
                            &empty_params,
                            &governor,
                            Caps::default(),
                            QueryLogCtx::default(),
                        )
                    },
                    &src,
                    &empty_params,
                    // A bare `CREATE` (no `RETURN`) still logs row_count = 1: the `Create` operator's
                    // own single pulled row for the one node it creates, never stripped down to 0 --
                    // only a `Projection`/`RETURN` chooses which columns survive, not whether the row
                    // itself counts. Verified empirically against the accepted, unmodified production
                    // executor (never guessed).
                    1,
                    &[profile_marker],
                );
                let plan = plan_of(
                    outcome.unwrap_or_else(|e| panic!("PROFILE write must succeed, got {e:?}")),
                );
                assert_plan_profile_state(&plan, true);
                assert_eq!(
                    db.commit_seq().unwrap(),
                    base_seq + 1,
                    "PROFILE write commits exactly once"
                );
                assert_eq!(
                    db.node_count().unwrap(),
                    base_nodes + 1,
                    "PROFILE write's mutation happens exactly once (no double-run)"
                );
                assert_eq!(
                    db.post_commit_wake_count(),
                    base_wakes,
                    "a write never wakes the scheduler"
                );
                assert_eq!(db.open_read_txn_count(), 0);
                assert!(!db.write_txn_active(), "PROFILE write releases its writer");
            }

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Effects cardinality (finding 2A): a test-local recording EffectsSink, wired through the
        // accepted public `Database::create_with_limits_and_sink` constructor (no production hook of
        // any kind), proves exactly-once effects consumption on a successful wrapper commit and none on
        // a failed one. A baseline length is recorded immediately before each call under test and
        // compared by exact delta, accounting for any setup commits rather than assuming an absolute
        // count. --------------------------------------------------------------------------------------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-effects-write").unwrap(),
            );
            let records: Arc<Mutex<Vec<CommitEffects>>> = Arc::new(Mutex::new(Vec::new()));
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create_with_limits_and_sink(
                    path,
                    WriteLimits::default(),
                    Box::new(RecordingEffectsSink05f5(records.clone())),
                )
            })
            .unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            // A successful plain write must produce exactly one additional CommitEffects record, whose
            // commit_seq matches the database's own committed sequence.
            let write_marker = "Marker05f5EffectsWrite";
            let label = "Person05f5EffectsWrite";
            let src = format!("CREATE (n:{label} {{name: '{write_marker}'}})");
            let baseline = records.lock().unwrap().len();
            let outcome = execute_statement(
                db,
                &src,
                &empty_params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            );
            assert!(
                matches!(outcome, Ok(StatementOutcome::Write { .. })),
                "the plain write must succeed, got {outcome:?}"
            );
            let after_write_seq = db.commit_seq().unwrap();
            {
                let recorded = records.lock().unwrap();
                assert_eq!(
                    recorded.len(),
                    baseline + 1,
                    "one successful plain write must produce exactly one additional CommitEffects \
                 record"
                );
                assert_eq!(
                    recorded.last().unwrap().commit_seq,
                    after_write_seq,
                    "the recorded CommitEffects' commit_seq must match the database's committed \
                 sequence"
                );
            }

            // An ordinary execution failure must produce no additional effects record.
            let baseline = records.lock().unwrap().len();
            let exec_secret = "SecretEffects05f5ExecFail";
            let exec_src = "RETURN 1 SKIP $effectsExecSecret";
            let mut exec_params: HashMap<String, Value> = HashMap::new();
            exec_params.insert(
                "effectsExecSecret".to_string(),
                Value::Str(exec_secret.to_string()),
            );
            let exec_outcome = execute_statement(
                db,
                exec_src,
                &exec_params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            );
            assert!(
                exec_outcome.is_err(),
                "an invalid SKIP must fail execution, got {exec_outcome:?}"
            );
            assert_eq!(
                records.lock().unwrap().len(),
                baseline,
                "an ordinary execution failure must produce no additional effects record"
            );

            drop(borrowed);
            owned.close().unwrap();
        }
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-effects-ddl").unwrap(),
            );
            let records: Arc<Mutex<Vec<CommitEffects>>> = Arc::new(Mutex::new(Vec::new()));
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create_with_limits_and_sink(
                    path,
                    WriteLimits::default(),
                    Box::new(RecordingEffectsSink05f5(records.clone())),
                )
            })
            .unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            // A successful CREATE INDEX must produce exactly one additional effects record.
            let label = "Person05f5EffectsDdl";
            let prop = "name05f5effects";
            let src = format!("CREATE INDEX ON :{label}({prop})");
            let baseline = records.lock().unwrap().len();
            let outcome = execute_statement(
                db,
                &src,
                &empty_params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            );
            assert!(
                matches!(outcome, Ok(StatementOutcome::Ddl { .. })),
                "the plain CREATE INDEX must succeed, got {outcome:?}"
            );
            assert_eq!(
            records.lock().unwrap().len(),
            baseline + 1,
            "one successful CREATE INDEX must produce exactly one additional CommitEffects record"
        );

            // The rejected duplicate CREATE INDEX must produce no additional effects record.
            let baseline = records.lock().unwrap().len();
            let dup_outcome = execute_statement(
                db,
                &src,
                &empty_params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            );
            assert!(
                dup_outcome.is_err(),
                "a duplicate CREATE INDEX must fail, got {dup_outcome:?}"
            );
            assert_eq!(
                records.lock().unwrap().len(),
                baseline,
                "the rejected duplicate CREATE INDEX must produce no additional effects record"
            );

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Success 6 (Slice 05f5 review correction, findings 1 & 2): a wrapper-driven fixture that
        // proves (a) the logged `param_names` reflect the real *sorted* order of a HashMap whose native
        // iteration order is proven, before execution, to differ from sorted order -- every other
        // fixture in this test has zero or one parameter, so a removed `param_names.sort_unstable()`
        // would otherwise go undetected -- and (b) the logged `plan_hash` equals the exact,
        // independently computed hash for the dispatched source, not merely some value that happens to
        // parse as a `u64`, across two structurally distinct sources on a fresh, empty database.
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-success-param-order-and-hash").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();

            const HASH_SRC_A: &str = "RETURN 1";
            const HASH_SRC_B: &str = "MATCH (n) RETURN n";

            // Test-only oracle (finding 2): parse, prepare against one selected read view, and hash the
            // rendered plan -- the same accepted seams `execute_statement`/`log_query` use internally,
            // called independently here so this fixture cannot pass merely because production leaves
            // `plan_hash` syntactically u64-shaped. This extra parse/prepare never touches the
            // production `execute_statement` call below, and its own selected view is released (by
            // scope exit) before this function returns.
            fn oracle_plan_hash(db: &Database, src: &str) -> u64 {
                let parsed = parse_statement(src)
                    .unwrap_or_else(|e| panic!("oracle fixture `{src}` must parse, got {e:?}"));
                let view = db.snapshot_read().unwrap();
                let prepared = prepare_statement(&parsed, &view)
                    .unwrap_or_else(|e| panic!("oracle fixture `{src}` must prepare, got {e:?}"));
                plan_hash(&render_plan(&prepared.physical))
            }

            assert_eq!(
                db.open_read_txn_count(),
                0,
                "no read owner is held before the plan-hash oracle runs"
            );
            let expected_hash_a = oracle_plan_hash(db, HASH_SRC_A);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the oracle's own selected read view for source A is released before the next step"
            );
            let expected_hash_b = oracle_plan_hash(db, HASH_SRC_B);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "the oracle's own selected read view for source B is released before the next step"
            );
            assert_ne!(
                expected_hash_a, expected_hash_b,
                "the two structurally distinct oracle sources must hash differently, else a \
             constant-replacement `plan_hash` could satisfy both"
            );

            // ---- finding 1: a real HashMap whose native key order is proven to differ from sorted -----
            let mut params: HashMap<String, Value> = HashMap::new();
            let secret_value = "Secret05f5ParamOrderingValue";
            params.insert("z_param".to_string(), Value::Str(secret_value.to_string()));

            let mut native_names: Vec<String> = params.keys().cloned().collect();
            let mut sorted_names: Vec<String> = native_names.clone();
            sorted_names.sort_unstable();
            let mut extra = 0u32;
            while native_names == sorted_names {
                assert!(
                    params.len() < 64,
                    "could not obtain a HashMap whose native key iteration order differs from \
                 sorted order within a bounded 64 unique keys"
                );
                extra += 1;
                params.insert(format!("p{extra:02}"), Value::Int(i64::from(extra)));
                native_names = params.keys().cloned().collect();
                sorted_names = native_names.clone();
                sorted_names.sort_unstable();
            }
            assert!(
                params.len() >= 2,
                "the differing-order fixture must supply at least two parameters, got {}",
                params.len()
            );
            // The precondition this whole fixture exists to prove: if this ever equalled
            // `sorted_names`, the assertion below would have no teeth against a removed
            // `param_names.sort_unstable()`.
            assert_ne!(
                native_names, sorted_names,
                "fixture precondition failed: this exact map's native key iteration order must \
             differ from sorted order"
            );
            // `params` is never mutated again below: HashMap iteration order is stable while the map
            // itself is not mutated, so `native_names` above is the exact order `log_query` sees when
            // it later calls `params.keys()` on this same map instance.

            // ---- drive HASH_SRC_A with the multi-parameter map, capturing the logged event directly --
            let mut outcome_a = None;
            let captured_a = capture_query_log_events(|| {
                outcome_a = Some(execute_statement(
                    db,
                    HASH_SRC_A,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let outcome_a = outcome_a.expect("execute_statement must run exactly once");
            match outcome_a.unwrap_or_else(|e| {
                panic!("`{HASH_SRC_A}` with extra params must succeed, got {e:?}")
            }) {
                StatementOutcome::Rows { rows, .. } => {
                    assert_eq!(rows.len(), 1, "RETURN 1 yields exactly one row");
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            // `assert_exact_single_event` independently recomputes the sorted names from `params` and
            // requires the logged `param_names` to equal that Debug rendering exactly -- the teeth for
            // finding 1, now exercised against a map whose native order provably differs from it.
            let event_a = assert_exact_single_event(
                &captured_a,
                HASH_SRC_A,
                &params,
                &SUCCESS_LOG_KEYS,
                &[secret_value],
            );
            assert_eq!(event_a.fields.get("status").map(String::as_str), Some("ok"));
            assert_eq!(
                event_a.fields.get("row_count").map(String::as_str),
                Some("1")
            );
            let logged_hash_a: u64 = event_a
                .fields
                .get("plan_hash")
                .unwrap()
                .parse()
                .unwrap_or_else(|e| panic!("plan_hash must parse as u64: {e}, event {event_a:?}"));
            assert_eq!(
                logged_hash_a, expected_hash_a,
                "the logged plan_hash for `{HASH_SRC_A}` must equal the independently computed \
             oracle hash, not merely be some u64-parseable value"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());

            // ---- drive HASH_SRC_B with no parameters on the same fresh, still-empty database ----------
            let empty_params_b: HashMap<String, Value> = HashMap::new();
            let mut outcome_b = None;
            let captured_b = capture_query_log_events(|| {
                outcome_b = Some(execute_statement(
                    db,
                    HASH_SRC_B,
                    &empty_params_b,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let outcome_b = outcome_b.expect("execute_statement must run exactly once");
            match outcome_b.unwrap_or_else(|e| {
                panic!("`{HASH_SRC_B}` on a fresh database must succeed, got {e:?}")
            }) {
                StatementOutcome::Rows { rows, .. } => {
                    assert_eq!(
                        rows.len(),
                        0,
                        "MATCH (n) RETURN n on a fresh, node-free database yields zero rows"
                    );
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            let event_b = assert_exact_single_event(
                &captured_b,
                HASH_SRC_B,
                &empty_params_b,
                &SUCCESS_LOG_KEYS,
                &[],
            );
            assert_eq!(event_b.fields.get("status").map(String::as_str), Some("ok"));
            assert_eq!(
                event_b.fields.get("row_count").map(String::as_str),
                Some("0")
            );
            let logged_hash_b: u64 = event_b
                .fields
                .get("plan_hash")
                .unwrap()
                .parse()
                .unwrap_or_else(|e| panic!("plan_hash must parse as u64: {e}, event {event_b:?}"));
            assert_eq!(
                logged_hash_b, expected_hash_b,
                "the logged plan_hash for `{HASH_SRC_B}` must equal the independently computed \
             oracle hash, not merely be some u64-parseable value"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Failure 1 (Parse): a malformed source with a unique inline sentinel ----------------------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-parse").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let sentinel = "SentinelParse05f5Xy9k";
            let src = format!("MATCH (a:{sentinel}"); // unterminated: no closing paren, no RETURN
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_statement(
                    db,
                    &src,
                    &empty_params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let failure = match outcome.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("a malformed source must fail to parse, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::SyntaxError,
                "a malformed source classifies as the literal SyntaxError"
            );
            assert!(
                failure.partial_plan.is_none(),
                "a parse failure has no plan to report"
            );
            assert!(
                !failure.public_message().contains(sentinel),
                "public_message() must not leak the sentinel"
            );
            // Slice 05f5 review correction, finding 1C: the WHOLE captured vector must be empty -- not
            // merely zero events after filtering by target, which would let a differently targeted
            // event escape this zero-event path unnoticed.
            assert!(
            captured.is_empty(),
            "a parse failure occurs before any physical statement exists; no fabricated event of \
             any target, got {captured:?}"
        );
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "a parse failure acquires no read snapshot"
            );
            assert!(
                !db.write_txn_active(),
                "a parse failure acquires no write transaction"
            );
            assert_eq!(db.commit_seq().unwrap(), base_seq);
            assert_eq!(db.post_commit_wake_count(), base_wakes);

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Failure 2 (Bind): a valid statement with an undefined variable + unique sentinel ---------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-bind").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let sentinel = "SentinelBindWrite05f5Qz7";
            let src = format!("MATCH (a) SET a.x = {sentinel}");
            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_statement(
                    db,
                    &src,
                    &empty_params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let failure = match outcome.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("an undefined variable must fail to bind, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::UndefinedVariable,
                "an undefined variable classifies as the literal UndefinedVariable"
            );
            assert!(
                failure.partial_plan.is_none(),
                "a bind failure has no plan to report"
            );
            assert!(!failure.public_message().contains(sentinel));
            // Slice 05f5 review correction, finding 1C: the whole captured vector must be empty.
            assert!(
                captured.is_empty(),
                "a bind failure occurs before execution; no fabricated event of any target, got \
             {captured:?}"
            );
            assert!(
                !db.write_txn_active(),
                "the selected write owner was released on bind failure"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a failed write dispatch never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a failed write dispatch never wakes the scheduler"
            );

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Failure 3 (Acquisition): the only admitted read slot is held; retry succeeds after release
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-acquisition").unwrap(),
            );
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create_with_limits(
                    path,
                    WriteLimits {
                        max_open_read_txns: 1,
                        ..WriteLimits::default()
                    },
                )
            })
            .unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let sentinel = "SentinelAcquire05f5Vb4m";
            let src = format!("MATCH (n:{sentinel}) RETURN n");

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();

            let held = db.begin_read().unwrap();
            assert_eq!(db.open_read_txn_count(), 1, "the one read slot is held");

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_statement(
                    db,
                    &src,
                    &empty_params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let failure = match outcome.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("a saturated read admission must refuse acquisition, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::Busy,
                "a saturated read slot classifies as the literal Busy code"
            );
            assert!(
                failure.partial_plan.is_none(),
                "an acquisition failure has no plan to report"
            );
            // Slice 05f5 review correction, finding 1C: the whole captured vector must be empty.
            assert!(
            captured.is_empty(),
            "an acquisition failure occurs before any physical statement exists; no fabricated \
             event of any target, got {captured:?}"
        );
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "still just the one held slot -- no hidden second snapshot"
            );
            assert!(!db.write_txn_active());

            // `commit_seq()`/`post_commit_wake_count()` open their own snapshot, which would itself be
            // refused `Busy` while the sole slot is held -- check them only once it is released.
            drop(held);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "releasing the held owner frees the slot"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a Busy-refused acquisition never commits"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a Busy-refused acquisition never wakes the scheduler"
            );

            // The exact same source retries and succeeds once the slot is free.
            let retried = run_capturing_one_success_log(
                || {
                    execute_statement(
                        db,
                        &src,
                        &empty_params,
                        &governor,
                        Caps::default(),
                        QueryLogCtx::default(),
                    )
                },
                &src,
                &empty_params,
                0,
                &[], // `sentinel` here names the pattern's label (a schema identifier), not a literal
            );
            match retried.unwrap_or_else(|e| {
                panic!("the retry must succeed once the slot is free, got {e:?}")
            }) {
                StatementOutcome::Rows { rows, .. } => {
                    assert_eq!(rows.len(), 0, "no such node exists")
                }
                other => panic!("expected StatementOutcome::Rows, got {other:?}"),
            }
            assert_eq!(db.open_read_txn_count(), 0);

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Failure 4 (Execution): a bound secret parameter drives an ordinary execution error -------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-execution").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let secret = "SecretExec05f5Nq2p";
            let src = "RETURN 1 SKIP $execSecret";
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("execSecret".to_string(), Value::Str(secret.to_string()));

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_statement(
                    db,
                    src,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let failure = match outcome.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("an invalid SKIP must fail execution, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::InvalidArgument,
                "InvalidSkipLimit classifies as the literal InvalidArgument"
            );
            assert!(
                failure.partial_plan.is_none(),
                "an ordinary execution failure has no plan to report"
            );
            assert!(!failure.public_message().contains(secret));
            assert_exact_one_error_log_05f5(
                &captured,
                src,
                &params,
                "invalid_skip_limit",
                &[secret],
            );

            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "an ordinary execution failure never commits"
            );
            assert_eq!(db.post_commit_wake_count(), base_wakes);
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());
            assert_governor_restored(&governor, base_gov, "05f5 execution failure");

            drop(borrowed);
            owned.close().unwrap();
        }

        // ---- Failure 5 (Commit): a plain write's durable commit fails through an armed fault plan ----
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-commit").unwrap(),
            );
            let (owned, plan) = open_backend_05f4(&authority);
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let io_payload = "INJECTEDIOPAYLOAD05f5CommitFail-7c3e9a".to_string();

            let secret = "SECRET05f5CommitFailParam";
            let label = "Commit05f5Fail";
            let prop = "tag";
            let src = format!("CREATE (n:{label} {{{prop}: $commitSecret}})");
            let mut params: HashMap<String, Value> = HashMap::new();
            params.insert("commitSecret".to_string(), Value::Str(secret.to_string()));

            // Slice 05f5 review correction, finding 3: retain a pre-attempt catalog handle from this
            // SAME `Database` -- `Database::catalog()` returns a `StoreCatalog`, which consults the
            // shared, process-wide `DictCache` as a fast path (ADR-041) before ever falling back to a
            // durable table read; `RefCatalog` (used elsewhere in this file) deliberately bypasses that
            // cache, so it is the wrong instrument here -- only a `StoreCatalog` can observe a defect that
            // pollutes the live cache without ever landing durably. `db` is freshly created and nothing
            // else has interned anything on it yet, so the dense per-namespace allocator's own starting
            // point makes this failed CREATE's staged intern candidates exactly `LabelId(0)` (for
            // `label`) and `PropKeyId(0)` (for `prop`) -- derived, not guessed. Retaining this handle
            // holds exactly one read owner across the whole attempt, accounted for explicitly below
            // rather than folded silently into the usual "zero read owners" success/failure baseline.
            let pre_attempt_catalog = db.catalog().unwrap();
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "the intentionally retained pre-attempt catalog holds exactly one read owner"
            );
            const STAGED_LABEL_ID: LabelId = LabelId(0);
            const STAGED_PROP_ID: PropKeyId = PropKeyId(0);
            assert_staged_dictionary_absent(
                &pre_attempt_catalog,
                label,
                &[],
                &[prop],
                "05f5 commit failure, pre-attempt",
            );
            assert_staged_reverse_dictionary_absent(
                &pre_attempt_catalog,
                &[STAGED_LABEL_ID],
                &[],
                &[STAGED_PROP_ID],
                "05f5 commit failure, pre-attempt",
            );

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();
            let base_gov = governor_snapshot(&governor);

            plan.arm_next_commit_failure_with_payload(io_payload.clone());
            let mut outcome = None;
            let captured = capture_query_log_events(|| {
                outcome = Some(execute_statement(
                    db,
                    &src,
                    &params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });

            let failure = match outcome.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("expected a durable commit failure, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(
                failure.code,
                ErrorCode::IoError,
                "a failed durable commit reports the delegated stable storage code"
            );
            assert!(
                failure.partial_plan.is_none(),
                "a plain write commit failure has no plan to report"
            );
            assert!(
                !failure.public_message().contains(secret),
                "public_message() must not leak the bound parameter secret"
            );
            assert!(
                !failure.public_message().contains(io_payload.as_str()),
                "public_message() must not leak the actual injected backend I/O payload text"
            );
            assert_exact_one_error_log_05f5(
                &captured,
                &src,
                &params,
                "storage",
                &[secret, &io_payload],
            );

            assert_no_wake_or_leaked_writer_05f4(db, base_wakes);
            assert_eq!(
            db.open_read_txn_count(),
            1,
            "every WRITE-lane read owner is released even when the backend commit fails -- only \
             the intentionally retained pre-attempt catalog's one snapshot remains"
        );
            let durable_seq =
                assert_write_lane_after_failed_commit(db, base_seq, 0, &[label], &[prop]);
            assert_governor_restored(&governor, base_gov, "05f5 commit failure");

            // Slice 05f5 review correction, finding 3: while the ORIGINAL `Database` -- whose live
            // dictionary cache a premature pre-commit publish would have polluted -- and the pre-attempt
            // catalog are both still alive, prove both directions remain absent through the retained
            // pre-attempt catalog AND a fresh post-attempt catalog (both back the same shared cache, but
            // a defect could in principle surface through only one of the two backing views).
            assert_staged_dictionary_absent(
                &pre_attempt_catalog,
                label,
                &[],
                &[prop],
                "05f5 commit failure, post-attempt (pre-attempt catalog)",
            );
            assert_staged_reverse_dictionary_absent(
                &pre_attempt_catalog,
                &[STAGED_LABEL_ID],
                &[],
                &[STAGED_PROP_ID],
                "05f5 commit failure, post-attempt (pre-attempt catalog)",
            );
            let fresh_catalog = db.catalog().unwrap();
            assert_staged_dictionary_absent(
                &fresh_catalog,
                label,
                &[],
                &[prop],
                "05f5 commit failure, post-attempt (fresh catalog)",
            );
            assert_staged_reverse_dictionary_absent(
                &fresh_catalog,
                &[STAGED_LABEL_ID],
                &[],
                &[STAGED_PROP_ID],
                "05f5 commit failure, post-attempt (fresh catalog)",
            );
            drop(fresh_catalog);

            drop(pre_attempt_catalog);
            assert_eq!(
                db.open_read_txn_count(),
                0,
                "dropping the intentionally retained pre-attempt catalog frees its one snapshot"
            );

            drop(borrowed);
            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened_borrowed = reopened_owned.borrow();
            let reopened = reopened_borrowed.handle();
            assert_eq!(
                reopened.commit_seq().unwrap(),
                durable_seq,
                "the failed commit advanced no durable commit_seq"
            );
            assert_eq!(
                reopened.node_count().unwrap(),
                0,
                "no durable node from the failed commit survives reopen"
            );
            {
                let cat = reopened.catalog().unwrap();
                assert!(
                    cat.label_id(label).unwrap().is_none(),
                    "the failed commit must not durably intern its label"
                );
                // Slice 05f5 review correction, finding 3: after reopening through the normal backend,
                // reuse the accepted forward/reverse absence helpers to prove all four durable lookups
                // remain absent, not just the one forward label check above.
                assert_staged_dictionary_absent(
                    &cat,
                    label,
                    &[],
                    &[prop],
                    "05f5 commit failure, after normal-backend reopen",
                );
                assert_staged_reverse_dictionary_absent(
                    &cat,
                    &[STAGED_LABEL_ID],
                    &[],
                    &[STAGED_PROP_ID],
                    "05f5 commit failure, after normal-backend reopen",
                );
            }
            drop(reopened_borrowed);
            reopened_owned.close().unwrap();
        }

        // ---- Failure 6 (Duplicate DDL): the exact stable code, no extra commit/job/wake ----------------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("05f5-fail-duplicate-ddl").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let borrowed = owned.borrow();
            let db = borrowed.handle();
            let label = "Dup05f5Ddl";
            let prop = "dup05f5prop";
            let src = format!("CREATE INDEX ON :{label}({prop})");

            let first = run_capturing_one_success_log(
                || {
                    execute_statement(
                        db,
                        &src,
                        &empty_params,
                        &governor,
                        Caps::default(),
                        QueryLogCtx::default(),
                    )
                },
                &src,
                &empty_params,
                0,
                &[], // no literal value: :{label}({prop}) names schema identifiers only
            );
            let (orig_job_id, orig_index_id, orig_generation) = match first
                .unwrap_or_else(|e| panic!("the first CREATE INDEX must succeed, got {e:?}"))
            {
                StatementOutcome::Ddl {
                    job_id,
                    index_id,
                    generation,
                    ..
                } => (job_id, index_id, generation),
                other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
            };
            let next_job_id = orig_job_id
                .checked_add(1)
                .expect("orig_job_id + 1 must not overflow u32 in this fixture");

            // Slice 05f5 review correction, finding 2B: total job cardinality immediately after the
            // first success -- exactly the one durable due job, and no row at the very next
            // densely-allocated candidate id.
            assert_eq!(
                db.due_index_jobs().unwrap(),
                vec![IndexJobId(orig_job_id)],
                "exactly one durable due job must exist after the first successful CREATE INDEX"
            );
            {
                let view = db.snapshot_read().unwrap();
                assert_eq!(
                    view.index_job(next_job_id).unwrap(),
                    None,
                    "no job must exist at the very next candidate id after the first success"
                );
            }

            let base_seq = db.commit_seq().unwrap();
            let base_wakes = db.post_commit_wake_count();

            // Slice 05f5 review correction, finding 1B: capture the duplicate-DDL failure under the
            // subscriber too, instead of invoking it outside one -- it gets the same exact-schema/
            // redaction proof every other 05f5 failure leg does.
            let mut second = None;
            let captured = capture_query_log_events(|| {
                second = Some(execute_statement(
                    db,
                    &src,
                    &empty_params,
                    &governor,
                    Caps::default(),
                    QueryLogCtx::default(),
                ));
            });
            let failure = match second.expect("execute_statement must run exactly once") {
                Ok(o) => panic!("a duplicate CREATE INDEX must fail, got {o:?}"),
                Err(f) => f,
            };
            assert_eq!(failure.code, ErrorCode::IndexAlreadyExists);
            assert!(failure.partial_plan.is_none());
            assert_exact_one_error_log_05f5(&captured, &src, &empty_params, "storage", &[]);
            assert_eq!(
                db.commit_seq().unwrap(),
                base_seq,
                "a duplicate CREATE INDEX commits nothing extra"
            );
            assert_eq!(
                db.post_commit_wake_count(),
                base_wakes,
                "a duplicate CREATE INDEX wakes nothing extra"
            );
            assert_eq!(db.open_read_txn_count(), 0);
            assert!(!db.write_txn_active());

            // Slice 05f5 review correction, finding 2B: the rejected duplicate must leave total job
            // cardinality exactly as the first success left it -- no extra durable job row, and still
            // nothing at the very next candidate id.
            assert_eq!(
                db.due_index_jobs().unwrap(),
                vec![IndexJobId(orig_job_id)],
                "the rejected duplicate must leave exactly the one original due job"
            );

            let view = db.snapshot_read().unwrap();
            let cat = RefCatalog::new(&view);
            let label_id = cat.label_id(label).unwrap().unwrap();
            let prop_id = cat.propkey_id(prop).unwrap().unwrap();
            assert_eq!(
                view.index_definition(label_id.get(), prop_id.get())
                    .unwrap(),
                Some((IndexId(orig_index_id), Generation(orig_generation))),
                "the durable definition must be unchanged by the rejected duplicate"
            );
            assert_eq!(
            view.index_job(next_job_id).unwrap(),
            None,
            "no job must exist at the very next candidate id after the rejected duplicate either"
        );
            drop(view);

            // The rejected duplicate must leave *exactly* the original complete table contents
            // unchanged -- one index_by_definition row, one index_jobs row, and nothing else (no extra
            // job/definition of any kind).
            assert_exact_ddl_table_contents(
                db,
                label_id.get(),
                prop_id.get(),
                orig_index_id,
                orig_generation,
                orig_job_id,
                "05f5 fail-duplicate-ddl",
            );
            drop(borrowed);
            drop(owned);
        }
    }

    /// `log_query`'s `ctx.opts.raw_statement.then_some(src)` branch: with `raw_statement` explicitly
    /// opted in (and `raw_params` left at its `false` default), the logged event must carry the exact
    /// raw statement text while every normal redacted field is still present, and `raw_params` stays
    /// `None`.
    #[test]
    fn querylog_raw_statement_opt_in_logs_exact_source_text() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("21f-s9-raw-statement-opt-in").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        const SRC: &str = "RETURN 1";

        let ctx = QueryLogCtx {
            opts: QueryLogOpts {
                raw_statement: true,
                raw_params: false,
            },
            request_id: None,
        };

        let mut outcome = None;
        let captured = capture_query_log_events(|| {
            outcome = Some(execute_statement(
                db,
                SRC,
                &params,
                &governor,
                Caps::default(),
                ctx,
            ));
        });
        assert!(
            matches!(
                outcome.expect("execute_statement must run exactly once"),
                Ok(StatementOutcome::Rows { .. })
            ),
            "RETURN 1 must succeed"
        );

        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );
        let event = matching[0];

        assert_eq!(
            event.fields.get("raw_statement").map(String::as_str),
            Some(r#"Some("RETURN 1")"#),
            "raw_statement must carry the exact raw source text when opted in, got {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_params").map(String::as_str),
            Some("None"),
            "raw_params must remain None -- this story's opt-in is raw_statement only, got {event:?}"
        );
        // The normal redacted fields are unaffected by the opt-in.
        assert_eq!(
            event.fields.get("normalized_statement").map(String::as_str),
            Some(normalize(SRC)).as_deref(),
        );
        assert_eq!(event.fields.get("status").map(String::as_str), Some("ok"));
        assert_eq!(event.fields.get("row_count").map(String::as_str), Some("1"));
        assert!(event.fields.contains_key("plan_hash"));
        assert!(event.fields.contains_key("duration_us"));

        drop(borrowed);
        owned.close().unwrap();
    }

    /// `log_query`'s `ctx.opts.raw_params.then(|| params_debug(params))` branch: with `raw_params`
    /// explicitly opted in (and `raw_statement` left at its `false` default), the logged event must
    /// carry the real parameter values rendered in deterministic (sorted-by-name) order, regardless of
    /// the backing `HashMap`'s own native iteration order, while `raw_statement` stays `None`.
    #[test]
    fn querylog_raw_params_opt_in_logs_values_in_deterministic_name_order() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("21f-s10-raw-params-opt-in").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let governor = MemoryGovernor::new(1 << 20);

        // Round 1 review finding: reverse *insertion* order does not imply reverse *iteration*
        // order for Rust's randomized `HashMap` -- a fixed two-entry map could coincidentally iterate
        // already-sorted, giving this test no teeth against a removed `params_debug`-internal sort.
        // Mirrors this same file's own `05f5` precedent (`oracle_plan_hash`'s neighboring
        // param-ordering fixture): probe with extra, query-irrelevant keys until the map's real
        // native iteration order is *proven* to differ from sorted order, and assert that precondition
        // explicitly before driving production code.
        let mut params: HashMap<String, Value> = HashMap::new();
        params.insert("z_param".to_string(), Value::Str("zeta".to_string()));
        params.insert("a_param".to_string(), Value::Int(7));
        const SRC: &str = "RETURN $a_param, $z_param";

        let mut native_names: Vec<String> = params.keys().cloned().collect();
        let mut sorted_names: Vec<String> = native_names.clone();
        sorted_names.sort_unstable();
        let mut extra = 0u32;
        while native_names == sorted_names {
            assert!(
                params.len() < 64,
                "could not obtain a HashMap whose native key iteration order differs from sorted \
                 order within a bounded 64 unique keys"
            );
            extra += 1;
            params.insert(
                format!("unused_probe_{extra:02}"),
                Value::Int(i64::from(extra)),
            );
            native_names = params.keys().cloned().collect();
            sorted_names = native_names.clone();
            sorted_names.sort_unstable();
        }
        // The precondition this whole fixture exists to prove: if this ever equalled `sorted_names`,
        // the assertion below would have no teeth against a removed `params_debug`-internal sort.
        assert_ne!(
            native_names, sorted_names,
            "fixture precondition failed: this exact map's native key iteration order must differ \
             from sorted order"
        );
        // `params` is never mutated again below: HashMap iteration order is stable while the map
        // itself is not mutated, so `native_names` above is the exact order `log_query` sees when it
        // later calls `params.keys()` on this same map instance. The extra `unused_probe_*` keys are
        // never referenced by `SRC`, matching this file's own `05f5` precedent that unused map entries
        // do not affect execution.

        // Independent oracle for the expected rendering -- mirrors params_debug's own documented
        // contract (sorted names, `"{name: {value:?}, ...}"`) without calling the private production
        // function itself, the same "independent oracle, not a call-through" discipline this file's
        // own `oracle_plan_hash` already uses.
        fn oracle_params_debug(params: &HashMap<String, Value>) -> String {
            let mut names: Vec<&String> = params.keys().collect();
            names.sort_unstable();
            let mut out = String::from("{");
            for (i, name) in names.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(name);
                out.push_str(": ");
                out.push_str(&format!("{:?}", params[*name]));
            }
            out.push('}');
            out
        }
        let expected_raw_params = format!("Some({:?})", oracle_params_debug(&params));

        let ctx = QueryLogCtx {
            opts: QueryLogOpts {
                raw_statement: false,
                raw_params: true,
            },
            request_id: None,
        };

        let mut outcome = None;
        let captured = capture_query_log_events(|| {
            outcome = Some(execute_statement(
                db,
                SRC,
                &params,
                &governor,
                Caps::default(),
                ctx,
            ));
        });
        assert!(
            matches!(
                outcome.expect("execute_statement must run exactly once"),
                Ok(StatementOutcome::Rows { .. })
            ),
            "RETURN $a_param, $z_param must succeed"
        );

        let matching: Vec<&CapturedQueryLogEvent> = captured
            .iter()
            .filter(|e| e.target == "grax_query::querylog")
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one grax_query::querylog event, got {matching:?}"
        );
        let event = matching[0];

        assert_eq!(
            event.fields.get("raw_params").map(String::as_str),
            Some(expected_raw_params.as_str()),
            "raw_params must render the real values in deterministic sorted-name order, got {event:?}"
        );
        assert_eq!(
            event.fields.get("raw_statement").map(String::as_str),
            Some("None"),
            "raw_statement must remain None -- this story's opt-in is raw_params only, got {event:?}"
        );
        assert_eq!(event.fields.get("status").map(String::as_str), Some("ok"));

        drop(borrowed);
        owned.close().unwrap();
    }
}
