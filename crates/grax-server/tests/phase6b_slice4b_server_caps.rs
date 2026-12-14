//! Core-P6B Slice 4, sub-slice 4b — holistic-audit gap closure: **discriminating** proof that the
//! server's own entry seams thread the plan-conditional finite `Caps` through to execution.
//!
//! Checked here: the server's real entry points apply the same plan-dependent caps as embedded use.
//!
//! The sub-slice's existing server test (`phase6_gate.rs`) deliberately supplies **no** `$rows`, so
//! parameter pre-validation fails before any cap is consulted — its own comment concedes that every
//! cap value would produce the same outcome. It proves routing and absence of panic, not cap parity.
//! An earlier version of this closure deferred the gap on the grounds that a discriminating test
//! needed a live service fixture; the closure review correctly refuted that —
//! `ExecutionService::execute_query` takes a `HashMap<String, Value>` directly, exactly as
//! `phase5_gate.rs`'s own tests already use it.
//!
//! **Which seams, and how each is reached.** `service.rs` routes by `(class, has_modifier)`, and the
//! two `dispatched.default_caps()` call sites sit only on the *modifier* arms:
//!
//! - `read_executor.rs:1923` — `(Read, true)`, i.e. a `PROFILE`/`EXPLAIN` of a read. A **bare** read
//!   takes the `(Read, false)` streaming arm, whose caps come from `grax/src/producer.rs`; reverting
//!   the dispatch call site would leave a bare-read test green. Per D4 a read-modifier's completed
//!   plan folds into `QueryOutcome::Write(StatementOutcome::Plan)` — the `Write` variant here means
//!   "already-complete outcome", not "a write happened".
//! - `writer.rs:2094` — `(Write, true)`, i.e. a `PROFILE` of *any* write; the writer test sends two
//!   different statements through it.
//!
//! **What makes these discriminating.** `default_caps_for` returns `max_rows: 1_000_000` +
//! `max_unwind_list_len: 1_000_000` for any plan containing `ApplyUnwind` and `Caps::default()`
//! (both `u64::MAX`) otherwise, so the *only* behavioural difference is at that boundary. Each test
//! drives one past the cap and requires a **resource-limit** refusal specifically. Under
//! `Caps::default()` each one-past case instead proceeds: the read drains all 1,000,001 rows and
//! returns a plan; the writer's `SET r += {}` boundary case succeeds exactly as its at-cap half
//! does; and the separate `CREATE` case runs the generator to completion and fails later with
//! `WriteTooLarge` — a different code from a different layer, which the typed assertion rejects.
//! Closure review round 5: an earlier version of this paragraph described only the `CREATE`
//! behaviour, which had stopped being the boundary case once the no-op half was added. Both
//! per-call-site mutations were verified to turn each test red.
//!
//! **Both tests assert an at-cap success, but the writer needs a second statement to do it.** `Caps`
//! has exactly three fields (`max_rows`, `max_unwind_list_len`, `max_path_len`) — no mutation
//! budget — so a 1,000,000-row `CREATE` is refused by `grax_storage::StorageError::WriteTooLarge`,
//! the *storage* write budget, identically under both cap values. That shape therefore cannot supply
//! an at-cap half. `SET r += {}` can: ADR-083 documents it as a silent no-op (the props loop never
//! runs, so the entity check is never reached), making it Write-class, row-consuming, and
//! mutation-free. Closure review rounds 3-4: an earlier version of this comment concluded from the
//! `CREATE` shape alone that writer-side at-cap execution was inherently unrunnable, which is too
//! broad — it is that shape that cannot supply one, not the seam that cannot be driven at cap.
//!
//! Affordable to run for real: the list-length check precedes any clone or byte reservation, so the
//! one-past cases allocate only the parameter list itself.

mod phase6b_slice4b_server_caps {
    use std::collections::HashMap;

    use grax::Database;
    use grax_core::{ErrorCode, StatementOutcome, Value};
    use grax_server::{ExecutionService, QueryMode, QueryOutcome, ServerConfig, ServerQueryError};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("phase6b-server-caps-{tag}")).unwrap(),
            );
            Self(Some(
                OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                    .expect("create db"),
            ))
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    fn rows_param(n: i64) -> HashMap<String, Value> {
        let mut p = HashMap::new();
        p.insert(
            "rows".to_string(),
            Value::List((0..n).map(Value::Int).collect()),
        );
        p
    }

    /// Exactly the plan-conditional list cap, and one past it.
    const AT_CAP: i64 = 1_000_000;
    const ONE_PAST: i64 = 1_000_001;

    /// A refusal must be attributable to the *cap*, not to some later layer. Asserted through
    /// `ServerQueryError::code()`, the stable typed classification boundary — round-3 review
    /// finding: an earlier version substring-matched formatted `Debug` text, which would also
    /// accept an unrelated resource refusal. `TraverseError::Cap(_)` maps to
    /// `ErrorCode::ResourceLimit` (`grax-traverse/src/exec.rs:400`), while the storage write
    /// budget maps to the distinct `ErrorCode::WriteTooLarge` — so this assertion separates the
    /// two layers by type rather than by rendering.
    fn assert_resource_limit(e: &ServerQueryError, what: &str) {
        assert_eq!(
            e.code(),
            ErrorCode::ResourceLimit,
            "{what} must be refused as a resource limit specifically; got {e:?}"
        );
    }

    /// The **read dispatch** seam (`read_executor.rs`'s `dispatched.default_caps()`), reached by a
    /// `PROFILE`-wrapped read — the `(Read, modifier)` arm, not the bare streaming arm.
    #[tokio::test]
    async fn the_server_read_dispatch_seam_threads_the_plan_conditional_list_cap() {
        let db = TemporaryDatabase::create("read");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // Exactly at the cap: accepted, and the profile proves every row was actually generated
        // (so the cap is not merely refusing everything).
        let outcome = svc
            .execute_query(
                QueryMode::Auto,
                "PROFILE UNWIND $rows AS r RETURN r".into(),
                rows_param(AT_CAP),
                None,
                &mut None,
            )
            .await
            .expect("exactly at the list cap must be accepted");
        let plan = match outcome {
            // D4: a read-modifier's completed plan is carried as an already-complete outcome.
            QueryOutcome::Write(StatementOutcome::Plan { plan }) => plan,
            QueryOutcome::Write(other) => {
                panic!("a read-PROFILE must yield a Plan outcome; got {other:?}")
            }
            QueryOutcome::Read(_) => {
                panic!("a read-PROFILE dispatch must not yield a live read handle")
            }
        };
        let rendered_plan = format!("{plan:?}");
        assert!(
            rendered_plan.contains("ApplyUnwind"),
            "the at-cap plan must contain the generator; got {rendered_plan}"
        );
        assert!(
            rendered_plan.contains(&format!("rows: {AT_CAP}")),
            "the at-cap profile must report all {AT_CAP} generated rows; got {rendered_plan}"
        );

        // One past: must be refused, as a resource limit. Under `Caps::default()` this would drain
        // all 1,000,001 rows and return a plan, which is precisely what makes this discriminating.
        let result = svc
            .execute_query(
                QueryMode::Auto,
                "PROFILE UNWIND $rows AS r RETURN r".into(),
                rows_param(ONE_PAST),
                None,
                &mut None,
            )
            .await;
        match result {
            Err(e) => assert_resource_limit(&e, "one past the cap"),
            Ok(QueryOutcome::Write(outcome)) => panic!(
                "one past the plan-conditional list cap must be refused on the read dispatch seam \
                 -- if this completed, that seam is no longer threading the finite caps; got a \
                 {}",
                match outcome {
                    StatementOutcome::Plan { .. } => "completed plan",
                    StatementOutcome::Rows { .. } => "row set",
                    StatementOutcome::Write { .. } => "write result",
                    StatementOutcome::Ddl { .. } => "ddl registration",
                }
            ),
            Ok(QueryOutcome::Read(_)) => panic!("a read-PROFILE must not yield a live read handle"),
        }

        drop(svc);
    }

    /// The **writer dispatch** seam (`writer.rs`'s `dispatched.default_caps()`), reached by a
    /// `PROFILE`-wrapped write: `service.rs` routes every `(Write, modifier)` statement to
    /// `WriterJobKind::Dispatch`, and both statements below take that route.
    ///
    /// Two halves, because no single write shape supplies both:
    ///
    /// 1. **The boundary**, on `SET r += {}`. `Caps` carries no mutation budget (only `max_rows`,
    ///    `max_unwind_list_len`, `max_path_len`), so a 1,000,000-row `CREATE` is refused by
    ///    `grax_storage::StorageError::WriteTooLarge` — the *storage* write budget, identical under
    ///    both cap values — and cannot furnish an at-cap half. The empty-merge form can: ADR-083
    ///    documents it as a silent no-op (the props loop never runs, so the entity check is never
    ///    reached), so it is Write-class and consumes every generated row while producing zero
    ///    mutations. Round-3 review finding: an earlier revision concluded from the `CREATE` shape
    ///    alone that writer-side at-cap execution was inherently impossible, which is too broad —
    ///    it is that *shape* that cannot supply one, not the seam.
    /// 2. **Nothing committed on refusal**, on `CREATE` — a shape that would have mutated had the
    ///    drive proceeded, which the no-op form cannot demonstrate.
    #[tokio::test]
    async fn the_server_writer_dispatch_seam_threads_the_cap_and_refuses_without_mutating() {
        let db = TemporaryDatabase::create("writer");
        {
            let w = db.storage().begin_write().unwrap();
            w.intern_label("T").unwrap();
            w.intern_propkey("v").unwrap();
            w.commit().unwrap();
        }
        let before = db.storage().node_count().unwrap();
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let no_op = "PROFILE UNWIND $rows AS r SET r += {}";

        // Half 1a: exactly at the cap on the no-op consumer -- accepted, and the profile proves all
        // 1,000,000 rows were really generated, so the cap is not merely refusing everything.
        let outcome = svc
            .execute_query(
                QueryMode::Write,
                no_op.into(),
                rows_param(AT_CAP),
                None,
                &mut None,
            )
            .await
            .expect("exactly at the list cap must be accepted on the writer dispatch seam");
        let rendered_plan = match outcome {
            QueryOutcome::Write(StatementOutcome::Plan { plan }) => format!("{plan:?}"),
            QueryOutcome::Write(other) => {
                panic!("a write-PROFILE must yield a Plan outcome; got {other:?}")
            }
            QueryOutcome::Read(_) => panic!("a write-PROFILE must not yield a live read handle"),
        };
        assert!(
            rendered_plan.contains(&format!("rows: {AT_CAP}")),
            "the at-cap profile must report all {AT_CAP} generated rows; got {rendered_plan}"
        );

        // Half 1b: one past, same statement -- refused. Under `Caps::default()` it would succeed
        // exactly as the at-cap half just did, which is what makes this discriminating.
        match svc
            .execute_query(
                QueryMode::Write,
                no_op.into(),
                rows_param(ONE_PAST),
                None,
                &mut None,
            )
            .await
        {
            Err(e) => assert_resource_limit(&e, "one past the cap on the writer dispatch seam"),
            Ok(_) => panic!(
                "one past the plan-conditional list cap must be refused on the writer dispatch \
                 seam -- if this succeeded, that seam is no longer threading the finite caps"
            ),
        }

        // Half 2: a refused drive on a genuinely mutating shape commits nothing.
        match svc
            .execute_query(
                QueryMode::Write,
                "PROFILE UNWIND $rows AS r CREATE (:T {v: r})".into(),
                rows_param(ONE_PAST),
                None,
                &mut None,
            )
            .await
        {
            Err(e) => assert_resource_limit(&e, "one past the cap on a mutating write"),
            Ok(_) => panic!("one past the cap must be refused for a mutating write too"),
        }
        assert_eq!(
            db.storage().node_count().unwrap(),
            before,
            "and the refused write must have committed nothing"
        );

        drop(svc);
    }
}
