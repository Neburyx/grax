mod embedded_gate {
    //! Embedded facade end-to-end gate. Exercises the full `grax` facade surface —
    //! `grax::Database`/`Session`/`WriteTxn`/`ReadTxn`/`run`/`params!`: auto-commit reads and writes,
    //! explicit multi-statement write transactions (with configured `WriteLimits`), explicit
    //! multi-statement read transactions over one held snapshot, and the fluent P2 traversal API
    //! (`ReadTxn::fluent`) — against a real on-disk database. The base fixture is seeded directly through
    //! the storage seam (`db.storage()`) — a compact, low-ceremony way to intern the schema and lay down
    //! the starting graph in one commit; the write tests below then use the facade's own auto-commit and
    //! transactional write paths.

    use std::collections::HashMap;

    use grax::{
        params, CollectedResultSet, Database, PropMap, ResultCell, ResultSet, Value, WriteLimits,
    };
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// Seed a tiny `Person` graph through the storage seam: `(Ada{36}) -[:KNOWS]-> (Grace{45})`,
    /// plus a lone `(Alan{41})`. Interns `:Person`/`.name`/`.age`/`:KNOWS` so queries resolve them.
    fn seed(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        let age = w.intern_propkey("age").unwrap();
        let knows = w.intern_reltype("KNOWS").unwrap();

        let mk = |n: &str, a: i64| -> PropMap {
            let mut m = PropMap::new();
            m.insert(name, Value::Str(n.to_owned()));
            m.insert(age, Value::Int(a));
            m
        };
        let ada = w.create_node(vec![person], mk("Ada", 36)).unwrap();
        let grace = w.create_node(vec![person], mk("Grace", 45)).unwrap();
        let _alan = w.create_node(vec![person], mk("Alan", 41)).unwrap();
        w.create_edge(ada, grace, knows, PropMap::new()).unwrap();
        w.commit().unwrap();
    }

    fn int_at(rs: &CollectedResultSet, r: usize, c: usize) -> i64 {
        match &rs.rows[r][c] {
            ResultCell::Value(Value::Int(i)) => *i,
            other => panic!("expected an Int at [{r}][{c}], got {other:?}"),
        }
    }

    fn str_at(rs: &CollectedResultSet, r: usize, c: usize) -> String {
        match &rs.rows[r][c] {
            ResultCell::Value(Value::Str(s)) => s.clone(),
            other => panic!("expected a Str at [{r}][{c}], got {other:?}"),
        }
    }

    /// Sorted `i64`s from a single-column result (row order is unspecified without ORDER BY).
    fn sorted_ints(rs: &CollectedResultSet, c: usize) -> Vec<i64> {
        let mut v: Vec<i64> = rs
            .rows
            .iter()
            .map(|row| match &row[c] {
                ResultCell::Value(Value::Int(i)) => *i,
                other => panic!("expected Int, got {other:?}"),
            })
            .collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn full_stack_read_half() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fullstack").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let sess = db.session();
        let rs = sess.run("MATCH (p:Person) RETURN p", params! {}).unwrap();

        assert_eq!(rs.columns, vec!["p".to_string()]);
        assert_eq!(rs.rows.len(), 3);
        // Every produced cell is a hydrated node carrying the right lineage.
        for row in &rs.rows {
            match &row[0] {
                ResultCell::Node(n) => assert_eq!(n.db, db.database_id()),
                other => panic!("expected a node, got {other:?}"),
            }
        }
        owned.close().unwrap();
    }

    #[test]
    fn projects_columns_and_scalar_rows() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("project").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run(
                "MATCH (p:Person) RETURN p.name AS name, p.age AS age",
                params! {},
            )
            .unwrap();

        assert_eq!(rs.columns, vec!["name".to_string(), "age".to_string()]);
        assert_eq!(rs.rows.len(), 3);
        assert_eq!(sorted_ints(&rs, 1), vec![36, 41, 45]);
        owned.close().unwrap();
    }

    #[test]
    fn params_filter_a_query() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("params").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = $n RETURN p.age AS age",
                params! { "n" => "Grace" },
            )
            .unwrap();

        assert_eq!(rs.rows.len(), 1);
        assert_eq!(int_at(&rs, 0, 0), 45);
        owned.close().unwrap();
    }

    #[test]
    fn traversal_over_an_edge() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("traverse").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b",
                params! {},
            )
            .unwrap();

        assert_eq!(rs.rows.len(), 1);
        assert_eq!(str_at(&rs, 0, 0), "Ada");
        assert_eq!(str_at(&rs, 0, 1), "Grace");
        owned.close().unwrap();
    }

    #[test]
    fn unknown_label_yields_empty() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unknown").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run("MATCH (n:Ghost) RETURN n", params! {})
            .unwrap();
        assert_eq!(rs.rows.len(), 0);
        owned.close().unwrap();
    }

    #[test]
    fn empty_params_macro() {
        let p = params! {};
        assert!(p.is_empty());
    }

    #[test]
    fn named_params_macro_mixed_value_types() {
        let p = params! { "s" => "x", "i" => 7_i64, "f" => 1.5_f64, "b" => true };
        assert_eq!(p.len(), 4);
        assert!(matches!(p.get("s"), Some(Value::Str(s)) if s == "x"));
        assert!(matches!(p.get("i"), Some(Value::Int(7))));
        assert!(matches!(p.get("b"), Some(Value::Bool(true))));
    }

    /// Number of `Person` nodes currently visible in a fresh auto-commit read.
    fn person_count(db: &Database) -> usize {
        db.session()
            .run("MATCH (p:Person) RETURN p", params! {})
            .unwrap()
            .rows
            .len()
    }

    // ---- slice 5.2a: auto-commit writes -----------------------------------------------------------

    #[test]
    fn autocommit_create_persists() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("acreate").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
            .unwrap();
        assert!(
            rs.columns.is_empty(),
            "a RETURN-less write projects no columns"
        );
        assert_eq!(person_count(db), 4, "the new node is durably committed");
        owned.close().unwrap();
    }

    #[test]
    fn autocommit_write_returns_rows() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("awrows").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rs = db
            .session()
            .run(
                "CREATE (p:Person {name: 'Zoe', age: 20}) RETURN p.name AS name",
                params! {},
            )
            .unwrap();
        assert_eq!(rs.columns, vec!["name".to_string()]);
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(str_at(&rs, 0, 0), "Zoe");
        owned.close().unwrap();
    }

    #[test]
    fn autocommit_set_updates() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("aset").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        db.session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Ada' SET p.age = 99",
                params! {},
            )
            .unwrap();

        let rs = db
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Ada' RETURN p.age AS age",
                params! {},
            )
            .unwrap();
        assert_eq!(int_at(&rs, 0, 0), 99);
        owned.close().unwrap();
    }

    #[test]
    fn autocommit_write_error_persists_nothing() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("awerr").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // Ada has an outgoing :KNOWS edge, so a plain (non-detach) DELETE must fail — and because
        // auto-commit rolls back on any error, the node survives.
        let err = db
            .session()
            .run("MATCH (p:Person) WHERE p.name = 'Ada' DELETE p", params! {});
        assert_eq!(
            err.err().map(|e| e.code()),
            Some(grax_core::ErrorCode::NodeHasEdges),
            "deleting a node with edges must fail"
        );
        assert_eq!(
            person_count(db),
            3,
            "the failed write left the graph intact"
        );
        owned.close().unwrap();
    }

    #[test]
    fn halloween_safe_embedded() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("halloween").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people

        // Each existing person is copied exactly once: the match frontier is buffered before any
        // create, so the new nodes cannot feed the statement's own scan (no runaway).
        db.session()
            .run(
                "MATCH (p:Person) CREATE (:Person {name: 'copy'})",
                params! {},
            )
            .unwrap();
        assert_eq!(person_count(db), 6, "3 originals + exactly 3 copies");
        owned.close().unwrap();
    }

    // ---- slice 5.2a: explicit multi-statement WriteTxn --------------------------------------------

    #[test]
    fn multi_stmt_txn() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multitxn").unwrap());
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);

            let mut tx = db.begin_write().unwrap();
            tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            tx.run("CREATE (:Person {name: 'Yan', age: 21})", params! {})
                .unwrap();
            // Not visible outside the transaction until commit.
            assert_eq!(
                person_count(db),
                3,
                "uncommitted writes are invisible outside"
            );
            tx.commit().unwrap();

            assert_eq!(person_count(db), 5, "both nodes committed together");
        } // close

        // Durable reopen: both statements' effects survive atomically (all-or-nothing).
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            5,
            "both nodes survive a durable reopen (atomic commit)"
        );
        reopened_owned.close().unwrap();
    }

    #[test]
    fn read_your_own_writes() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ryow").unwrap());
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);

            let mut tx = db.begin_write().unwrap();
            tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            // The same transaction observes its own uncommitted write (ADR-065).
            let seen = tx
                .run(
                    "MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p.age AS age",
                    params! {},
                )
                .unwrap();
            assert_eq!(seen.rows.len(), 1, "the txn reads its own uncommitted node");
            assert_eq!(int_at(&seen, 0, 0), 20);
            tx.commit().unwrap();
            assert_eq!(
                person_count(db),
                4,
                "the committed write is visible after commit"
            );
        } // drop the handle → scheduler shuts down, file lock releases

        // Durable reopen: the read-your-own-writes commit survives a close+reopen.
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            4,
            "the committed write survives a durable reopen"
        );
        let zoe = reopened
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p.age AS age",
                params! {},
            )
            .unwrap();
        assert_eq!(int_at(&zoe, 0, 0), 20, "the reopened value is intact");
        reopened_owned.close().unwrap();
    }

    #[test]
    fn explicit_rollback_discards_all_statements() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rollback").unwrap());
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);

            let mut tx = db.begin_write().unwrap();
            tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            tx.run("CREATE (:Person {name: 'Yan', age: 21})", params! {})
                .unwrap();
            tx.rollback();

            assert_eq!(
                person_count(db),
                3,
                "an explicit rollback discards every statement"
            );
        } // close

        // Durable reopen: nothing from the rolled-back txn ever became durable.
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "no rolled-back statement survives a durable reopen"
        );
        reopened_owned.close().unwrap();
    }

    #[test]
    fn halloween_frontier_does_not_rescan_own_writes() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("halloweentxn").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db); // 3 people

            // The eager/Halloween-safe guarantee holds inside an explicit transaction too: the copy
            // statement buffers its match frontier before creating, so it copies each original exactly
            // once and cannot see (and re-copy) its own creations — even reading through the txn's own
            // view.
            let mut tx = db.begin_write().unwrap();
            tx.run(
                "MATCH (p:Person) CREATE (:Person {name: 'copy'})",
                params! {},
            )
            .unwrap();
            // Read-your-own-writes inside the txn sees 6; the count is finite (no runaway loop).
            let seen = tx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
            assert_eq!(
                seen.rows.len(),
                6,
                "3 originals + exactly 3 copies, visible in-txn"
            );
            tx.commit().unwrap();
            assert_eq!(person_count(db), 6);
        } // close

        // Durable reopen: exactly the frontier count of copies became durable (no runaway).
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            6,
            "exactly 3 copies survive a durable reopen"
        );
        reopened_owned.close().unwrap();
    }

    #[test]
    fn dropped_txn_aborts() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("dropabort").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        {
            let mut tx = db.begin_write().unwrap();
            tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            // dropped here without commit
        }
        assert_eq!(person_count(db), 3, "dropping without commit aborts");
        owned.close().unwrap();
    }

    #[test]
    fn txn_is_rollback_only_after_error() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("rollbackonly").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let mut tx = db.begin_write().unwrap();
        tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
            .unwrap();
        // Ada has an edge → plain DELETE fails, poisoning the facade transaction.
        let err = tx.run("MATCH (p:Person) WHERE p.name = 'Ada' DELETE p", params! {});
        assert_eq!(
            err.err().map(|e| e.code()),
            Some(grax_core::ErrorCode::NodeHasEdges),
            "the failing statement must error"
        );

        // A further run refuses with RollbackOnly (not a fresh execution).
        let after = tx.run("CREATE (:Person {name: 'Late'})", params! {});
        assert!(matches!(after, Err(grax::Error::RollbackOnly)));

        // Commit refuses and rolls back instead — nothing (not even the first CREATE) persists.
        let committed = tx.commit();
        assert!(matches!(committed, Err(grax::Error::RollbackOnly)));
        assert_eq!(person_count(db), 3, "a poisoned txn commits nothing");
        owned.close().unwrap();
    }

    #[test]
    fn index_ddl_rejected_in_session() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ddlreject").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // Index DDL is auto-commit-only via a dedicated path (slices 5.2b/5.9); through `Session::run`
        // it still surfaces a clean `Exec` error, never a panic, and registers no index.
        let create = db
            .session()
            .run("CREATE INDEX ON :Person(name)", params! {});
        assert!(
            matches!(create, Err(grax::Error::Exec(_))),
            "CREATE INDEX must be rejected, got {create:?}"
        );
        let drop = db.session().run("DROP INDEX ON :Person(name)", params! {});
        assert!(
            matches!(drop, Err(grax::Error::Exec(_))),
            "DROP INDEX must be rejected, got {drop:?}"
        );

        // The graph is still fully queryable afterward (no half-applied DDL wedged the database).
        assert_eq!(person_count(db), 3);
        owned.close().unwrap();
    }

    #[test]
    fn parse_error_surfaces_cleanly() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parseerr").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let err = db.session().run("MATCH (p:Person RETURN p", params! {});
        assert!(matches!(err, Err(grax::Error::Parse(_))));
        owned.close().unwrap();
    }

    // ---- review fixes: create exclusivity, reopen, EXPLAIN side-effect, partial-write rollback -----

    #[test]
    fn create_is_exclusive_and_never_corrupts() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("exclusive").unwrap());
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            assert_eq!(person_count(db), 3);
        } // drop the handle (releases the file lock) — the populated database stays on disk

        // `create` on the existing path must refuse rather than replace or reopen it.
        let again = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path));
        assert!(matches!(
            again,
            Err(
                grax_testkit::TemporaryConstructionError::ConstructorFailed {
                    source: grax::Error::AlreadyExists(_),
                    ..
                }
            )
        ));

        // Reopening finds the original data fully intact — no lineage reset, no lost nodes.
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "the existing database is untouched"
        );
        reopened_owned.close().unwrap();
    }

    #[test]
    fn reopen_preserves_data_and_lineage() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("reopen").unwrap());
        let lineage;
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            lineage = db.database_id();
        } // close

        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        assert_eq!(db.database_id(), lineage, "lineage UUID survives a reopen");
        assert_eq!(person_count(db), 3);
        // And the reopened database is fully writable.
        db.session()
            .run("CREATE (:Person {name: 'New', age: 1})", params! {})
            .unwrap();
        assert_eq!(person_count(db), 4);
        owned.close().unwrap();
    }

    #[test]
    fn partial_write_rolls_back_entirely() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("partialwrite").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // The node-creation loop stages `x:Ghost` successfully, then fails on `bad: p` (a node has no
        // property-value representation → NotAPropertyValue). Auto-commit must roll the whole statement
        // back — not even the already-staged `x` may persist.
        let err = db.session().run(
            "MATCH (p:Person) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: p})",
            params! {},
        );
        assert!(
            matches!(
                err,
                Err(grax::Error::Exec(grax_query::ExecError::Traverse(
                    grax_traverse::TraverseError::NotAPropertyValue(_)
                )))
            ),
            "the partial write must fail on the node used as a value, got {:?}",
            err.err()
        );

        let ghosts = db
            .session()
            .run("MATCH (g:Ghost) RETURN g", params! {})
            .unwrap();
        assert_eq!(ghosts.rows.len(), 0, "the staged x:Ghost must not persist");
        assert_eq!(person_count(db), 3);
        owned.close().unwrap();
    }

    #[test]
    fn explain_and_profile_are_side_effect_free() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("explain").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // EXPLAIN/PROFILE take the pre-execution error path (ADR-064 side-effect-freedom). Critically,
        // `EXPLAIN CREATE` must NOT create a node.
        for stmt in [
            "EXPLAIN CREATE (:Person {name: 'Ghost'})",
            "PROFILE CREATE (:Person {name: 'Ghost'})",
            "EXPLAIN MATCH (n) RETURN n",
            "PROFILE MATCH (n) RETURN n",
        ] {
            let r = db.session().run(stmt, params! {});
            assert!(
                matches!(r, Err(grax::Error::Unsupported(_))),
                "`{stmt}` must be rejected without executing, got {r:?}"
            );
        }
        assert_eq!(person_count(db), 3, "no EXPLAIN/PROFILE write executed");
        owned.close().unwrap();
    }

    #[test]
    fn explain_in_txn_does_not_poison() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("explaintxn").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let mut tx = db.begin_write().unwrap();
        // An EXPLAIN inside the txn is rejected but does NOT execute or poison it (nothing ran).
        let explained = tx.run("EXPLAIN CREATE (:Person {name: 'X'})", params! {});
        assert!(matches!(explained, Err(grax::Error::Unsupported(_))));
        // The transaction is still usable: a real write then commits.
        tx.run("CREATE (:Person {name: 'Real', age: 5})", params! {})
            .unwrap();
        tx.commit().unwrap();
        assert_eq!(person_count(db), 4);
        owned.close().unwrap();
    }

    // ---- slice 5.2b/07a: explicit facade ReadTxn --------------------------------------------------

    #[test]
    fn read_txn_holds_one_snapshot_and_releases_on_drop() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("readtxniso").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db); // 3 people

        // Baseline read-handle count at a quiescent point (no read in flight).
        let baseline = db.storage().open_read_txn_count();

        let rtx = db.begin_read().unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "begin_read leases exactly one counted read snapshot"
        );

        let first = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        assert_eq!(
            first.rows.len(),
            3,
            "the held snapshot sees the seeded graph"
        );
        // A read through the held ReadTxn opens no additional snapshot (it reuses its own view).
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "a ReadTxn run reuses its held snapshot (no extra lease)"
        );

        // Commit a write through another handle (auto-commit) while the ReadTxn is held.
        db.session()
            .run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
            .unwrap();
        assert_eq!(
            person_count(db),
            4,
            "the concurrent commit is visible to a fresh read"
        );

        // The SAME held ReadTxn still returns the original snapshot's rows across runs.
        let again = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        assert_eq!(
            again.rows.len(),
            3,
            "the held ReadTxn reuses one point-in-time snapshot and never sees the later commit"
        );

        // Dropping the ReadTxn deterministically releases its snapshot lease (observable).
        drop(rtx);
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "dropping the ReadTxn releases its snapshot lease"
        );
        owned.close().unwrap();
    }

    #[test]
    fn read_txn_rejects_write_and_ddl_but_stays_usable() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("readtxnreject").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people

        let rtx = db.begin_read().unwrap();

        // A write statement returns cleanly (no panic) with the distinct, code-carrying
        // `WriteInReadTxn` variant (07e) — matched structurally, not by `Display` substring.
        let w = rtx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {});
        assert!(
            matches!(w, Err(grax::Error::WriteInReadTxn)),
            "expected WriteInReadTxn for a write in a ReadTxn, got {w:?}"
        );
        assert_eq!(
            w.unwrap_err().code(),
            grax_core::ErrorCode::InvalidQuery,
            "a write rejected by a ReadTxn classifies as InvalidQuery"
        );

        // Index DDL returns the distinct `DdlInReadTxn` variant (auto-commit-only, ADR-029).
        let create = rtx.run("CREATE INDEX ON :Person(name)", params! {});
        assert!(
            matches!(create, Err(grax::Error::DdlInReadTxn)),
            "expected DdlInReadTxn for CREATE INDEX in a ReadTxn, got {create:?}"
        );
        assert_eq!(
            create.unwrap_err().code(),
            grax_core::ErrorCode::DdlRequiresAutoCommit,
            "CREATE INDEX rejected by a ReadTxn classifies as DdlRequiresAutoCommit"
        );

        let drop_ddl = rtx.run("DROP INDEX ON :Person(name)", params! {});
        assert!(
            matches!(drop_ddl, Err(grax::Error::DdlInReadTxn)),
            "DROP INDEX in a ReadTxn must be rejected with DdlInReadTxn, got {drop_ddl:?}"
        );
        assert_eq!(
            drop_ddl.unwrap_err().code(),
            grax_core::ErrorCode::DdlRequiresAutoCommit,
            "DROP INDEX rejected by a ReadTxn classifies as DdlRequiresAutoCommit"
        );

        // No mutation happened — a fresh auto-commit read still sees exactly the seeded graph.
        assert_eq!(person_count(db), 3, "a rejected write/DDL mutated nothing");

        // The rejections did not disturb the held snapshot: the ReadTxn still serves reads.
        let ok = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        assert_eq!(
            ok.rows.len(),
            3,
            "the ReadTxn remains usable for reads after rejected write/DDL"
        );
        drop(rtx);
        owned.close().unwrap();
    }

    #[test]
    fn write_txn_ddl_returns_autocommit_required() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxnddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // CREATE INDEX through an explicit facade WriteTxn is DDL — auto-commit-only (ADR-029). It must
        // surface a clean Exec error (never a panic) and mutate/commit nothing.
        let mut tx = db.begin_write().unwrap();
        let create = tx.run("CREATE INDEX ON :Person(name)", params! {});
        assert!(
            matches!(create, Err(grax::Error::Exec(_))),
            "expected Exec(DdlRequiresAutoCommit) in a WriteTxn, got {create:?}"
        );
        // Classify by the facade `code()` (which delegates to `ExecError::code()`), not by `Display`
        // substring: the DDL rejection surfaces the stable `DdlRequiresAutoCommit` code (07e).
        assert_eq!(
            create.unwrap_err().code(),
            grax_core::ErrorCode::DdlRequiresAutoCommit,
            "CREATE INDEX in a WriteTxn must classify as DdlRequiresAutoCommit"
        );
        // The rejection is an execution error, so the txn is now rollback-only; committing rolls back.
        let committed = tx.commit();
        assert!(
            matches!(committed, Err(grax::Error::RollbackOnly)),
            "a WriteTxn poisoned by a rejected DDL commits nothing, got {committed:?}"
        );
        assert_eq!(
            person_count(db),
            3,
            "the rejected CREATE INDEX mutated nothing"
        );

        // DROP INDEX through a WriteTxn is likewise auto-commit-only.
        let mut tx2 = db.begin_write().unwrap();
        let drop_ddl = tx2.run("DROP INDEX ON :Person(name)", params! {});
        assert!(
            matches!(drop_ddl, Err(grax::Error::Exec(_))),
            "DROP INDEX in a WriteTxn must be rejected, got {drop_ddl:?}"
        );
        tx2.rollback();
        assert_eq!(
            person_count(db),
            3,
            "the rejected DROP INDEX mutated nothing"
        );
        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 1 — prerequisite for Stories 2 and 12: locks, as a durable-state-aware
    /// regression, the exact boundary every later story in this sub-slice depends on. `Session::run`/
    /// `Session::run_controlled` take the literal-DDL error path and create no durable job,
    /// *permanently* -- this sub-slice's own additive facade seam (Story 2 onward) never widens either
    /// legacy method to handle DDL. `WriteTxn::run` returns `DdlRequiresAutoCommit` for the same statements,
    /// `DdlRequiresAutoCommit`, likewise creating no job. A full 2 (verb) x 3 (entrypoint) matrix: some
    /// cells are already precisely covered elsewhere (`uncontrolled_session_run_contract_remains_
    /// unchanged`'s own CREATE-via-`Session::run` case; `write_txn_ddl_returns_autocommit_required`'s own
    /// CREATE-via-`WriteTxn::run` case) and are repeated here only so this one test is a self-contained
    /// comparison; the rest -- every DROP-via-`Session::run`/`WriteTxn::run` precise code, and both verbs
    /// via `Session::run_controlled` -- are genuinely new. Does **not** exercise
    /// `WriteTxn::run_controlled` against DDL: no existing test (including sub-slice 4c's own Story 5
    /// cancellation tests, which never touch DDL) establishes that combination, and it is out of this
    /// story's own named scope.
    #[test]
    fn legacy_ddl_boundary_is_permanent_and_creates_no_durable_job() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("legacyddlboundary").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // Baseline at job id 0, not 1: `grax_storage::WriteTxn::next_index_job_id` allocates
        // sequentially starting at 0 (`next_index_job_id_allocates_sequentially_and_detects_exhaustion`,
        // grax-storage/src/db.rs), so id 0 is the only id whose absence is decisive for "the very first
        // job was never allocated" -- id 1 could never be the first job regardless of a leak.
        assert!(db.indexes().unwrap().value().is_empty());
        assert!(db.index_job(0).unwrap().value().is_none());

        let unfired = CancellationToken::new();

        for stmt in [
            "CREATE INDEX ON :Person(name)",
            "DROP INDEX ON :Person(name)",
        ] {
            let via_run = db.session().run(stmt, params! {});
            assert!(
                matches!(via_run, Err(grax::Error::Exec(_))),
                "Session::run {stmt:?} must be rejected, got {via_run:?}"
            );
            assert_eq!(
                via_run.unwrap_err().code(),
                grax_core::ErrorCode::UnsupportedStatement,
                "Session::run {stmt:?} must classify as UnsupportedStatement"
            );

            let via_run_controlled = db
                .session()
                .run_controlled(stmt, params! {}, &unfired, None);
            assert!(
                matches!(via_run_controlled, Err(grax::Error::Exec(_))),
                "Session::run_controlled {stmt:?} must be rejected, got {via_run_controlled:?}"
            );
            assert_eq!(
                via_run_controlled.unwrap_err().code(),
                grax_core::ErrorCode::UnsupportedStatement,
                "Session::run_controlled {stmt:?} must classify as UnsupportedStatement"
            );

            // A fresh WriteTxn per verb: one already poisoned by a rejected statement cannot run a
            // second one.
            let mut tx = db.begin_write().unwrap();
            let via_write_txn = tx.run(stmt, params! {});
            assert!(
                matches!(via_write_txn, Err(grax::Error::Exec(_))),
                "WriteTxn::run {stmt:?} must be rejected, got {via_write_txn:?}"
            );
            assert_eq!(
                via_write_txn.unwrap_err().code(),
                grax_core::ErrorCode::DdlRequiresAutoCommit,
                "WriteTxn::run {stmt:?} must classify as DdlRequiresAutoCommit"
            );
            tx.rollback();
        }

        // Decisive: none of the six rejections above leaked a partial durable registration.
        assert!(
            db.indexes().unwrap().value().is_empty(),
            "a rejected DDL statement must never create a durable index"
        );
        assert!(
            db.index_job(0).unwrap().value().is_none(),
            "a rejected DDL statement must never create a durable job"
        );
        assert_eq!(
            person_count(db),
            3,
            "no rejected DDL call may touch the seeded graph data"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4c, Story 5 (AC5, facade layer): an unfired token must not change
    /// `WriteTxn::run_controlled`'s own result versus the uncontrolled `WriteTxn::run` -- mirrors
    /// `controlled_facade_read_success_matches_uncontrolled_and_logs_once`'s own established shape, for
    /// the explicit-transaction write side.
    #[test]
    fn write_txn_run_controlled_with_an_unfired_token_matches_uncontrolled() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxn-controlled-unfired").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let mut tx_uncontrolled = db.begin_write().unwrap();
        let uncontrolled = tx_uncontrolled
            .run(
                "CREATE (:Person {name: 'Uma', age: 1}) RETURN 1",
                params! {},
            )
            .unwrap();
        tx_uncontrolled.rollback();

        let mut tx_controlled = db.begin_write().unwrap();
        let token = CancellationToken::new();
        let controlled = tx_controlled
            .run_controlled(
                "CREATE (:Person {name: 'Uma', age: 1}) RETURN 1",
                params! {},
                &token,
                None,
            )
            .unwrap();
        tx_controlled.rollback();

        assert_eq!(
            format!("{:?}", uncontrolled.rows),
            format!("{:?}", controlled.rows),
            "an unfired token must not change WriteTxn::run's own result"
        );
        assert_eq!(uncontrolled.columns, controlled.columns);

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4c, Story 5 (AC5, facade layer -- the sub-slice's own explicitly required proof):
    /// a pre-fired token makes `WriteTxn::run_controlled` return a typed `Cancelled` error, which
    /// poisons the transaction exactly like any other execution error -- a subsequent `run` reports
    /// `RollbackOnly`, an explicit `rollback()` succeeds, nothing durable persisted, and the facade
    /// remains usable (a fresh `begin_write` works immediately afterward).
    #[test]
    fn write_txn_run_controlled_prefired_cancel_poisons_and_rollback_recovers() {
        use grax::CancellationToken;
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxn-controlled-prefired").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let mut tx = db.begin_write().unwrap();
        let token = CancellationToken::new();
        token.cancel();

        let result = tx.run_controlled(
            "CREATE (:Person {name: 'Zed', age: 99})",
            params! {},
            &token,
            None,
        );
        assert!(
            matches!(
                result,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "expected a typed Cancelled error, got {result:?}"
        );

        // Poisoned exactly like any other execution error (AC5's own text): a further run reports
        // RollbackOnly.
        let further = tx.run("RETURN 1", params! {});
        assert!(
            matches!(further, Err(grax::Error::RollbackOnly)),
            "expected RollbackOnly after a cancelled statement, got {further:?}"
        );

        // Successful explicit rollback (AC5's own text) -- always succeeds regardless of poisoning.
        tx.rollback();

        assert_eq!(
            person_count(db),
            3,
            "the cancelled CREATE must not have committed"
        );
        let fresh = db.begin_write();
        assert!(
            fresh.is_ok(),
            "the facade must remain usable after the poisoned transaction's explicit rollback"
        );
        fresh.unwrap().rollback();

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4c, Story 5 (AC5, facade layer): a genuine in-flight cancellation -- mirroring
    /// `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources`'s own established
    /// idiom, for the write side -- proves the engine's own cooperative check genuinely interrupts a
    /// real in-progress statement inside an explicit transaction, not just a pre-fired token's trivial
    /// first check, with the same poisoning/rollback/recovery sequence as the pre-fired case. Since
    /// `grax::WriteTxn` borrows `db` and is used via `&mut self`, the statement itself runs
    /// synchronously on this test's own thread (never crossing a thread boundary, so `WriteTxn` need not
    /// be `Send`); a separate, scoped thread polls for an observable in-flight signal (the governor's
    /// own `Query` reservation becoming non-zero) and fires the cancellation from there.
    #[test]
    fn write_txn_run_controlled_inflight_cancel_poisons_and_rollback_recovers() {
        use grax::CancellationToken;
        use grax_core::MemoryOwner;
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxn-controlled-inflight").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop and join the background index scheduler before recording any baseline -- same rationale
        // as `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources`.
        db.begin_shutdown();
        db.join().unwrap();
        build_fanout_fixture(db);

        const QUERY: &str = "MATCH (a:Fanout16Node)-[:Fanout16Rel]->(b:Fanout16Node)\
             -[:Fanout16Rel]->(c:Fanout16Node)-[:Fanout16Rel]->(d:Fanout16Node) SET d.touched = true";

        let query_baseline = db.governor().in_use_by(MemoryOwner::Query);
        let mut tx = db.begin_write().unwrap();
        let token = CancellationToken::new();

        let db_ref = db;
        let result = std::thread::scope(|s| {
            let token_for_canceller = token.clone();
            s.spawn(move || {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                loop {
                    if db_ref.governor().in_use_by(MemoryOwner::Query) > query_baseline {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "timed out waiting for the in-flight write's Query reservation to appear"
                    );
                    std::thread::yield_now();
                }
                token_for_canceller.cancel();
            });
            tx.run_controlled(QUERY, params! {}, &token, None)
        });

        assert!(
            matches!(
                result,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "expected a typed Cancelled error, got {result:?}"
        );

        let further = tx.run("RETURN 1", params! {});
        assert!(
            matches!(further, Err(grax::Error::RollbackOnly)),
            "expected RollbackOnly after the cancelled statement, got {further:?}"
        );

        tx.rollback();

        let fresh = db.begin_write();
        assert!(
            fresh.is_ok(),
            "the facade must remain usable after the poisoned transaction's explicit rollback"
        );
        fresh.unwrap().rollback();

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4c, Story 3: `WriteTxn::catalog()` reads through the transaction's own uncommitted
    /// view (read-your-own-writes) -- a label first interned *inside* the still-open transaction
    /// resolves through it, while the committed `Database::catalog()` (a fresh snapshot) does not yet
    /// see it at all.
    #[test]
    fn write_txn_catalog_resolves_names_interned_inside_the_transaction() {
        use grax_storage::Catalog;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxncatalog").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let mut tx = db.begin_write().unwrap();
        tx.run("CREATE (:NewLabel {newProp: 1})", params! {})
            .unwrap();

        let catalog = tx.catalog();
        let label_id = catalog
            .label_id("NewLabel")
            .unwrap()
            .expect("NewLabel must resolve through the transaction's own uncommitted view");
        assert_eq!(catalog.label_name(label_id).unwrap().unwrap(), "NewLabel");
        let propkey_id = catalog
            .propkey_id("newProp")
            .unwrap()
            .expect("newProp must resolve through the transaction's own uncommitted view");
        assert_eq!(
            catalog.propkey_name(propkey_id).unwrap().unwrap(),
            "newProp"
        );

        // Contrast: the committed catalog (a fresh snapshot) cannot see an uncommitted interning.
        assert!(
            db.storage()
                .catalog()
                .unwrap()
                .label_id("NewLabel")
                .unwrap()
                .is_none(),
            "the committed catalog must not see a label interned only inside the open transaction"
        );

        tx.rollback();
        owned.close().unwrap();
    }

    /// Phase 6 Slice 4c, Story 3: `WriteTxn::node()`/`.edge()` read through the transaction's own
    /// uncommitted view -- a node/edge created *inside* the still-open transaction hydrates through it,
    /// while the committed `Database::node()`/`.edge()` (a fresh snapshot) return `None` for both.
    #[test]
    fn write_txn_node_and_edge_read_the_transactions_own_uncommitted_records() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("writetxnnodeedge").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let mut tx = db.begin_write().unwrap();
        let result = tx
            .run(
                "CREATE (a:NewLabel {n: 1})-[e:NEWREL]->(b:NewLabel {n: 2}) RETURN a, e, b",
                params! {},
            )
            .unwrap();
        let ResultCell::Node(a) = &result.rows[0][0] else {
            panic!("expected a node in column 0, got {:?}", result.rows[0][0]);
        };
        let ResultCell::Edge(e) = &result.rows[0][1] else {
            panic!("expected an edge in column 1, got {:?}", result.rows[0][1]);
        };

        let node = tx
            .node(a.id)
            .unwrap()
            .expect("the created node must be visible through the transaction's own view");
        assert_eq!(node.id, a.id);
        let edge = tx
            .edge(e.id)
            .unwrap()
            .expect("the created edge must be visible through the transaction's own view");
        assert_eq!(edge.id, e.id);

        // Contrast: the committed snapshot cannot see either uncommitted record.
        assert!(
            db.storage().node(a.id).unwrap().is_none(),
            "the committed snapshot must not see a node created only inside the open transaction"
        );
        assert!(
            db.storage().edge(e.id).unwrap().is_none(),
            "the committed snapshot must not see an edge created only inside the open transaction"
        );

        tx.rollback();
        owned.close().unwrap();
    }

    /// Slice 07e: pin the facade `grax::Error::code()` classification so it cannot silently regress. The
    /// facade-native rejections map to their pinned codes, and — critically — every WRAPPING variant
    /// delegates to its inner owner-local `code()` rather than mapping directly (a `Core(_) =>
    /// InternalError` shortcut would misclassify a real `ArithmeticOverflow`, so that case is exercised).
    #[test]
    fn error_code_classifies_facade_and_delegates_wrapping() {
        use grax_core::ErrorCode;

        // Facade-native rejection variants classify to their pinned, stable codes.
        assert_eq!(grax::Error::WriteInReadTxn.code(), ErrorCode::InvalidQuery);
        assert_eq!(
            grax::Error::DdlInReadTxn.code(),
            ErrorCode::DdlRequiresAutoCommit
        );
        // Slice 08c finding #5: the streaming producer-panic variant classifies as an engine-internal
        // failure (mirroring the scheduler worker-panic surfacing); no new ErrorCode is introduced.
        assert_eq!(
            grax::Error::StreamProducerPanicked.code(),
            ErrorCode::InternalError
        );

        // Wrapping-variant delegation (Core): must delegate to `CoreError::code()`, NOT map directly.
        // `ArithmeticOverflow` is the discriminating case — a direct `Core(_) => InternalError` bug fails.
        let core = grax::Error::Core(grax::CoreError::ArithmeticOverflow);
        assert_eq!(
            core.code(),
            ErrorCode::ArithmeticOverflow,
            "the Core arm delegates to CoreError::code(), not a direct InternalError map"
        );

        // Wrapping-variant delegation (Resource): must equal the inner `ResourceLimit::code()`.
        let rl = grax::ResourceLimit {
            owner: grax::MemoryOwner::Query,
            requested: 4096,
            in_use: 0,
            cap: 1024,
        };
        let inner_rl_code = rl.code();
        let resource = grax::Error::Resource(rl);
        assert_eq!(resource.code(), inner_rl_code);
        assert_eq!(resource.code(), ErrorCode::ResourceLimit);

        // Wrapping-variant delegation (Parse): a real inner `ParseError` from malformed Cypher; the
        // facade `Parse` arm must return exactly the inner `ParseError::code()`.
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("errcodedelegate").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let parse_err = db
            .session()
            .run("MATCH (p:Person RETURN p", params! {})
            .unwrap_err();
        match &parse_err {
            grax::Error::Parse(pe) => assert_eq!(
                parse_err.code(),
                pe.code(),
                "the Parse arm must delegate to the inner ParseError::code()"
            ),
            other => panic!("expected a Parse error from malformed Cypher, got {other:?}"),
        }
        owned.close().unwrap();
    }

    #[test]
    fn read_txn_is_send_and_static() {
        // Compile-time proof: `ReadTxn` is `Send + 'static`, so it can move to another thread and be
        // held there (the Slice 08 producer seam depends on this). `thread::spawn` requires the moved
        // closure — and thus the captured `ReadTxn` — to be `Send + 'static`.
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<grax::ReadTxn>();

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("readtxnsend").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rtx = db.begin_read().unwrap();
        let handle = std::thread::spawn(move || {
            // The ReadTxn genuinely moved across the thread boundary and still serves reads.
            rtx.run("MATCH (p:Person) RETURN p", params! {})
                .unwrap()
                .rows
                .len()
        });
        assert_eq!(
            handle.join().unwrap(),
            3,
            "the moved ReadTxn reads on another thread"
        );
        owned.close().unwrap();
    }

    // ---- slice 07b: facade WriteLimits config + cumulative-cap rollback-only surfacing -------------

    /// Prime the schema in a minimal **interning-only** committed txn: intern `:Person`/`.name`/`.age`
    /// (no nodes). This makes every measured `CREATE` in the capped sequence below uniform cost — the
    /// *first* `CREATE` in a virgin catalog would otherwise intern these dictionary entries and be
    /// heavier (extra mutations AND bytes), so priming eliminates that skew. Creating zero nodes keeps
    /// the durable baseline at exactly 0, so a post-reopen `person_count` of 0 proves no prefix of the
    /// poisoned sequence persisted. The interning cost itself fits comfortably under both scenarios'
    /// caps, so this priming txn commits cleanly.
    fn prime_schema(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("name").unwrap();
        w.intern_propkey("age").unwrap();
        w.commit().unwrap();
    }

    /// Run the uniform `stmt` through the explicit `tx` repeatedly until one run crosses the cumulative
    /// write cap. This proves cumulative-*across-statements* accumulation without any numeric
    /// introspection (the facade exposes no `mutation_count()`/`byte_count()` accessor): it is a
    /// loop-until-first-`WriteTooLarge` with a bounded guard, never a hardcoded or derived count.
    ///
    /// Asserts: (1) at least two earlier runs succeeded, each individually under the cap — so the
    /// crossing is genuinely cumulative, not a single over-cap statement; (2) the crossing run surfaces
    /// exactly `Error::Exec(ExecError::Traverse(TraverseError::WriteTooLarge(_)))` — identified via its
    /// transparent `Display` (`ExecError::Traverse` and `Error::Exec` are both `#[error(transparent)]`,
    /// and those inner types are not re-exported from the facade); and (3) the now-poisoned txn refuses
    /// a further `run` with `Error::RollbackOnly` without executing it.
    fn run_until_cumulative_cap_crosses(
        tx: &mut grax::WriteTxn<'_>,
        stmt: &str,
        params: HashMap<String, Value>,
    ) {
        const GUARD: usize = 5_000;
        let mut succeeded = 0usize;
        let mut crossed = false;
        for _ in 0..GUARD {
            match tx.run(stmt, params.clone()) {
                Ok(_) => succeeded += 1,
                Err(grax::Error::Exec(e)) => {
                    // Classify by the owner-local error code, not the Display string: this is robust to
                    // message drift and detects the crossing regardless of whether it nests as
                    // `ExecError::Traverse(WriteTooLarge)` or `ExecError::Storage(WriteTooLarge)` (both
                    // `code()` to `WriteTooLarge`). Retain the *cumulative*-reason substring only to
                    // distinguish the cumulative-cap crossing from any other WriteTooLarge source.
                    // (`grax-core`/`grax-query` are normal deps of `grax`, so this needs no Cargo change.)
                    assert_eq!(
                        e.code(),
                        grax_core::ErrorCode::WriteTooLarge,
                        "the crossing statement must classify as WriteTooLarge, got code {:?} ({e})",
                        e.code()
                    );
                    assert!(
                        e.to_string().contains("cumulative write exceeds cap"),
                        "the crossing WriteTooLarge must be the cumulative-cap one, got: {e}"
                    );
                    crossed = true;
                    break;
                }
                other => panic!("unexpected result before the cumulative cap crossed: {other:?}"),
            }
        }
        assert!(
            crossed,
            "the cumulative cap was never crossed within {GUARD} uniform statements"
        );
        assert!(
            succeeded >= 2,
            "cumulative-across-statements proof needs >=2 statements under the cap before crossing, \
             got {succeeded}"
        );

        // The txn is now poisoned rollback-only: a further run refuses immediately, without executing.
        let after = tx.run(stmt, params.clone());
        assert!(
            matches!(after, Err(grax::Error::RollbackOnly)),
            "a poisoned WriteTxn must refuse a further run with RollbackOnly, got {after:?}"
        );
    }

    /// The Slice 07b canonical proof. With small [`WriteLimits`] threaded through the facade
    /// `create_with_limits` constructor, the storage layer's *existing* cumulative accumulation across
    /// statements and first-cumulative-limit-failure rollback-only poisoning surface correctly at the
    /// facade `WriteTxn` — no facade-side counters, no second poison state, no new error path.
    ///
    /// Two scenarios prove each cap dimension independently, and together cover both txn-termination
    /// paths (explicit `commit()` and drop):
    ///
    /// - **A — cumulative MUTATION cap** (`max_write_bytes` left at the default 256 MiB, so mutations is
    ///   provably the crossing dimension): terminated via explicit `commit()`, which must refuse with
    ///   `RollbackOnly` and roll back.
    /// - **B — cumulative BYTE cap** (`max_write_mutations` left at the default 1_000_000, and a large
    ///   string property so per-statement byte cost dominates the one-time intern bytes, so bytes is
    ///   provably the crossing dimension): terminated by dropping the `WriteTxn` (deterministic abort).
    ///
    /// Each scenario runs on its own fresh db path whose only committed content is the interning-only
    /// priming txn, so the post-reopen `person_count` baseline is exactly 0 and a value of 0 proves no
    /// successful prefix of the poisoned transaction became durable.
    #[test]
    fn cumulative_limits_poison_write_txn_rollback_only() {
        // ---- Scenario A: cumulative MUTATION cap (bytes left huge) --------------------------------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("cumcap-mut").unwrap(),
            );
            {
                // 40 mutations admits ~10 uniform 4-mutation CREATEs, then crosses; the 6-mutation
                // interning-only priming txn fits well under it. Bytes stays at the 256 MiB default so
                // mutations is unambiguously the crossing dimension.
                let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                    Database::create_with_limits(
                        path,
                        WriteLimits {
                            max_write_mutations: 40,
                            ..WriteLimits::default()
                        },
                    )
                })
                .unwrap();
                let db = owned.handle();
                prime_schema(db);
                assert_eq!(person_count(db), 0, "priming interns only — no nodes yet");

                let mut tx = db.begin_write().unwrap();
                run_until_cumulative_cap_crosses(
                    &mut tx,
                    "CREATE (:Person {name: 'p', age: 1})",
                    params! {},
                );

                // Termination path 1 — explicit commit() on a poisoned txn refuses AND rolls back.
                let committed = tx.commit();
                assert!(
                    matches!(committed, Err(grax::Error::RollbackOnly)),
                    "commit() on a poisoned txn must refuse with RollbackOnly, got {committed:?}"
                );
                assert_eq!(
                    person_count(db),
                    0,
                    "the whole poisoned txn rolled back — no successful prefix is visible"
                );
            } // drop the Database fully → releases the file lock

            // Durable reopen: no prefix of the poisoned mutation-capped txn persisted (baseline 0).
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened = reopened_owned.handle();
            assert_eq!(
                person_count(reopened),
                0,
                "no successful prefix of the poisoned mutation-capped txn survived a durable reopen"
            );
            reopened_owned.close().unwrap();
        }

        // ---- Scenario B: cumulative BYTE cap (mutations left huge) --------------------------------
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("cumcap-bytes").unwrap(),
            );
            // A large string property so each statement's byte cost (~1 KB) dominates the one-time
            // propkey-intern byte cost, making bytes unambiguously the crossing dimension.
            let big = "x".repeat(1_000);
            {
                // 8_000 bytes admits several ~1 KB CREATEs, then crosses; mutations stays at the
                // 1_000_000 default so it can never be the crossing dimension here.
                let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                    Database::create_with_limits(
                        path,
                        WriteLimits {
                            max_write_bytes: 8_000,
                            ..WriteLimits::default()
                        },
                    )
                })
                .unwrap();
                let db = owned.handle();
                prime_schema(db);
                assert_eq!(person_count(db), 0, "priming interns only — no nodes yet");

                {
                    let mut tx = db.begin_write().unwrap();
                    run_until_cumulative_cap_crosses(
                        &mut tx,
                        "CREATE (:Person {name: $s})",
                        params! { "s" => big.as_str() },
                    );
                    // Termination path 2 — drop the WriteTxn here (deterministic abort); no
                    // commit()/rollback() call is made.
                }
                assert_eq!(
                    person_count(db),
                    0,
                    "the dropped poisoned txn aborted — no successful prefix is visible"
                );
            } // drop the Database fully → releases the file lock

            // Durable reopen via the sibling `open_with_limits` constructor: no prefix of the poisoned
            // byte-capped txn persisted (baseline 0).
            let reopened_owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::open_with_limits(path, WriteLimits::default())
            })
            .unwrap();
            let reopened = reopened_owned.handle();
            assert_eq!(
                person_count(reopened),
                0,
                "no successful prefix of the poisoned byte-capped txn survived a durable reopen"
            );
            reopened_owned.close().unwrap();
        }
    }

    // ---- slice 07c: fluent P2 API over the explicit-transaction + sink seam ------------------------

    /// Property-map equality for two hydrated node snapshots. `Value` deliberately derives no
    /// `PartialEq` (comparison goes through `grax_core::cmp`), so compare each value via
    /// `ResultCell::group_eq` (which uses the total order); keys are interned `PropKeyId`s (`Eq`).
    fn props_eq(a: &PropMap, b: &PropMap) -> bool {
        a.len() == b.len()
            && a.iter().zip(b.iter()).all(|((ka, va), (kb, vb))| {
                ka == kb && ResultCell::Value(va.clone()).group_eq(&ResultCell::Value(vb.clone()))
            })
    }

    /// Full hydrated-node identity: same entity (db + id), same labels, same properties.
    fn node_identity_eq(a: &ResultCell, b: &ResultCell) -> bool {
        match (a, b) {
            (ResultCell::Node(an), ResultCell::Node(bn)) => {
                an.same_entity(bn) && an.labels == bn.labels && props_eq(&an.props, &bn.props)
            }
            _ => false,
        }
    }

    /// The Slice 07c canonical proof. The SAME traversal — `MATCH (a:Person)-[:KNOWS]->(b:Person)
    /// RETURN a, b` — is run two ways over the SAME explicit `ReadTxn`: once via Cypher (`ReadTxn::run`),
    /// once via the fluent P2 API (`ReadTxn::fluent`). Identical result rows (compared on hydrated node
    /// identity — ids + labels + props) prove the fluent path runs over the explicit transaction's held
    /// snapshot and through the shared reserve-before-hydrate + `ExecSink` seam.
    ///
    /// The fluent call site is deliberately the **multi-operator closure literal** the plan requires
    /// (ruling #2): `|plan| plan.expand(...).filter(...)` passed directly to `fluent`. Its compilation
    /// is the empirical proof that the higher-ranked bound
    /// `for<'e> FnOnce(Plan<'e, NoProfile>) -> Plan<'e, NoProfile>` infers at the real call site — not a
    /// weakened concrete `'e` and not a bare `pub use Plan`.
    #[test]
    fn fluent_api_uses_explicit_transaction_seam() {
        use grax::Direction;
        use grax_traverse::TraverseError;

        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fluentseam").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // (Ada)-[:KNOWS]->(Grace), plus a lone (Alan)

        let rtx = db.begin_read().unwrap();

        // Reference rows via Cypher over the explicit ReadTxn's held snapshot.
        let cypher = rtx
            .run(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
                params! {},
            )
            .unwrap();
        assert_eq!(cypher.columns, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(cypher.rows.len(), 1, "only (Ada)-[:KNOWS]->(Grace) matches");

        // Seed ids for the fluent path: every Person node id (read from the same held snapshot).
        let people = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        let person_ids: Vec<grax::NodeId> = people
            .rows
            .iter()
            .map(|row| match &row[0] {
                ResultCell::Node(n) => n.id,
                other => panic!("expected a node, got {other:?}"),
            })
            .collect();
        assert_eq!(person_ids.len(), 3);

        // The KNOWS relationship-type id (interned by `seed`), read from the storage catalog.
        let knows = {
            use grax_storage::Catalog;
            db.storage()
                .catalog()
                .unwrap()
                .reltype_id("KNOWS")
                .unwrap()
                .expect("KNOWS was interned by seed()")
        };

        // Fluent path over the SAME explicit ReadTxn: from_ids(persons @ slot 0) -> expand :KNOWS
        // outgoing into slot 2 (edge slot 1) -> keep-all filter -> output the a/b node slots.
        // The keep-all filter makes this a genuine MULTI-operator closure literal (HRTB proof, #2)
        // while leaving the produced rows identical to the Cypher path.
        let fluent = rtx
            .fluent(
                person_ids.clone(),
                0,
                3,
                vec![0, 2],
                vec!["a".to_string(), "b".to_string()],
                |plan| {
                    plan.expand(0, 2, 1, Direction::Outgoing, Some(knows))
                        .filter(Box::new(|_frame| -> Result<bool, TraverseError> {
                            Ok(true)
                        }))
                },
            )
            .unwrap();

        // Same columns, same rows, compared on hydrated node identity (ids + labels + props).
        assert_eq!(fluent.columns, cypher.columns);
        assert_eq!(fluent.rows.len(), cypher.rows.len());
        for (fr, cr) in fluent.rows.iter().zip(cypher.rows.iter()) {
            assert_eq!(fr.len(), cr.len());
            for (fc, cc) in fr.iter().zip(cr.iter()) {
                assert!(
                    node_identity_eq(fc, cc),
                    "fluent and Cypher rows must be identical on node identity: {fc:?} vs {cc:?}"
                );
            }
        }

        // ---- The discriminating proof that fluent uses THIS transaction's held snapshot, not a fresh
        // one. Commit a second KNOWS edge (Grace)-[:KNOWS]->(Alan) *after* `rtx` was opened. A fresh
        // snapshot now sees TWO KNOWS matches; the held `rtx` must still see only the original ONE. A
        // buggy fluent that re-opened a fresh topology would return two here and fail this assertion. ----
        let node_id_by_name = |name: &str| -> grax::NodeId {
            let rs = db
                .session()
                .run(
                    "MATCH (p:Person) WHERE p.name = $n RETURN p",
                    params! { "n" => name },
                )
                .unwrap();
            match &rs.rows[0][0] {
                ResultCell::Node(n) => n.id,
                other => panic!("expected a node, got {other:?}"),
            }
        };
        let grace = node_id_by_name("Grace");
        let alan = node_id_by_name("Alan");
        {
            let w = db.storage().begin_write().unwrap();
            w.create_edge(grace, alan, knows, PropMap::new()).unwrap();
            w.commit().unwrap();
        }

        // A fresh read (its own new snapshot) now sees both KNOWS edges.
        let fresh = db
            .session()
            .run(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
                params! {},
            )
            .unwrap();
        assert_eq!(
            fresh.rows.len(),
            2,
            "a fresh snapshot sees the newly committed (Grace)-[:KNOWS]->(Alan) edge"
        );

        // The held ReadTxn's fluent traversal, re-run over the SAME snapshot, still sees only the one
        // original edge — proving it reuses this explicit transaction's snapshot (ADR-065), not a fresh
        // one, and that it runs over the transaction seam rather than re-opening its own view.
        let fluent_after = rtx
            .fluent(
                person_ids,
                0,
                3,
                vec![0, 2],
                vec!["a".to_string(), "b".to_string()],
                |plan| {
                    plan.expand(0, 2, 1, Direction::Outgoing, Some(knows))
                        .filter(Box::new(|_frame| -> Result<bool, TraverseError> {
                            Ok(true)
                        }))
                },
            )
            .unwrap();
        assert_eq!(
            fluent_after.rows.len(),
            1,
            "the held ReadTxn's fluent still sees only the original snapshot's single KNOWS edge — it \
             reuses the explicit transaction's snapshot, not a fresh one"
        );

        // The owned CollectedResultSet outlives the transaction/topology scope (snapshot-free rows).
        drop(rtx);
        assert_eq!(
            fluent.rows.len(),
            1,
            "the fluent result is owned after the txn drops"
        );
        owned.close().unwrap();
    }

    /// A fluent call whose output slot is `>= total_slots` is rejected up front with a clean
    /// `Error::InvalidSlot` (classifying as `InvalidArgument`) — never a mid-drive frame panic
    /// (Slice 07c ruling #3). The build closure is still a real builder-method closure literal, so the
    /// same higher-ranked bound is exercised even on the validation-rejection path.
    #[test]
    fn fluent_out_of_range_output_slot_returns_clean_error() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("fluentbadslot").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rtx = db.begin_read().unwrap();

        // total_slots = 2, but output slot 5 is out of range -> clean Err before any drive.
        let r = rtx.fluent(Vec::new(), 0, 2, vec![5], vec!["x".to_string()], |plan| {
            plan.limit(10)
        });
        assert!(
            matches!(
                r,
                Err(grax::Error::InvalidSlot {
                    slot: 5,
                    total_slots: 2
                })
            ),
            "an out-of-range output slot must return Err(InvalidSlot), got {r:?}"
        );
        assert_eq!(
            r.unwrap_err().code(),
            grax_core::ErrorCode::InvalidArgument,
            "an out-of-range fluent slot classifies as InvalidArgument"
        );

        // The ReadTxn was not disturbed by the rejection — it still serves reads.
        let ok = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        assert_eq!(ok.rows.len(), 3);
        drop(rtx);
        owned.close().unwrap();
    }

    /// A fluent call whose `outputs` and `columns` differ in length is rejected up front with a clean
    /// `Error::FluentColumnArity` (classifying as `InvalidArgument`) — never a malformed `CollectedResultSet`
    /// whose column count differs from its row width, and never a mid-drive panic (Slice 07f). The
    /// output slot here (0) is deliberately IN RANGE (`total_slots = 3`), so this isolates the arity
    /// contract from the slot-range check: the arity guard is ordered FIRST, so it fires (1 != 2) even
    /// though slot 0 would pass the range loop — without it the drive would proceed and build a
    /// malformed result.
    #[test]
    fn fluent_mismatched_outputs_columns_arity_returns_clean_error() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("fluentarity").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let rtx = db.begin_read().unwrap();

        // Slot 0 is valid for total_slots = 3, but outputs (len 1) and columns (len 2) mismatch, so the
        // up-front arity check fires before the (passing) slot-range check and before any build/drive.
        let r = rtx.fluent(
            Vec::new(),
            0,
            3,
            vec![0],
            vec!["a".to_string(), "b".to_string()],
            |plan| plan,
        );
        assert!(
            matches!(
                r,
                Err(grax::Error::FluentColumnArity {
                    outputs: 1,
                    columns: 2
                })
            ),
            "mismatched outputs/columns lengths must return Err(FluentColumnArity), got {r:?}"
        );
        assert_eq!(
            r.unwrap_err().code(),
            grax_core::ErrorCode::InvalidArgument,
            "a fluent outputs/columns arity mismatch classifies as InvalidArgument"
        );

        // The ReadTxn was not disturbed by the rejection — it still serves reads over the held snapshot.
        let ok = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        assert_eq!(ok.rows.len(), 3);
        drop(rtx);
        owned.close().unwrap();
    }

    // ---- slice 07d: full-stack acceptance + cross-feature stop gate --------------------------------

    /// The Slice 07 canonical **full-stack acceptance** proof (07d). One genuine cross-feature scenario
    /// exercising the whole facade stack — an auto-commit write, an explicit multi-statement `WriteTxn`
    /// committed (with read-your-own-writes on both a `CREATE` and a `SET`), a *second* `WriteTxn`
    /// explicitly rolled back, an explicit `ReadTxn` serving BOTH a Cypher read and a fluent P2
    /// traversal over one held snapshot, and the `ReadTxn` write/DDL admission gates — followed by a
    /// durable close+reopen that asserts both **positive** durability (the committed data persisted) and
    /// concrete **negative** durability (entities from the rollback and ReadTxn error paths do not exist —
    /// not a vacuous "did not persist"), then **re-runs a fluent traversal on the reopened database**.
    ///
    /// This is deliberately not a re-run of the unit tests: it is the only place fluent's
    /// survive-a-durable-reopen leg is proven (07c's `fluent_api_uses_explicit_transaction_seam` has no
    /// durable reopen, and 07d must not edit it), and the only place a rolled-back and a rejected write
    /// are asserted absent *after a reopen* by name.
    #[test]
    fn full_stack() {
        use grax::Direction;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("fullstack07d").unwrap(),
        );

        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db); // (Ada{36})-[:KNOWS]->(Grace{45}), plus a lone (Alan{41}); 3 people

            // The KNOWS relationship-type id (interned by `seed`), for the fluent expand.
            let knows = {
                use grax_storage::Catalog;
                db.storage()
                    .catalog()
                    .unwrap()
                    .reltype_id("KNOWS")
                    .unwrap()
                    .expect("KNOWS was interned by seed()")
            };

            // -- Step 2: an auto-commit write via `Session::run` persists immediately. --
            db.session()
                .run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            assert_eq!(
                person_count(db),
                4,
                "the auto-commit CREATE is durably committed"
            );

            // -- Step 3: an explicit multi-statement WriteTxn with read-your-own-writes, then commit. --
            {
                let mut tx = db.begin_write().unwrap();
                tx.run("CREATE (:Person {name: 'Yan', age: 21})", params! {})
                    .unwrap();
                // Read-your-own-writes: the same txn observes its own uncommitted Yan.
                let seen = tx
                    .run(
                        "MATCH (p:Person) WHERE p.name = 'Yan' RETURN p.age AS age",
                        params! {},
                    )
                    .unwrap();
                assert_eq!(seen.rows.len(), 1, "the txn reads its own uncommitted Yan");
                assert_eq!(int_at(&seen, 0, 0), 21);
                // A second mutation in the same txn: bump Ada's age, then read it back in-txn.
                tx.run(
                    "MATCH (p:Person) WHERE p.name = 'Ada' SET p.age = 99",
                    params! {},
                )
                .unwrap();
                let bumped = tx
                    .run(
                        "MATCH (p:Person) WHERE p.name = 'Ada' RETURN p.age AS age",
                        params! {},
                    )
                    .unwrap();
                assert_eq!(
                    int_at(&bumped, 0, 0),
                    99,
                    "the txn reads its own uncommitted SET"
                );
                // Nothing is visible outside the txn until commit.
                assert_eq!(
                    person_count(db),
                    4,
                    "the uncommitted Yan is invisible outside the txn"
                );
                tx.commit().unwrap();
            }
            assert_eq!(
                person_count(db),
                5,
                "the committed WriteTxn added Yan (and bumped Ada to 99)"
            );

            // -- Step 3b: a second explicit WriteTxn, rolled back — a real negative for step 6. --
            {
                let mut tx = db.begin_write().unwrap();
                tx.run("CREATE (:Person {name: 'Rollo', age: 88})", params! {})
                    .unwrap();
                // Read-your-own-writes sees Rollo inside the txn...
                let seen = tx
                    .run(
                        "MATCH (p:Person) WHERE p.name = 'Rollo' RETURN p",
                        params! {},
                    )
                    .unwrap();
                assert_eq!(
                    seen.rows.len(),
                    1,
                    "the txn reads its own uncommitted Rollo"
                );
                tx.rollback(); // ...but the rollback discards it.
            }
            assert_eq!(
                person_count(db),
                5,
                "the rolled-back Rollo never became visible outside the txn"
            );

            // -- Step 4: an explicit ReadTxn serving a Cypher read AND a fluent traversal over ONE held
            // snapshot; the two must agree on hydrated node identity (ids + labels + props). --
            let rtx = db.begin_read().unwrap();
            let all = rtx.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
            assert_eq!(
                all.rows.len(),
                5,
                "the held snapshot sees all five committed people"
            );

            // Reference rows via Cypher over the held snapshot.
            let cypher = rtx
                .run(
                    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
                    params! {},
                )
                .unwrap();
            assert_eq!(cypher.columns, vec!["a".to_string(), "b".to_string()]);
            assert_eq!(cypher.rows.len(), 1, "only (Ada)-[:KNOWS]->(Grace) matches");

            // Seed ids for the fluent path: every Person node id, read from the SAME held snapshot.
            let person_ids: Vec<grax::NodeId> = all
                .rows
                .iter()
                .map(|row| match &row[0] {
                    ResultCell::Node(n) => n.id,
                    other => panic!("expected a node, got {other:?}"),
                })
                .collect();
            assert_eq!(person_ids.len(), 5);

            // Fluent traversal over the same held snapshot (the pre-reopen leg). A genuine multi-operator
            // closure literal (expand + keep-all filter) that produces rows identical to the Cypher path.
            let fluent = rtx
                .fluent(
                    person_ids,
                    0,
                    3,
                    vec![0, 2],
                    vec!["a".to_string(), "b".to_string()],
                    |plan| {
                        plan.expand(0, 2, 1, Direction::Outgoing, Some(knows))
                            .filter(Box::new(|_frame| -> Result<bool, TraverseError> {
                                Ok(true)
                            }))
                    },
                )
                .unwrap();
            assert_eq!(fluent.columns, cypher.columns);
            assert_eq!(fluent.rows.len(), cypher.rows.len());
            for (fr, cr) in fluent.rows.iter().zip(cypher.rows.iter()) {
                assert_eq!(fr.len(), cr.len());
                for (fc, cc) in fr.iter().zip(cr.iter()) {
                    assert!(
                        node_identity_eq(fc, cc),
                        "pre-reopen fluent and Cypher rows must be identical on node identity: {fc:?} vs {cc:?}"
                    );
                }
            }

            // -- Step 5: the ReadTxn admission gates reject a write and DDL cleanly (code-carrying). --
            let w = rtx.run("CREATE (:Person {name: 'Nope', age: 0})", params! {});
            assert!(
                matches!(w, Err(grax::Error::WriteInReadTxn)),
                "a write in a ReadTxn is rejected with WriteInReadTxn, got {w:?}"
            );
            assert_eq!(w.unwrap_err().code(), grax_core::ErrorCode::InvalidQuery);
            let ddl = rtx.run("CREATE INDEX ON :Person(name)", params! {});
            assert!(
                matches!(ddl, Err(grax::Error::DdlInReadTxn)),
                "a DDL in a ReadTxn is rejected with DdlInReadTxn, got {ddl:?}"
            );
            assert_eq!(
                ddl.unwrap_err().code(),
                grax_core::ErrorCode::DdlRequiresAutoCommit
            );

            drop(rtx);
        } // drop the Database fully → releases the file lock

        // -- Step 6: durable close+reopen. --
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();

        // POSITIVE durability: steps 2-3's committed data persisted.
        assert_eq!(
            person_count(reopened),
            5,
            "the committed Zoe + Yan survive a durable reopen"
        );
        let zoe = reopened
            .session()
            .run("MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p", params! {})
            .unwrap();
        assert_eq!(zoe.rows.len(), 1, "the auto-committed Zoe persisted");
        let yan = reopened
            .session()
            .run("MATCH (p:Person) WHERE p.name = 'Yan' RETURN p", params! {})
            .unwrap();
        assert_eq!(yan.rows.len(), 1, "the WriteTxn-committed Yan persisted");
        let ada = reopened
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Ada' RETURN p.age AS age",
                params! {},
            )
            .unwrap();
        assert_eq!(int_at(&ada, 0, 0), 99, "the committed SET on Ada persisted");

        // NEGATIVE durability (concrete, not vacuous): the rolled-back (step 3b) and the
        // ReadTxn-rejected (step 5) entities are ABSENT after the reopen, asserted by name.
        let rollo = reopened
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Rollo' RETURN p",
                params! {},
            )
            .unwrap();
        assert_eq!(
            rollo.rows.len(),
            0,
            "the rolled-back Rollo never became durable"
        );
        let nope = reopened
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'Nope' RETURN p",
                params! {},
            )
            .unwrap();
        assert_eq!(
            nope.rows.len(),
            0,
            "the ReadTxn-rejected write never became durable"
        );

        // Fluent's survive-a-durable-reopen leg: a fresh ReadTxn on the REOPENED database runs a fluent
        // traversal (07c's fluent test has no reopen and 07d must not edit it, so this is the ONLY place
        // fluent-after-reopen is proven). The KNOWS id is re-read from the reopened catalog.
        let knows2 = {
            use grax_storage::Catalog;
            reopened
                .storage()
                .catalog()
                .unwrap()
                .reltype_id("KNOWS")
                .unwrap()
                .expect("KNOWS persisted across the reopen")
        };
        let rtx2 = reopened.begin_read().unwrap();
        let cypher2 = rtx2
            .run(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b",
                params! {},
            )
            .unwrap();
        assert_eq!(
            cypher2.rows.len(),
            1,
            "the KNOWS edge persisted across the reopen"
        );
        let people2 = rtx2.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
        let person_ids2: Vec<grax::NodeId> = people2
            .rows
            .iter()
            .map(|row| match &row[0] {
                ResultCell::Node(n) => n.id,
                other => panic!("expected a node, got {other:?}"),
            })
            .collect();
        let fluent2 = rtx2
            .fluent(
                person_ids2,
                0,
                3,
                vec![0, 2],
                vec!["a".to_string(), "b".to_string()],
                |plan| {
                    plan.expand(0, 2, 1, Direction::Outgoing, Some(knows2))
                        .filter(Box::new(|_frame| -> Result<bool, TraverseError> {
                            Ok(true)
                        }))
                },
            )
            .unwrap();
        assert_eq!(fluent2.columns, cypher2.columns);
        assert_eq!(
            fluent2.rows.len(),
            1,
            "fluent over the reopened database sees the persisted KNOWS edge"
        );
        for (fr, cr) in fluent2.rows.iter().zip(cypher2.rows.iter()) {
            assert_eq!(fr.len(), cr.len());
            for (fc, cc) in fr.iter().zip(cr.iter()) {
                assert!(
                    node_identity_eq(fc, cc),
                    "post-reopen fluent and Cypher rows must be identical on node identity: {fc:?} vs {cc:?}"
                );
            }
        }
        drop(rtx2);
        reopened_owned.close().unwrap();
    }

    /// Cross-feature stop-gate proof (07d, ruling #1). A `WriteTxn` poisoned by an **ordinary execution
    /// error** (a plain `DELETE` of an edge-bearing node — the same mechanism as
    /// `txn_is_rollback_only_after_error`, NOT a cumulative-cap breach, which would re-tread 07b) must
    /// **permit only rollback/drop**. This proves, in order, the three refusal/permission behaviors and
    /// durable-clean:
    ///
    /// - a further `run` returns `Error::RollbackOnly`;
    /// - `commit()` returns `Error::RollbackOnly`; and — the clause nothing else in the suite proves —
    /// - `rollback()` is **permitted**: it consumes the poisoned txn and returns cleanly (no
    ///   `RollbackOnly` refusal, no panic), discarding the pre-error mutation. (07b's scenarios end in
    ///   `commit()`/drop, and `txn_is_rollback_only_after_error` never calls `rollback()`.)
    /// - after a durable close+reopen, no prefix of the poisoned txn persisted.
    ///
    /// `commit(self)` and `rollback(self)` each **consume** the transaction, so the permitted-rollback
    /// clause is proven on a *second*, identically-poisoned transaction.
    #[test]
    fn stop_gate_poisoned_txn_permits_only_rollback() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("stopgate07d").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db); // (Ada)-[:KNOWS]->(Grace), lone (Alan); 3 people

            // --- Poisoned txn #1: prove `run` and `commit` both refuse with RollbackOnly. ---
            let mut tx = db.begin_write().unwrap();
            // A successful pre-error mutation lands in the uncommitted write txn...
            tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            // ...then an ordinary EXECUTION error poisons the txn: Ada has an outgoing :KNOWS edge, so a
            // plain (non-detach) DELETE fails.
            let err = tx.run("MATCH (p:Person) WHERE p.name = 'Ada' DELETE p", params! {});
            assert_eq!(
                err.err().map(|e| e.code()),
                Some(grax_core::ErrorCode::NodeHasEdges),
                "deleting an edge-bearing node must error"
            );

            // Clause 1 — a further `run` refuses with RollbackOnly (never a fresh execution).
            let after = tx.run("CREATE (:Person {name: 'Late'})", params! {});
            assert!(
                matches!(after, Err(grax::Error::RollbackOnly)),
                "a poisoned txn refuses a further run with RollbackOnly, got {after:?}"
            );

            // Clause 2 — `commit()` refuses with RollbackOnly and rolls back (it consumes the txn).
            let committed = tx.commit();
            assert!(
                matches!(committed, Err(grax::Error::RollbackOnly)),
                "commit() on a poisoned txn refuses with RollbackOnly, got {committed:?}"
            );
            assert_eq!(
                person_count(db),
                3,
                "the refused commit rolled everything back"
            );

            // --- Poisoned txn #2 (identically poisoned): prove `rollback()` is PERMITTED. ---
            // `commit(self)`/`rollback(self)` each consume the txn, so the permitted-rollback clause
            // needs a second, identically-poisoned transaction.
            let mut tx2 = db.begin_write().unwrap();
            tx2.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
                .unwrap();
            let err2 = tx2.run("MATCH (p:Person) WHERE p.name = 'Ada' DELETE p", params! {});
            assert_eq!(
                err2.err().map(|e| e.code()),
                Some(grax_core::ErrorCode::NodeHasEdges),
                "deleting an edge-bearing node must error"
            );

            // Clause 3 — `rollback()` is PERMITTED on a poisoned txn: it consumes the txn and returns
            // cleanly (no RollbackOnly refusal, no panic), discarding the pre-error CREATE. This is the
            // clause 07b (commit/drop) and `txn_is_rollback_only_after_error` (no rollback() call) leave
            // unproven.
            tx2.rollback();
            assert_eq!(
                person_count(db),
                3,
                "the permitted rollback discarded the poisoned txn cleanly"
            );
        } // drop the Database fully → releases the file lock

        // Clause 4 — durable reopen: no prefix of either poisoned txn persisted; the pre-poison seed
        // state is intact (exactly the 3 seeded people, no 'Zoe'/'Late').
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "no prefix of a poisoned txn survived a durable reopen — the pre-poison state is intact"
        );
        let zoe = reopened
            .session()
            .run("MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p", params! {})
            .unwrap();
        assert_eq!(
            zoe.rows.len(),
            0,
            "the poisoned txn's pre-error CREATE never became durable"
        );
        reopened_owned.close().unwrap();
    }

    // ---- slice 08c: streaming ResultSet (channel-backed producer thread) ----------------------------

    /// Drain a streaming [`ResultSet`] fully and return the column-0 ages, sorted (row order is
    /// unspecified without ORDER BY). Asserts each cell is an `Int`.
    fn drain_ages(rs: &mut ResultSet) -> Vec<i64> {
        let mut v = Vec::new();
        while let Some(batch) = rs.next_batch().unwrap() {
            for row in batch {
                match &row[0] {
                    ResultCell::Value(Value::Int(i)) => v.push(*i),
                    other => panic!("expected an Int in a streamed row, got {other:?}"),
                }
            }
        }
        v.sort_unstable();
        v
    }

    /// 08c gate #1: `close()` releases the streamed snapshot's read lease.
    #[test]
    fn resultset_close_releases_snapshot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rsclose").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db); // 3 people
        let baseline = db.storage().open_read_txn_count();

        let mut rs = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "a live stream OWNS exactly one counted read snapshot"
        );
        assert_eq!(rs.columns().to_vec(), vec!["p.age".to_string()]);

        // Drain one batch (all 3 rows fit in the default batch), then close.
        let ages = drain_ages(&mut rs);
        assert_eq!(ages, vec![36, 41, 45]);

        rs.close();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "close() releases the streamed snapshot lease deterministically"
        );
        owned.close().unwrap();
    }

    /// 08c gate #2: dropping the `ResultSet` (no `close`) releases the lease just the same.
    #[test]
    fn resultset_drop_releases_snapshot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rsdrop").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db);
        let baseline = db.storage().open_read_txn_count();

        {
            let rs = db
                .session()
                .stream("MATCH (p:Person) RETURN p.age", params! {})
                .unwrap();
            assert_eq!(db.storage().open_read_txn_count(), baseline + 1);
            // Drop WITHOUT draining and WITHOUT close — `Drop` must still tear the producer down.
            drop(rs);
        }
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "dropping the ResultSet releases its snapshot lease deterministically"
        );
        owned.close().unwrap();
    }

    /// 08c gate #3: an idle (fully-drained) stream RETAINS its snapshot until close — no deadlock, no
    /// hidden revocation. After the producer finishes it parks holding the lease; the lease persists
    /// across a concurrent commit that a fresh `begin_read` DOES observe, while the held stream's own
    /// (already-read) snapshot reflected only the pre-commit state (BINDING #5).
    #[test]
    fn idle_resultset_snapshot_is_visible_until_close() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rsidle").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db); // 3 people
        let baseline = db.storage().open_read_txn_count();

        let mut rs = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();
        assert_eq!(db.storage().open_read_txn_count(), baseline + 1);

        // Drain to completion (producer finishes and PARKS on the retention handshake).
        let held_ages = drain_ages(&mut rs);
        assert_eq!(
            held_ages,
            vec![36, 41, 45],
            "the stream read its own snapshot"
        );

        // The idle stream still holds its snapshot: the lease stays open and the facade signal is `true`.
        assert!(
            rs.snapshot_retained(),
            "an idle (finished) stream still retains its snapshot before close"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "the idle stream retains its snapshot lease without deadlock (producer parked)"
        );

        // No hidden revocation (BINDING #5): commit a 4th person on another handle, then a FRESH
        // begin_read observes it (4) — while the held stream's snapshot lease is NOT revoked.
        db.session()
            .run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
            .unwrap();
        {
            let fresh = db.begin_read().unwrap();
            assert_eq!(
                db.storage().open_read_txn_count(),
                baseline + 2,
                "the fresh read snapshot coexists with the still-held idle stream (no revocation)"
            );
            let seen = fresh.run("MATCH (p:Person) RETURN p", params! {}).unwrap();
            assert_eq!(
                seen.rows.len(),
                4,
                "a concurrent begin_read sees the later commit"
            );
        }
        // The held stream had read only the pre-commit 3 (its own point-in-time), proving its snapshot was
        // neither advanced nor revoked by the concurrent commit.
        assert_eq!(held_ages.len(), 3);
        assert!(
            rs.snapshot_retained() && db.storage().open_read_txn_count() == baseline + 1,
            "after the fresh read drops, the held stream still retains exactly its own snapshot"
        );

        rs.close();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "closing the idle stream releases its retained snapshot"
        );
        owned.close().unwrap();
    }

    /// A completed stream polled again returns clean end-of-stream, idempotently: `next_batch`'s
    /// `if self.done` branch (`crates/grax/src/result_set.rs`) is reached only by a SECOND poll after
    /// the terminal `Done`/`Err`/disconnect — `drain_ages` itself stops draining after the first
    /// `Ok(None)` and never exercises this branch. Polling again must not reopen a snapshot, block, or
    /// change the authoritative read-transaction count.
    #[test]
    fn resultset_repoll_after_done_is_idempotent_and_reopens_nothing() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rsrepoll").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db); // 3 people
        let baseline = db.storage().open_read_txn_count();

        let mut rs = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();
        assert_eq!(db.storage().open_read_txn_count(), baseline + 1);

        let ages = drain_ages(&mut rs);
        assert_eq!(ages, vec![36, 41, 45]);
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "the finished stream still retains its one snapshot lease"
        );

        // Poll again: the `done` flag is already set, so this must return immediately, cleanly, and
        // without touching the channel or the snapshot count.
        assert!(
            rs.next_batch().unwrap().is_none(),
            "polling a completed stream again returns clean end-of-stream"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "repolling a completed stream reopens no new snapshot and releases none"
        );

        // A third poll is just as idempotent.
        assert!(rs.next_batch().unwrap().is_none());
        assert_eq!(db.storage().open_read_txn_count(), baseline + 1);

        rs.close();
        assert_eq!(db.storage().open_read_txn_count(), baseline);
        owned.close().unwrap();
    }

    /// 08c gate #4: the producer is fully self-contained — it OWNS its snapshot, catalog/topology, and
    /// params. Uses a parameterized query, passes a CLONE of the `params` map to `stream()`, then drops
    /// the caller's ORIGINAL map (and the originating `Session`) before draining, so param ownership is
    /// genuinely witnessed (finding #6 / BINDING #9): the producer must own ITS copy, independent of the
    /// caller's. The drained rows equal an independent eager `run()` of the same query.
    #[test]
    fn resultset_producer_owns_catalog_topology_and_params() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rsowns").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // ages 36, 41, 45

        let src = "MATCH (p:Person) WHERE p.age >= $min RETURN p.age";

        // Independent eager reference over its own fresh snapshot.
        let eager = db.session().run(src, params! { "min" => 40_i64 }).unwrap();
        assert_eq!(sorted_ints(&eager, 0), vec![41, 45]);

        // Build the params map ourselves, hand a CLONE to stream(), and keep the original.
        let params = params! { "min" => 40_i64 };
        let mut rs = db.session().stream(src, params.clone()).unwrap();
        // Now DROP the caller's original map (the Session temporary is already gone) BEFORE draining. If
        // the producer had merely borrowed our map, this drop would make the drive read freed data; it
        // owns its own copy, so the drain below still produces the parameterized result.
        drop(params);

        let streamed = drain_ages(&mut rs);
        assert_eq!(
            streamed,
            vec![41, 45],
            "the producer owns its snapshot/catalog/params — streamed rows match the eager run even after \
             the caller's params map is dropped"
        );
        assert_eq!(rs.columns(), eager.columns.as_slice());
        rs.close();
        owned.close().unwrap();
    }

    /// 08c gate #5: the producer/handle is `Send + 'static` and non-self-referential — the whole stream
    /// moves to another thread, drives to completion there, and its owned rows outlive the originating
    /// `Session`. Paired with the in-crate compile-time `ResultSet: Send + 'static` assertion (in
    /// `result_set.rs`) and 08b's `StreamProducer` assertion.
    #[test]
    fn resultset_producer_has_no_self_reference() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<ResultSet>();

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("rsnoselfref").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // Build the stream from a temporary Session (dropped immediately), then MOVE it to another thread.
        let rs = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();

        let ages = std::thread::spawn(move || {
            let mut rs = rs;
            let ages = drain_ages(&mut rs);
            rs.close();
            ages
        })
        .join()
        .expect("the stream drives to completion on its own thread");

        assert_eq!(
            ages,
            vec![36, 41, 45],
            "the moved stream's owned rows outlive the originating Session/scope"
        );
        owned.close().unwrap();
    }

    // ---- slice 11a: the shared controlled auto-commit write drive -------------------------------------

    /// Which control to attach to a `drive_write_autocommit` call for the threading gates below.
    enum Control {
        CancelPreFired,
        DeadlinePreExpired,
        None,
    }

    /// Drive one auto-commit write statement through the facade `drive_write_autocommit` seam over a
    /// freshly-opened storage `WriteTxn` (the single transaction owner), attaching `control`.
    fn drive_autocommit(
        db: &Database,
        src: &str,
        control: Control,
    ) -> grax::Result<CollectedResultSet> {
        use grax::{CancellationToken, Deadline};
        use std::time::Duration;

        let write = db.storage().begin_write().unwrap();
        let parsed = grax_query::parse_statement(src).unwrap();
        let params = HashMap::new();
        match control {
            Control::CancelPreFired => {
                let token = CancellationToken::new();
                token.cancel();
                grax::drive_write_autocommit(
                    db,
                    write,
                    src,
                    &parsed,
                    &params,
                    Some(&token),
                    None,
                    None,
                )
            }
            Control::DeadlinePreExpired => {
                let deadline = Deadline::after(Duration::ZERO); // already expired at the first control check
                grax::drive_write_autocommit(
                    db,
                    write,
                    src,
                    &parsed,
                    &params,
                    None,
                    Some(deadline),
                    None,
                )
            }
            Control::None => {
                grax::drive_write_autocommit(db, write, src, &parsed, &params, None, None, None)
            }
        }
    }

    /// A real COMPILED write plan (CREATE) driven through the facade `drive_write_autocommit` with a
    /// pre-fired [`CancellationToken`] aborts with the **exact nested source**
    /// `Error::Exec(ExecError::Traverse(TraverseError::Cancelled))` — proving grax-query threads the token
    /// all the way into the write breakers *and* preserves the typed source chain — commits nothing, and a
    /// reopened database is unchanged (Halloween-safe rollback).
    #[test]
    fn controlled_create_drive_cancel_preserves_source_and_rolls_back() {
        use grax::ErrorCode;
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-create-cancel").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            assert_eq!(person_count(db), 3, "baseline");

            let err = drive_autocommit(
                db,
                "CREATE (:Person {name: 'Zed', age: 99})",
                Control::CancelPreFired,
            )
            .expect_err("a cancelled write drive must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
                ),
                "the exact nested source must be Exec(Traverse(Cancelled)), got {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::Cancelled);
            assert_eq!(
                person_count(db),
                3,
                "the cancelled CREATE committed nothing"
            );
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "reopen unchanged: cancelled CREATE never became durable"
        );
        reopened_owned.close().unwrap();
    }

    /// A compiled write plan (SET) driven with a pre-expired [`Deadline`] aborts with the exact nested
    /// source `Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))`, commits nothing, and a
    /// reopen shows the property unchanged — proving the deadline is threaded through grax-query too.
    #[test]
    fn controlled_set_drive_deadline_preserves_source_and_rolls_back() {
        use grax::ErrorCode;
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-set-deadline").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            // Ada starts at age 36.
            let before = db
                .session()
                .run("MATCH (p:Person {name: 'Ada'}) RETURN p.age", params! {})
                .unwrap();
            assert_eq!(int_at(&before, 0, 0), 36, "baseline age");

            let err = drive_autocommit(
                db,
                "MATCH (p:Person {name: 'Ada'}) SET p.age = 999",
                Control::DeadlinePreExpired,
            )
            .expect_err("a deadline-expired write drive must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))
                ),
                "the exact nested source must be Exec(Traverse(DeadlineExceeded)), got {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::DeadlineExceeded);
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let after = reopened
            .session()
            .run("MATCH (p:Person {name: 'Ada'}) RETURN p.age", params! {})
            .unwrap();
        assert_eq!(
            int_at(&after, 0, 0),
            36,
            "reopen unchanged: the aborted SET never became durable"
        );
        reopened_owned.close().unwrap();
    }

    /// A compiled DELETE plan driven with a pre-fired token aborts with the exact nested `Cancelled`
    /// source and deletes nothing (reopen unchanged).
    #[test]
    fn controlled_delete_drive_cancel_rolls_back() {
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-delete-cancel").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            assert_eq!(person_count(db), 3, "baseline");

            let err = drive_autocommit(db, "MATCH (p:Person) DELETE p", Control::CancelPreFired)
                .expect_err("a cancelled DELETE drive must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
                ),
                "the exact nested source must be Exec(Traverse(Cancelled)), got {err:?}"
            );
            assert_eq!(person_count(db), 3, "the cancelled DELETE removed nothing");
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "reopen unchanged: cancelled DELETE never became durable"
        );
        reopened_owned.close().unwrap();
    }

    /// A compiled DETACH DELETE plan driven with a pre-expired deadline aborts with the exact nested
    /// `DeadlineExceeded` source and deletes nothing (reopen unchanged).
    #[test]
    fn controlled_detach_delete_drive_deadline_rolls_back() {
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-detach-deadline").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            assert_eq!(person_count(db), 3, "baseline");

            let err = drive_autocommit(
                db,
                "MATCH (p:Person) DETACH DELETE p",
                Control::DeadlinePreExpired,
            )
            .expect_err("a deadline-expired DETACH DELETE drive must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))
                ),
                "the exact nested source must be Exec(Traverse(DeadlineExceeded)), got {err:?}"
            );
            assert_eq!(
                person_count(db),
                3,
                "the aborted DETACH DELETE removed nothing"
            );
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            3,
            "reopen unchanged: aborted DETACH DELETE never became durable"
        );
        reopened_owned.close().unwrap();
    }

    /// Opt-in control (contrapositive threading proof): the SAME `drive_write_autocommit` seam with
    /// NEITHER a token nor a deadline attached runs the write to completion and COMMITS it — so the
    /// rollbacks above are caused by the threaded control, not by the seam refusing to commit.
    #[test]
    fn controlled_write_drive_no_control_commits() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-nocontrol-commit").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            seed(db);
            assert_eq!(person_count(db), 3, "baseline");

            drive_autocommit(db, "CREATE (:Person {name: 'Zed', age: 99})", Control::None)
                .expect("an uncontrolled write drive completes and commits");
            assert_eq!(person_count(db), 4, "the uncontrolled CREATE committed");
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(
            person_count(reopened),
            4,
            "reopen shows the committed CREATE (durable)"
        );
        reopened_owned.close().unwrap();
    }

    // ---- Phase 6 Slice 2c: Session::run_controlled's read arm -----------------------------------------

    /// Build a fixture where every one of `NODE_COUNT` `:Fanout16Node`s has exactly `FANOUT` outgoing
    /// `:Fanout16Rel` edges (a ring-forward graph: node `i` points to `(i+1)..=(i+FANOUT) mod
    /// NODE_COUNT`), so a 3-hop chained `MATCH` over it produces exactly `NODE_COUNT * FANOUT^3` total
    /// path rows if fully drained — real, substantial work for a cancellation test to interrupt before
    /// completion, not a resource-limit trip (see `controlled_facade_cancels_inflight_read_...`'s own
    /// doc for the byte-budget accounting). Each node carries an `id: Int` property so the query can
    /// return one scalar cell per row instead of a whole node.
    const FANOUT_NODE_COUNT: usize = 256;
    const FANOUT: usize = 16;

    fn build_fanout_fixture(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let label = w.intern_label("Fanout16Node").unwrap();
        let rel = w.intern_reltype("Fanout16Rel").unwrap();
        let id_key = w.intern_propkey("id").unwrap();

        let nodes: Vec<_> = (0..FANOUT_NODE_COUNT)
            .map(|i| {
                let mut props = PropMap::new();
                props.insert(id_key, Value::Int(i as i64));
                w.create_node(vec![label], props).unwrap()
            })
            .collect();
        for (i, &src) in nodes.iter().enumerate() {
            for f in 1..=FANOUT {
                let dst = nodes[(i + f) % FANOUT_NODE_COUNT];
                w.create_edge(src, dst, rel, PropMap::new()).unwrap();
            }
        }
        w.commit().unwrap();
    }

    /// AC2 (facade-layer half): a successful [`grax::Session::run_controlled`] read returns the same
    /// eager columns/rows as the established uncontrolled [`grax::Session::run`] route and produces
    /// exactly one success event. Two distinct (but semantically identical) query strings are used —
    /// an unmarked baseline for the uncontrolled comparison call, and a uniquely marker-bearing one for
    /// the controlled call — so the marker unambiguously identifies only the controlled call's own
    /// query-log line in the shared process-global capture buffer.
    #[test]
    fn controlled_facade_read_success_matches_uncontrolled_and_logs_once() {
        use grax::CancellationToken;

        let events = correlation_capture::install();
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-read-success").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        const MARKER: &str = "MarkerControlledReadSuccess2c";
        let baseline_query = "MATCH (n:Person) RETURN n.age ORDER BY n.age";
        // `normalize()` replaces every literal token with `?` (ADR-038), so a marker embedded in a
        // string literal would not survive into `normalized_statement`. An extra, unreferenced `WITH`
        // alias is an identifier, not a literal, and `n` stays projected forward — so this changes no
        // row while giving the controlled call's normalized statement a unique, filterable substring.
        let marked_query =
            format!("MATCH (n:Person) WITH n, 1 AS {MARKER} RETURN n.age ORDER BY n.age");

        let uncontrolled = db.session().run(baseline_query, params! {}).unwrap();

        let token = CancellationToken::new();
        let controlled = db
            .session()
            .run_controlled(&marked_query, params! {}, &token, None)
            .unwrap();

        assert_eq!(uncontrolled.columns, controlled.columns);
        assert_eq!(
            format!("{:?}", uncontrolled.rows),
            format!("{:?}", controlled.rows),
            "a live, unfired token must not change the eager result"
        );

        let snap = events.lock().unwrap().clone();
        let matching: Vec<_> = snap
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains(MARKER))
            })
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one query-log event for the controlled call, got {matching:?}"
        );
        assert_eq!(matching[0].get("status").map(String::as_str), Some("ok"));

        owned.close().unwrap();
    }

    /// AC1: direct use of the new `grax` controlled facade cancels a deliberately long embedded read
    /// before normal completion, returns the existing typed cancellation error, releases query
    /// resources, and produces exactly one ADR-038 error event.
    #[test]
    fn controlled_facade_cancels_inflight_read_logs_once_and_releases_resources() {
        use grax::{CancellationToken, ErrorCode, MemoryOwner};
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let events = correlation_capture::install();
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("controlled-cancel-inflight").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop and join the background index scheduler before recording any baseline. Without this,
        // `open_read_txn_count() == baseline + 1` could transiently observe a scheduler tick's own
        // counted read snapshot instead of the controlled query's — a real race, not a hypothetical
        // one: the scheduler ticks once immediately on spawn and every `poll_interval` (200ms default)
        // after, and each tick opens counted read snapshots. This test does no DDL/index work, so the
        // scheduler is pure background noise for it.
        db.begin_shutdown();
        db.join().unwrap();
        build_fanout_fixture(db);

        const QUERY: &str = "MATCH (a:Fanout16Node)-[:Fanout16Rel]->(b:Fanout16Node)\
             -[:Fanout16Rel]->(c:Fanout16Node)-[:Fanout16Rel]->(d:Fanout16Node) RETURN d.id";

        let read_txn_baseline = db.storage().open_read_txn_count();
        let query_baseline = db.governor().in_use_by(MemoryOwner::Query);
        let output_baseline = db.governor().in_use_by(MemoryOwner::OutputChannel);

        let token = CancellationToken::new();
        let token_for_worker = token.clone();
        let db_for_worker = (*db).clone();
        let handle = std::thread::spawn(move || {
            db_for_worker
                .session()
                .run_controlled(QUERY, params! {}, &token_for_worker, None)
        });

        // Wait (no sleep) for the worker's read snapshot to open, bounded by a wall-clock deadline that
        // fails with an attributable message on genuine hang/regression — never a value to keep bumping.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if db.storage().open_read_txn_count() == read_txn_baseline + 1 {
                break;
            }
            assert!(
                !handle.is_finished(),
                "the worker completed before its read snapshot was ever observed open; the fanout \
                 fixture may be too small to survive the scheduling gap"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for the controlled read's snapshot to open"
            );
            std::thread::yield_now();
        }
        token.cancel();

        let result = handle.join().expect("the worker thread must not panic");
        let err = result.expect_err("a cancelled controlled read must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
            ),
            "expected the exact nested source Exec(Traverse(Cancelled)), got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::Cancelled);

        assert_eq!(
            db.storage().open_read_txn_count(),
            read_txn_baseline,
            "the cancelled read's snapshot lease must be released"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            query_baseline,
            "the Query reservation must be released on cancellation"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::OutputChannel),
            output_baseline,
            "the OutputChannel reservation must be released on cancellation"
        );

        let snap = events.lock().unwrap().clone();
        let matching: Vec<_> = snap
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains("Fanout16Node"))
            })
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one query-log event for the cancelled controlled read, got {matching:?}"
        );
        assert_eq!(matching[0].get("status").map(String::as_str), Some("error"));
        assert_eq!(
            matching[0].get("error_kind").map(String::as_str),
            Some("traverse")
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 2: a successful read through the new `Session::run_statement_controlled`
    /// returns `StatementOutcome::Rows` with columns/rows identical to what the existing
    /// `Session::run_controlled` returns for the same statement -- proving the new method's `Read` arm
    /// is a genuine, behavior-preserving sibling of the existing controlled read path, not a
    /// reimplementation.
    #[test]
    fn run_statement_controlled_read_matches_run_controlled_and_returns_rows_variant() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-read").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let query = "MATCH (n:Person) RETURN n.age ORDER BY n.age";
        let token = CancellationToken::new();

        let baseline = db
            .session()
            .run_controlled(query, params! {}, &token, None)
            .unwrap();
        let outcome = db
            .session()
            .run_statement_controlled(query, params! {}, &token, None)
            .unwrap();

        match outcome {
            grax_core::StatementOutcome::Rows { columns, rows } => {
                assert_eq!(columns, baseline.columns);
                assert_eq!(
                    format!("{rows:?}"),
                    format!("{:?}", baseline.rows),
                    "run_statement_controlled's Rows outcome must match run_controlled's own result"
                );
            }
            other => panic!("expected StatementOutcome::Rows, got {other:?}"),
        }

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 2: a successful ordinary write through
    /// `Session::run_statement_controlled` returns `StatementOutcome::Write` with the same
    /// columns/rows shape a semantically-equivalent `Session::run_controlled` write returns, and
    /// durably commits exactly as `run_controlled` does -- proving the new method's `Write` arm reuses
    /// the existing auto-commit drive rather than a parallel, unproven one. Two distinct (but
    /// shape-identical) statements are used, mirroring `controlled_facade_read_success_matches_
    /// uncontrolled_and_logs_once`'s own established idiom, so the comparison never depends on the same
    /// row being created twice.
    #[test]
    fn run_statement_controlled_write_matches_run_controlled_and_returns_write_variant() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-write").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();

        let baseline = db
            .session()
            .run_controlled(
                "CREATE (:Person {name: 'RunStatementControlledBaseline'}) RETURN 1",
                params! {},
                &token,
                None,
            )
            .unwrap();
        let outcome = db
            .session()
            .run_statement_controlled(
                "CREATE (:Person {name: 'RunStatementControlledNew'}) RETURN 1",
                params! {},
                &token,
                None,
            )
            .unwrap();

        match outcome {
            grax_core::StatementOutcome::Write { columns, rows } => {
                assert_eq!(columns, baseline.columns);
                assert_eq!(
                    format!("{rows:?}"),
                    format!("{:?}", baseline.rows),
                    "run_statement_controlled's Write outcome must match run_controlled's own result"
                );
            }
            other => panic!("expected StatementOutcome::Write, got {other:?}"),
        }

        // Durability: the new method's own write actually persisted.
        let readback = db
            .session()
            .run(
                "MATCH (p:Person {name: 'RunStatementControlledNew'}) RETURN p.name",
                params! {},
            )
            .unwrap();
        assert_eq!(
            readback.rows.len(),
            1,
            "run_statement_controlled's write must have durably committed"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 2: a pre-fired cancellation token produces the exact same typed
    /// `Cancelled` classification through the new `run_statement_controlled` as it does through the
    /// existing `run_controlled`, for both a read and a write -- proving the new method genuinely
    /// routes through the same cancellation-aware helpers rather than a regressed, uncontrolled path.
    /// The cancelled write case also confirms no row was created (cancellation observed before the
    /// auto-commit drive ever opens its `WriteTxn`).
    #[test]
    fn run_statement_controlled_prefired_cancel_matches_run_controlled_for_read_and_write() {
        use grax::CancellationToken;
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-prefired-cancel").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let fired = CancellationToken::new();
        fired.cancel();

        let read_via_run_controlled =
            db.session()
                .run_controlled("MATCH (n:Person) RETURN n", params! {}, &fired, None);
        assert!(
            matches!(
                read_via_run_controlled,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "run_controlled read with a pre-fired token must return a typed Cancelled error, got \
             {read_via_run_controlled:?}"
        );
        let read_via_new = db.session().run_statement_controlled(
            "MATCH (n:Person) RETURN n",
            params! {},
            &fired,
            None,
        );
        assert!(
            matches!(
                read_via_new,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "run_statement_controlled read with a pre-fired token must return a typed Cancelled \
             error, got {read_via_new:?}"
        );

        // An auto-commit write's pre-fired check happens at write-gate acquisition
        // (`begin_write_controlled`), before any `WriteTxn` opens -- a different, earlier checkpoint
        // than the read/execution-level check above, so the classification is `Storage(Cancelled)`,
        // not `Exec(Traverse(Cancelled))`.
        let write_via_run_controlled = db.session().run_controlled(
            "CREATE (:Person {name: 'PrefiredCancelledWrite'})",
            params! {},
            &fired,
            None,
        );
        assert!(
            matches!(
                write_via_run_controlled,
                Err(grax::Error::Storage(grax_storage::StorageError::Cancelled))
            ),
            "run_controlled write with a pre-fired token must return a typed Cancelled error, got \
             {write_via_run_controlled:?}"
        );
        let write_via_new = db.session().run_statement_controlled(
            "CREATE (:Person {name: 'PrefiredCancelledWrite'})",
            params! {},
            &fired,
            None,
        );
        assert!(
            matches!(
                write_via_new,
                Err(grax::Error::Storage(grax_storage::StorageError::Cancelled))
            ),
            "run_statement_controlled write with a pre-fired token must return a typed Cancelled \
             error, got {write_via_new:?}"
        );

        let readback = db
            .session()
            .run(
                "MATCH (p:Person {name: 'PrefiredCancelledWrite'}) RETURN p",
                params! {},
            )
            .unwrap();
        assert_eq!(
            readback.rows.len(),
            0,
            "neither cancelled write attempt may have created a row"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 2 (the approved division's own explicit requirement: "a pre-fired *or
    /// in-flight* cancellation"): a genuine in-flight cancellation -- not a pre-fired token's trivial
    /// first check -- through the new `run_statement_controlled` produces the exact same typed
    /// `Cancelled` classification and resource-release behavior as the existing, already-proven
    /// `Session::run_controlled` (`controlled_facade_cancels_inflight_read_logs_once_and_releases_
    /// resources`, mirrored here for the new method). `Database` is `Clone`+`Send`, so the worker runs
    /// on a spawned thread while the main thread polls for the read snapshot to genuinely open before
    /// firing the token -- no sleep, no fixed delay.
    #[test]
    fn run_statement_controlled_cancels_inflight_read_and_matches_run_controlled() {
        use grax::{CancellationToken, MemoryOwner};
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-inflight-read").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop and join the background index scheduler before recording any baseline -- same rationale
        // as `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources`.
        db.begin_shutdown();
        db.join().unwrap();
        build_fanout_fixture(db);

        const QUERY: &str = "MATCH (a:Fanout16Node)-[:Fanout16Rel]->(b:Fanout16Node)\
             -[:Fanout16Rel]->(c:Fanout16Node)-[:Fanout16Rel]->(d:Fanout16Node) RETURN d.id";

        let read_txn_baseline = db.storage().open_read_txn_count();
        let query_baseline = db.governor().in_use_by(MemoryOwner::Query);
        let output_baseline = db.governor().in_use_by(MemoryOwner::OutputChannel);

        let token = CancellationToken::new();
        let token_for_worker = token.clone();
        let db_for_worker = (*db).clone();
        let handle = std::thread::spawn(move || {
            db_for_worker.session().run_statement_controlled(
                QUERY,
                params! {},
                &token_for_worker,
                None,
            )
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if db.storage().open_read_txn_count() == read_txn_baseline + 1 {
                break;
            }
            assert!(
                !handle.is_finished(),
                "the worker completed before its read snapshot was ever observed open; the fanout \
                 fixture may be too small to survive the scheduling gap"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for the controlled read's snapshot to open"
            );
            std::thread::yield_now();
        }
        token.cancel();

        let result = handle.join().expect("the worker thread must not panic");
        assert!(
            matches!(
                result,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "expected a typed Cancelled error through run_statement_controlled, got {result:?}"
        );

        assert_eq!(
            db.storage().open_read_txn_count(),
            read_txn_baseline,
            "the cancelled read's snapshot lease must be released"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            query_baseline,
            "the Query reservation must be released on cancellation"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::OutputChannel),
            output_baseline,
            "the OutputChannel reservation must be released on cancellation"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 2 (the approved division's own explicit requirement, write side): a
    /// genuine in-flight cancellation of an ordinary auto-commit write through the new
    /// `run_statement_controlled`, proving cancellation reaches the post-write-gate-acquisition
    /// execution drive (not merely the pre-dispatch gate-acquisition check the pre-fired test above
    /// already covers). No prior test exercised in-flight cancellation of `Session::run_controlled`'s
    /// own auto-commit write path either -- this test's own polling condition
    /// (`governor().in_use_by(MemoryOwner::Query) > baseline`) mirrors
    /// `write_txn_run_controlled_inflight_cancel_poisons_and_rollback_recovers`'s established technique
    /// for the explicit-transaction write case, adapted here since there is no explicit `WriteTxn`
    /// variable to hold -- the auto-commit drive opens and runs its own `WriteTxn` entirely inside the
    /// spawned worker thread.
    #[test]
    fn run_statement_controlled_cancels_inflight_write_and_matches_run_controlled() {
        use grax::{CancellationToken, MemoryOwner};
        use grax_query::ExecError;
        use grax_traverse::TraverseError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-inflight-write").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        build_fanout_fixture(db);

        const QUERY: &str = "MATCH (a:Fanout16Node)-[:Fanout16Rel]->(b:Fanout16Node)\
             -[:Fanout16Rel]->(c:Fanout16Node)-[:Fanout16Rel]->(d:Fanout16Node) SET d.touched = true";

        // Baseline leg: the EXISTING `run_controlled`, in-flight-cancelled the same way. No prior test
        // exercises this exact combination -- only `WriteTxn::run_controlled`'s own in-flight case, and
        // `Session::run_controlled`'s own PRE-fired write case, existed before this story -- so this
        // leg establishes the baseline this test's own name promises, rather than asserting a
        // classification no test has actually observed run_controlled produce.
        let query_baseline = db.governor().in_use_by(MemoryOwner::Query);
        let token = CancellationToken::new();
        let token_for_worker = token.clone();
        let db_for_worker = (*db).clone();
        let handle = std::thread::spawn(move || {
            db_for_worker
                .session()
                .run_controlled(QUERY, params! {}, &token_for_worker, None)
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if db.governor().in_use_by(MemoryOwner::Query) > query_baseline {
                break;
            }
            assert!(
                !handle.is_finished(),
                "the run_controlled baseline worker completed before its Query reservation was ever \
                 observed open; the fanout fixture may be too small to survive the scheduling gap"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for the in-flight run_controlled write's Query reservation to \
                 appear"
            );
            std::thread::yield_now();
        }
        token.cancel();
        let baseline_result = handle.join().expect("the worker thread must not panic");
        assert!(
            matches!(
                baseline_result,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "expected a typed Cancelled error through run_controlled, got {baseline_result:?}"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            query_baseline,
            "the run_controlled leg's Query reservation must be released on cancellation"
        );

        // New-method leg: the identical scenario through `run_statement_controlled`.
        let query_baseline = db.governor().in_use_by(MemoryOwner::Query);
        let token = CancellationToken::new();
        let token_for_worker = token.clone();
        let db_for_worker = (*db).clone();
        let handle = std::thread::spawn(move || {
            db_for_worker.session().run_statement_controlled(
                QUERY,
                params! {},
                &token_for_worker,
                None,
            )
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if db.governor().in_use_by(MemoryOwner::Query) > query_baseline {
                break;
            }
            assert!(
                !handle.is_finished(),
                "the worker completed before its Query reservation was ever observed open; the \
                 fanout fixture may be too small to survive the scheduling gap"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for the in-flight write's Query reservation to appear"
            );
            std::thread::yield_now();
        }
        token.cancel();

        let result = handle.join().expect("the worker thread must not panic");
        assert!(
            matches!(
                result,
                Err(grax::Error::Exec(ExecError::Traverse(
                    TraverseError::Cancelled
                )))
            ),
            "expected a typed Cancelled error through run_statement_controlled, got {result:?}"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            query_baseline,
            "the run_statement_controlled leg's Query reservation must be released on cancellation"
        );

        let readback = db
            .session()
            .run(
                "MATCH (n:Fanout16Node) WHERE n.touched = true RETURN n",
                params! {},
            )
            .unwrap();
        assert_eq!(
            readback.rows.len(),
            0,
            "neither in-flight-cancelled write attempt may have persisted anything"
        );

        owned.close().unwrap();
    }

    /// Superseded by Phase 6 Slice 6a Story 2: `run_statement_controlled` no longer rejects
    /// EXPLAIN/PROFILE — that is the whole point of Story 2's own facade addition. The row-only
    /// `run_controlled` still rejects it, permanently, by design; `run_statement_controlled` now
    /// returns `Ok(StatementOutcome::Plan)` for the exact same source text, and the statement never
    /// mutates (the wrapped statement here is a read, so this also exercises AC1's "leaves durable
    /// state unchanged" half without needing a write).
    #[test]
    fn run_statement_controlled_now_accepts_explain_while_run_controlled_still_rejects_it() {
        use grax::CancellationToken;
        use grax_core::StatementOutcome;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-explain").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();
        let query = "EXPLAIN MATCH (n:Person) RETURN n";

        let via_run_controlled = db.session().run_controlled(query, params! {}, &token, None);
        let via_statement_controlled =
            db.session()
                .run_statement_controlled(query, params! {}, &token, None);

        assert!(
            matches!(via_run_controlled, Err(grax::Error::Unsupported(_))),
            "expected run_controlled to still reject EXPLAIN, got {via_run_controlled:?}"
        );
        let plan = match via_statement_controlled {
            Ok(StatementOutcome::Plan { plan }) => plan,
            other => panic!(
                "expected run_statement_controlled to accept EXPLAIN and return \
                              StatementOutcome::Plan, got {other:?}"
            ),
        };
        assert!(
            plan.segments.iter().all(unprofiled),
            "EXPLAIN must never carry a profile block: {plan:?}"
        );

        owned.close().unwrap();
    }

    /// Every node in `node` and its descendants carries `profile: None` (EXPLAIN, not PROFILE).
    fn unprofiled(node: &grax_core::PublicPlanNode) -> bool {
        node.profile.is_none() && node.children.iter().all(unprofiled)
    }

    /// Every node in `node` and its descendants carries `profile: Some(..)` (PROFILE, not EXPLAIN).
    fn all_profiled(node: &grax_core::PublicPlanNode) -> bool {
        node.profile.is_some() && node.children.iter().all(all_profiled)
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2 (AC1's write/DDL halves): `EXPLAIN` over an ordinary
    /// graph write and over index DDL both return a plan forest and mutate nothing durable.
    #[test]
    fn run_statement_controlled_explain_over_write_and_ddl_never_mutates() {
        use grax::CancellationToken;
        use grax_core::StatementOutcome;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-explain-write-ddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        seed(db);

        let token = CancellationToken::new();

        let write_plan = db
            .session()
            .run_statement_controlled(
                "EXPLAIN CREATE (:Person {name: 'Marion'})",
                params! {},
                &token,
                None,
            )
            .unwrap();
        assert!(
            matches!(write_plan, StatementOutcome::Plan { .. }),
            "expected StatementOutcome::Plan, got {write_plan:?}"
        );
        let after_write = db
            .session()
            .run("MATCH (p:Person {name: 'Marion'}) RETURN p", params! {})
            .unwrap();
        assert_eq!(
            after_write.rows.len(),
            0,
            "EXPLAIN CREATE must never create the node"
        );

        let ddl_plan = db
            .session()
            .run_statement_controlled(
                "EXPLAIN CREATE INDEX ON :Person(name)",
                params! {},
                &token,
                None,
            )
            .unwrap();
        assert!(
            matches!(ddl_plan, StatementOutcome::Plan { .. }),
            "expected StatementOutcome::Plan, got {ddl_plan:?}"
        );
        assert!(
            db.indexes().unwrap().value().is_empty(),
            "EXPLAIN CREATE INDEX must never register an index or job"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2 (AC2): `PROFILE` over a read returns a fully profiled
    /// tree with real rows/work, and `PROFILE` over an ordinary graph write commits durably.
    #[test]
    fn run_statement_controlled_profile_over_read_and_write() {
        use grax::CancellationToken;
        use grax_core::StatementOutcome;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-profile-read-write")
                .unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();

        let read_plan = match db
            .session()
            .run_statement_controlled(
                "PROFILE MATCH (n:Person) RETURN n",
                params! {},
                &token,
                None,
            )
            .unwrap()
        {
            StatementOutcome::Plan { plan } => plan,
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        };
        assert!(
            read_plan.segments.iter().all(all_profiled),
            "every node must be profiled: {read_plan:?}"
        );
        fn any_nonzero(node: &grax_core::PublicPlanNode) -> bool {
            let counters_nonzero = node
                .profile
                .as_ref()
                .is_some_and(|p| p.rows > 0 || p.work > 0);
            counters_nonzero || node.children.iter().any(any_nonzero)
        }
        assert!(
            read_plan.segments.iter().any(any_nonzero),
            "a non-empty scan must leave at least one real, non-zero rows/work counter: \
             {read_plan:?}"
        );

        let write_plan = match db
            .session()
            .run_statement_controlled(
                "PROFILE CREATE (:Person {name: 'Marion'})",
                params! {},
                &token,
                None,
            )
            .unwrap()
        {
            StatementOutcome::Plan { plan } => plan,
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        };
        assert!(
            write_plan.segments.iter().all(all_profiled),
            "every node in the profiled write's tree must be profiled: {write_plan:?}"
        );
        let after_write = db
            .session()
            .run("MATCH (p:Person {name: 'Marion'}) RETURN p", params! {})
            .unwrap();
        assert_eq!(
            after_write.rows.len(),
            1,
            "the profiled write must have committed durably"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2: a `PROFILE`-wrapped write that fails mid-drive (the
    /// second node's property expression evaluates to a node, `NotAPropertyValue`, only after the
    /// first node already landed in the uncommitted transaction — the exact genuine-partial-write
    /// recipe `phase4_write.rs`'s own
    /// `execute_write_and_commit_rolls_back_a_partial_nonpoisoning_failure` test proves) exercises
    /// the facade's `ProfileOutcome::Partial` branch: `Error::ProfileFailed` carries a real,
    /// non-empty partial plan, and the whole statement rolls back — not just the failing half.
    #[test]
    fn run_statement_controlled_profile_write_partial_failure_carries_a_real_partial_plan() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-profile-partial").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();
        let result = db.session().run_statement_controlled(
            "PROFILE MATCH (a:Person) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})",
            params! {},
            &token,
            None,
        );
        let err = result.expect_err("expected the profiled write to fail");
        assert_eq!(
            err.code(),
            grax_core::ErrorCode::TypeError,
            "NotAPropertyValue classifies as TypeError, through the public Error::code() method \
             a caller actually calls, not just the wrapped StatementFailure's own field"
        );
        let failure = match err {
            grax::Error::ProfileFailed(failure) => failure,
            other => panic!("expected Error::ProfileFailed(_), got {other:?}"),
        };
        let partial = failure.partial_plan.as_ref().expect(
            "a mid-drive execution failure after successful compilation must carry a partial plan",
        );
        assert!(
            !partial.segments.is_empty(),
            "the partial plan must not be an empty tree: {partial:?}"
        );
        assert!(
            partial.segments.iter().any(all_profiled),
            "a real, driven partial profile must contain at least one profiled node: {partial:?}"
        );

        let ghosts = db
            .session()
            .run("MATCH (g:Ghost) RETURN g", params! {})
            .unwrap();
        assert_eq!(
            ghosts.rows.len(),
            0,
            "a mid-drive PROFILE-write failure must roll back the whole statement, including \
             the node that landed before the failure"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2: a `PROFILE` statement that never compiles at all (an
    /// unbound `$parameter` — `compile_query`'s own `UnknownParameter` check, reached during the
    /// very first throwaway sizing pass, before any operator tree exists) exercises the facade's
    /// `ProfileOutcome::Failed` branch, distinct from `Partial`: no plan was ever collected, not
    /// merely an empty one.
    #[test]
    fn run_statement_controlled_profile_compile_failure_carries_no_plan_at_all() {
        use grax::CancellationToken;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-profile-failed").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();
        let result = db.session().run_statement_controlled(
            "PROFILE RETURN $missing",
            params! {},
            &token,
            None,
        );
        let err = result.expect_err("expected the compile-time failure to surface as Err");
        assert_eq!(
            err.code(),
            grax_core::ErrorCode::UnknownParameter,
            "through the public Error::code() method, not just the wrapped StatementFailure's \
             own field"
        );
        let failure = match err {
            grax::Error::ProfileFailed(failure) => failure,
            other => panic!("expected Error::ProfileFailed(_), got {other:?}"),
        };
        assert!(
            failure.partial_plan.is_none(),
            "a Failed outcome never reached a compiled tree, so it must carry no plan at all: \
             {failure:?}"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2 (AC6's idle half): `PROFILE`-wrapped index DDL returns
    /// `Error::ProfileFailed` with `ErrorCode::UnsupportedStatement`, no partial plan, and no job
    /// registered — the `profile_on_ddl_is_failed` path, distinct from the row-only methods' fixed
    /// message.
    #[test]
    fn run_statement_controlled_profile_wrapped_ddl_is_permanently_rejected() {
        use grax::CancellationToken;
        use grax_core::ErrorCode;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-profile-ddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();
        let result = db.session().run_statement_controlled(
            "PROFILE CREATE INDEX ON :Person(name)",
            params! {},
            &token,
            None,
        );
        let err = result.expect_err("expected the PROFILE-wrapped DDL to be rejected");
        assert_eq!(
            err.code(),
            ErrorCode::UnsupportedStatement,
            "through the public Error::code() method, not just the wrapped StatementFailure's \
             own field"
        );
        let failure = match err {
            grax::Error::ProfileFailed(failure) => failure,
            other => panic!("expected Error::ProfileFailed(_), got {other:?}"),
        };
        assert!(
            failure.partial_plan.is_none(),
            "a DDL rejection never carries a partial plan"
        );
        assert!(
            db.indexes().unwrap().value().is_empty(),
            "PROFILE-wrapped DDL must never register an index or job"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2 (Halloween-safe pre-commit cancellation for the new
    /// controlled profile path): a token cancelled before dispatch prevents a `PROFILE`-wrapped
    /// write from ever committing.
    #[test]
    fn run_statement_controlled_profile_write_prefired_cancel_never_commits() {
        use grax::CancellationToken;
        use grax_storage::StorageError;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-profile-cancel").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let token = CancellationToken::new();
        token.cancel();
        let outcome = db.session().run_statement_controlled(
            "PROFILE CREATE (:Person {name: 'Marion'})",
            params! {},
            &token,
            None,
        );
        // Exactly `Error::Storage(StorageError::Cancelled)`, not `Error::ProfileFailed`: the
        // `Write` + `Profile` arm opens the write gate (`begin_write_controlled`) before any
        // bind/plan/execute work, matching every other controlled-write entry point's own
        // acquire-before-prepare ordering, and the gate's own eager pre-acquisition check rejects
        // a pre-cancelled token synchronously — `execute_profile_and_commit_controlled` is never
        // even reached for this case.
        assert!(
            matches!(outcome, Err(grax::Error::Storage(StorageError::Cancelled))),
            "expected Err(Error::Storage(StorageError::Cancelled)), got {outcome:?}"
        );
        let after = db
            .session()
            .run("MATCH (p:Person {name: 'Marion'}) RETURN p", params! {})
            .unwrap();
        assert_eq!(
            after.rows.len(),
            0,
            "a pre-cancelled profiled write must never commit"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 6a, Pass P1, Story 2: every other row-only/stream/`WriteTxn` entry point is
    /// provably untouched by this pass — none of them gained EXPLAIN/PROFILE capability.
    #[test]
    fn every_other_entry_point_still_rejects_explain_profile() {
        use grax::CancellationToken;

        /// `result` is `Err(grax::Error::Unsupported(_))` whose `Display` text contains `needle`.
        /// Takes `T` generically (not bounded by `Debug`: `grax::ResultSet`, one real caller's `T`,
        /// does not derive it) — an `Ok` result is reported without formatting its payload.
        fn assert_rejected_mentioning<T>(result: Result<T, grax::Error>, needle: &str) {
            match result {
                Err(grax::Error::Unsupported(msg)) => assert!(
                    msg.contains(needle),
                    "expected the rejection message to mention {needle:?}, got {msg:?}"
                ),
                Err(other) => panic!("expected Err(Error::Unsupported(_)), got Err({other:?})"),
                Ok(_) => panic!("expected Err(Error::Unsupported(_)), got Ok(_)"),
            }
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-others-still-reject")
                .unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = CancellationToken::new();

        assert_rejected_mentioning(
            db.session().run("EXPLAIN MATCH (n) RETURN n", params! {}),
            "run_statement_controlled",
        );
        assert_rejected_mentioning(
            db.session()
                .run_controlled("PROFILE MATCH (n) RETURN n", params! {}, &token, None),
            "run_statement_controlled",
        );
        assert_rejected_mentioning(
            db.session()
                .stream("PROFILE MATCH (n) RETURN n", params! {}),
            "run_statement_controlled",
        );

        let read_txn = db.begin_read().unwrap();
        assert_rejected_mentioning(
            read_txn.run("PROFILE MATCH (n) RETURN n", params! {}),
            "run_statement_controlled",
        );
        let read_txn_for_stream = db.begin_read().unwrap();
        assert_rejected_mentioning(
            read_txn_for_stream.stream("EXPLAIN MATCH (n) RETURN n", params! {}),
            "run_statement_controlled",
        );

        // Phase 6 Slice 6a, Pass P4, Story 7: `WriteTxn::run`/`run_controlled` themselves stay
        // row-only forever, exactly like `Session::run`/`run_controlled` -- but `WriteTxn` now has
        // a real outcome-capable alternative (`run_statement_controlled`), so the rejection message
        // now names it, mirroring every other entry point's own assertion above (Pass P1's own
        // negative assertion here, "the message must not claim one exists yet," described a
        // temporary pre-Pass-P4 gap that no longer exists).
        let mut write_txn = db.begin_write().unwrap();
        assert_rejected_mentioning(
            write_txn.run("EXPLAIN MATCH (n) RETURN n", params! {}),
            "run_statement_controlled",
        );
        assert_rejected_mentioning(
            write_txn.run_controlled("EXPLAIN MATCH (n) RETURN n", params! {}, &token, None),
            "run_statement_controlled",
        );
        write_txn.rollback();

        drop(read_txn);
        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 3: a real `CREATE INDEX` through `run_statement_controlled` dispatches
    /// and executes for real (no longer falling through the read pipeline's rejection Story 2's
    /// temporary arm produced), returning `StatementOutcome::Ddl` with a durable job the facade's own
    /// `index_job()` lookup confirms exists, `state == Building` (the scheduler is stopped immediately
    /// after `Database::create` so this is deterministic, mirroring the Slice 4a/4b admin-read test
    /// precedent), and exactly one `"ok"` query-log event. A subsequent `DROP INDEX` through the same
    /// method returns its own `StatementOutcome::Ddl` with `state == Dropping` and a job id distinct
    /// from the `CREATE`'s own job id, plus its own `"ok"` query-log event.
    #[test]
    fn run_statement_controlled_ddl_create_index_dispatches_and_executes_for_real() {
        use grax::CancellationToken;
        use grax_core::{IndexJobState, StatementOutcome};

        let events = correlation_capture::install();
        const MARKER: &str = "S3DdlCreateDropMarker";

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-ddl-create-drop").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let token = CancellationToken::new();

        let created = db
            .session()
            .run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            )
            .unwrap();
        let (create_job_id, create_index_id, create_generation) = match created {
            StatementOutcome::Ddl {
                job_id,
                index_id,
                generation,
                state,
            } => {
                assert_eq!(state, IndexJobState::Building);
                (job_id, index_id, generation)
            }
            other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
        };

        let create_job_view = db.index_job(create_job_id).unwrap();
        let view = create_job_view
            .value()
            .as_ref()
            .expect("the CREATE INDEX job must be durable");
        assert_eq!(view.index_id, create_index_id);
        assert_eq!(view.generation, create_generation);
        assert_eq!(view.state, IndexJobState::Building);

        let snap = events.lock().unwrap().clone();
        let matching_create: Vec<_> = snap
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains(MARKER))
            })
            .collect();
        assert_eq!(
            matching_create.len(),
            1,
            "expected exactly one query-log event after CREATE, got {matching_create:?}"
        );
        assert_eq!(
            matching_create[0].get("status").map(String::as_str),
            Some("ok")
        );

        let dropped = db
            .session()
            .run_statement_controlled(
                &format!("DROP INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            )
            .unwrap();
        let drop_job_id = match dropped {
            StatementOutcome::Ddl { job_id, state, .. } => {
                assert_eq!(state, IndexJobState::Dropping);
                job_id
            }
            other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
        };
        assert_ne!(
            drop_job_id, create_job_id,
            "CREATE and DROP must register distinct durable job identities"
        );

        let drop_job_view = db.index_job(drop_job_id).unwrap();
        assert_eq!(
            drop_job_view.value().as_ref().unwrap().state,
            IndexJobState::Dropping
        );

        let snap = events.lock().unwrap().clone();
        let matching_both: Vec<_> = snap
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains(MARKER))
            })
            .collect();
        assert_eq!(
            matching_both.len(),
            2,
            "expected exactly two total query-log events (CREATE + DROP) for this marker, got {matching_both:?}"
        );
        assert!(matching_both
            .iter()
            .all(|e| e.get("status").map(String::as_str) == Some("ok")));

        drop(create_job_view);
        drop(drop_job_view);
        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 3: a pre-fired cancellation token is caught genuinely BEFORE
    /// `dispatch_parsed_statement` is ever called for a DDL statement -- not merely inferred from the
    /// absence of durable state (a real dispatch attempt that opened and released a transient snapshot
    /// would leave none either). The database is created with `max_open_read_txns: 1` and one read
    /// snapshot is held open, saturating admission: a genuine dispatch attempt would fail differently
    /// (`StorageError::Busy`, via `dispatch_parsed_statement`'s own admission-checked `db.snapshot_read()`),
    /// so observing the precheck's own `Cancelled` classification instead of `Busy` proves dispatch was
    /// never attempted. No durable job and no query-log event either way.
    #[test]
    fn run_statement_controlled_ddl_prefired_cancel_never_dispatches() {
        use grax::{CancellationToken, WriteLimits};

        let events = correlation_capture::install();
        const MARKER: &str = "S3DdlPrefiredCancelMarker";

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-ddl-prefired-cancel")
                .unwrap(),
        );
        let limits = WriteLimits {
            max_open_read_txns: 1,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        // Saturate the one available read-admission slot. If the precheck were skipped or moved after
        // dispatch, `dispatch_parsed_statement`'s own `db.snapshot_read()` would fail with `Busy` instead.
        let held = db.storage().begin_read().unwrap();

        let token = CancellationToken::new();
        token.cancel();

        let result = db.session().run_statement_controlled(
            &format!("CREATE INDEX ON :{MARKER}(email)"),
            params! {},
            &token,
            None,
        );
        assert!(
            matches!(
                result,
                Err(grax::Error::Storage(grax_storage::StorageError::Cancelled))
            ),
            "expected Error::Storage(StorageError::Cancelled) (not Busy -- Busy would mean dispatch was \
             actually attempted against the saturated admission cap), got {result:?}"
        );
        drop(held);

        assert!(db.indexes().unwrap().value().is_empty());
        assert!(db.index_job(0).unwrap().value().is_none());

        let snap = events.lock().unwrap().clone();
        assert!(
            snap.iter().all(|e| !e
                .get("normalized_statement")
                .is_some_and(|s| s.contains(MARKER))),
            "a pre-fired cancellation must never reach dispatch, so no query-log event should exist"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 3: an already-expired deadline is caught before dispatch for a DDL
    /// statement, proven by the same saturated-read-admission technique as the cancellation test above
    /// (a real dispatch attempt would fail with `Busy` instead), classified as
    /// `Error::Storage(StorageError::DeadlineExceeded)`, with no durable job and no query-log event. A
    /// second leg fires BOTH a cancellation and an expired deadline together and confirms cancellation
    /// takes precedence (`Cancelled`, not `DeadlineExceeded`), matching
    /// `WriteTxn::commit`/`commit_with_entry`'s own documented cancel-before-deadline precedence.
    #[test]
    fn run_statement_controlled_ddl_expired_deadline_never_dispatches() {
        use grax::{CancellationToken, Deadline, WriteLimits};
        use std::time::Duration;

        let events = correlation_capture::install();
        const MARKER: &str = "S3DdlExpiredDeadlineMarker";
        const MARKER_BOTH: &str = "S3DdlCancelPrecedesDeadlineMarker";

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-ddl-expired-deadline")
                .unwrap(),
        );
        let limits = WriteLimits {
            max_open_read_txns: 1,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        // --- Leg 1: an already-expired deadline only, with a live (unfired) cancellation token. ---
        {
            let held = db.storage().begin_read().unwrap();
            let token = CancellationToken::new();
            let deadline = Deadline::after(Duration::ZERO); // already expired at the first control check

            let result = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                Some(deadline),
            );
            assert!(
                matches!(
                    result,
                    Err(grax::Error::Storage(
                        grax_storage::StorageError::DeadlineExceeded
                    ))
                ),
                "expected Error::Storage(StorageError::DeadlineExceeded) (not Busy -- Busy would mean \
                 dispatch was actually attempted against the saturated admission cap), got {result:?}"
            );
            drop(held);
        }
        assert!(db.indexes().unwrap().value().is_empty());
        assert!(db.index_job(0).unwrap().value().is_none());
        let snap = events.lock().unwrap().clone();
        assert!(
            snap.iter().all(|e| !e
                .get("normalized_statement")
                .is_some_and(|s| s.contains(MARKER))),
            "an expired deadline must never reach dispatch, so no query-log event should exist"
        );

        // --- Leg 2: BOTH a fired cancellation and an expired deadline -- cancellation must win. ---
        {
            let held = db.storage().begin_read().unwrap();
            let token = CancellationToken::new();
            token.cancel();
            let deadline = Deadline::after(Duration::ZERO);

            let result = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER_BOTH}(email)"),
                params! {},
                &token,
                Some(deadline),
            );
            assert!(
                matches!(
                    result,
                    Err(grax::Error::Storage(grax_storage::StorageError::Cancelled))
                ),
                "cancellation must take precedence over an expired deadline when both are true, got \
                 {result:?}"
            );
            drop(held);
        }
        assert!(db.indexes().unwrap().value().is_empty());
        assert!(db.index_job(0).unwrap().value().is_none());
        let snap = events.lock().unwrap().clone();
        assert!(
            snap.iter().all(|e| !e
                .get("normalized_statement")
                .is_some_and(|s| s.contains(MARKER_BOTH))),
            "a pre-fired cancellation (even alongside an expired deadline) must never reach dispatch"
        );

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 3: a real DDL execution failure (`DROP INDEX` naming a never-created
    /// index) maps to the new `Error::DdlFailed`, carrying exactly the `ErrorCode` the failure was
    /// already classified to (`IndexNotFound`) with no remapping, and creates no durable job.
    #[test]
    fn run_statement_controlled_ddl_execution_failure_maps_to_ddl_failed_error() {
        use grax::CancellationToken;

        const MARKER: &str = "S3DdlNeverCreatedMarker";

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("run-statement-controlled-ddl-execution-failure")
                .unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let token = CancellationToken::new();
        let result = db.session().run_statement_controlled(
            &format!("DROP INDEX ON :{MARKER}(neverCreatedProp)"),
            params! {},
            &token,
            None,
        );

        let err = result.expect_err("dropping a never-created index must fail");
        assert!(
            matches!(err, grax::Error::DdlFailed(grax::ErrorCode::IndexNotFound)),
            "expected Error::DdlFailed(ErrorCode::IndexNotFound), got {err:?}"
        );
        assert_eq!(err.code(), grax::ErrorCode::IndexNotFound);
        assert!(db.indexes().unwrap().value().is_empty());
        assert!(db.index_job(0).unwrap().value().is_none());

        owned.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 4 (AC4, pre-dispatch/pre-commit portion): four matrix legs Story 3's own
    /// tests do not already cover -- a duplicate `CREATE INDEX`, a plain (non-cancelled, non-expired)
    /// read-admission `Busy` failure, a write-cost-capped `WriteTooLarge` failure, and a genuine backend
    /// I/O failure during the `WriteTxn`'s own durable commit -- each proving the same contract: `Err`,
    /// never `StatementOutcome::Ddl`, and no new durable job/catalog row. (The pre-dispatch-cancellation,
    /// expired-deadline/precedence, and missing-`DROP INDEX` legs of this same AC are already proven by
    /// `run_statement_controlled_ddl_prefired_cancel_never_dispatches`,
    /// `run_statement_controlled_ddl_expired_deadline_never_dispatches`, and
    /// `run_statement_controlled_ddl_execution_failure_maps_to_ddl_failed_error` above -- not duplicated
    /// here.)
    #[test]
    fn ddl_pre_commit_failure_matrix_exposes_no_outcome_or_job() {
        use grax::{CancellationToken, WriteLimits};
        use grax_core::StatementOutcome;

        // --- Leg 1: a duplicate CREATE INDEX must fail with IndexAlreadyExists and register no second
        // job -- `apply_create_index`'s own index-definition check runs before any job/catalog table
        // write is ever attempted, so nothing is even rolled back; nothing was ever written. ---
        {
            const MARKER: &str = "S4DdlDuplicateCreateMarker";
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("ddl-matrix-duplicate-create").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            db.begin_shutdown();
            db.join().unwrap();
            let token = CancellationToken::new();

            let first = db
                .session()
                .run_statement_controlled(
                    &format!("CREATE INDEX ON :{MARKER}(email)"),
                    params! {},
                    &token,
                    None,
                )
                .unwrap();
            let first_job_id = match first {
                StatementOutcome::Ddl { job_id, .. } => job_id,
                other => panic!("expected StatementOutcome::Ddl, got {other:?}"),
            };
            assert_eq!(db.indexes().unwrap().value().len(), 1);

            let dup = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            );
            let err = dup.expect_err("a duplicate CREATE INDEX must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::DdlFailed(grax::ErrorCode::IndexAlreadyExists)
                ),
                "expected Error::DdlFailed(ErrorCode::IndexAlreadyExists), got {err:?}"
            );
            assert_eq!(
                db.indexes().unwrap().value().len(),
                1,
                "a duplicate CREATE must not add a second catalog row"
            );
            assert!(
                db.index_job(first_job_id + 1).unwrap().value().is_none(),
                "a duplicate CREATE must not allocate a second job id"
            );

            owned.close().unwrap();
        }

        // --- Leg 2: a plain (unfired token, no deadline) call against a saturated read-admission cap
        // must fail with a genuine dispatch-level `Busy`, proving dispatch really runs and really fails
        // pre-commit when nothing intercepts it beforehand -- unlike Story 3's own two saturation tests,
        // which always pre-fire cancellation/deadline so dispatch is never actually reached. ---
        {
            const MARKER: &str = "S4DdlBusyMarker";
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("ddl-matrix-busy").unwrap(),
            );
            let limits = WriteLimits {
                max_open_read_txns: 1,
                ..WriteLimits::default()
            };
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create_with_limits(path, limits)
            })
            .unwrap();
            let db = owned.handle();
            db.begin_shutdown();
            db.join().unwrap();
            let held = db.storage().begin_read().unwrap();
            let token = CancellationToken::new();

            let result = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            );
            assert!(
                matches!(
                    result,
                    Err(grax::Error::Storage(
                        grax_storage::StorageError::Busy { .. }
                    ))
                ),
                "expected Error::Storage(StorageError::Busy), got {result:?}"
            );
            drop(held);
            assert!(db.indexes().unwrap().value().is_empty());
            assert!(db.index_job(0).unwrap().value().is_none());

            owned.close().unwrap();
        }

        // --- Leg 3: a write-cost cap of zero must fail CREATE INDEX with WriteTooLarge AFTER
        // `apply_create_index` has staged the index/job/catalog rows, but before its WriteTxn ever
        // commits. The label/prop are pre-interned by an ordinary write under normal limits, and the
        // handle is reopened under the zero cap -- otherwise `intern_label`'s own nonzero interning cost
        // would be rejected first, before `apply_create_index` ever runs, proving a different (weaker)
        // claim than intended. ---
        {
            const MARKER: &str = "S4DdlWriteTooLargeMarker";
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("ddl-matrix-write-too-large").unwrap(),
            );
            let seed_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let seed_db = seed_owned.handle();
            seed_db
                .session()
                .run(&format!("CREATE (:{MARKER} {{email: 1}})"), params! {})
                .unwrap();
            drop(seed_owned);

            let limits = WriteLimits {
                max_write_mutations: 0,
                ..WriteLimits::default()
            };
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::open_with_limits(path, limits)
            })
            .unwrap();
            let db = owned.handle();
            db.begin_shutdown();
            db.join().unwrap();
            let token = CancellationToken::new();

            let result = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            );
            assert!(
                matches!(
                    result,
                    Err(grax::Error::DdlFailed(grax::ErrorCode::WriteTooLarge))
                ),
                "expected Error::DdlFailed(ErrorCode::WriteTooLarge), got {result:?}"
            );
            assert!(db.indexes().unwrap().value().is_empty());
            assert!(db.index_job(0).unwrap().value().is_none());

            owned.close().unwrap();
        }

        // --- Leg 4: a genuine backend I/O failure during the WriteTxn's own durable commit -- proving a
        // real commit-time failure (not merely a pre-commit resource/domain rejection) still exposes no
        // outcome and no durable job/catalog row. Durable state is confirmed on a freshly reopened
        // (non-backend-injected) handle, whether or not the engine leaves the faulted one usable. ---
        {
            const MARKER: &str = "S4DdlCommitFailureMarker";
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("ddl-matrix-commit-failure").unwrap(),
            );
            let plan = grax_storage::FaultPlan::new();
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                let storage =
                    grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
                        .unwrap();
                grax::Database::from_storage_for_test(storage)
            })
            .unwrap();
            let db = owned.handle();
            db.begin_shutdown();
            db.join().unwrap();
            let token = CancellationToken::new();

            // Arm across exactly the DDL call so the deterministic failure lands during that commit.
            // No explicit disarm is needed: the plan is one-shot and clears itself the moment it
            // fires.
            plan.arm_next_commit_failure();
            let result = db.session().run_statement_controlled(
                &format!("CREATE INDEX ON :{MARKER}(email)"),
                params! {},
                &token,
                None,
            );
            assert!(
                matches!(
                    result,
                    Err(grax::Error::DdlFailed(grax::ErrorCode::IoError))
                ),
                "expected Error::DdlFailed(ErrorCode::IoError), got {result:?}"
            );

            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened = reopened_owned.handle();
            reopened.begin_shutdown();
            reopened.join().unwrap();
            assert!(reopened.indexes().unwrap().value().is_empty());
            assert!(reopened.index_job(0).unwrap().value().is_none());

            reopened_owned.close().unwrap();
        }
    }

    /// An engine-shaped status injected at the commit of a facade write reaches the public error as
    /// the stable classified outcome: the right code and public message, none of the engine's text,
    /// and the commit sequence and rows unchanged. After a failure of one request the next write
    /// commits; after one that says the store can no longer write, it is refused until reopen.
    #[test]
    fn an_injected_commit_status_reaches_the_public_error_as_a_stable_outcome() {
        use grax_query::ExecError;
        use grax_storage::{FaultStatusKind, StorageError};

        const SECRET: &str = "FacadeEngineSecret4c1f";
        const CORRUPTION: &str = "The database contains invalid or corrupted data.";
        const BUSY: &str = "The database is busy; try again later.";
        const IO: &str = "The storage operation failed.";

        type Shape = fn(&StorageError) -> bool;
        let cases: [(FaultStatusKind, String, Shape, grax::ErrorCode, &str); 4] = [
            (
                FaultStatusKind::Corruption,
                format!("Corruption: {SECRET}"),
                |e| matches!(e, StorageError::Corrupt(t) if t == "engine-reported corruption at commit"),
                grax::ErrorCode::Corruption,
                CORRUPTION,
            ),
            (
                FaultStatusKind::Busy,
                format!("Resource busy: {SECRET}"),
                |e| matches!(e, StorageError::Busy { reason } if reason == "write conflict at commit"),
                grax::ErrorCode::Busy,
                BUSY,
            ),
            (
                FaultStatusKind::Io,
                format!("IO error: No space left on device: {SECRET}"),
                |e| matches!(e, StorageError::NoSpace),
                grax::ErrorCode::IoError,
                IO,
            ),
            (
                FaultStatusKind::Incomplete,
                format!("Result incomplete: IO error: No space left on device: {SECRET}"),
                |e| matches!(e, StorageError::WriteStopped),
                grax::ErrorCode::IoError,
                IO,
            ),
        ];

        let faulted = || {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("facade-injected-status").unwrap(),
            );
            let plan = grax_storage::FaultPlan::new();
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                let storage =
                    grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
                        .unwrap();
                grax::Database::from_storage_for_test(storage)
            })
            .unwrap();
            owned.handle().begin_shutdown();
            owned.handle().join().unwrap();
            (authority, plan, owned)
        };
        let reopen = |authority: &TemporaryCleanupAuthority| {
            let owned =
                OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap();
            owned.handle().begin_shutdown();
            owned.handle().join().unwrap();
            owned
        };

        for (n, (kind, message, shape, code, public)) in cases.into_iter().enumerate() {
            let (authority, plan, owned) = faulted();
            let db = owned.handle();
            let sequence = db.storage().commit_seq().unwrap();
            let nodes = db.storage().node_count().unwrap();
            plan.arm_next_commit_failure_with_status(kind, message);
            let error = db
                .session()
                .run(&format!("CREATE (:FaultCase{n} {{n: {n}}})"), params! {})
                .expect_err("the armed status fails the write");
            assert!(
                matches!(&error, grax::Error::Exec(ExecError::Storage(e)) if shape(e)),
                "case {n}: {error:?}"
            );
            assert_eq!(error.code(), code, "case {n}");
            assert_eq!(error.code().public_message(), public, "case {n}");
            assert!(
                !format!("{error} {error:?}").contains(SECRET),
                "case {n}: {error:?}"
            );
            assert_eq!(db.storage().commit_seq().unwrap(), sequence, "case {n}");
            assert_eq!(db.storage().node_count().unwrap(), nodes, "case {n}");

            let next = format!("CREATE (:FaultCase{n}Ok {{n: {n}}})");
            let second = db.session().run(&next, params! {});
            // Only the busy conflict is a failure of its own request alone.
            let owned = if code == grax::ErrorCode::Busy {
                second.expect("the next write commits");
                owned
            } else {
                let refusal = second.expect_err("the store can no longer write");
                assert!(
                    matches!(
                        &refusal,
                        grax::Error::Storage(StorageError::WriteRefused { cause })
                            if shape(cause)
                    ),
                    "case {n}: {refusal:?}"
                );
                assert_eq!(
                    refusal.code(),
                    grax::ErrorCode::StorageUnavailable,
                    "case {n}"
                );
                assert_eq!(db.storage().commit_seq().unwrap(), sequence, "case {n}");
                drop(owned);
                let reopened = reopen(&authority);
                reopened
                    .handle()
                    .session()
                    .run(&next, params! {})
                    .expect("a reopened store takes writes");
                reopened
            };
            let db = owned.handle();
            assert_eq!(db.storage().commit_seq().unwrap(), sequence + 1, "case {n}");
            assert_eq!(db.storage().node_count().unwrap(), nodes + 1, "case {n}");
            owned.close().unwrap();
        }

        // Index DDL collapses a commit failure to its code, with the same public message.
        for (kind, message, code, public, name) in [
            (
                FaultStatusKind::Corruption,
                format!("Corruption: {SECRET}"),
                grax::ErrorCode::Corruption,
                CORRUPTION,
                "FaultDdlA",
            ),
            (
                FaultStatusKind::Io,
                format!("IO error: No space left on device: {SECRET}"),
                grax::ErrorCode::IoError,
                IO,
                "FaultDdlB",
            ),
        ] {
            let (authority, plan, owned) = faulted();
            let db = owned.handle();
            let sequence = db.storage().commit_seq().unwrap();
            let nodes = db.storage().node_count().unwrap();
            plan.arm_next_commit_failure_with_status(kind, message);
            let error = db
                .session()
                .run_statement_controlled(
                    &format!("CREATE INDEX ON :{name}(email)"),
                    params! {},
                    &grax::CancellationToken::new(),
                    None,
                )
                .expect_err("the armed status fails the DDL commit");
            assert!(
                matches!(&error, grax::Error::DdlFailed(c) if *c == code),
                "{name}: {error:?}"
            );
            assert_eq!(error.code().public_message(), public, "{name}");
            assert!(!format!("{error} {error:?}").contains(SECRET), "{name}");
            assert!(db.indexes().unwrap().value().is_empty(), "{name}");
            assert_eq!(db.storage().commit_seq().unwrap(), sequence, "{name}");
            assert_eq!(db.storage().node_count().unwrap(), nodes, "{name}");
            let next = format!("CREATE (:{name}Ok {{n: 1}})");
            let refusal = db
                .session()
                .run(&next, params! {})
                .expect_err("the store can no longer write");
            assert!(
                matches!(
                    &refusal,
                    grax::Error::Storage(StorageError::WriteRefused { .. })
                ),
                "{name}: {refusal:?}"
            );
            assert_eq!(
                refusal.code(),
                grax::ErrorCode::StorageUnavailable,
                "{name}"
            );
            // A second schema change is turned away before it is planned, not as a failed DDL.
            let refusal = db
                .session()
                .run_statement_controlled(
                    &format!("CREATE INDEX ON :{name}(email)"),
                    params! {},
                    &grax::CancellationToken::new(),
                    None,
                )
                .expect_err("the store can no longer write");
            assert!(
                matches!(
                    &refusal,
                    grax::Error::Storage(StorageError::WriteRefused { .. })
                ),
                "{name}: {refusal:?}"
            );
            assert_eq!(
                refusal.code(),
                grax::ErrorCode::StorageUnavailable,
                "{name}"
            );
            drop(owned);

            // After a reopen the failed DDL left no index and no job row.
            let reopened_owned = reopen(&authority);
            let reopened = reopened_owned.handle();
            assert!(reopened.indexes().unwrap().value().is_empty(), "{name}");
            assert!(reopened.index_job(0).unwrap().value().is_none(), "{name}");
            reopened
                .session()
                .run(&next, params! {})
                .expect("a reopened store takes writes");
            assert_eq!(
                reopened.storage().commit_seq().unwrap(),
                sequence + 1,
                "{name}"
            );
            reopened_owned.close().unwrap();
        }
    }

    /// AC4 (Story S4): every existing uncontrolled `Session::run` scenario — read, auto-commit write,
    /// and DDL-through-the-read-pipeline rejection — behaves exactly as it did before sub-slice 2c
    /// added `Session::run_controlled`. This test never calls `run_controlled`. `cargo xtask gate 6`
    /// itself is the other half of AC4: the whole workspace, including the real `grax-server -> grax`
    /// dependency, compiles and tests with zero `grax-server` source change across the whole sub-slice.
    #[test]
    fn uncontrolled_session_run_contract_remains_unchanged() {
        let events = correlation_capture::install();
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("uncontrolled-regression-2c").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let event_for = |marker: &str, snap: &[correlation_capture::CapturedEvent]| {
            let matching: Vec<_> = snap
                .iter()
                .filter(|e| {
                    e.get("normalized_statement")
                        .is_some_and(|s| s.contains(marker))
                })
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "expected exactly one query-log event for marker {marker}, got {matching:?}"
            );
            matching[0].clone()
        };

        // --- Read: a never-matching, uniquely-labeled pattern; zero rows, one success event. ---
        let read = db
            .session()
            .run("MATCH (n:MarkerUncontrolledRead2c) RETURN n", params! {})
            .unwrap();
        assert_eq!(read.rows.len(), 0);
        let snap = events.lock().unwrap().clone();
        let read_event = event_for("MarkerUncontrolledRead2c", &snap);
        assert_eq!(read_event.get("status").map(String::as_str), Some("ok"));

        // --- Auto-commit write: CREATE, check its own log event, THEN confirm the row with a separate
        // verification read (captured before that follow-up read also matches the same marker). ---
        db.session()
            .run("CREATE (:MarkerUncontrolledWrite2c)", params! {})
            .unwrap();
        let snap = events.lock().unwrap().clone();
        let write_event = event_for("MarkerUncontrolledWrite2c", &snap);
        assert_eq!(write_event.get("status").map(String::as_str), Some("ok"));
        let after_write = db
            .session()
            .run("MATCH (n:MarkerUncontrolledWrite2c) RETURN n", params! {})
            .unwrap();
        assert_eq!(after_write.rows.len(), 1);

        // --- DDL through the read pipeline: the existing, unchanged rejection shape. ---
        let ddl = db
            .session()
            .run("CREATE INDEX ON :MarkerUncontrolledDdl2c(x)", params! {});
        assert!(
            matches!(
                ddl,
                Err(grax::Error::Exec(grax_query::ExecError::Unsupported(_)))
            ),
            "expected Error::Exec(ExecError::Unsupported(_)), got {ddl:?}"
        );
        assert_eq!(
            ddl.unwrap_err().code(),
            grax::ErrorCode::UnsupportedStatement
        );
        let snap = events.lock().unwrap().clone();
        let ddl_event = event_for("MarkerUncontrolledDdl2c", &snap);
        assert_eq!(ddl_event.get("status").map(String::as_str), Some("error"));

        // The graph stays fully queryable and durable after all three scenarios (no half-applied DDL,
        // no wedged transaction).
        drop(owned);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let still_there = reopened
            .session()
            .run("MATCH (n:MarkerUncontrolledWrite2c) RETURN n", params! {})
            .unwrap();
        assert_eq!(
            still_there.rows.len(),
            1,
            "the auto-commit write must remain durable across reopen"
        );
        reopened_owned.close().unwrap();
    }

    // ---- Slice 16a: an embedded caller-supplied correlation id reaches the query-log line ------------

    /// A process-global capturing `tracing` subscriber for the correlation test. A GLOBAL default (not a
    /// thread-local `with_default`) is used deliberately: while a non-streamed `Session::run`/`WriteTxn::run`
    /// emits its query-log event on the caller thread (where a thread-local would suffice), a global
    /// subscriber is robust regardless of which thread the event fires on, and `set_global_default` can be
    /// called only once per process, so it is installed exactly once via a `OnceLock`.
    mod correlation_capture {
        use std::collections::BTreeMap;
        use std::sync::{Arc, Mutex, OnceLock};

        use tracing::field::{Field, Visit};
        use tracing::span::{Attributes, Id, Record};
        use tracing::{Event, Metadata, Subscriber};

        pub(super) type CapturedEvent = BTreeMap<String, String>;

        struct RecordVisitor<'a>(&'a mut CapturedEvent);
        impl Visit for RecordVisitor<'_> {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0
                    .insert(field.name().to_string(), format!("{value:?}"));
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                self.0.insert(field.name().to_string(), value.to_string());
            }
        }

        #[derive(Clone, Default)]
        struct CapturingSubscriber {
            events: Arc<Mutex<Vec<CapturedEvent>>>,
        }

        impl Subscriber for CapturingSubscriber {
            fn enabled(&self, _m: &Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _s: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _s: &Id, _v: &Record<'_>) {}
            fn record_follows_from(&self, _s: &Id, _f: &Id) {}
            fn event(&self, event: &Event<'_>) {
                if event.metadata().target() == "grax_query::querylog" {
                    let mut fields = CapturedEvent::new();
                    event.record(&mut RecordVisitor(&mut fields));
                    self.events.lock().unwrap().push(fields);
                }
            }
            fn enter(&self, _s: &Id) {}
            fn exit(&self, _s: &Id) {}
        }

        /// Install (once) the global capturing subscriber and return its shared event buffer.
        pub(super) fn install() -> Arc<Mutex<Vec<CapturedEvent>>> {
            static EVENTS: OnceLock<Arc<Mutex<Vec<CapturedEvent>>>> = OnceLock::new();
            EVENTS
                .get_or_init(|| {
                    let sub = CapturingSubscriber::default();
                    let events = sub.events.clone();
                    let _ = tracing::subscriber::set_global_default(sub);
                    events
                })
                .clone()
        }
    }

    /// A caller-supplied correlation id on a `Session` (and on an explicit `WriteTxn`) reaches the raw
    /// `request_id` field of the query-log line for that statement, and a plain session (no id) logs an
    /// EMPTY `request_id` (Phase 5 Slice 16a). Each statement carries a UNIQUE marker label so its
    /// query-log event is unambiguous even with other integration tests sharing the global capture buffer.
    #[test]
    fn correlation_id_reaches_query_log_when_supplied() {
        let events = correlation_capture::install();

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("correlation-16a").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        // (1) A Session correlation id reaches the query-log line.
        db.session()
            .with_correlation_id("corr-embedded-16a")
            .run("MATCH (n:MarkerSessCorr16a) RETURN n", params! {})
            .expect("the marker read runs");

        // (2) An explicit WriteTxn correlation id reaches the query-log line (a WRITE statement).
        let mut wtx = db
            .begin_write()
            .unwrap()
            .with_correlation_id("corr-wtx-16a");
        wtx.run("CREATE (:MarkerWtxCorr16a)", params! {})
            .expect("the marker write runs");
        wtx.commit().expect("commit the marker write");

        // (3) A plain session (no correlation id) logs an EMPTY request_id.
        db.session()
            .run("MATCH (n:MarkerPlainSess16a) RETURN n", params! {})
            .expect("the plain marker read runs");

        let snap = events.lock().unwrap().clone();
        let request_id_for = |marker: &str| -> String {
            snap.iter()
                .find(|e| {
                    e.get("normalized_statement")
                        .is_some_and(|s| s.contains(marker))
                })
                .and_then(|e| e.get("request_id").cloned())
                .unwrap_or_else(|| {
                    panic!("a query-log event for {marker} carrying a request_id field")
                })
        };

        assert_eq!(
            request_id_for("MarkerSessCorr16a"),
            "corr-embedded-16a",
            "a Session correlation id reaches the query-log request_id"
        );
        assert_eq!(
            request_id_for("MarkerWtxCorr16a"),
            "corr-wtx-16a",
            "an explicit WriteTxn correlation id reaches the query-log request_id"
        );
        assert_eq!(
            request_id_for("MarkerPlainSess16a"),
            "",
            "a plain session (no correlation id) logs an empty request_id"
        );

        owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4a: `Database::schema()` whole-stack coverage --------------------------

    /// AC1: `db.schema()` reflects every dictionary `seed()` interns, in the storage-defined
    /// (insertion) order, through the full public facade -- not just the white-box unit tests in
    /// `db.rs`.
    #[test]
    fn schema_lists_all_three_interned_dictionaries() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-whole-stack").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let schema = db.schema().unwrap();
        assert_eq!(schema.value().labels, vec!["Person"]);
        assert_eq!(schema.value().relationship_types, vec!["KNOWS"]);
        assert_eq!(schema.value().property_keys, vec!["name", "age"]);

        drop(schema);
        owned.close().unwrap();
    }

    /// AC3: `schema()`'s internal read snapshot is released before the call returns -- the counted
    /// `max_open_read_txns` slot returns to its pre-call baseline even while the returned `AdminRead`
    /// (and the `MemoryOwner::Query` charge it carries) is still retained. `:schema` must never hold a
    /// counted read-transaction slot open after the command completes. The background index scheduler
    /// is stopped and joined immediately after construction (the same precedent this file's own
    /// `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources` already establishes)
    /// -- otherwise its own periodic tick can transiently open a counted read snapshot of its own,
    /// making `open_read_txn_count()` samples race against scheduler activity instead of reflecting
    /// only this test's own calls.
    #[test]
    fn schema_read_snapshot_releases_its_txn_slot_while_admin_read_is_held() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-txn-slot-released").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        seed(db);

        let baseline = db.storage().open_read_txn_count();
        let schema = db.schema().unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the internal read snapshot must already be released while the AdminRead is retained"
        );
        assert_eq!(schema.value().labels, vec!["Person"]);

        drop(schema);
        assert_eq!(db.storage().open_read_txn_count(), baseline);

        owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4a, Story 2: `Database::indexes()` whole-stack coverage -----------------

    /// AC2: `db.indexes()` reflects a real index created through the storage-seam
    /// `create_index_named` primitive, with resolved names and metadata, through the full public
    /// facade. The background scheduler is stopped and joined immediately after construction so the
    /// catalog state is deterministically `Building` (see this file's own
    /// `schema_read_snapshot_releases_its_txn_slot_while_admin_read_is_held` for why).
    #[test]
    fn indexes_lists_created_indexes_through_the_full_facade() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-whole-stack").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let indexes = db.indexes().unwrap();
        assert_eq!(indexes.value().len(), 1);
        let descriptor = &indexes.value()[0];
        assert_eq!(descriptor.label, "Person");
        assert_eq!(descriptor.property, "age");
        assert_eq!(descriptor.index_id, registration.record.index_id.get());
        assert_eq!(descriptor.generation, registration.record.generation.get());

        drop(indexes);
        owned.close().unwrap();
    }

    /// AC3: `indexes()`'s internal read snapshot is released before the call returns -- the counted
    /// `max_open_read_txns` slot returns to its pre-call baseline even while the returned `AdminRead`
    /// is still retained.
    #[test]
    fn indexes_read_snapshot_releases_its_txn_slot_while_admin_read_is_held() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-txn-slot-released").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        db.storage().create_index_named("Person", "age").unwrap();

        let baseline = db.storage().open_read_txn_count();
        let indexes = db.indexes().unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the internal read snapshot must already be released while the AdminRead is retained"
        );
        assert_eq!(indexes.value().len(), 1);

        drop(indexes);
        assert_eq!(db.storage().open_read_txn_count(), baseline);

        owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4b: `Database::index_job()` whole-stack coverage -----------------------

    /// AC2: `db.index_job()` reflects a real job created through the storage-seam
    /// `create_index_named` primitive, with resolved names and metadata, through the full public
    /// facade. The background scheduler is stopped and joined immediately after construction so the
    /// job's own lifecycle state is deterministically `Building` -- this is the job's `IndexJobState`
    /// (6-variant job-history lifecycle), never to be confused with `IndexState` (4a's 4-variant
    /// current-catalog state).
    #[test]
    fn index_job_reports_a_created_job_through_the_full_facade() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-whole-stack").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let admin = db.index_job(registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().unwrap();
        assert_eq!(view.label, "Person");
        assert_eq!(view.property, "age");
        assert_eq!(view.index_id, registration.record.index_id.get());
        assert_eq!(view.generation, registration.record.generation.get());
        assert_eq!(view.state, grax_core::IndexJobState::Building);

        drop(admin);
        owned.close().unwrap();
    }

    /// `index_job()`'s internal read snapshot is released before the call returns -- the counted
    /// `max_open_read_txns` slot returns to its pre-call baseline even while the returned `AdminRead`
    /// is still retained (the sub-slice's own "lookup is read-only... no durability effect" concern --
    /// not one of the five numbered ACs).
    #[test]
    fn index_job_read_snapshot_releases_its_txn_slot_while_admin_read_is_held() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-txn-slot-released").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let baseline = db.storage().open_read_txn_count();
        let admin = db.index_job(registration.job_id.get()).unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the internal read snapshot must already be released while the AdminRead is retained"
        );
        assert!(admin.value().is_some());

        drop(admin);
        assert_eq!(db.storage().open_read_txn_count(), baseline);

        owned.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P4, Story 7 (AC6): WriteTxn::run_statement_controlled
    // ============================================================================================

    /// Mirrors `write_txn_ddl_returns_autocommit_required`'s own direct-DDL precedent exactly, but
    /// through a `PROFILE`-wrapped statement and the new outcome-preserving boundary: the rejection
    /// must classify identically (`DdlRequiresAutoCommit`, AC6's own named code) and poison the
    /// transaction identically ("matching direct DDL").
    #[test]
    fn write_txn_run_statement_controlled_profile_ddl_is_rejected_and_poisons_the_transaction() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-profile-ddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();
        let rejected = tx.run_statement_controlled(
            "PROFILE CREATE INDEX ON :Person(name)",
            params! {},
            &token,
            None,
        );
        assert!(
            matches!(rejected, Err(grax::Error::ProfileFailed(_))),
            "expected Err(Error::ProfileFailed(_)), got {rejected:?}"
        );
        assert_eq!(
            rejected.unwrap_err().code(),
            grax_core::ErrorCode::DdlRequiresAutoCommit,
            "a PROFILE-wrapped CREATE INDEX inside :begin must classify as DdlRequiresAutoCommit, \
             matching direct DDL"
        );

        // Poisoned: a further statement on the same transaction is rejected.
        let second = tx.run_statement_controlled("RETURN 1", params! {}, &token, None);
        assert!(
            matches!(second, Err(grax::Error::RollbackOnly)),
            "expected the transaction to be rollback-only after the rejected PROFILE DDL, got \
             {second:?}"
        );

        let committed = tx.commit();
        assert!(
            matches!(committed, Err(grax::Error::RollbackOnly)),
            "a WriteTxn poisoned by a rejected PROFILE DDL commits nothing, got {committed:?}"
        );

        assert!(
            db.indexes().unwrap().value().is_empty(),
            "PROFILE-wrapped CREATE INDEX must never register an index"
        );
        // Job id 0 specifically, following `legacy_ddl_boundary_is_permanent_and_creates_no_durable_job`'s
        // own reasoning: ids are allocated sequentially from 0, so id 0's absence is the decisive
        // proof that no durable job row was ever written. This is a *different table* from the one
        // `indexes()` enumerates (which does list `Building` definitions too, not only completed
        // ones), so asserting both covers the index-mapping and the durable-job side independently
        // (round-1 review finding 5; comment corrected per round-2 finding 3).
        assert!(
            db.index_job(0).unwrap().value().is_none(),
            "PROFILE-wrapped CREATE INDEX must never register a durable job row"
        );

        owned.close().unwrap();
    }

    /// The `EXPLAIN` counterpart of the test above: plan-only, never poisoning, never registering a
    /// job -- proven inside an active `:begin` block, extending Pass P3's idle-mode proof of the
    /// identical asymmetry (ADR-064).
    #[test]
    fn write_txn_run_statement_controlled_explain_ddl_never_poisons_and_registers_no_job() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-explain-ddl").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();
        let plan = tx
            .run_statement_controlled(
                "EXPLAIN CREATE INDEX ON :Person(name)",
                params! {},
                &token,
                None,
            )
            .unwrap();
        assert!(
            matches!(plan, grax_core::StatementOutcome::Plan { .. }),
            "expected StatementOutcome::Plan, got {plan:?}"
        );

        // Non-poisoning: a further statement on the same transaction still succeeds.
        let second = tx.run_statement_controlled("RETURN 1", params! {}, &token, None);
        assert!(
            matches!(second, Ok(grax_core::StatementOutcome::Rows { .. })),
            "EXPLAIN must not poison the transaction, got {second:?}"
        );

        tx.commit().unwrap();
        assert!(
            db.indexes().unwrap().value().is_empty(),
            "EXPLAIN-wrapped CREATE INDEX must never register an index, even after commit"
        );
        assert!(
            db.index_job(0).unwrap().value().is_none(),
            "EXPLAIN-wrapped CREATE INDEX must never register a durable job row, even after commit"
        );

        owned.close().unwrap();
    }

    /// Round-1 review finding 5: no test exercised `EXPLAIN`'s own bind/plan (`prepare_statement`)
    /// failure path, so a regression that poisoned the transaction there would have passed every
    /// other test in this pass. AC4 requires `EXPLAIN` to be non-poisoning **unconditionally**, not
    /// only on its success path -- this is the deliberate asymmetry against `PROFILE`, whose own
    /// prepare failure *does* poison (matching the identical unprefixed statement's behavior).
    #[test]
    fn write_txn_run_statement_controlled_explain_prepare_failure_still_never_poisons() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-explain-prepare-fail").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();

        // A genuine BIND failure, not an execution-time one: a disconnected pattern is rejected by
        // the binder itself (`BindError::PatternNotConnected`, `phase4_bind.rs`'s own case), so
        // `prepare_statement` fails and `EXPLAIN` never reaches `render_plan_logged`; see
        // `cap.legacy.plan_shape.disjoint_read_pattern`. (An unbound
        // `$parameter` would NOT work here -- the binder defers parameter resolution to execution,
        // so `EXPLAIN RETURN $missing` plans successfully and returns `Ok`.)
        let failed = tx.run_statement_controlled(
            "EXPLAIN MATCH (a:Person), (b:Person) RETURN a, b",
            params! {},
            &token,
            None,
        );
        assert!(
            matches!(
                failed,
                Err(grax::Error::Prepare(grax_query::PrepareError::Bind(_)))
            ),
            "an EXPLAIN over a disconnected pattern must fail at bind time, got {failed:?}"
        );

        // ...and must NOT have poisoned the transaction.
        let after = tx.run_statement_controlled("RETURN 1", params! {}, &token, None);
        assert!(
            matches!(after, Ok(grax_core::StatementOutcome::Rows { .. })),
            "a failed EXPLAIN must leave the transaction usable, got {after:?}"
        );

        // A real write still commits afterward, proving the transaction was never rollback-only.
        tx.run("CREATE (:Person {name: 'Survivor', age: 1})", params! {})
            .unwrap();
        tx.commit().unwrap();
        assert_eq!(
            person_count(db),
            4,
            "the transaction must have remained fully committable after a failed EXPLAIN"
        );

        owned.close().unwrap();
    }

    /// The `PROFILE` counterpart of the test above, pinning the deliberate asymmetry from the other
    /// side (round-1 review findings 1/2): a `PROFILE` bind/plan failure **does** poison, exactly as
    /// the identical statement without the `PROFILE` prefix already does -- so one transaction can
    /// never poison or not poison for the same class of failure purely because of the prefix.
    #[test]
    fn write_txn_run_statement_controlled_profile_prepare_failure_poisons_like_the_unprefixed_statement(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-profile-prepare-fail").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = grax::CancellationToken::new();

        // The same genuine BIND failure the EXPLAIN sibling test uses (a disconnected pattern), so
        // the two tests differ ONLY in the modifier -- making the asymmetry they pin unambiguous.
        const DISCONNECTED: &str = "MATCH (a:Person), (b:Person) RETURN a, b";

        // Baseline: WITHOUT a PROFILE prefix, this bind failure poisons the transaction (it reaches
        // the `None` arm's generic poisoning branch, since `run_in_write_txn_controlled` binds
        // internally via `assemble_write_plan`).
        let mut baseline = db.begin_write().unwrap();
        assert!(baseline
            .run_statement_controlled(DISCONNECTED, params! {}, &token, None)
            .is_err());
        assert!(
            matches!(
                baseline.run_statement_controlled("RETURN 1", params! {}, &token, None),
                Err(grax::Error::RollbackOnly)
            ),
            "baseline: an unprefixed bind failure must poison the transaction"
        );
        baseline.rollback();

        // The PROFILE-prefixed form of the IDENTICAL statement must behave identically.
        let mut tx = db.begin_write().unwrap();
        let failed = tx.run_statement_controlled(
            &format!("PROFILE {DISCONNECTED}"),
            params! {},
            &token,
            None,
        );
        assert!(
            failed.is_err(),
            "a PROFILE over a disconnected pattern must fail, got {failed:?}"
        );
        let after = tx.run_statement_controlled("RETURN 1", params! {}, &token, None);
        assert!(
            matches!(after, Err(grax::Error::RollbackOnly)),
            "a failed PROFILE must poison the transaction exactly like the unprefixed form, got \
             {after:?}"
        );
        assert!(
            matches!(tx.commit(), Err(grax::Error::RollbackOnly)),
            "a transaction poisoned by a failed PROFILE must not commit"
        );

        owned.close().unwrap();
    }

    /// AC4's write half, proven at Story 7's own facade layer (Story 8 proves the CLI's own
    /// consumption of this same boundary separately) in AC4's own literal direction: the
    /// `PROFILE`-wrapped write **observes prior uncommitted changes** -- an ordinary (unprefixed)
    /// write lands `Uncommitted` earlier in the same transaction, and the profiled write then
    /// `MATCH`es it and mutates *through* it. Its own mutation therefore cannot happen at all
    /// unless that earlier uncommitted node was visible, so a regression that made `PROFILE` read a
    /// committed snapshot instead of the transaction's own view would fail this test rather than
    /// silently pass it (round-1 review finding 3/4). Then: no auto-commit, persists only after
    /// `commit()`.
    #[test]
    fn write_txn_run_statement_controlled_profile_write_observes_uncommitted_and_commits_only_after_explicit_commit(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-profile-write").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people, none named "Uncommitted"
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();

        // An ordinary, unprefixed write inside this transaction -- uncommitted, invisible outside.
        tx.run("CREATE (:Person {name: 'Uncommitted', age: 7})", params! {})
            .unwrap();

        // The profiled write MATCHes that uncommitted node and creates a second node linked from
        // it. Both the edge and the new node exist only if the earlier uncommitted node was seen.
        let plan = tx
            .run_statement_controlled(
                "PROFILE MATCH (p:Person {name: 'Uncommitted'}) \
                 CREATE (p)-[:KNOWS]->(:Person {name: 'Derived', age: 8})",
                params! {},
                &token,
                None,
            )
            .unwrap();
        match &plan {
            grax_core::StatementOutcome::Plan { plan } => {
                assert!(
                    plan.segments.iter().any(all_profiled),
                    "expected at least one fully-profiled segment, got {plan:?}"
                );
            }
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }

        // The profiled write's own mutation landed, which is only possible if its MATCH resolved
        // against the transaction's own uncommitted view.
        let derived = tx
            .run(
                "MATCH (:Person {name: 'Uncommitted'})-[:KNOWS]->(d:Person) RETURN d",
                params! {},
            )
            .unwrap();
        assert_eq!(
            derived.rows.len(),
            1,
            "the PROFILE-wrapped write must have observed the prior uncommitted node and created \
             its edge/node through it"
        );

        // Not auto-committed: a fresh auto-commit read (outside the transaction) still sees only
        // the 3 seeded people -- neither the ordinary nor the profiled write is durable yet.
        assert_eq!(
            person_count(db),
            3,
            "a PROFILE-wrapped write inside :begin must not auto-commit before :commit is issued"
        );

        tx.commit().unwrap();
        assert_eq!(
            person_count(db),
            5,
            "both the ordinary and the PROFILE-wrapped write must persist once :commit is issued"
        );

        owned.close().unwrap();
    }

    /// `EXPLAIN` over a read inside `:begin`: non-poisoning, and (since it never executes) it
    /// touches no durable or transaction-local state at all -- proven by rolling the transaction
    /// back and confirming nothing changed, which would be true either way for a pure read, so the
    /// real proof is the non-poisoning assertion plus the absent profile block.
    #[test]
    fn write_txn_run_statement_controlled_explain_read_never_poisons_and_touches_nothing() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-explain-read").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();
        let plan = tx
            .run_statement_controlled("EXPLAIN MATCH (n) RETURN n", params! {}, &token, None)
            .unwrap();
        match &plan {
            grax_core::StatementOutcome::Plan { plan } => {
                assert!(
                    plan.segments.iter().all(unprofiled),
                    "an EXPLAIN plan must carry no profile block, got {plan:?}"
                );
            }
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }

        // Non-poisoning: a further statement on the same transaction still succeeds.
        let second = tx.run_statement_controlled("RETURN 1", params! {}, &token, None);
        assert!(
            matches!(second, Ok(grax_core::StatementOutcome::Rows { .. })),
            "EXPLAIN must not poison the transaction, got {second:?}"
        );

        tx.rollback();
        assert_eq!(person_count(db), 3, "nothing was ever mutated");

        owned.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P5, Story 9 (AC5): partial-plan failure transaction truth
    // ============================================================================================

    /// AC5's "follows the existing rollback/rollback-only rule for its transaction context" for the
    /// **active** context. The auto-commit context is already covered by
    /// `run_statement_controlled_profile_write_partial_failure_carries_a_real_partial_plan` (which
    /// proves the whole statement rolls back, including the node that landed before the failure);
    /// this is the `:begin` half, which no existing test covered. The statement is that test's own
    /// verbatim partial-failure case: a mid-drive `TypeError` after real counters were collected.
    #[test]
    fn active_transaction_partial_profile_failure_is_rollback_only_and_carries_its_plan() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wtx-rsc-partial-rollback-only").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();
        let result = tx.run_statement_controlled(
            "PROFILE MATCH (a:Person) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})",
            params! {},
            &token,
            None,
        );
        let err = result.expect_err("expected the profiled write to fail mid-drive");
        assert_eq!(
            err.code(),
            grax_core::ErrorCode::TypeError,
            "a mid-drive NotAPropertyValue classifies as TypeError through the public code()"
        );
        let failure = match err {
            grax::Error::ProfileFailed(failure) => failure,
            other => panic!("expected Error::ProfileFailed(_), got {other:?}"),
        };
        let partial = failure
            .partial_plan
            .as_ref()
            .expect("a mid-drive failure after successful compilation must carry a partial plan");
        assert!(
            partial.segments.iter().any(all_profiled),
            "the partial plan must be fully annotated: {partial:?}"
        );
        // Round-1 review finding 3: `all_profiled` alone only proves the blocks are *present*, so a
        // regression zeroing every real counter would still pass. At least one node must carry a
        // genuinely nonzero count -- the drive really ran before it failed.
        fn any_nonzero_counter(node: &grax_core::PublicPlanNode) -> bool {
            node.profile
                .as_ref()
                .is_some_and(|p| p.rows > 0 || p.work > 0)
                || node.children.iter().any(any_nonzero_counter)
        }
        assert!(
            partial.segments.iter().any(any_nonzero_counter),
            "the partial plan must carry at least one nonzero rows/work counter, proving the drive \
             genuinely ran before failing: {partial:?}"
        );

        // AC5's transaction-truth half: rollback-only, exactly as any other execution failure.
        assert!(
            matches!(
                tx.run_statement_controlled("RETURN 1", params! {}, &token, None),
                Err(grax::Error::RollbackOnly)
            ),
            "a partial-plan PROFILE failure must leave the transaction rollback-only"
        );
        assert!(
            matches!(tx.commit(), Err(grax::Error::RollbackOnly)),
            "a transaction poisoned by a partial-plan PROFILE failure must not commit"
        );

        // Nothing from the failed statement -- nor anything else in the transaction -- persisted.
        assert_eq!(
            person_count(db),
            3,
            "the seeded graph must be untouched after the rollback-only refusal"
        );
        let ghosts = db
            .session()
            .run("MATCH (g:Ghost) RETURN g", params! {})
            .unwrap();
        assert_eq!(
            ghosts.rows.len(),
            0,
            "no node from the failed profiled write may survive"
        );

        owned.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P7: holistic-review closeout gaps
    // ============================================================================================

    /// **Holistic-review gap 1 (AC1's "transaction-local" clause / AC4's "side-effect-free").**
    ///
    /// Pass P3 proved idle `EXPLAIN CREATE` mutates nothing durable, and Pass P4 proved active
    /// `EXPLAIN` over a *read* is non-poisoning -- but AC1's "leaves durable **and
    /// transaction-local** state unchanged" for a graph *write* inside `:begin` was owned by
    /// neither. A regression that executed an explained write while leaving the transaction usable
    /// would have passed the whole suite.
    ///
    /// The load-bearing assertion is the `MATCH` **through the same transaction**: a `WriteTxn` read
    /// sees its own uncommitted writes, so zero rows there is direct evidence the mutation was never
    /// *staged* -- strictly stronger than "nothing committed".
    #[test]
    fn write_txn_explain_of_a_graph_write_stages_nothing_transaction_locally() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("p7-explain-write-stages-nothing").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people; no :Ghost label, no .ghostly property key
        let token = grax::CancellationToken::new();

        let mut tx = db.begin_write().unwrap();
        let plan = tx
            .run_statement_controlled(
                "EXPLAIN CREATE (:Ghost {ghostly: true})",
                params! {},
                &token,
                None,
            )
            .unwrap();
        match &plan {
            grax_core::StatementOutcome::Plan { plan } => assert!(
                plan.segments.iter().all(unprofiled),
                "an EXPLAIN plan must carry no profile block, got {plan:?}"
            ),
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }

        // THE key assertion: read-your-own-writes means an executed CREATE would be visible here.
        let staged = tx.run("MATCH (g:Ghost) RETURN g", params! {}).unwrap();
        assert_eq!(
            staged.rows.len(),
            0,
            "EXPLAIN must stage no mutation in the transaction's own uncommitted view -- a \
             read-your-own-writes query would see one if it had executed"
        );
        // Nothing durable either, on the same still-open transaction's watch.
        assert_eq!(person_count(db), 3, "EXPLAIN must not commit anything");

        // The transaction is still fully functional and committable (non-poisoning, proven by a
        // real control write rather than by a bare `Ok`).
        tx.run("CREATE (:Person {name: 'Control', age: 1})", params! {})
            .unwrap();
        tx.commit().unwrap();

        assert_eq!(
            person_count(db),
            4,
            "the control write must have committed, proving the transaction survived the EXPLAIN"
        );
        let ghosts = db
            .session()
            .run("MATCH (g:Ghost) RETURN g", params! {})
            .unwrap();
        assert_eq!(
            ghosts.rows.len(),
            0,
            "the explained write must not have persisted through the commit either"
        );

        owned.close().unwrap();
    }

    /// **Holistic-review gap 2 (AC2's "fresh **session**/database reopen" clause).**
    ///
    /// The pre-existing pair of tests could not jointly prove this: the CLI one reopens the database
    /// but checks only raw storage `node_count`, and the facade one queries through a fresh
    /// `db.session()` but keeps the same open database *and* reuses the already-interned `Person`
    /// label. So a profiled write whose new dictionary entries were never published would leave
    /// `node_count` correct and still be unresolvable by name.
    ///
    /// This test uses a label AND a property key absent from the seed, then queries them **by name
    /// through a fresh `Session` on a freshly reopened `Database`**, asserting the property *value*.
    /// Resolving `:Reopened` needs the label dictionary entry; returning `r.marker` needs the
    /// property-key entry. Both must have been durably published by the profiled write's own commit.
    ///
    /// This matters specifically for `PROFILE`: its compile-twice design pushes an interning entry
    /// onto the write transaction's publish overlay on *each* pass (`execute_profile`'s own doc
    /// records the resulting benign duplicate), so a profiled write stresses that overlay more than
    /// an ordinary one does.
    #[test]
    fn idle_profile_write_new_label_and_property_resolve_through_a_fresh_session_after_reopen() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("p7-profile-reopen-session").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // interns Person/name/age/KNOWS -- NOT Reopened, NOT marker
        let token = grax::CancellationToken::new();

        let plan = db
            .session()
            .run_statement_controlled(
                "PROFILE CREATE (:Reopened {marker: 'visible-after-reopen'})",
                params! {},
                &token,
                None,
            )
            .unwrap();
        match &plan {
            grax_core::StatementOutcome::Plan { plan } => assert!(
                plan.segments.iter().any(all_profiled),
                "expected a genuinely profiled segment, got {plan:?}"
            ),
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }

        // Drop the Session (it borrows `db`) AND the Database: the reopen below gets fresh
        // dictionaries and fresh caches, so nothing in-memory can carry the answer across.
        drop(owned);

        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();

        let reopened = reopened_owned.handle();
        let found = reopened
            .session()
            .run("MATCH (r:Reopened) RETURN r.marker", params! {})
            .unwrap();
        assert_eq!(
            found.rows.len(),
            1,
            "the profiled write's new label must resolve by name through a fresh Session after a \
             database reopen"
        );
        assert_eq!(
            str_at(&found, 0, 0),
            "visible-after-reopen",
            "...and its new property key must resolve too, returning the durable value"
        );

        reopened_owned.close().unwrap();
    }
}
