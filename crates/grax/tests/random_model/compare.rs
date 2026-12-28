//! Random statements on a store without indexes and on one with them, against the model.

use grax::ErrorCode;
use grax_core::StatementOutcome;

use crate::*;

#[derive(Default)]
pub struct Count {
    pub compared: usize,
    pub with_rows: usize,
    pub writes: usize,
    pub refused: usize,
    pub failed: usize,
    pub too_large: usize,
    pub order_dependent: usize,
    pub index_plans: usize,
    pub build_sets: usize,
}

/// Runs `stmt` on `store`, which holds `model`, and advances `model` as the store should have.
pub fn check(
    store: &Store,
    model: &mut Graph,
    stmt: &Stmt,
    indexed: bool,
    count: &mut Count,
) -> Result<(), String> {
    let text = stmt.text();
    let mut after = model.clone();
    after.tied = false;
    after.huge = false;
    let outcome = after.evaluate(stmt, false);
    let mut reversed = model.clone();
    let same = reversed.evaluate(stmt, true) == outcome
        && (outcome.is_err() || reversed.canonical() == after.canonical());
    // `CREATE` runs once for each row, so a graph can grow until no statement on it ends soon.
    let size =
        |graph: &Graph| graph.nodes.iter().flatten().count() + graph.rels.iter().flatten().count();
    if after.huge || size(&after) > LARGEST_GRAPH {
        count.too_large += 1;
        return Ok(());
    }
    if !same || after.tied {
        count.order_dependent += 1;
        return Ok(());
    }
    let got = store.run(&text);
    // Read with the property names of both graphs: one that only this statement writes is seen, and
    // one that it would delete with its node is not missed.
    let mut names = after.clone();
    names.nodes.extend(model.nodes.clone());
    let unchanged = || !stmt.writes() || store.canonical(&names) == model.canonical();
    // A statement may be more than the engine takes on, and then it stores nothing.
    if matches!(
        got,
        Err(ErrorCode::UnsupportedStatement | ErrorCode::WriteTooLarge | ErrorCode::ResourceLimit)
    ) {
        count.refused += 1;
        return match unchanged() {
            true => Ok(()),
            false => Err("a refused statement changed the graph".into()),
        };
    }
    let unindexable = after.nodes.iter().flatten().any(|n| {
        let listed = |k| matches!(n.props.get(k), Some(V::List(_)));
        !n.labels.is_empty() && (listed("k") || listed("j"))
    });
    // A list may be in an indexed property only between two writes of one statement.
    let lists = unindexable || text.contains("[1, 2]");
    if got == Err(ErrorCode::IndexEncodingError) && indexed && stmt.writes() && lists {
        count.refused += 1;
        return match unchanged() {
            true => Ok(()),
            false => Err("a refused statement changed the graph".into()),
        };
    }
    count.compared += 1;
    if stmt.writes() {
        count.writes += 1;
    }
    let (returned, reached) = match outcome {
        Ok(outcome) => outcome,
        Err(expected) => {
            count.failed += 1;
            if got != Err(expected) {
                return Err(format!("expected {expected:?}, got {got:?}"));
            }
            return match unchanged() {
                true => Ok(()),
                false => Err("a failed statement changed the graph".into()),
            };
        }
    };
    count.with_rows += usize::from(reached);
    let got = got.map_err(|code| format!("the statement failed: {code:?}"))?;
    if stmt.writes() {
        if store.canonical(&after) != after.canonical() {
            return Err("the stored graph differs after a write".into());
        }
        *model = after;
    }
    let returns = !stmt.returns.is_empty() || !stmt.rel_returns.is_empty();
    if returns && got != returned {
        return Err(format!("rows {got:?}, expected {returned:?}"));
    }
    Ok(())
}

/// The seeds of the default run. Without the planner's check of everything a pattern asks of an
/// already bound node (a label on a node carried by `WITH`, the second relationship into an indexed
/// node), each of them finds a wrong answer.
const SEEDS: [u64; 5] = [1, 2, 6, 11, 13];
const GRAPHS_PER_SEED: usize = 8;
/// Nodes and relationships together.
const LARGEST_GRAPH: usize = 40;
pub const STATEMENTS_PER_GRAPH: usize = 40;

/// Runs the statements of `seeds`. Stops at the first few wrong answers.
fn run_seeds(seeds: Vec<u64>) -> Count {
    let mut count = Count::default();
    let mut wrong: Vec<String> = Vec::new();
    for seed in seeds {
        let mut rng = Rng(seed);
        for g in 0..GRAPHS_PER_SEED {
            let graph = random_graph(&mut rng);
            let mut arms = [false, true].map(|indexed| {
                let some = if g % 2 == 0 { 4 } else { 1 };
                let store = Store::new(&INDEXES[..if indexed { some } else { 0 }], &graph);
                assert_eq!(
                    store.canonical(&graph),
                    graph.canonical(),
                    "{}",
                    graph.create_text()
                );
                (indexed, store, graph.clone(), true)
            });
            for s in 0..STATEMENTS_PER_GRAPH {
                let writes = s % 4 == 3;
                let stmt = statement(&mut rng, &arms[0].2, writes, &[]);
                for (indexed, store, model, alive) in &mut arms {
                    if !*alive {
                        continue;
                    }
                    if *indexed {
                        if let Ok(StatementOutcome::Plan { plan }) =
                            store.outcome(&format!("EXPLAIN {}", stmt.text()))
                        {
                            let plan = format!("{plan:?}");
                            count.index_plans += usize::from(plan.contains("IndexSeekScan"));
                            count.build_sets += usize::from(plan.contains("BuildSet"));
                        }
                    }
                    let before = model.clone();
                    if let Err(kind) = check(store, model, &stmt, *indexed, &mut count) {
                        // The store and the model may differ from here on.
                        *alive = false;
                        wrong.push(format!(
                            "seed {seed}, graph {g}, statement {s}, indexed={indexed}: {kind}\n  {}\n  {}",
                            before.create_text(),
                            stmt.text()
                        ));
                    }
                }
                assert!(wrong.len() < 6, "\n{}", wrong.join("\n"));
            }
            for (_, store, ..) in arms {
                store.close();
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    count
}

#[test]
fn random_statements_agree_with_the_model() {
    let longer = std::env::var("GRAX_MODEL_SEEDS").ok().map(|text| {
        let (first, count) = text.split_once(':').expect("<first>:<count>");
        let first: u64 = first.parse().expect("first seed");
        (first..first + count.parse::<u64>().expect("seed count")).collect()
    });
    let by_hand = longer.is_some();
    let c = run_seeds(longer.unwrap_or_else(|| SEEDS.to_vec()));
    let summary = format!(
        "compared {} (writes {}, failed as expected {}), with rows {}, refused {}, order \
         dependent {}, too large {}, index seeks {}, build sets {}",
        c.compared,
        c.writes,
        c.failed,
        c.with_rows,
        c.refused,
        c.order_dependent,
        c.too_large,
        c.index_plans,
        c.build_sets,
    );
    println!("{summary}");
    // What the default seeds must cover; a few seeds run by hand need not.
    if by_hand {
        return;
    }
    assert!(c.index_plans > 0 && c.build_sets > 0, "{summary}");
    assert!(c.with_rows * 4 >= c.compared, "{summary}");
    assert!(c.refused * 5 <= c.compared, "{summary}");
    assert!(c.order_dependent * 5 <= c.compared, "{summary}");
    assert!(c.too_large * 5 <= c.compared, "{summary}");
}

/// The store after a write and a read-only tail equals the store after the write alone, and the
/// rows are those of the tail run on its own afterwards. Each write here leaves the nodes its own
/// `MATCH` found, and a second run of it changes nothing.
#[test]
fn a_read_only_tail_does_not_change_what_a_write_stores() {
    let writes = [
        "SET a.x = 1",
        "SET a.k = 2",
        "SET a:X",
        "SET a.j = 0 SET a:B",
        "REMOVE a.k",
    ];
    let mut rng = Rng(11);
    let mut with_rows = 0;
    for _ in 0..6 {
        let graph = random_graph(&mut rng);
        let [joined, split] = [(); 2].map(|_| Store::new(&INDEXES, &graph));
        for i in 0..15 {
            let write = format!("MATCH (a:A) {}", writes[i % writes.len()]);
            let tail = statement(&mut rng, &graph, false, &[0]);
            let mut text = tail.text();
            if i % 3 == 0 {
                text += " LIMIT 0";
            }
            let before = joined.canonical(&graph);
            let one = joined.run(&format!("{write} WITH a {text}"));
            split.run(&write).expect("the write alone");
            let two = split.run(&format!("MATCH (a:A) WITH a {text}"));
            assert_ne!(one, Err(ErrorCode::InternalError), "{write} WITH a {text}");
            if one != Err(ErrorCode::UnsupportedStatement) {
                assert_eq!(one, two, "{}\n{write} WITH a {text}", graph.create_text());
            }
            if one.is_err() {
                // Refused as a whole: nothing of it may be stored. Then run the write, so that the
                // two stores stay alike.
                assert_eq!(joined.canonical(&graph), before, "{write} WITH a {text}");
                joined.run(&write).expect("the write alone");
            }
            with_rows += usize::from(one.is_ok_and(|rows| !rows.is_empty()));
            let stored = [&joined, &split].map(|s| s.canonical(&graph));
            assert_eq!(stored[0], stored[1], "{write} WITH a {text}");
        }
        joined.close();
        split.close();
    }
    assert!(with_rows >= 6, "only {with_rows} tails returned rows");
}
