//! What needs no evaluator: a graph comes back as stored, a computed integer is stored exactly or
//! refused, and `*` hides no path.

use grax::{params, ErrorCode};

use crate::*;

#[test]
fn a_stored_graph_is_read_back_as_it_was() {
    let mut rng = Rng(3);
    for _ in 0..8 {
        let graph = random_graph(&mut rng);
        for indexes in [&[][..], &INDEXES[..]] {
            let store = Store::new(indexes, &graph);
            assert_eq!(
                store.canonical(&graph),
                graph.canonical(),
                "{}",
                graph.create_text()
            );
            store.close();
        }
    }
}

/// An integer expression over `n.p` and `n.q` with its exact value, `None` if it has none.
fn expression(rng: &mut Rng, p: i64, q: i64, depth: usize) -> (String, Option<i128>) {
    if depth == 0 || rng.chance(30) {
        let small = rng.below(7) as i64 - 3;
        return match rng.below(3) {
            0 => ("n.p".into(), Some(p.into())),
            1 => ("n.q".into(), Some(q.into())),
            _ => (format!("({small})"), Some(small.into())),
        };
    }
    let (a, x) = expression(rng, p, q, depth - 1);
    if rng.chance(12) {
        return (format!("(-{a})"), x.and_then(i128::checked_neg));
    }
    let (b, y) = expression(rng, p, q, depth - 1);
    let op = rng.pick(&["+", "-", "*", "/", "%"]);
    let exact = x.zip(y).and_then(|(x, y)| match op {
        "+" => x.checked_add(y),
        "-" => x.checked_sub(y),
        "*" => x.checked_mul(y),
        "/" => x.checked_div(y),
        _ => x.checked_rem(y),
    });
    (format!("({a} {op} {b})"), exact)
}

/// `SET n.p = <expression>` fails and changes nothing, or stores the exact value. `representable`
/// keeps to expressions whose value is one, which must be stored; the others must be refused.
fn computed_values(operands: &[i64], representable: bool) {
    let mut rng = Rng(5);
    let store = Store::new(&[], &Graph::default());
    store.run("CREATE (:N)").unwrap();
    let mut done = 0;
    while done < 120 {
        let (p, q) = (rng.pick(operands), rng.pick(operands));
        let (expr, exact) = expression(&mut rng, p, q, 2);
        let exact = exact.and_then(|v| i64::try_from(v).ok());
        if representable != exact.is_some() {
            continue;
        }
        done += 1;
        store
            .0
            .handle()
            .session()
            .run(
                "MATCH (n:N) SET n.p = $p, n.q = $q, n.out = 'before'",
                params! {"p" => p, "q" => q},
            )
            .unwrap();
        let written = store.run(&format!("MATCH (n:N) SET n.out = {expr}"));
        let out = store
            .0
            .handle()
            .session()
            .run("MATCH (n:N) RETURN n.out", params! {})
            .unwrap();
        let stored = format!("{:?}", out.rows[0]);
        let expected = match (&written, exact) {
            (Ok(_), Some(value)) => format!("Int({value})"),
            (Err(code), None) if *code != ErrorCode::InternalError => "before".into(),
            _ => panic!("p={p} q={q} {expr}: {written:?}, exact {exact:?}, stored {stored}"),
        };
        assert!(stored.contains(&expected), "p={p} q={q} {expr}: {stored}");
    }
    store.close();
}

#[test]
fn a_computed_integer_that_exists_is_stored_exactly() {
    computed_values(&[-1000, -7, -2, 0, 1, 3, 40, 999], true);
}

#[test]
fn a_computed_integer_that_does_not_exist_is_refused() {
    computed_values(&[i64::MIN, i64::MAX, -1, 0, 1, 1 << 40], false);
}

/// `*` returns every path of a chain, or an error.
pub fn chain(lengths: &[usize]) {
    for &n in lengths {
        let store = Store::new(&[], &Graph::default());
        let path: String = (0..n).map(|_| "-[:R]->()").collect();
        store.run(&format!("CREATE (:Head){path}")).unwrap();
        let got = store.run("MATCH (a:Head)-[*]->(b) RETURN id(b)");
        match got {
            Ok(rows) => assert_eq!(rows.len(), n, "chain of {n}"),
            Err(code) => assert!(
                n > 64 && code != ErrorCode::InternalError,
                "chain of {n}: {code:?}"
            ),
        }
        store.close();
    }
}

#[test]
fn an_unbounded_path_returns_a_whole_short_chain() {
    chain(&[1, 2, 63, 64]);
}

#[test]
fn an_unbounded_path_hides_nothing_past_the_limit() {
    chain(&[65, 70]);
}
