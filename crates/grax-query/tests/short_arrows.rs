//! `-->`, `<--` and `--` in a pattern: the same as `-[]->`, `<-[]-` and `-[]-`.

use grax_query::parse_statement;

/// The parsed statement as text, with the source positions left out.
fn shape(src: &str) -> String {
    let parsed = parse_statement(src).unwrap_or_else(|e| panic!("{src:?}: {e:?}"));
    let text = format!("{parsed:?}");
    let mut parts = text.split("Span {");
    let mut shape = parts.next().unwrap_or_default().to_string();
    for part in parts {
        shape.push_str(part.split_once('}').expect("a span closes").1);
    }
    shape
}

fn same(written: &str, meant: &str) {
    assert_eq!(shape(written), shape(meant), "{written:?}");
}

fn matching(rel: &str) -> String {
    format!("MATCH (a){rel}(b) RETURN a")
}

#[test]
fn each_short_arrow_is_the_same_as_empty_brackets() {
    for (short, long) in [("-->", "-[]->"), ("<--", "<-[]-"), ("--", "-[]-")] {
        same(&matching(short), &matching(long));
        same(
            &format!("MATCH (a){short}(b){short}(c), (c){short}(a) RETURN a"),
            &format!("MATCH (a){long}(b){long}(c), (c){long}(a) RETURN a"),
        );
    }
}

#[test]
fn an_expression_with_these_signs_reads_as_before() {
    for (written, meant) in [
        ("a<--1", "a < (-(-1))"),
        ("a--1", "a - (-1)"),
        ("x < -y", "x < (-y)"),
        ("[1--1]", "[1 - (-1)]"),
    ] {
        same(
            &format!("MATCH (a), (x), (y) RETURN {written}"),
            &format!("MATCH (a), (x), (y) RETURN {meant}"),
        );
    }
    assert!(parse_statement("MATCH (a) WHERE x > 0 --> (b) RETURN a").is_err());
}

#[test]
fn space_new_lines_and_comments_may_stand_between_the_signs() {
    for (written, meant) in [
        ("- - >", "-[]->"),
        ("< - -", "<-[]-"),
        ("-\n-\n>", "-[]->"),
        ("<\n-\n-", "<-[]-"),
        ("-/*c*/->", "-[]->"),
        ("<// c\n--", "<-[]-"),
    ] {
        same(&matching(written), &matching(meant));
    }
}

#[test]
fn other_arrangements_of_the_signs_are_errors() {
    for rel in [
        "<-->", "->", "-->=", "--[r]->", "---", "-->*", "--{p:1}", "--:T",
    ] {
        assert!(parse_statement(&matching(rel)).is_err(), "{rel:?}");
    }
}
