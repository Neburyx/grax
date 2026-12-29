//! `//` and `/* */` count as blank everywhere but inside a string.

use std::collections::HashMap;

use grax_query::{first_unbound_parameter, lex, parse_statement, LexError, Span, Token, TokenKind};

fn kinds(src: &str) -> Vec<TokenKind> {
    let tokens = lex(src).unwrap_or_else(|e| panic!("{src:?}: {e:?}"));
    tokens.into_iter().map(|Token { kind, .. }| kind).collect()
}

fn same(written: &str, meant: &str) {
    assert_eq!(kinds(written), kinds(meant), "{written:?}");
}

#[test]
fn a_line_comment_ends_before_cr_or_lf() {
    for end in ["\n", "\r", "\r\n"] {
        same(&format!("RETURN 1 // two{end}+ 2"), "RETURN 1 + 2");
    }
    same("RETURN 1 // to the end */ /*", "RETURN 1");
}

#[test]
fn a_block_comment_does_not_nest_and_counts_as_blank() {
    same("RETURN/* a\n** / b */1", "RETURN 1");
    same("RETURN 1 /**/ /* /* */ + 2", "RETURN 1 + 2");
    same("RETURN 1 /* a */ */", "RETURN 1 * /");
    assert!(parse_statement("RETURN 4//2").is_ok());
    same("RETURN 4//2", "RETURN 4");
}

#[test]
fn a_marker_inside_a_string_is_text() {
    for text in ["//", "/*", "*/", "a\\' // b", "a\\\" /* b"] {
        for quote in ['\'', '"'] {
            let src = format!("RETURN {quote}{text}{quote} + 1");
            assert_eq!(kinds(&src).len(), 5, "{src:?}");
        }
    }
}

#[test]
fn a_block_comment_left_open_is_an_error_to_the_end_of_the_source() {
    for (src, start) in [("RETURN 1 /*", 9), ("RETURN 'é' /* ü *", 12), ("/*/", 0)] {
        assert_eq!(
            lex(src),
            Err(LexError::UnterminatedComment {
                span: Span::new(start, src.len())
            }),
            "{src:?}"
        );
    }
}

#[test]
fn a_parameter_in_a_comment_is_no_parameter() {
    let params = HashMap::new();
    assert_eq!(
        first_unbound_parameter("RETURN 1 // $missing /* $too", &params),
        None
    );
    assert_eq!(
        first_unbound_parameter("RETURN /* $a */ $b", &params),
        Some("b".to_string())
    );
}
