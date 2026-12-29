#![forbid(unsafe_code)]

use grax_cli::{frame_statement, FramedStatement};
use grax_cli::{AccumulatorState, Finalization, NextStatement, StatementAccumulator};
use grax_query::LexError;

#[test]
fn terminated_statement_splits_before_and_after_the_terminator() {
    assert_eq!(
        frame_statement("RETURN 1;"),
        FramedStatement::Complete {
            executable: "RETURN 1".to_string(),
            residual: String::new()
        }
    );
}

#[test]
fn semicolon_inside_a_string_does_not_terminate() {
    assert_eq!(frame_statement("RETURN 'a;b'"), FramedStatement::Pending);
}

#[test]
fn a_semicolon_inside_a_string_before_the_real_terminator_is_correctly_skipped() {
    assert_eq!(
        frame_statement("RETURN 'a;b'; RETURN 2"),
        FramedStatement::Complete {
            executable: "RETURN 'a;b'".to_string(),
            residual: " RETURN 2".to_string(),
        }
    );
}

#[test]
fn escaped_quote_defeats_a_naive_scan_but_not_the_real_lexer() {
    // Raw string: the literal bytes are `RETURN 'it\'s; done';` -- a naive unescaped-quote scan
    // would see the `'` right after `\` as the string's end and misread `s; done'` as trailing
    // garbage before a second `;`. The real lexer's escape table keeps `\'` inside the string, so
    // the only terminator is the `;` immediately after the real closing quote.
    assert_eq!(
        frame_statement(r"RETURN 'it\'s; done';"),
        FramedStatement::Complete {
            executable: r"RETURN 'it\'s; done'".to_string(),
            residual: String::new(),
        }
    );
}

#[test]
fn lexically_valid_source_without_a_terminator_is_pending_even_if_syntactically_complete() {
    assert_eq!(frame_statement("RETURN 1"), FramedStatement::Pending);
    assert_eq!(frame_statement("MATCH (a"), FramedStatement::Pending);
}

#[test]
fn unterminated_string_is_pending() {
    assert_eq!(frame_statement("RETURN 'abc"), FramedStatement::Pending);
}

#[test]
fn unexpected_character_with_no_earlier_terminator_is_a_fault() {
    assert!(matches!(
        frame_statement("RETURN @"),
        FramedStatement::Fault(LexError::UnexpectedChar { ch: '@', .. })
    ));
}

#[test]
fn invalid_escape_with_no_earlier_terminator_is_a_fault() {
    assert!(matches!(
        frame_statement(r"RETURN 'a\zb'"),
        FramedStatement::Fault(LexError::InvalidEscape { ch: 'z', .. })
    ));
}

#[test]
fn invalid_number_with_no_earlier_terminator_is_a_fault() {
    assert!(matches!(
        frame_statement("RETURN 1e400"),
        FramedStatement::Fault(LexError::InvalidNumber { .. })
    ));
}

#[test]
fn unterminated_param_with_no_earlier_terminator_is_a_fault() {
    assert!(matches!(
        frame_statement("RETURN $ "),
        FramedStatement::Fault(LexError::UnterminatedParam { .. })
    ));
}

#[test]
fn an_earlier_genuine_terminator_is_found_even_when_the_residual_fails_to_lex() {
    assert_eq!(
        frame_statement("RETURN 1; @"),
        FramedStatement::Complete {
            executable: "RETURN 1".to_string(),
            residual: " @".to_string(),
        }
    );
}

#[test]
fn an_earlier_genuine_terminator_is_found_even_when_the_residual_has_an_unterminated_string() {
    assert_eq!(
        frame_statement("RETURN 1; 'abc"),
        FramedStatement::Complete {
            executable: "RETURN 1".to_string(),
            residual: " 'abc".to_string(),
        }
    );
}

#[test]
fn fresh_state_holds_until_non_whitespace_content_is_pushed() {
    let mut acc = StatementAccumulator::new();
    assert_eq!(acc.state(), AccumulatorState::Fresh);
    // A whitespace-only push must still report Fresh: state() must trim, not just check emptiness.
    acc.push_line("   ");
    assert_eq!(acc.state(), AccumulatorState::Fresh);
    acc.push_line("MATCH (a)");
    assert_eq!(acc.state(), AccumulatorState::Active);
}

#[test]
fn push_line_preserves_a_real_newline_across_physical_lines() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("MATCH (a)");
    assert_eq!(acc.next_statement(), NextStatement::Pending);
    acc.push_line("RETURN a;");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("MATCH (a)\nRETURN a".to_string())
    );
    assert_eq!(acc.state(), AccumulatorState::Fresh);
}

#[test]
fn two_terminated_statements_on_one_line_drain_serially_in_order() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1; RETURN 2;");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete(" RETURN 2".to_string())
    );
    assert_eq!(acc.next_statement(), NextStatement::Pending);
    assert_eq!(acc.state(), AccumulatorState::Fresh);
}

#[test]
fn whitespace_only_trailing_residual_is_discarded_not_carried_forward() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1;   ");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    assert_eq!(acc.state(), AccumulatorState::Fresh);
    // If the discarded whitespace had leaked into the buffer, this would dispatch
    // "   \nRETURN 2" instead of "RETURN 2".
    acc.push_line("RETURN 2;");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 2".to_string())
    );
}

#[test]
fn incomplete_residual_after_a_completed_statement_is_completed_by_a_later_line() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1; RETURN");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    assert_eq!(acc.next_statement(), NextStatement::Pending);
    assert_eq!(acc.state(), AccumulatorState::Active);
    acc.push_line(" 2;");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete(" RETURN\n 2".to_string())
    );
}

#[test]
fn a_completed_statement_is_drained_even_when_the_residual_later_faults() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1; @");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    match acc.next_statement() {
        NextStatement::Fault { source, error } => {
            assert_eq!(source, " @");
            assert!(matches!(error, LexError::UnexpectedChar { ch: '@', .. }));
        }
        other => panic!("expected Fault, got {other:?}"),
    }
    assert_eq!(acc.state(), AccumulatorState::Fresh);
}

#[test]
fn finalize_is_clean_for_empty_or_whitespace_only_accumulation() {
    let acc = StatementAccumulator::new();
    assert_eq!(acc.finalize(), Finalization::Clean);

    let mut acc = StatementAccumulator::new();
    acc.push_line("   ");
    assert_eq!(acc.finalize(), Finalization::Clean);
}

#[test]
fn finalize_is_incomplete_for_valid_complete_looking_source_without_a_terminator() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1");
    assert_eq!(
        acc.finalize(),
        Finalization::Incomplete {
            source: "RETURN 1".to_string()
        }
    );
}

#[test]
fn finalize_is_incomplete_for_syntactically_unfinished_source() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("MATCH (a");
    assert_eq!(
        acc.finalize(),
        Finalization::Incomplete {
            source: "MATCH (a".to_string()
        }
    );
}

#[test]
fn finalize_is_incomplete_for_an_unterminated_string() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 'abc");
    assert_eq!(
        acc.finalize(),
        Finalization::Incomplete {
            source: "RETURN 'abc".to_string()
        }
    );
}

#[test]
fn finalize_is_incomplete_for_a_residual_left_after_an_earlier_statement() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("RETURN 1; RETURN");
    assert_eq!(
        acc.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    assert_eq!(acc.next_statement(), NextStatement::Pending);
    assert_eq!(
        acc.finalize(),
        Finalization::Incomplete {
            source: " RETURN".to_string()
        }
    );
}

#[test]
fn a_standalone_whitespace_only_line_does_not_shift_a_later_statements_diagnostic_span() {
    let mut acc = StatementAccumulator::new();
    acc.push_line("   ");
    assert_eq!(acc.next_statement(), NextStatement::Pending);
    assert_eq!(acc.state(), AccumulatorState::Fresh);
    acc.push_line("RETURN @");
    match acc.next_statement() {
        NextStatement::Fault { source, error } => {
            // If the whitespace had leaked into the buffer, this would be "   \nRETURN @" and the
            // fault's span would be shifted by the discarded prefix's length.
            assert_eq!(source, "RETURN @");
            assert!(matches!(error, LexError::UnexpectedChar { ch: '@', .. }));
        }
        other => panic!("expected Fault, got {other:?}"),
    }
}

#[test]
fn a_semicolon_in_a_comment_ends_nothing() {
    for source in ["RETURN 1 // a;", "RETURN 1 /* a; */", "RETURN 1 /* a;"] {
        assert_eq!(
            frame_statement(source),
            FramedStatement::Pending,
            "{source:?}"
        );
    }
    assert_eq!(
        frame_statement("RETURN 1 /* ; */; // @"),
        FramedStatement::Complete {
            executable: "RETURN 1 /* ; */".to_string(),
            residual: " // @".to_string(),
        }
    );
}

#[test]
fn comments_alone_leave_nothing_pending() {
    let mut accumulator = StatementAccumulator::new();
    for line in [
        "// a note",
        "/* a; */",
        "/* over",
        "two lines */  // and more",
    ] {
        accumulator.push_line(line);
        assert_eq!(accumulator.next_statement(), NextStatement::Pending);
    }
    assert_eq!(accumulator.state(), AccumulatorState::Fresh);
    assert_eq!(accumulator.finalize(), Finalization::Clean);

    accumulator.push_line("RETURN 1; // done");
    assert_eq!(
        accumulator.next_statement(),
        NextStatement::Complete("RETURN 1".to_string())
    );
    assert_eq!(accumulator.finalize(), Finalization::Clean);
}

#[test]
fn an_open_comment_waits_for_more_lines() {
    let mut accumulator = StatementAccumulator::new();
    accumulator.push_line("/* open");
    assert_eq!(accumulator.next_statement(), NextStatement::Pending);
    assert_eq!(accumulator.state(), AccumulatorState::Active);
    assert_eq!(
        accumulator.finalize(),
        Finalization::Incomplete {
            source: "/* open".to_string()
        }
    );
    accumulator.push_line("*/ RETURN 1;");
    assert_eq!(
        accumulator.next_statement(),
        NextStatement::Complete("/* open\n*/ RETURN 1".to_string())
    );
}
