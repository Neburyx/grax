//! `grax-query` — hand-written lexer → recursive-descent + Pratt parser → AST → binder → logical
//! plan → deterministic rule optimizer (greedy expansion order, ADR-068) → physical plan →
//! streaming pull executor.
//!
//! **Slice 12 (this milestone):** `EXPLAIN` plan-document rendering (ADR-064) — turns an
//! already-lowered physical plan into a generic, backend-neutral `PlanDocument` (operator
//! id/name/args/children), pulled forward ahead of slice 13 since it needs no executor to exist:
//! it's the only way to snapshot-test slices 9–11's seed/order/classification decisions before
//! then. Still no execution (no read product or `ExecCtx`) — that's slice 13.
#![forbid(unsafe_code)]

mod ast;
mod bind;
mod capability;
mod ddl;
mod dispatch;
mod eval;
mod execute;
mod explain;
mod idlookup;
mod label_bitmap;
mod lexer;
mod logical;
mod node_grouping;
mod optimize;
mod outcome;
mod parallel;
mod parser;
mod pattern;
mod physical;
mod prepare;
mod profile;
mod querylog;
mod redact;
mod slot_use;
mod span;
mod statement;
mod statement_catalog;
mod stored_count;

pub use ast::{BinaryOp, Expr, ExprKind, UnaryOp};
pub use bind::{
    bind_statement, BindError, BoundApplyUnwind, BoundCreateClause, BoundCreateEdge,
    BoundCreateIndexStatement, BoundCreateNode, BoundCreatePath, BoundDeleteClause,
    BoundDropIndexStatement, BoundEdge, BoundLabel, BoundMatchClause, BoundNode,
    BoundParsedStatement, BoundPatternGraph, BoundProjection, BoundPropKey, BoundQuery,
    BoundRelType, BoundRemoveClause, BoundRemoveItem, BoundSegment, BoundSetClause, BoundSetItem,
    BoundStatement, BoundValueAnchor, BoundValueAnchorSource, BoundWriteClause,
    IndependentAnchorAdmission, NodeBinding, Slot,
};
pub use capability::{
    production_capability_matrix, CapabilityMatrixError, CAPABILITY_MATRIX_ID, CLAIM_SURFACE_ID,
    INDEXED_UPDATE_THROUGHPUT_ID, NEGATIVE_CONTRACT_ID, RELATIONSHIP_CREATE_COMPARISON_ID,
    REPORT_PROVENANCE_ID, UNWIND_HELPERS_ID, UNWIND_LIMITS_ID, UNWIND_PLAN_SHAPE_ID,
    UNWIND_SUBSET_ID,
};
pub use ddl::{ddl_job_status, execute_create_index, execute_ddl, execute_drop_index, DdlOutcome};
pub use dispatch::{
    dispatch_parsed_statement, dispatch_parsed_statement_controlled, dispatch_statement,
    execute_dispatched_statement, execute_statement, DispatchError, DispatchedStatement,
};
pub use eval::{eval, eval_predicate, EvalCtx, InSets, ValueLimits};
pub use execute::{
    drive_plan_into_sink, execute, execute_chunked_into_sink, execute_chunked_into_sink_logged,
    execute_chunked_into_sink_logged_on, execute_chunked_into_sink_logged_product,
    execute_chunked_into_sink_product, execute_into_sink, execute_into_sink_product,
    execute_logged, execute_logged_controlled, execute_logged_controlled_product,
    execute_logged_product, execute_on_threads, execute_product, execute_profile,
    execute_profile_and_commit, execute_profile_and_commit_controlled,
    execute_profile_and_commit_logged, execute_profile_and_commit_logged_controlled,
    execute_profile_controlled, execute_profile_logged, execute_profile_logged_controlled,
    execute_profile_logged_controlled_product, execute_profile_logged_product,
    execute_profile_logged_read_product, execute_profile_product, execute_write,
    execute_write_and_commit, execute_write_and_commit_logged,
    execute_write_and_commit_logged_with, execute_write_and_commit_logged_with_entry,
    execute_write_and_commit_logged_with_fallible_entry, execute_write_and_commit_with,
    execute_write_logged, execute_write_logged_controlled, execute_write_logged_controlled_product,
    execute_write_product, ChunkSink, ExecError, ExecSink, ResultSet, StatementRecords,
};
pub use explain::{render_plan, render_plan_logged, PlanArg, PlanDocument, PlanNode};
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use parallel::hooks;
pub use parallel::{QueryThreads, LEAST_SPLIT_THREADS};
// Re-export the traversal `Caps` construction so a downstream crate that only depends on `grax-query`
// (e.g. `grax-server`'s writer-lane dispatch job, Phase 5 Slice 14c) can supply the standard
// `Caps::default()`, or sub-slice 4b's plan-conditional [`default_caps_for`]/
// [`DispatchedStatement::default_caps`], to `execute_dispatched_statement` or any of the
// `execute_*_logged*` functions in `execute.rs` without taking a direct `grax-traverse` dependency
// of its own -- the same reuse-the-existing-engine discipline the rest of this crate follows.
pub use grax_traverse::Caps;
pub use idlookup::{walk_may_start_by_id, IdSource};
pub use lexer::{lex, validate_identifier, IdentifierError, LexError, Token, TokenKind};
pub use logical::{
    lower_statement, AggregateItem, LogicalParsedStatement, LogicalPlan, LogicalQuery,
    LogicalRelationship, LogicalScan, LogicalStatement, PatternGraphPlan, PlanStep, SeedKind,
    SelectionState, Winner,
};
pub use optimize::{
    push_down_filters, select_naive_seed_and_order, select_seed_and_order, SeekAtom, SeekSource,
    ValueSource,
};
pub use outcome::{
    job_state_to_public, result_set_into_rows_outcome, result_set_into_write_outcome,
};
pub use parser::{parse, parse_expr, parse_statement, ParseError};
pub use pattern::{Direction, NodePattern, PatternPath, RelPattern, VarLength};
pub use physical::{
    default_caps_for, lower_physical, EdgeOrder, PhysicalCloseTarget, PhysicalOp,
    PhysicalParsedStatement, PhysicalPlan, PhysicalQuery, PhysicalStatement, PhysicalVarTarget,
    DEFAULT_APPLY_UNWIND_LIMIT,
};
pub use prepare::{
    first_unbound_parameter, intern_names_matched_after_written, prepare_statement,
    prepare_statement_with_product, prepare_statement_with_values, prepare_write_statement,
    prepare_write_statement_with_values, PrepareError, PreparedStatement,
};
pub use profile::{ProfileOutcome, ProfiledNode, ProfiledPlanDocument};
pub use querylog::{
    log_query_panic, set_slow_query_threshold, PendingQueryLog, QueryLogCtx, QueryLogOpts,
};
pub use redact::{normalize, plan_hash};
pub use span::Span;
pub use statement::{
    CreateClause, CreateIndexStatement, DeleteClause, DropIndexStatement, MatchClause, OrderItem,
    ParsedStatement, Query, RemoveClause, RemoveItem, ReturnClause, ReturnItem, Segment, SetClause,
    SetItem, Statement, StatementClass, StatementModifier, UnwindClause, WithClause, WriteClause,
};
