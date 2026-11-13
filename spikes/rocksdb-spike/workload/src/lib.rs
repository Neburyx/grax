#![forbid(unsafe_code)]

//! Frozen, engine-neutral logical workload shared by the Phase 0 storage spikes.

pub mod bootstrap;
pub mod cell;
pub mod codec;
pub mod digest;
pub mod generator;
pub mod grouping;
pub mod manifest;
pub mod matrix;
pub mod operations;
pub mod oracle;
pub mod record;
pub mod schema;

pub use bootstrap::{bootstrap_summary, BootstrapNode, BootstrapSummary, EndpointBootstrapStream};
pub use cell::{
    replay_cell, replay_cell_stream, verify_physical_commit_identity, CellSpec,
    PhysicalCommitIdentity, PhysicalGroupingBuilder, ReplayReport, RunDenominators,
};
pub use codec::{
    canonical_key, k_degree, k_node_ty, k_out, k_pair, mutation_bytes, verify_codecs, CanonicalKey,
    MutationBytes,
};
pub use digest::{canonical_manifest_bytes, manifest_digest, verify_manifest_digest};
pub use generator::{graph_fingerprints, EdgeInput, EdgeStream, GraphFingerprint};
pub use grouping::group_transactions;
pub use manifest::{Manifest, PayloadArm, Regime, SyncArm, FIXED_SEED_HEX};
pub use matrix::{
    full_matrix_oracle, full_matrix_oracle_digest, matrix_cells, operation_replay_digest,
    qualify_operation_replay, recompute_full_matrix_oracle, verify_full_matrix_oracle,
    FullCellOracle, FullExpectedDenominators, FullMatrixOracle, MatrixCell, OperationReplayCell,
    OperationReplayQualification, TransactionStream, FROZEN_FULL_MATRIX_ORACLE_SHA256,
    FROZEN_OPERATION_REPLAY_SHA256, QUALIFICATION_REPLAY_EDGES,
};
pub use operations::{
    ingest_transaction, server_transaction, ActiveTable, Direction, LogicalKey, LogicalMutation,
    LogicalOperation, LogicalRead, LogicalValue, MetaKey, MutationKind, Transaction,
    TransactionSummary,
};
pub use oracle::{
    validate_graph_state, verify_graph_state, ComponentIdentity, GraphState, IndexVisibleState,
    ObservedStateBuilder, UNCHANGED_TABLE_NAMES,
};
pub use record::{
    encode_edge_record, encode_node_record, materialize_edge_record, minimal_node_record,
    EdgeRecord, LabelId, NodeRecord, PayloadKind, PropKeyId, StoredValue,
};
pub use schema::{production_schema, KeyShape, TableRole, TableSpec, ValueShape};

/// Validate every C1-owned invariant through the same seam used by the executable.
pub fn verify_manifest(manifest: &Manifest) -> Result<Vec<GraphFingerprint>, String> {
    manifest.validate()?;
    verify_manifest_digest(manifest)?;

    let second = Manifest::frozen();
    if canonical_manifest_bytes(manifest)? != canonical_manifest_bytes(&second)? {
        return Err("independent manifest materializations differ".to_string());
    }

    generator::verify_graph_fingerprints(manifest)
}
