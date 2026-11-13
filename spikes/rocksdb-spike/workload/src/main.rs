#![forbid(unsafe_code)]

use rocksdb_spike_workload::{
    bootstrap_summary, encode_edge_record, full_matrix_oracle, ingest_transaction, manifest_digest,
    materialize_edge_record, mutation_bytes, qualify_operation_replay, server_transaction,
    verify_codecs, verify_manifest, BootstrapSummary, EdgeStream, FullMatrixOracle, Manifest,
    OperationReplayQualification, PayloadKind, TransactionSummary,
};
use serde::Serialize;
use std::error::Error;

#[derive(Serialize)]
struct Summary {
    manifest_sha256: String,
    production_table_count: usize,
    baseline_edges: u64,
    growth_edge_sweep: Vec<u64>,
    graph_fingerprints: Vec<rocksdb_spike_workload::GraphFingerprint>,
    operation_shapes: Vec<TransactionSummary>,
    codec_shapes: Vec<CodecSummary>,
    endpoint_bootstrap: BootstrapSummary,
    operation_replay_qualification: OperationReplayQualification,
    full_matrix_oracle: FullMatrixOracle,
}

#[derive(Serialize)]
struct CodecSummary {
    payload: &'static str,
    edge_record_bytes: u64,
    server_transaction_mutation_bytes: u64,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.as_slice() != ["--verify"] {
        return Err("usage: workload-materializer --verify".into());
    }

    let manifest = Manifest::frozen();
    verify_codecs()?;
    let graph_fingerprints = verify_manifest(&manifest)?;
    let stream = EdgeStream::new(&manifest, 1_000_000)?;
    let growth_sample = stream
        .growth_range()
        .take(1_000)
        .map(|edge_id| stream.edge(edge_id))
        .collect::<Result<Vec<_>, _>>()?;
    let server = server_transaction(&growth_sample[968..])?;
    let operation_shapes = vec![
        server.validate()?,
        ingest_transaction(&growth_sample)?.validate()?,
    ];
    let codec_shapes = [
        PayloadKind::ImdbThreeProperty,
        PayloadKind::GraxbenchOneProperty,
    ]
    .into_iter()
    .map(|payload| {
        let record = materialize_edge_record(growth_sample[999], payload);
        let edge_record_bytes = u64::try_from(encode_edge_record(&record)?.len())
            .map_err(|_| "record byte length does not fit u64".to_string())?;
        let mut total = 0u64;
        for operation in &server.operations {
            if let rocksdb_spike_workload::LogicalOperation::Mutation(mutation) = operation {
                total = total
                    .checked_add(mutation_bytes(mutation, payload)?.canonical_mutation_bytes)
                    .ok_or_else(|| "sample mutation bytes overflowed".to_string())?;
            }
        }
        Ok(CodecSummary {
            payload: payload.manifest_name(),
            edge_record_bytes,
            server_transaction_mutation_bytes: total,
        })
    })
    .collect::<Result<Vec<_>, String>>()?;
    let operation_replay_qualification = qualify_operation_replay(&manifest)?;
    let endpoint_bootstrap = bootstrap_summary(&manifest)?;
    let full_matrix_oracle = full_matrix_oracle(&manifest)?;
    let summary = Summary {
        manifest_sha256: manifest_digest(&manifest)?,
        production_table_count: manifest.schema.len(),
        baseline_edges: manifest.baseline_edges,
        growth_edge_sweep: manifest.growth_edge_sweep.clone(),
        graph_fingerprints,
        operation_shapes,
        codec_shapes,
        endpoint_bootstrap,
        operation_replay_qualification,
        full_matrix_oracle,
    };
    println!("{}", serde_json::to_string(&manifest)?);
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}
