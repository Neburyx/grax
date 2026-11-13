//! The direct `GrpcAdapter` runner (21c-S14).
//!
//! [`run_protobuf`] constructs a `grax_server::GrpcAdapter` over the fixture's own service, EXPLICITLY
//! protobuf-encodes 21c-S11's `LogicalWorkload::to_protobuf_request()`'s `RunRequest` to raw bytes
//! (`prost::Message::encode_to_vec`) and decodes those bytes back into a typed `RunRequest`
//! (`prost::Message::decode`) before dispatch — a genuine encode/decode round trip, not merely a length
//! calculation (round-1 review finding #1/#2) — then calls the tonic-generated `Grax::run` method
//! DIRECTLY on the adapter with the ROUND-TRIPPED request — no `tonic::transport::Server`, no socket, no
//! HTTP/Tower layer at all. It fully drains the returned `RunStream` (which implements
//! `tokio_stream::Stream`) into its constituent `RowBatch` messages, ALSO round-tripping each one through
//! `encode_to_vec`/`decode` before folding them via `grax_wire::consume_proto_run` — the SAME canonical,
//! already-tested `Header -> Rows* -> Terminal` grammar fold `grax-wire`'s own production consumers use
//! (round-1 review finding #3: a hand-rolled fold that merely overwrote a running result on each `Rows`
//! batch could not detect a duplicated/malformed/incomplete stream).
//!
//! **Why this calls `Grax::run` directly, not through a Tower/HTTP/transport layer:**
//! `crates/grax-server/tests/support/grpc.rs` is a SEPARATE test-support module for a DIFFERENT test
//! binary (`phase5_gate.rs`), not reachable from this bench/test crate's own module tree at all — it
//! drives `GrpcAdapter` through its FULL `into_service()` Tower wrapper + raw HTTP/2 body-frame
//! reassembly, because THAT suite's job is to prove the production transport's wire-framing correctness
//! end-to-end. This story's job is narrower ("one protocol adapter and one correctness oracle... it
//! neither opens a listener nor adds a client transport," the division's own text), so it calls
//! `Grax::run` (`impl Grax for GrpcAdapter`, `crates/grax-server/src/grpc.rs`) directly, which returns a
//! genuine `Stream`, drained with the ordinary `tokio_stream::StreamExt::next()` extension method — no
//! HTTP/2 framing, Tower service, or transport layer anywhere. The explicit `encode_to_vec`/`decode`
//! round trips on both request and response restore the genuine protobuf codec cost this narrower path
//! would otherwise skip, while still adding no listener or client transport.
//!
//! It returns a [`ProtobufRunResult`] carrying the SAME single-column-integer logical fact (`row_count`,
//! `returned_key`) 21c-S12/S13 already extract, plus `request_bytes`/`response_bytes` — the protobuf
//! encode/decode byte accounting this story's acceptance requires.

use super::workload::LogicalWorkload;
use prost::Message as _;
use std::sync::Arc;

/// The protobuf adapter leg's outcome: the SAME logical fact 21c-S12/S13's runners extract, plus the
/// protobuf-specific encode/decode byte accounting this story's acceptance requires — present ONLY on
/// this leg, never on S12's `DirectRunResult` or S13's `JsonRunResult`, proving this is a genuinely
/// separate observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProtobufRunResult {
    pub(crate) row_count: usize,
    pub(crate) returned_key: i64,
    /// The protobuf-ENCODED `RunRequest` byte buffer's length (a real `encode_to_vec()` call, not a
    /// length-only calculation).
    pub(crate) request_bytes: usize,
    /// The SUM of every streamed `RowBatch`'s own protobuf-ENCODED byte buffer length (each one a real
    /// `encode_to_vec()` call, round-tripped back through `decode()` before folding).
    pub(crate) response_bytes: usize,
}

/// Drives the workload's protobuf request directly through `GrpcAdapter::run` — no transport, listener,
/// or socket — with genuine `encode_to_vec`/`decode` round trips on both request and response.
pub(crate) fn run_protobuf(
    service: &Arc<grax_server::ExecutionService>,
    runtime: &tokio::runtime::Runtime,
    workload: &LogicalWorkload,
) -> ProtobufRunResult {
    use grax_server::Grax as _;
    use tokio_stream::StreamExt as _;

    let request = workload.to_protobuf_request();
    let request_bytes_buf = request.wire.encode_to_vec();
    let request_bytes = request_bytes_buf.len();
    let decoded_request = grax_wire::proto::RunRequest::decode(request_bytes_buf.as_slice())
        .expect("decoding the just-encoded request succeeds");

    let adapter =
        grax_server::GrpcAdapter::new(Arc::clone(service), grax_server::GrpcConfig::default());

    let (batches, response_bytes) = runtime.block_on(async {
        let response = adapter
            .run(tonic::Request::new(decoded_request))
            .await
            .expect("the gRPC point-lookup request is accepted");
        let mut stream = response.into_inner();
        let mut batches = Vec::new();
        let mut response_bytes = 0usize;
        while let Some(item) = stream.next().await {
            let batch = item.expect("no error in the streamed response");
            let encoded = batch.encode_to_vec();
            response_bytes += encoded.len();
            let decoded = grax_wire::proto::RowBatch::decode(encoded.as_slice())
                .expect("decoding the just-encoded response batch succeeds");
            batches.push(decoded);
        }
        (batches, response_bytes)
    });

    // The SAME canonical, already-tested `Header -> Rows* -> Terminal` fold `grax-wire`'s own production
    // consumers use — validates ordering, terminal presence, and the declared row count, rather than a
    // hand-rolled loop that could silently accept a malformed/duplicated stream.
    let outcome =
        grax_wire::consume_proto_run(&batches).expect("the streamed response is well-formed");
    let (row_count, returned_key) = match outcome {
        grax_wire::ReadOutcome::Outcome {
            outcome:
                grax_wire::ConsumerOutcome::Rows {
                    rows,
                    rows_returned,
                    ..
                },
            reason: None,
            ..
        } => {
            assert_eq!(
                rows.len(),
                rows_returned as usize,
                "the declared row count must match the actual row count"
            );
            assert_eq!(
                rows.len(),
                1,
                "the point-lookup workload expects exactly one row, got {rows:?}"
            );
            match &rows[0][..] {
                [grax_wire::WireCell::Int(i)] => (rows.len(), *i),
                other => panic!("expected a single Int cell, got {other:?}"),
            }
        }
        other => panic!("expected a clean ConsumerOutcome::Rows, got {other:?}"),
    };

    ProtobufRunResult {
        row_count,
        returned_key,
        request_bytes,
        response_bytes,
    }
}
