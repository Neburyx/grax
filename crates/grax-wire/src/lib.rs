//! Grax wire format: the protocol's DTOs, codecs and canonical fixtures.

#![forbid(unsafe_code)]

mod bound;
pub mod cell;
mod codec;
mod consumer;
mod convert;
mod dto;
mod error;
pub mod fixtures;
mod http;
mod members;
mod operator;
mod params;
mod plan;
pub mod proto;
mod proto_bound;
mod proto_params;
mod value;
pub mod version;

pub use bound::decode_memory_bound;
pub use cell::{
    WireCell, WireEdge, WireNode, WirePath, MAX_NESTING_DEPTH, MAX_PARAMETER_BYTES, MAX_VALUE_BYTES,
};
pub use codec::{
    decode_cancel_request, decode_error_response, decode_health_response, decode_index_ddl_request,
    decode_index_job, decode_index_list, decode_readiness_response, decode_request,
    decode_request_with_limit, decode_response, decode_schema_response, decode_terminal_envelope,
    from_json, to_json,
};
pub use consumer::{
    consume_json_failure, consume_json_ndjson_read, consume_json_response, consume_proto_failure,
    consume_proto_run, consume_proto_terminal, fold_terminal_envelope, ConsumerError,
    ConsumerFailure, ConsumerOutcome, ConsumerTerminal, ReadOutcome, ReadStreamViolation,
    TerminalFoldOutcome,
};
pub use convert::{
    convert_failure, convert_outcome, convert_value, convert_wire_params, EntityNameResolver,
};
pub use dto::{
    WireCancelRequest, WireCancelResponse, WireCapabilityAdvertisement, WireCapabilityEntry,
    WireCapabilityId, WireCapabilityMetadata, WireConditionObserved, WireControlMetadata,
    WireEffectiveDeadline, WireErrorResponse, WireExecutionMode, WireFramingPreference,
    WireHealthResponse, WireIndexDdlRequest, WireIndexDescriptor, WireIndexJob, WireIndexJobState,
    WireIndexList, WireIndexState, WireJobKind, WireMemoryPressure, WireNdjsonHeader,
    WireNdjsonRecord, WireNdjsonRow, WireQueryHandle, WireReadiness, WireReadinessHold,
    WireReadinessReason, WireReadinessResponse, WireRequest, WireRequestedDeadline, WireResponse,
    WireResponseBody, WireSchemaResponse, WireServiceState, WireStats, WireStorageHealth,
    WireStorageHealthState, WireTerminalBody, WireTerminalEnvelope, WireTerminalReason,
    WireTerminalStats,
};
pub use error::{WireError, WireErrorCode};
pub use fixtures::all_cases;
pub use grax_core::{
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES,
};
pub use http::{
    encode_buffered_json, encode_buffered_json_value, encode_ndjson_record,
    encode_ndjson_record_capped, BufferedRowsWriter, MIN_RESPONSE_BYTES,
};
pub use members::accepted_members;
pub use operator::{
    decode_backup_report, decode_backup_request, decode_compaction_report,
    decode_compaction_request, decode_operation_refusal, WireBackupReport, WireBackupRequest,
    WireBusyAges, WireCompactionEnd, WireCompactionReport, WireCompactionRequest,
    WireCompactionWork, WireFigure, WireFilesChanged, WireObservedAge, WireOperationRefusal,
};
pub use params::{decode_query_request, decode_query_request_with_limit, DecodedRequest};
pub use plan::{WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile};
pub use value::WireValue;
pub use version::{WireVersion, WIRE_VERSION};
