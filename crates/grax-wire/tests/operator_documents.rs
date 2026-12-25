//! The operator documents: each form byte for byte and back, and what each decoder refuses.

use std::fmt::Debug;

use grax_core::DatabaseId;
use grax_wire::{
    decode_backup_report, decode_backup_request, decode_compaction_report,
    decode_compaction_request, decode_operation_refusal, to_json, WireBackupReport,
    WireBackupRequest, WireBusyAges, WireCompactionEnd, WireCompactionReport,
    WireCompactionRequest, WireCompactionWork, WireError, WireErrorCode, WireFigure,
    WireFilesChanged, WireObservedAge, WireOperationRefusal,
};
use serde::Serialize;

/// One past the last integer a double holds exactly.
const WIDE: u64 = 9_007_199_254_740_993;

type Decoder<T> = fn(&[u8]) -> Result<T, WireError>;

/// `value` encodes as `text`, and `text` decodes as `value`.
fn round_trips<T: Serialize + PartialEq + Debug>(value: T, text: &str, decode: Decoder<T>) {
    assert_eq!(to_json(&value).unwrap(), text);
    assert_eq!(decode(text.as_bytes()), Ok(value), "{text}");
}

/// `text` with `old`, which it holds once, replaced by `new`, is refused as malformed.
fn refused<T: Debug>(decode: Decoder<T>, text: &str, old: &str, new: &str) {
    assert_eq!(text.matches(old).count(), 1, "{old} in {text}");
    let edited = text.replacen(old, new, 1);
    let result = decode(edited.as_bytes());
    assert!(
        matches!(result, Err(WireError::Codec(_) | WireError::DuplicateKey)),
        "{edited}: {result:?}"
    );
}

/// An unknown member, a repeated version and another version are each refused.
fn refuses_what_every_document_does<T: Debug>(decode: Decoder<T>, text: &str) {
    let version = r#""format_version":3"#;
    refused(decode, text, version, r#""format_version":3,"extra":1"#);
    refused(
        decode,
        text,
        version,
        r#""format_version":3,"format_version":3"#,
    );
    refused(decode, text, version, r#""format_version":"3""#);
    for other in ["2", "4"] {
        let edited = text.replacen(version, &format!(r#""format_version":{other}"#), 1);
        let result = decode(edited.as_bytes());
        assert!(
            matches!(result, Err(WireError::UnsupportedVersion)),
            "{edited}: {result:?}"
        );
    }
}

/// Every way a 64-bit member holding `value` can be written that is not an exact `u64`.
fn refuses_inexact<T: Debug>(decode: Decoder<T>, text: &str, name: &str, value: u64) {
    let member = format!(r#""{name}":{value}"#);
    for bad in ["-1", "1.0", "1e3", "\"1\"", "null", "18446744073709551616"] {
        refused(decode, text, &member, &format!(r#""{name}":{bad}"#));
    }
}

// ---- refusal ------------------------------------------------------------------------------------

const BUSY: &str = concat!(
    r#"{"format_version":3,"refusal":"busy_reads","writer_age":{"status":"absent"},"#,
    r#""oldest_read_age":{"status":"present","age_ms":9007199254740993}}"#
);
const FAILED: &str = r#"{"format_version":3,"refusal":"failed","code":"IO_ERROR"}"#;
const PLAIN: &str = r#"{"format_version":3,"refusal":"cancelled"}"#;

fn ages() -> WireBusyAges {
    WireBusyAges {
        writer_age: WireObservedAge::Absent,
        oldest_read_age: WireObservedAge::Present { age_ms: WIDE },
    }
}

#[test]
fn every_refusal_round_trips() {
    use WireOperationRefusal as Refusal;
    let decode = decode_operation_refusal;
    for (refusal, word) in [
        (Refusal::AlreadyRunning, "already_running"),
        (Refusal::LimitReached, "limit_reached"),
        (Refusal::Cancelled, "cancelled"),
        (Refusal::ShuttingDown, "shutting_down"),
        (Refusal::NotConfigured, "not_configured"),
        (Refusal::InvalidLabel, "invalid_label"),
        (Refusal::DestinationExists, "destination_exists"),
    ] {
        let text = format!(r#"{{"format_version":3,"refusal":"{word}"}}"#);
        round_trips(refusal, &text, decode);
    }
    for (refusal, word) in [
        (Refusal::BusyScheduler(ages()), "busy_scheduler"),
        (Refusal::BusyWriter(ages()), "busy_writer"),
        (Refusal::BusyReads(ages()), "busy_reads"),
        (Refusal::WriteQueueFull(ages()), "write_queue_full"),
    ] {
        round_trips(refusal, &BUSY.replace("busy_reads", word), decode);
    }
    let unexamined = WireBusyAges {
        writer_age: WireObservedAge::NotExamined,
        ..ages()
    };
    round_trips(
        Refusal::BusyReads(unexamined),
        &BUSY.replace("absent", "not_examined"),
        decode,
    );
    let code = WireErrorCode::IoError;
    round_trips(Refusal::Failed { code }, FAILED, decode);
}

#[test]
fn a_refusal_is_decoded_strictly() {
    let decode = decode_operation_refusal;
    for text in [BUSY, FAILED, PLAIN] {
        refuses_what_every_document_does(decode, text);
    }
    refused(decode, PLAIN, "cancelled", "stopped");
    refused(decode, PLAIN, r#""cancelled""#, "null");
    refused(decode, PLAIN, r#","refusal":"cancelled""#, "");
    // Ages for a busy word only, and both of them; a code for `failed` only.
    refused(decode, BUSY, "busy_reads", "cancelled");
    refused(decode, FAILED, "failed", "cancelled");
    refused(decode, FAILED, r#","code":"IO_ERROR""#, "");
    refused(decode, FAILED, "IO_ERROR", "NEW_CODE");
    refused(
        decode,
        FAILED,
        r#""code""#,
        r#""writer_age":{"status":"absent"},"code""#,
    );
    refused(decode, BUSY, r#""writer_age":{"status":"absent"},"#, "");
    refused(
        decode,
        BUSY,
        r#""oldest_read_age""#,
        r#""code":"IO_ERROR","oldest_read_age""#,
    );
    refused(
        decode,
        BUSY,
        r#","oldest_read_age":{"status":"present","age_ms":9007199254740993}"#,
        "",
    );
    let absent = r#"{"status":"absent"}"#;
    refused(
        decode,
        BUSY,
        absent,
        r#"{"status":"absent","status":"absent"}"#,
    );
    refused(decode, BUSY, absent, "null");
    refused(decode, BUSY, absent, r#"{"status":"gone"}"#);
    refused(decode, BUSY, absent, r#"{"status":"absent","age_ms":1}"#);
    refused(decode, BUSY, absent, r#"{"status":"present"}"#);
    refused(decode, BUSY, r#""age_ms""#, r#""extra":1,"age_ms""#);
    refuses_inexact(decode, BUSY, "age_ms", WIDE);
}

// ---- compaction ---------------------------------------------------------------------------------

const COMPACTION_REQUEST: &str = r#"{"format_version":3}"#;
const COMPLETED: &str = concat!(
    r#"{"format_version":3,"end":"completed","work":"performed","waited_ms":12,"#,
    r#""duration_ms":9007199254740993,"#,
    r#""reclaimable_estimate_bytes":{"status":"available","bytes":4096},"#,
    r#""pending_compaction_bytes":{"status":"unavailable"},"#,
    r#""disk_headroom_bytes":{"status":"failed"},"cancellation":"before_each_step"}"#
);

fn completed() -> WireCompactionReport {
    WireCompactionReport {
        run_end: WireCompactionEnd::Completed {
            work: WireCompactionWork::Performed,
        },
        waited_ms: 12,
        duration_ms: WIDE,
        reclaimable_figure: WireFigure::Available { bytes: 4096 },
        pending_figure: WireFigure::Unavailable,
        headroom_figure: WireFigure::Failed,
    }
}

#[test]
fn compaction_documents_round_trip() {
    round_trips(
        WireCompactionRequest,
        COMPACTION_REQUEST,
        decode_compaction_request,
    );
    let decode = decode_compaction_report;
    round_trips(completed(), COMPLETED, decode);
    let already = WireCompactionReport {
        run_end: WireCompactionEnd::Completed {
            work: WireCompactionWork::AlreadyCompact,
        },
        ..completed()
    };
    round_trips(
        already,
        &COMPLETED.replace("performed", "already_compact"),
        decode,
    );
    for (files_changed, word) in [
        (WireFilesChanged::Yes, "yes"),
        (WireFilesChanged::No, "no"),
        (WireFilesChanged::Unknown, "unknown"),
    ] {
        let stopped = WireCompactionReport {
            run_end: WireCompactionEnd::Stopped { files_changed },
            ..completed()
        };
        let end = format!(r#""end":"stopped","files_changed":"{word}""#);
        let text = COMPLETED.replace(r#""end":"completed","work":"performed""#, &end);
        round_trips(stopped, &text, decode);
    }
}

#[test]
fn compaction_documents_are_decoded_strictly() {
    refuses_what_every_document_does(decode_compaction_request, COMPACTION_REQUEST);
    let decode = decode_compaction_report;
    refuses_what_every_document_does(decode, COMPLETED);
    refused(decode, COMPLETED, "completed", "paused");
    refused(decode, COMPLETED, "performed", "partly");
    refused(decode, COMPLETED, r#","work":"performed""#, "");
    refused(
        decode,
        COMPLETED,
        r#""waited_ms""#,
        r#""files_changed":"no","waited_ms""#,
    );
    refused(decode, COMPLETED, "completed", "stopped");
    let stopped = COMPLETED.replace(r#""completed""#, r#""stopped""#).replace(
        r#""work":"performed""#,
        r#""files_changed":"no","work":"performed""#,
    );
    assert!(matches!(
        decode(stopped.as_bytes()),
        Err(WireError::Codec(_))
    ));
    refused(decode, COMPLETED, "before_each_step", "any_time");
    refused(decode, COMPLETED, r#""waited_ms":12,"#, "");
    refused(
        decode,
        COMPLETED,
        r#"{"status":"available","bytes":4096}"#,
        "4096",
    );
    refused(decode, COMPLETED, r#","bytes":4096"#, "");
    refused(
        decode,
        COMPLETED,
        r#""unavailable""#,
        r#""unavailable","bytes":1"#,
    );
    refused(decode, COMPLETED, r#""failed""#, r#""failed","cause":"x""#);
    refused(decode, COMPLETED, r#""failed""#, r#""lost""#);
    refuses_inexact(decode, COMPLETED, "waited_ms", 12);
    refuses_inexact(decode, COMPLETED, "duration_ms", WIDE);
    refuses_inexact(decode, COMPLETED, "bytes", 4096);
}

// ---- backup -------------------------------------------------------------------------------------

const BACKUP_REQUEST: &str = r#"{"format_version":3,"label":"nightly-1"}"#;
const BACKUP: &str = concat!(
    r#"{"format_version":3,"database_id":"00000000000000000000000000001234","#,
    r#""commit_seq":9007199254740993,"schema_version":5,"size_bytes":1048576,"#,
    r#""method":"online","shares_files":true,"files_linked":7,"files_copied":2,"#,
    r#""new_table_file_observed":false,"elapsed_ms":40,"lane_held_ms":3}"#
);

fn backup() -> WireBackupReport {
    WireBackupReport {
        database_id: DatabaseId(0x1234),
        commit_seq: WIDE,
        store_schema: 5,
        size_bytes: 1_048_576,
        files_linked: 7,
        files_copied: 2,
        new_table_file_observed: false,
        elapsed_ms: 40,
        lane_held_ms: 3,
    }
}

#[test]
fn backup_documents_round_trip() {
    let request = WireBackupRequest {
        label: "nightly-1".to_owned(),
    };
    round_trips(request, BACKUP_REQUEST, decode_backup_request);
    round_trips(backup(), BACKUP, decode_backup_report);
    let copied = WireBackupReport {
        files_linked: 0,
        new_table_file_observed: true,
        ..backup()
    };
    let text = BACKUP
        .replace(r#""shares_files":true"#, r#""shares_files":false"#)
        .replace(r#""files_linked":7"#, r#""files_linked":0"#)
        .replace(
            r#""new_table_file_observed":false"#,
            r#""new_table_file_observed":true"#,
        );
    round_trips(copied, &text, decode_backup_report);
}

#[test]
fn backup_documents_are_decoded_strictly() {
    refuses_what_every_document_does(decode_backup_request, BACKUP_REQUEST);
    refused(decode_backup_request, BACKUP_REQUEST, r#""nightly-1""#, "1");
    refused(
        decode_backup_request,
        BACKUP_REQUEST,
        r#","label":"nightly-1""#,
        "",
    );

    let decode = decode_backup_report;
    refuses_what_every_document_does(decode, BACKUP);
    refused(decode, BACKUP, "online", "offline");
    refused(decode, BACKUP, "true", "false");
    refused(decode, BACKUP, "true", "1");
    refused(decode, BACKUP, "false", "null");
    refused(
        decode,
        BACKUP,
        r#""lane_held_ms":3"#,
        r#""lane_held_ms":null"#,
    );
    refused(decode, BACKUP, r#","lane_held_ms":3"#, "");
    refused(
        decode,
        BACKUP,
        r#""schema_version":5"#,
        r#""schema_version":4294967296"#,
    );
    for bad in ["1234", "0000000000000000000000000000ABCD"] {
        let edited = BACKUP.replace("00000000000000000000000000001234", bad);
        let result = decode(edited.as_bytes());
        assert!(
            matches!(result, Err(WireError::InvalidEntity)),
            "{result:?}"
        );
    }
    for (name, value) in [
        ("commit_seq", WIDE),
        ("size_bytes", 1_048_576),
        ("files_linked", 7),
        ("files_copied", 2),
        ("elapsed_ms", 40),
        ("lane_held_ms", 3),
    ] {
        refuses_inexact(decode, BACKUP, name, value);
    }
}
