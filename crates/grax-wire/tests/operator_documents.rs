//! The operator documents: each form byte for byte and back, and what each decoder refuses.

use std::fmt::Debug;

use grax_wire::{
    decode_operation_refusal, to_json, WireBusyAges, WireError, WireErrorCode, WireObservedAge,
    WireOperationRefusal,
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
