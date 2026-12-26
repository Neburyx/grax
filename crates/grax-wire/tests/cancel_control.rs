//! Criterion 2b: `decode_cancel_request` (spec :237-252), control metadata bounds, and the
//! acknowledgement.

use grax_wire::WIRE_VERSION;
use std::collections::BTreeMap;

use grax_core::ErrorCode;
use grax_wire::{
    decode_cancel_request, from_json, to_json, WireCancelRequest, WireCancelResponse,
    WireControlMetadata, WireError, WireQueryHandle, WireVersion, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES,
};

/// spec :242.
const SPEC_CANCEL: &str =
    r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","control":{"reserved":{}}}"#;

const HANDLE: &str = "AAAAAAAAAAAAAAAAAAAAAA";

fn decode(text: &str) -> Result<WireCancelRequest, WireError> {
    decode_cancel_request(text.as_bytes())
}

/// A cancel body at `version` whose `handle` and `control` members are the given raw JSON (`None`
/// omits the member).
fn cancel(version: u32, handle: Option<&str>, control: Option<&str>) -> String {
    let mut members = vec![format!(r#""format_version":{version}"#)];
    members.extend(handle.map(|h| format!(r#""handle":{h}"#)));
    members.extend(control.map(|c| format!(r#""control":{c}"#)));
    format!("{{{}}}", members.join(","))
}

fn quoted(text: &str) -> String {
    format!("\"{text}\"")
}

/// A control member whose `reserved` object is the given raw member list.
fn reserved(members: &str) -> String {
    format!(r#"{{"reserved":{{{members}}}}}"#)
}

fn entries(count: usize) -> BTreeMap<String, String> {
    (0..count)
        .map(|i| (format!("k{i}"), "v".to_owned()))
        .collect()
}

fn reserved_json(map: &BTreeMap<String, String>) -> String {
    format!(
        r#"{{"reserved":{}}}"#,
        serde_json::to_string(map).expect("encode map")
    )
}

fn metadata(map: BTreeMap<String, String>) -> WireControlMetadata {
    WireControlMetadata::new(map).expect("bounded metadata")
}

#[test]
fn cancel_version_is_checked_first() {
    let handle = quoted(HANDLE);
    let over_bound = reserved_json(&entries(MAX_CAPABILITY_METADATA_ENTRIES + 1));
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let bodies = [
            cancel(version, Some(r#""bad""#), None),
            cancel(version, None, None),
            cancel(version, Some(&handle), Some(&over_bound)),
            cancel(version, Some(&handle), Some(&reserved(r#""k":1"#))),
            cancel(
                version,
                Some(&handle),
                Some(&reserved(r#""k":"a","k":"b""#)),
            ),
            format!(r#"{{"format_version":{version},"handle":{handle},"extra":1}}"#),
            format!(r#"{{"format_version":{version},"handle":{handle},"handle":{handle}}}"#),
        ];
        for body in bodies {
            assert_eq!(decode(&body), Err(WireError::UnsupportedVersion), "{body}");
        }
    }
    let codec_bodies = [
        r#"{not valid json"#,
        r#"{"handle":"AAAAAAAAAAAAAAAAAAAAAA"}"#,
        r#"[2]"#,
        r#"{"format_version":"3","handle":"AAAAAAAAAAAAAAAAAAAAAA"}"#,
        r#"{"format_version":4,"handle":"AAAAAAAAAAAAAAAAAAAAAA"} trailing"#,
        "",
    ];
    for body in codec_bodies {
        assert!(matches!(decode(body), Err(WireError::Codec(_))), "{body}");
    }
    assert!(matches!(
        decode_cancel_request(b"{\"format_version\":3,\"handle\":\"\xff\"}"),
        Err(WireError::Codec(_))
    ));
}

#[test]
fn cancel_handle_is_canonical() {
    let a21b = quoted(&format!("{}B", "A".repeat(21)));
    let short = quoted(&"A".repeat(21));
    let padded = quoted(&format!("{}==", "A".repeat(22)));
    let plus = quoted(&format!("{}+", "A".repeat(21)));
    let cases: [Option<&str>; 9] = [
        None,
        Some("null"),
        Some("5"),
        Some("[]"),
        Some("{}"),
        Some(&short),
        Some(&a21b),
        Some(&padded),
        Some(&plus),
    ];
    for handle in cases {
        let result = decode(&cancel(WIRE_VERSION.0, handle, None));
        assert_eq!(result, Err(WireError::InvalidQueryHandle), "{handle:?}");
        assert_eq!(
            WireError::InvalidQueryHandle.code(),
            ErrorCode::InvalidArgument
        );
    }
    // The handle is checked before the control member.
    assert_eq!(
        decode(&cancel(
            WIRE_VERSION.0,
            Some("null"),
            Some(&reserved(r#""k":1"#))
        )),
        Err(WireError::InvalidQueryHandle)
    );
}

#[test]
fn cancel_request_round_trips_byte_exact() {
    let expected = WireCancelRequest {
        format_version: WireVersion::CURRENT,
        handle: WireQueryHandle::from_bytes([0; 16]),
        control: WireControlMetadata::default(),
    };
    assert_eq!(decode(SPEC_CANCEL), Ok(expected.clone()));
    assert_eq!(
        from_json::<WireCancelRequest>(SPEC_CANCEL),
        Ok(expected.clone())
    );
    assert_eq!(to_json(&expected).as_deref(), Ok(SPEC_CANCEL));

    // Absent `control` is the default, on the strict and the lax path.
    let without = cancel(WIRE_VERSION.0, Some(&quoted(HANDLE)), None);
    assert_eq!(decode(&without), Ok(expected.clone()));
    assert_eq!(from_json::<WireCancelRequest>(&without), Ok(expected));

    let populated = WireCancelRequest {
        format_version: WireVersion::CURRENT,
        handle: WireQueryHandle::from_bytes([0xFF; 16]),
        control: metadata(BTreeMap::from([
            ("a".to_owned(), "1".to_owned()),
            ("sentinel".to_owned(), "S3A_B".to_owned()),
        ])),
    };
    let json = r#"{"format_version":3,"handle":"_____________________w","control":{"reserved":{"a":"1","sentinel":"S3A_B"}}}"#;
    assert_eq!(to_json(&populated).as_deref(), Ok(json));
    assert_eq!(decode(json), Ok(populated.clone()));
    assert_eq!(from_json::<WireCancelRequest>(json), Ok(populated));

    // Members decode in any order and with whitespace.
    let reordered = r#" { "control" : { "reserved" : { } } , "handle" : "AAAAAAAAAAAAAAAAAAAAAA" , "format_version" : 3 } "#;
    assert_eq!(
        decode(reordered).map(|r| r.handle),
        Ok(WireQueryHandle::from_bytes([0; 16]))
    );

    // The request serializes its held version; the strict decoder then refuses it.
    let held = WireCancelRequest {
        format_version: WireVersion(1),
        handle: WireQueryHandle::from_bytes([0; 16]),
        control: WireControlMetadata::default(),
    };
    let json = to_json(&held).expect("encode held version");
    assert_eq!(
        json,
        r#"{"format_version":1,"handle":"AAAAAAAAAAAAAAAAAAAAAA","control":{"reserved":{}}}"#
    );
    assert_eq!(decode(&json), Err(WireError::UnsupportedVersion));
}

#[test]
fn control_bounds_on_new_and_decode() {
    let handle = quoted(HANDLE);
    let decode_control =
        |control: &str| decode(&cancel(WIRE_VERSION.0, Some(&handle), Some(control)));
    let key = |len: usize| "k".repeat(len);
    let value = |len: usize| "v".repeat(len);
    let at_limit = [
        entries(MAX_CAPABILITY_METADATA_ENTRIES),
        BTreeMap::from([(key(MAX_CAPABILITY_METADATA_KEY_BYTES), "v".to_owned())]),
        BTreeMap::from([("k".to_owned(), value(MAX_CAPABILITY_METADATA_VALUE_BYTES))]),
        BTreeMap::from([(String::new(), String::new())]),
        BTreeMap::new(),
    ];
    for map in at_limit {
        let control = WireControlMetadata::new(map.clone()).expect("within every bound");
        assert_eq!(
            decode_control(&reserved_json(&map)).map(|r| r.control),
            Ok(control.clone())
        );
        assert_eq!(
            to_json(&control).as_deref(),
            Ok(reserved_json(&map).as_str())
        );
    }
    let over = [
        entries(MAX_CAPABILITY_METADATA_ENTRIES + 1),
        BTreeMap::from([(key(MAX_CAPABILITY_METADATA_KEY_BYTES + 1), "v".to_owned())]),
        BTreeMap::from([(
            "k".to_owned(),
            value(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
        )]),
    ];
    for map in over {
        assert_eq!(
            WireControlMetadata::new(map.clone()),
            Err(WireError::InvalidMetadata)
        );
        assert_eq!(
            decode_control(&reserved_json(&map)),
            Err(WireError::InvalidMetadata)
        );
        assert_eq!(
            from_json::<WireControlMetadata>(&reserved_json(&map)),
            Err(WireError::InvalidMetadata)
        );
    }

    // Bytes are counted on the decoded string: each `é` escape is 6 span bytes, 2 decoded.
    let half = MAX_CAPABILITY_METADATA_KEY_BYTES / 2;
    let escaped = |chars: usize| reserved(&format!(r#""{}":"v""#, r"é".repeat(chars)));
    assert_eq!(
        decode_control(&escaped(half)).map(|r| r.control),
        Ok(metadata(BTreeMap::from([(
            "é".repeat(half),
            "v".to_owned()
        )])))
    );
    assert_eq!(
        decode_control(&escaped(half + 1)),
        Err(WireError::InvalidMetadata)
    );
    let escaped_value = |chars: usize| reserved(&format!(r#""k":"{}""#, r"é".repeat(chars)));
    let half = MAX_CAPABILITY_METADATA_VALUE_BYTES / 2;
    assert!(decode_control(&escaped_value(half)).is_ok());
    assert_eq!(
        decode_control(&escaped_value(half + 1)),
        Err(WireError::InvalidMetadata)
    );
    assert_eq!(
        WireError::InvalidMetadata.code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn control_shape_faults() {
    let handle = quoted(HANDLE);
    let strict = |control: &str| decode(&cancel(WIRE_VERSION.0, Some(&handle), Some(control)));
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));

    let duplicates = [
        reserved(r#""k":"a","k":"b""#),
        r#"{"reserved":{},"reserved":{}}"#.to_owned(),
    ];
    for control in &duplicates {
        assert_eq!(strict(control), Err(WireError::DuplicateKey), "{control}");
        assert_eq!(
            from_json::<WireControlMetadata>(control),
            Err(WireError::DuplicateKey),
            "{control}"
        );
    }

    for value in ["1", "null", "true", "[]", "{}", r#"{"a":1,"a":2}"#, &deep] {
        let control = reserved(&format!(r#""k":{value}"#));
        assert_eq!(strict(&control), Err(WireError::InvalidMetadata), "{value}");
        assert_eq!(
            from_json::<WireControlMetadata>(&control),
            Err(WireError::InvalidMetadata),
            "{value}"
        );
    }

    // Unknown siblings of `reserved` are accepted (U-19).
    let sibling = r#"{"reserved":{"k":"v"},"future":[1,{"x":null}]}"#;
    let expected = metadata(BTreeMap::from([("k".to_owned(), "v".to_owned())]));
    assert_eq!(strict(sibling).map(|r| r.control), Ok(expected.clone()));
    assert_eq!(from_json::<WireControlMetadata>(sibling), Ok(expected));

    let malformed = [
        "null",
        "[]",
        r#""x""#,
        "1",
        r#"[{}]"#,
        r#"[{"k":"v"}]"#,
        "{}",
        r#"{"reserved":null}"#,
        r#"{"reserved":[]}"#,
        r#"{"reserved":[["k","v"]]}"#,
    ];
    for control in malformed {
        assert!(
            matches!(strict(control), Err(WireError::Codec(_))),
            "{control}"
        );
        assert!(
            matches!(
                from_json::<WireControlMetadata>(control),
                Err(WireError::Codec(_))
            ),
            "{control}"
        );
    }

    // No error text echoes the request.
    let sentinel = "ECHO_SENTINEL";
    for control in [
        format!(r#"{{"{sentinel}":1}}"#),
        format!(r#"{{"reserved":"{sentinel}"}}"#),
        reserved(&format!(r#""k":{{"{sentinel}":1}}"#)),
    ] {
        let error = strict(&control).expect_err("rejected");
        assert!(!error.to_string().contains(sentinel), "{error}");
    }

    // Unknown top-level members are refused after the handle and control are checked.
    let extra = format!(r#"{{"format_version":3,"handle":{handle},"{sentinel}":1}}"#);
    let error = decode(&extra).expect_err("unknown member");
    assert!(matches!(&error, WireError::Codec(m) if !m.contains(sentinel)));
    let extra_bad_control = format!(
        r#"{{"format_version":3,"handle":{handle},"control":{},"extra":1}}"#,
        reserved(r#""k":1"#)
    );
    assert_eq!(decode(&extra_bad_control), Err(WireError::InvalidMetadata));
}

#[test]
fn cancel_ack_is_stamped_and_byte_exact() {
    let ack = WireCancelResponse {
        format_version: WireVersion::CURRENT,
    };
    // http.rs:2584
    let json = r#"{"format_version":3}"#;
    assert_eq!(to_json(&ack).as_deref(), Ok(json));
    assert_eq!(from_json::<WireCancelResponse>(json), Ok(ack));
    for held in [WireVersion(1), WireVersion(u32::MAX)] {
        assert_eq!(
            to_json(&WireCancelResponse {
                format_version: held
            })
            .as_deref(),
            Ok(json)
        );
    }
}
