//! JSON floats are read correctly rounded, so every finite `f64` round-trips bit-exactly, as a
//! cell and as a request parameter.

use grax_wire::{decode_request, from_json, to_json, WireCell, WireError};
use proptest::num::f64::{NEGATIVE, NORMAL, POSITIVE, SUBNORMAL, ZERO};
use proptest::prelude::*;

/// A request body whose one parameter is spelled `param`.
fn request_body(param: &str) -> String {
    format!(
        r#"{{"query_handle":"AAECAwQFBgcICQoLDA0ODw","requested_deadline":null,"statement":"RETURN $p","params":{{"p":{param}}},"mode":"read","framing":"json","format_version":2}}"#
    )
}

fn float_bits(cell: &WireCell) -> u64 {
    match cell {
        WireCell::Float(f) => f.to_bits(),
        other => panic!("not a float: {other:?}"),
    }
}

/// `text` decoded as a cell and as a request parameter; both must agree.
fn decode_both(text: &str) -> Result<u64, WireError> {
    let cell = from_json::<WireCell>(text).map(|cell| float_bits(&cell));
    let param = decode_request(request_body(text).as_bytes())
        .map(|request| float_bits(&request.params["p"]));
    match (cell, param) {
        (Ok(cell), Ok(param)) => {
            assert_eq!(cell, param, "{text}");
            Ok(cell)
        }
        // A codec message carries a position, which differs between the two documents.
        (Err(WireError::Codec(cell)), Err(WireError::Codec(param))) => {
            let reason = |message: &str| message.split(" at line ").next().unwrap().to_owned();
            assert_eq!(reason(&cell), reason(&param), "{text}");
            Err(WireError::Codec(reason(&cell)))
        }
        (cell, param) => {
            assert_eq!(cell, param, "{text}");
            cell
        }
    }
}

#[test]
fn full_precision_decimals_decode_to_the_nearest_double() {
    for (text, expected) in [
        ("985.6906946328695", 985.6906946328695_f64),
        ("212.91890726713459", 212.91890726713459),
        ("479.60756426982596", 479.60756426982596),
        ("1.0715660391465826e-75", 1.0715660391465826e-75),
    ] {
        assert_eq!(decode_both(text), Ok(expected.to_bits()), "{text}");
        let encoded = to_json(&WireCell::Float(expected)).unwrap();
        assert_eq!(decode_both(&encoded), Ok(expected.to_bits()), "{encoded}");
    }
}

#[test]
fn range_edges_round_to_nearest() {
    assert_eq!(
        decode_both("1.7976931348623158e308"),
        Ok(f64::MAX.to_bits())
    );
    assert_eq!(
        decode_both("1.79769313486231581e308"),
        Err(WireError::Codec("number out of range".to_owned()))
    );
    assert_eq!(
        decode_both("-2.4703282292062328e-324"),
        Ok((-f64::from_bits(1)).to_bits())
    );
    // Rounds to -0.0, which has no native spelling.
    assert_eq!(
        decode_both("-2.4703282292062327e-324"),
        Err(WireError::InvalidEnvelope)
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    #[test]
    fn every_finite_float_round_trips_bit_exactly(
        f in POSITIVE | NEGATIVE | NORMAL | SUBNORMAL | ZERO,
    ) {
        let json = to_json(&WireCell::Float(f)).unwrap();
        prop_assert_eq!(decode_both(&json), Ok(f.to_bits()), "{}", json);
    }
}

#[test]
fn negative_zero_round_trips_through_its_tag() {
    let json = to_json(&WireCell::Float(-0.0)).unwrap();
    assert_eq!(json, r#"{"$grax":"f64","v":"-0"}"#);
    assert_eq!(decode_both(&json), Ok((-0.0_f64).to_bits()));
}
