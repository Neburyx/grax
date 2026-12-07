//! Criterion 3b: the plan document — depth bound, canonical `time_coarse`, omitted `profile`
//! (spec :317-365).

use grax_wire::{
    from_json, to_json, WireError, WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile,
    MAX_NESTING_DEPTH,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Holder {
    plan: WirePlanDocument,
}

fn spec() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/wire-format.md");
    std::fs::read_to_string(path).expect("read spec/wire-format.md")
}

fn node(id: u64, name: &str, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        id,
        name: name.to_owned(),
        args: vec![],
        children,
        profile: None,
    }
}

fn arg(name: &str, value: &str) -> WirePlanArg {
    WirePlanArg {
        name: name.to_owned(),
        value: value.to_owned(),
    }
}

fn profile(rows: u64, work: u64, time_coarse: &str) -> Option<WirePlanProfile> {
    Some(WirePlanProfile {
        rows,
        work,
        time_coarse: time_coarse.to_owned(),
    })
}

/// A single-segment plan whose deepest node sits at `depth`.
fn chain(depth: usize) -> WirePlanDocument {
    let mut root = node(depth as u64, "Leaf", vec![]);
    for id in (0..depth as u64).rev() {
        root = node(id, "Nested", vec![root]);
    }
    WirePlanDocument {
        segments: vec![root],
    }
}

fn with_time(time_coarse: &str) -> String {
    format!(
        r#"{{"segments":[{{"id":0,"name":"N","args":[],"children":[],"profile":{{"rows":1,"work":2,"time_coarse":{time_coarse}}}}}]}}"#
    )
}

#[test]
fn spec_and_gate_plans_round_trip_byte_exact() {
    let explain = WirePlanDocument {
        segments: vec![WirePlanNode {
            args: vec![arg("distinct", "false")],
            ..node(0, "Projection", vec![node(1, "LabelScan", vec![])])
        }],
    };
    let profiled = WirePlanDocument {
        segments: vec![WirePlanNode {
            profile: profile(1, 0, "294750"),
            ..node(
                0,
                "Create",
                vec![WirePlanNode {
                    profile: profile(1, 0, "458"),
                    ..node(1, "Unit", vec![])
                }],
            )
        }],
    };
    let gate = WirePlanDocument {
        segments: vec![WirePlanNode {
            args: vec![arg("second", "2"), arg("first", "1")],
            profile: profile(3, 5, "12000000345"),
            ..node(7, "Root", vec![node(8, "Child", vec![])])
        }],
    };
    let spec = spec();
    let cases = [
        (
            r#"{"segments":[{"id":0,"name":"Projection","args":[{"name":"distinct","value":"false"}],"children":[{"id":1,"name":"LabelScan","args":[],"children":[]}]}]}"#,
            explain,
            true,
        ),
        (
            r#"{"segments":[{"id":0,"name":"Create","args":[],"children":[{"id":1,"name":"Unit","args":[],"children":[],"profile":{"rows":1,"work":0,"time_coarse":"458"}}],"profile":{"rows":1,"work":0,"time_coarse":"294750"}}]}"#,
            profiled,
            true,
        ),
        // phase5_gate.rs:8456: arg order kept, the child's absent profile omitted.
        (
            r#"{"segments":[{"id":7,"name":"Root","args":[{"name":"second","value":"2"},{"name":"first","value":"1"}],"children":[{"id":8,"name":"Child","args":[],"children":[]}],"profile":{"rows":3,"work":5,"time_coarse":"12000000345"}}]}"#,
            gate,
            false,
        ),
    ];
    for (json, document, in_spec) in cases {
        assert!(!in_spec || spec.contains(json), "not in the spec: {json}");
        assert_eq!(from_json::<WirePlanDocument>(json), Ok(document.clone()));
        assert_eq!(to_json(&document).as_deref(), Ok(json));
        let held = format!(r#"{{"plan":{json}}}"#);
        assert_eq!(
            from_json::<Holder>(&held),
            Ok(Holder {
                plan: document.clone()
            })
        );
        assert_eq!(to_json(&Holder { plan: document }), Ok(held));
    }
}

#[test]
fn time_coarse_is_a_canonical_u128_string() {
    let u128_max = u128::MAX.to_string();
    for accepted in ["18446744073709551617", "12000000345", "0", &u128_max] {
        let json = with_time(&format!("\"{accepted}\""));
        let document = from_json::<WirePlanDocument>(&json).expect(accepted);
        assert_eq!(
            document.segments[0].profile,
            profile(1, 2, accepted),
            "{accepted}"
        );
        assert_eq!(to_json(&document), Ok(json));
    }
    for refused in [
        r#""012""#,
        r#""+1""#,
        r#""""#,
        r#""1.0""#,
        r#""-1""#,
        r#"" 1""#,
        r#""1e3""#,
        r#""340282366920938463463374607431768211456""#,
        "12",
        "null",
    ] {
        assert!(
            matches!(
                from_json::<WirePlanDocument>(&with_time(refused)),
                Err(WireError::Codec(_))
            ),
            "{refused}"
        );
    }
}

#[test]
fn absent_profile_is_omitted_never_null() {
    let document = WirePlanDocument {
        segments: vec![node(0, "N", vec![])],
    };
    let json = r#"{"segments":[{"id":0,"name":"N","args":[],"children":[]}]}"#;
    assert_eq!(to_json(&document).as_deref(), Ok(json));
    assert_eq!(from_json::<WirePlanDocument>(json), Ok(document));
    assert!(matches!(
        from_json::<WirePlanDocument>(
            r#"{"segments":[{"id":0,"name":"N","args":[],"children":[],"profile":null}]}"#
        ),
        Err(WireError::Codec(_))
    ));
}

/// The JSON of `chain(depth)`'s single segment, written by hand so an over-deep document needs no
/// encoder (the checked encode refuses one).
fn chain_segment_json(depth: usize) -> String {
    let opening: String = (0..depth)
        .map(|id| format!(r#"{{"id":{id},"name":"Nested","args":[],"children":["#))
        .collect();
    format!(
        r#"{opening}{{"id":{depth},"name":"Leaf","args":[],"children":[]}}{}"#,
        "]}".repeat(depth)
    )
}

fn chain_json(depth: usize) -> String {
    format!(r#"{{"segments":[{}]}}"#, chain_segment_json(depth))
}

#[test]
fn plan_depth_64_is_accepted_and_65_rejected() {
    let at_limit = chain(MAX_NESTING_DEPTH);
    let json = to_json(&at_limit).expect("a 64-deep plan encodes");
    assert_eq!(json, chain_json(MAX_NESTING_DEPTH));
    assert!(
        serde_json::from_str::<serde_json::Value>(&json).is_err(),
        "nests past serde_json's recursion limit"
    );
    assert_eq!(from_json::<WirePlanDocument>(&json), Ok(at_limit.clone()));
    assert_eq!(at_limit.validate(), Ok(()));

    let over = chain(MAX_NESTING_DEPTH + 1);
    assert_eq!(to_json(&over), Err(WireError::NestingTooDeep));
    assert_eq!(
        from_json::<WirePlanDocument>(&chain_json(MAX_NESTING_DEPTH + 1)),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(over.validate(), Err(WireError::NestingTooDeep));

    // Each segment root is depth 0: a deep segment after a shallow one is still accepted.
    let shallow = r#"{"id":99,"name":"Shallow","args":[],"children":[]}"#;
    let mut two = chain(MAX_NESTING_DEPTH);
    two.segments.insert(0, node(99, "Shallow", vec![]));
    let json = to_json(&two).expect("each segment is within the bound");
    assert_eq!(
        json,
        format!(
            r#"{{"segments":[{shallow},{}]}}"#,
            chain_segment_json(MAX_NESTING_DEPTH)
        )
    );
    assert_eq!(from_json::<WirePlanDocument>(&json), Ok(two.clone()));
    assert_eq!(two.validate(), Ok(()));
    two.segments
        .push(chain(MAX_NESTING_DEPTH + 1).segments.remove(0));
    assert_eq!(to_json(&two), Err(WireError::NestingTooDeep));
    let json = format!(
        r#"{{"segments":[{shallow},{},{}]}}"#,
        chain_segment_json(MAX_NESTING_DEPTH),
        chain_segment_json(MAX_NESTING_DEPTH + 1)
    );
    assert_eq!(
        from_json::<WirePlanDocument>(&json),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(two.validate(), Err(WireError::NestingTooDeep));

    let very_deep = format!(
        r#"{{"segments":[{}{}]}}"#,
        r#"{"id":0,"name":"N","args":[],"children":["#.repeat(10_000),
        "]}".repeat(10_000)
    );
    assert_eq!(
        from_json::<WirePlanDocument>(&very_deep),
        Err(WireError::NestingTooDeep)
    );
}

#[test]
fn plan_structure_faults() {
    let duplicates = [
        r#"{"segments":[],"segments":[]}"#,
        r#"{"segments":[{"id":0,"id":0,"name":"N","args":[],"children":[]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[{"name":"a","name":"b","value":"v"}],"children":[]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[],"children":[],"profile":{"rows":1,"rows":1,"work":0,"time_coarse":"0"}}]}"#,
    ];
    for json in duplicates {
        assert_eq!(
            from_json::<WirePlanDocument>(json),
            Err(WireError::DuplicateKey),
            "{json}"
        );
    }
    let malformed = [
        r#"{"segments":[],"extra":1}"#,
        r#"{}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[],"children":[],"extra":1}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[{"name":"a"}],"children":[]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[],"children":[],"profile":{"rows":1,"work":0}}]}"#,
        r#"{"segments":[{"id":-1,"name":"N","args":[],"children":[]}]}"#,
        r#"{"segments":[{"id":1.5,"name":"N","args":[],"children":[]}]}"#,
        r#"{"segments":[{"id":"1","name":"N","args":[],"children":[]}]}"#,
        r#"{"segments":[1]}"#,
        // serde's array form of a struct, at every plan object level.
        r#"[[]]"#,
        r#"{"segments":[[0,"Scan",[],[]]]}"#,
        r#"{"segments":[[0,"Scan",[],[],null]]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[["a","v"]],"children":[]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[],"children":[],"profile":[1,0,"0"]}]}"#,
        r#"{"segments":[{"id":0,"name":"N","args":[],"children":[[1,"C",[],[],null]]}]}"#,
    ];
    for json in malformed {
        assert!(
            matches!(
                from_json::<WirePlanDocument>(json),
                Err(WireError::Codec(_))
            ),
            "{json}"
        );
    }
}
