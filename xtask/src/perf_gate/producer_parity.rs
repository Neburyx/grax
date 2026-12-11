//! Structural parity between the evidence reader and the server's evidence producer.
//!
//! xtask cannot depend on the bench target that owns the producer's types, so this test parses the
//! producer's `metadata.rs`, `evidence.rs` and `observation.rs` and the reader's `evidence.rs` with syn
//! and renders every mirrored type to a normalized shape: its kind, its serde container attributes,
//! and each variant and field in order with its type and serde attributes. Visibility and the derive
//! list are not compared; the reader derives `Deserialize` only, and both sides must derive it.
//!
//! Exactly two differences are allowlisted, each applied as an exact edit that must match once: the
//! producer's `EvidenceSchemaVersion` newtype (a bare `u32` on the wire) is the reader's `u32` on
//! `EvidenceRecord::schema_version`, and the reader's `ObservationCoordinate` denies unknown fields on
//! its container. Anything else fails, naming the type and the first differing line.

use std::collections::BTreeMap;

use crate::feature_policy::workspace_root;

const PRODUCER: [&str; 3] = [
    "crates/grax-server/benches/phase5_protocol/metadata.rs",
    "crates/grax-server/benches/phase5_protocol/evidence.rs",
    "crates/grax-server/benches/phase5_protocol/observation.rs",
];
const READER: &str = "xtask/src/perf_gate/evidence.rs";

/// Every type the reader mirrors.
const MIRRORED: [&str; 11] = [
    "ReproducibilityMetadata",
    "EvidenceSubject",
    "LatencyEvidence",
    "ThroughputEvidence",
    "MemoryEvidence",
    "LargerThanCacheEvidence",
    "WorkloadTermination",
    "EvidenceKind",
    "EvidenceRecord",
    "ObservationCoordinate",
    "Observation",
];

const DENY_UNKNOWN: &str = "container serde(deny_unknown_fields)";

fn normalize(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn render_type(ty: &syn::Type) -> String {
    match ty {
        syn::Type::Path(path) if path.qself.is_none() => path
            .path
            .segments
            .iter()
            .map(|segment| match &segment.arguments {
                syn::PathArguments::None => segment.ident.to_string(),
                syn::PathArguments::AngleBracketed(args) => {
                    let args = args
                        .args
                        .iter()
                        .map(|arg| match arg {
                            syn::GenericArgument::Type(ty) => render_type(ty),
                            _ => "<unsupported generic argument>".to_owned(),
                        })
                        .collect::<Vec<_>>();
                    format!("{}<{}>", segment.ident, args.join(", "))
                }
                syn::PathArguments::Parenthesized(_) => "<unsupported path arguments>".to_owned(),
            })
            .collect::<Vec<_>>()
            .join("::"),
        _ => "<unsupported type>".to_owned(),
    }
}

/// Each `serde(..)` attribute, normalized; other attributes (docs, derives) are not part of the shape.
fn serde_attrs(attrs: &[syn::Attribute]) -> Vec<String> {
    attrs
        .iter()
        .filter_map(|attr| match &attr.meta {
            syn::Meta::List(list) if list.path.is_ident("serde") => {
                Some(format!("serde({})", normalize(&list.tokens.to_string())))
            }
            _ => None,
        })
        .collect()
}

fn derives_deserialize(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("derive")
            && attr
                .parse_args_with(
                    syn::punctuated::Punctuated::<syn::Path, syn::Token![,]>::parse_terminated,
                )
                .is_ok_and(|paths| {
                    paths.iter().any(|path| {
                        path.segments
                            .last()
                            .is_some_and(|s| s.ident == "Deserialize")
                    })
                })
    })
}

fn render_fields(prefix: &str, fields: &syn::Fields, shape: &mut Vec<String>) {
    match fields {
        syn::Fields::Named(named) => {
            for field in &named.named {
                let name = field.ident.as_ref().expect("a named field");
                shape.push(format!("{prefix}field {name}: {}", render_type(&field.ty)));
                for attr in serde_attrs(&field.attrs) {
                    shape.push(format!("{prefix}field {name} {attr}"));
                }
            }
        }
        syn::Fields::Unnamed(unnamed) => {
            for (at, field) in unnamed.unnamed.iter().enumerate() {
                shape.push(format!("{prefix}field {at}: {}", render_type(&field.ty)));
                for attr in serde_attrs(&field.attrs) {
                    shape.push(format!("{prefix}field {at} {attr}"));
                }
            }
        }
        syn::Fields::Unit => {}
    }
}

/// Every top-level struct and enum in one source, rendered to its shape and keyed by name.
fn shapes(path: &str, source: &str) -> BTreeMap<String, Vec<String>> {
    let parsed = syn::parse_file(source).unwrap_or_else(|error| panic!("{path} parses: {error}"));
    let mut out = BTreeMap::new();
    for item in parsed.items {
        let (name, attrs, shape) = match &item {
            syn::Item::Struct(item) => {
                let mut shape = vec!["struct".to_owned()];
                for attr in serde_attrs(&item.attrs) {
                    shape.push(format!("container {attr}"));
                }
                render_fields("", &item.fields, &mut shape);
                (item.ident.to_string(), &item.attrs, shape)
            }
            syn::Item::Enum(item) => {
                let mut shape = vec!["enum".to_owned()];
                for attr in serde_attrs(&item.attrs) {
                    shape.push(format!("container {attr}"));
                }
                for variant in &item.variants {
                    shape.push(format!("variant {}", variant.ident));
                    for attr in serde_attrs(&variant.attrs) {
                        shape.push(format!("variant {} {attr}", variant.ident));
                    }
                    if variant.discriminant.is_some() {
                        shape.push(format!("variant {} discriminant", variant.ident));
                    }
                    render_fields(
                        &format!("variant {} ", variant.ident),
                        &variant.fields,
                        &mut shape,
                    );
                }
                (item.ident.to_string(), &item.attrs, shape)
            }
            _ => continue,
        };
        let mut shape = shape;
        if !derives_deserialize(attrs) {
            shape.push("no derived Deserialize".to_owned());
        }
        out.insert(name, shape);
    }
    out
}

fn producer_shapes(sources: &[(String, String)]) -> BTreeMap<String, Vec<String>> {
    let mut all = BTreeMap::new();
    for (path, source) in sources {
        for (name, shape) in shapes(path, source) {
            assert!(
                all.insert(name.clone(), shape).is_none(),
                "{name} is declared twice"
            );
        }
    }
    all
}

/// Apply one allowlisted edit, which must match exactly once.
fn allow(shape: &mut Vec<String>, from: Option<&str>, to: &str, at: usize) -> Result<(), String> {
    match from {
        Some(from) => {
            let hits = shape.iter().filter(|line| *line == from).count();
            if hits != 1 {
                return Err(format!("allowlisted line `{from}` matched {hits} times"));
            }
            let index = shape.iter().position(|line| line == from).expect("one hit");
            shape[index] = to.to_owned();
        }
        None => shape.insert(at, to.to_owned()),
    }
    Ok(())
}

/// The parity verdict: every mismatch between the producer's shapes (after the two allowlisted edits)
/// and the reader's, one per mirrored type.
fn parity(producer: &[(String, String)], reader: &str) -> Vec<String> {
    let mut producer = producer_shapes(producer);
    let reader = shapes(READER, reader);
    let mut found = Vec::new();

    // Allowlist 1: the version newtype must itself be a bare u32 for the mapping to be sound.
    let newtype = producer.get("EvidenceSchemaVersion").cloned();
    let expected_newtype = vec!["struct".to_owned(), "field 0: u32".to_owned()];
    if newtype.as_ref() != Some(&expected_newtype) {
        found.push(format!(
            "EvidenceSchemaVersion is no longer a bare u32 newtype: {newtype:?}"
        ));
    }
    if let Some(record) = producer.get_mut("EvidenceRecord") {
        if let Err(error) = allow(
            record,
            Some("field schema_version: EvidenceSchemaVersion"),
            "field schema_version: u32",
            0,
        ) {
            found.push(format!("EvidenceRecord: {error}"));
        }
    }
    // Allowlist 2: the reader's coordinate container denies unknown fields; the producer's must not
    // already carry any container attribute, or the edit would hide a second one.
    if let Some(coordinate) = producer.get_mut("ObservationCoordinate") {
        if coordinate.iter().any(|line| line.starts_with("container ")) {
            found.push(
                "ObservationCoordinate: the producer gained a container attribute".to_owned(),
            );
        } else if let Err(error) = allow(coordinate, None, DENY_UNKNOWN, 1) {
            found.push(format!("ObservationCoordinate: {error}"));
        }
    }

    for name in MIRRORED {
        for (side, shapes) in [("producer", &producer), ("reader", &reader)] {
            let unsupported = shapes
                .get(name)
                .is_some_and(|shape| shape.iter().any(|line| line.contains("<unsupported")));
            if unsupported {
                found.push(format!(
                    "{name}: the {side} uses a type shape parity cannot render"
                ));
            }
        }
        match (producer.get(name), reader.get(name)) {
            (Some(expected), Some(actual)) if expected == actual => {}
            (Some(expected), Some(actual)) => {
                let at = expected
                    .iter()
                    .zip(actual)
                    .position(|(left, right)| left != right)
                    .unwrap_or(expected.len().min(actual.len()));
                found.push(format!(
                    "{name}: producer `{}` vs reader `{}`",
                    expected.get(at).map_or("<end>", String::as_str),
                    actual.get(at).map_or("<end>", String::as_str)
                ));
            }
            (None, _) => found.push(format!("{name}: missing from the producer")),
            (_, None) => found.push(format!("{name}: missing from the reader")),
        }
    }
    let mut extra = reader
        .keys()
        .filter(|name| !MIRRORED.contains(&name.as_str()))
        .collect::<Vec<_>>();
    extra.sort();
    for name in extra {
        found.push(format!("{name}: declared by the reader but not mirrored"));
    }
    found
}

fn live() -> (Vec<(String, String)>, String) {
    let root = workspace_root();
    let read = |path: &str| {
        std::fs::read_to_string(root.join(path)).unwrap_or_else(|error| panic!("{path}: {error}"))
    };
    let producer = PRODUCER
        .iter()
        .map(|path| ((*path).to_owned(), read(path)))
        .collect();
    (producer, read(READER))
}

/// Replace `from` with `to` once, requiring exactly one match.
fn plant(text: &str, from: &str, to: &str) -> String {
    assert_eq!(text.matches(from).count(), 1, "`{from}` must match once");
    text.replacen(from, to, 1)
}

#[test]
fn the_reader_mirrors_the_producer_with_exactly_the_two_allowlisted_differences() {
    let (producer, reader) = live();
    let found = parity(&producer, &reader);
    assert!(found.is_empty(), "{found:#?}");
    // The allowlist really is needed: without the edits both differences are visible.
    let raw_producer = producer_shapes(&producer);
    let raw_reader = shapes(READER, &reader);
    assert_ne!(raw_producer["EvidenceRecord"], raw_reader["EvidenceRecord"]);
    assert_ne!(
        raw_producer["ObservationCoordinate"],
        raw_reader["ObservationCoordinate"]
    );
    for name in MIRRORED
        .iter()
        .filter(|name| !["EvidenceRecord", "ObservationCoordinate"].contains(name))
    {
        assert_eq!(raw_producer[*name], raw_reader[*name], "{name}");
    }
}

#[test]
fn the_parity_check_fires_on_each_planted_reader_drift() {
    let (producer, reader) = live();
    let drifts = [
        ("a renamed field", "    pub seed: u64,", "    pub seed_value: u64,", "ReproducibilityMetadata"),
        (
            "a reordered field",
            "    pub batch_size: usize,\n    pub sample_count: usize,",
            "    pub sample_count: usize,\n    pub batch_size: usize,",
            "ReproducibilityMetadata",
        ),
        ("a changed type", "    pub peak_memory_bytes: u64,", "    pub peak_memory_bytes: u32,", "LargerThanCacheEvidence"),
        ("an added variant", "    TimedOut,\n", "    TimedOut,\n    Aborted,\n", "WorkloadTermination"),
        (
            "a lost deny_unknown_fields",
            "#[serde(deny_unknown_fields)]\npub struct LatencyEvidence {",
            "pub struct LatencyEvidence {",
            "LatencyEvidence",
        ),
        (
            "a second container attribute",
            "#[serde(deny_unknown_fields)]\npub enum ObservationCoordinate {",
            "#[serde(deny_unknown_fields)]\n#[serde(rename_all = \"snake_case\")]\npub enum ObservationCoordinate {",
            "ObservationCoordinate",
        ),
        (
            "the schema version widened",
            "    pub schema_version: u32,",
            "    pub schema_version: u64,",
            "EvidenceRecord",
        ),
        (
            "a variant payload changed",
            "    ProtocolLayer(String),",
            "    ProtocolLayer(u32),",
            "ObservationCoordinate",
        ),
    ];
    for (case, from, to, name) in drifts {
        let found = parity(&producer, &plant(&reader, from, to));
        assert!(
            found
                .iter()
                .any(|finding| finding.starts_with(&format!("{name}:"))),
            "{case}: {found:#?}"
        );
    }
}

#[test]
fn the_parity_check_fires_on_producer_drift_the_allowlist_could_hide() {
    let (producer, reader) = live();
    let replace = |index: usize, from: &str, to: &str| {
        let mut producer = producer.clone();
        producer[index].1 = plant(&producer[index].1, from, to);
        producer
    };
    let cases = [
        (
            "the version newtype widened",
            replace(1, "pub(crate) struct EvidenceSchemaVersion(pub(crate) u32);", "pub(crate) struct EvidenceSchemaVersion(pub(crate) u64);"),
            "EvidenceSchemaVersion",
        ),
        (
            "the producer coordinate gained a container attribute",
            replace(
                2,
                "pub(crate) enum ObservationCoordinate {",
                "#[serde(deny_unknown_fields)]\npub(crate) enum ObservationCoordinate {",
            ),
            "ObservationCoordinate",
        ),
        (
            "the producer gained a metadata field",
            replace(0, "    pub(crate) dedicated_host_acknowledged: bool,\n}", "    pub(crate) dedicated_host_acknowledged: bool,\n    pub(crate) host: String,\n}"),
            "ReproducibilityMetadata",
        ),
        (
            "the producer gained a subject",
            replace(1, "    Hf6LargerThanCache,\n}", "    Hf6LargerThanCache,\n    Hf7Planted,\n}"),
            "EvidenceSubject",
        ),
    ];
    for (case, producer, name) in cases {
        let found = parity(&producer, &reader);
        assert!(
            found.iter().any(|finding| finding.starts_with(name)),
            "{case}: {found:#?}"
        );
    }
    // A shape the renderer does not model fails even when both sides agree on it.
    let mut tuple_producer = producer.clone();
    tuple_producer[0].1 = plant(
        &tuple_producer[0].1,
        "    pub(crate) seed: u64,",
        "    pub(crate) seed: (u64,),",
    );
    let tuple_reader = plant(&reader, "    pub seed: u64,", "    pub seed: (u64,),");
    let found = parity(&tuple_producer, &tuple_reader);
    assert!(
        found
            .iter()
            .any(|finding| finding.contains("cannot render")),
        "{found:#?}"
    );
    // A type the reader declares beyond the mirror is reported, never silently accepted.
    let found = parity(
        &producer,
        &format!("{reader}\npub struct Planted {{ pub field: u8 }}\n"),
    );
    assert!(
        found.iter().any(|finding| finding.starts_with("Planted:")),
        "{found:#?}"
    );
}
