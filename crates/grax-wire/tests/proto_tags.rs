//! The tag proof, two independent ways: a parser leg and an encode leg, which share only the
//! parsed `.proto`.
//! - **Parser leg:** `grax.proto` is parsed with a closed grammar after comment stripping, and
//!   `src/proto.rs` is read with syn into the same descriptor model. The two item sets must be
//!   equal and every message and enum must match its declaration. The `Value` arms are also
//!   checked against the spec's arm table, and the RPC types against tonic's bounds.
//! - **Encode leg:** every message is encoded by prost with sentinel fields, exhaustively and one
//!   field at a time, and the raw `(field number, wire type)` keys must be the descriptor's.
//! - **`ErrorCode` order:** values 1..=42 follow `grax_core::ErrorCode`'s declaration order.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;

use grax_wire::proto::{self, row_batch, terminal_envelope, value};
use grax_wire::WireErrorCode;
use prost::Message as _;

const PROTO: &str = include_str!("../../grax-server/proto/grax.proto");
const SPEC: &str = include_str!("../../../spec/wire-format.md");

/// Criterion 1-ii's completeness counts: enum values per enum and arms per oneof.
const ENUM_VALUES: [(&str, usize); 10] = [
    ("ConditionObserved", 3),
    ("ErrorCode", 43),
    ("ExecutionMode", 4),
    ("IndexJobState", 7),
    ("MemoryPressure", 4),
    ("Readiness", 4),
    ("ReadinessReason", 16),
    ("ServiceState", 6),
    ("StorageHealthState", 6),
    ("TerminalReason", 6),
];
const ONEOF_ARMS: [(&str, usize); 3] = [
    ("row_batch::Body", 7),
    ("terminal_envelope::Body", 3),
    ("value::Kind", 11),
];

const SCALARS: [&str; 15] = [
    "double", "float", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32",
    "fixed64", "sfixed32", "sfixed64", "bool", "string", "bytes",
];

// ---------------------------------------------------------------------------------------------
// Descriptor model, in prost-build's Rust spelling
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum FieldType {
    Scalar(String),
    Message(String),
    Enum(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Label {
    Singular,
    /// A proto3 singular message field (prost `optional`).
    Optional,
    Repeated,
}

/// One field; a oneof arm is named by its variant and records its oneof as `module::Enum`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Field {
    name: String,
    number: u32,
    ty: FieldType,
    label: Label,
    oneof: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct Descriptor {
    /// Fields sorted by number.
    messages: BTreeMap<String, Vec<Field>>,
    enums: BTreeMap<String, Vec<(String, i32)>>,
}

fn camel(snake: &str) -> String {
    snake
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + &chars.as_str().to_ascii_lowercase()
            })
        })
        .collect()
}

fn snake(camel: &str) -> String {
    let mut out = String::new();
    for (i, c) in camel.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

fn scalar_or_message(type_name: &str) -> FieldType {
    if SCALARS.contains(&type_name) {
        FieldType::Scalar(type_name.to_owned())
    } else {
        FieldType::Message(type_name.to_owned())
    }
}

/// Every difference between the Rust items and the `.proto`, one line per item, in both
/// directions.
fn mismatches(proto: &Descriptor, rust: &Descriptor) -> Vec<String> {
    let mut out = Vec::new();
    for (name, fields) in &rust.messages {
        match proto.messages.get(name) {
            None => out.push(format!("message {name} is not declared in grax.proto")),
            Some(expected) if expected != fields => {
                out.push(format!(
                    "message {name}: grax.proto {expected:?} != Rust {fields:?}"
                ));
            }
            Some(_) => {}
        }
    }
    for (name, values) in &rust.enums {
        match proto.enums.get(name) {
            None => out.push(format!("enum {name} is not declared in grax.proto")),
            Some(expected) if expected != values => {
                out.push(format!(
                    "enum {name}: grax.proto {expected:?} != Rust {values:?}"
                ));
            }
            Some(_) => {}
        }
    }
    for name in proto.messages.keys() {
        if !rust.messages.contains_key(name) {
            out.push(format!("message {name} is not authored in src/proto.rs"));
        }
    }
    for name in proto.enums.keys() {
        if !rust.enums.contains_key(name) {
            out.push(format!("enum {name} is not authored in src/proto.rs"));
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// `.proto` side: comment stripper, tokenizer, closed-grammar parser
// ---------------------------------------------------------------------------------------------

/// Removes `//` comments (keeping the newline) and `/* */` comments (as one space), but never
/// inside a `"` or `'` string literal, where `\` escapes the next character.
fn strip_comments(text: &str) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' | '\'' => {
                out.push(c);
                loop {
                    let next = chars
                        .next()
                        .filter(|&next| next != '\n')
                        .ok_or_else(|| "unterminated string literal".to_owned())?;
                    out.push(next);
                    if next == '\\' {
                        let escaped = chars
                            .next()
                            .ok_or_else(|| "unterminated string literal".to_owned())?;
                        out.push(escaped);
                    } else if next == c {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'/') => {
                while chars.next_if(|&next| next != '\n').is_some() {}
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = '\0';
                let mut closed = false;
                for next in chars.by_ref() {
                    if previous == '*' && next == '/' {
                        closed = true;
                        break;
                    }
                    previous = next;
                }
                if !closed {
                    return Err("unterminated block comment".to_owned());
                }
                out.push(' ');
            }
            _ => out.push(c),
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Int(i64),
    Str,
    Punct(char),
}

fn tokenize(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' {
            let mut word = c.to_string();
            while let Some(next) =
                chars.next_if(|&next| next.is_ascii_alphanumeric() || next == '_' || next == '.')
            {
                word.push(next);
            }
            tokens.push(Token::Word(word));
        } else if c.is_ascii_digit() || c == '-' {
            let mut digits = c.to_string();
            while let Some(next) = chars.next_if(char::is_ascii_digit) {
                digits.push(next);
            }
            let value = digits
                .parse()
                .unwrap_or_else(|_| panic!("bad integer `{digits}` in grax.proto"));
            tokens.push(Token::Int(value));
        } else if c == '"' || c == '\'' {
            // The stripper already proved every literal terminated.
            while let Some(next) = chars.next() {
                if next == '\\' {
                    chars.next();
                } else if next == c {
                    break;
                }
            }
            tokens.push(Token::Str);
        } else if "{};=(),<>[]".contains(c) {
            tokens.push(Token::Punct(c));
        } else {
            panic!("character `{c}` outside the closed .proto grammar");
        }
    }
    tokens
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Token {
        let token = self
            .tokens
            .get(self.pos)
            .cloned()
            .unwrap_or_else(|| panic!("unexpected end of grax.proto"));
        self.pos += 1;
        token
    }

    fn word(&mut self) -> String {
        match self.next() {
            Token::Word(word) => word,
            other => panic!(
                "expected an identifier at token {}, found {other:?}",
                self.pos
            ),
        }
    }

    fn int(&mut self) -> i64 {
        match self.next() {
            Token::Int(value) => value,
            other => panic!("expected an integer at token {}, found {other:?}", self.pos),
        }
    }

    fn expect(&mut self, punct: char) {
        let token = self.next();
        assert_eq!(
            token,
            Token::Punct(punct),
            "expected `{punct}` at token {}",
            self.pos
        );
    }

    fn eat_close(&mut self) -> bool {
        if self.peek() == Some(&Token::Punct('}')) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
}

/// A field as written: `(name, number, type name, label, oneof name)`.
type RawField = (String, u32, String, Option<String>, Option<String>);

/// `[repeated | optional] <type> <name> = <int>;`, with `first` already read.
fn raw_field(parser: &mut Parser, first: String, oneof: Option<&str>) -> RawField {
    let label = (first == "repeated" || first == "optional") && oneof.is_none();
    let (marker, type_name) = if label {
        (Some(first), parser.word())
    } else {
        (None, first)
    };
    let name = parser.word();
    parser.expect('=');
    let number = u32::try_from(parser.int()).expect("field numbers are positive");
    parser.expect(';');
    (name, number, type_name, marker, oneof.map(str::to_owned))
}

fn parse_proto(text: &str) -> Descriptor {
    let stripped = strip_comments(text).expect("grax.proto comments are terminated");
    let mut parser = Parser {
        tokens: tokenize(&stripped),
        pos: 0,
    };
    let mut raw_messages: Vec<(String, Vec<RawField>)> = Vec::new();
    let mut descriptor = Descriptor::default();
    while parser.peek().is_some() {
        match parser.word().as_str() {
            "syntax" => {
                parser.expect('=');
                assert_eq!(parser.next(), Token::Str, "syntax takes a string literal");
                parser.expect(';');
            }
            "package" => {
                parser.word();
                parser.expect(';');
            }
            "message" => {
                let name = parser.word();
                parser.expect('{');
                let mut fields = Vec::new();
                while !parser.eat_close() {
                    let first = parser.word();
                    if first == "oneof" {
                        let oneof = parser.word();
                        parser.expect('{');
                        while !parser.eat_close() {
                            let first = parser.word();
                            fields.push(raw_field(&mut parser, first, Some(&oneof)));
                        }
                    } else {
                        fields.push(raw_field(&mut parser, first, None));
                    }
                }
                raw_messages.push((name, fields));
            }
            "enum" => {
                let name = parser.word();
                let prefix = format!("{}_", snake(&name).to_ascii_uppercase());
                parser.expect('{');
                let mut values = Vec::new();
                while !parser.eat_close() {
                    let value = parser.word();
                    parser.expect('=');
                    let number = i32::try_from(parser.int()).expect("enum values fit in i32");
                    parser.expect(';');
                    let stripped = value
                        .strip_prefix(&prefix)
                        .unwrap_or_else(|| panic!("enum value {value} lacks the {prefix} prefix"));
                    values.push((camel(stripped), number));
                }
                descriptor.enums.insert(name, values);
            }
            "service" => {
                parser.word();
                parser.expect('{');
                let mut depth = 1;
                while depth > 0 {
                    match parser.next() {
                        Token::Punct('{') => depth += 1,
                        Token::Punct('}') => depth -= 1,
                        _ => {}
                    }
                }
            }
            other => panic!("`{other}` is outside the closed .proto grammar"),
        }
    }

    let message_names: BTreeSet<String> =
        raw_messages.iter().map(|(name, _)| name.clone()).collect();
    for (message, raw) in raw_messages {
        let mut fields: Vec<Field> = raw
            .into_iter()
            .map(|(name, number, type_name, marker, oneof)| {
                let ty = if SCALARS.contains(&type_name.as_str()) {
                    FieldType::Scalar(type_name)
                } else if message_names.contains(&type_name) {
                    FieldType::Message(type_name)
                } else if descriptor.enums.contains_key(&type_name) {
                    FieldType::Enum(type_name)
                } else {
                    panic!("unresolved type `{type_name}` in message {message}");
                };
                let label = if marker.as_deref() == Some("repeated") {
                    Label::Repeated
                } else if marker.is_some() || oneof.is_none() && matches!(ty, FieldType::Message(_))
                {
                    Label::Optional
                } else {
                    Label::Singular
                };
                match oneof {
                    Some(oneof) => Field {
                        name: camel(&name),
                        number,
                        ty,
                        label,
                        oneof: Some(format!("{}::{}", snake(&message), camel(&oneof))),
                    },
                    None => Field {
                        name,
                        number,
                        ty,
                        label,
                        oneof: None,
                    },
                }
            })
            .collect();
        fields.sort_by_key(|field| field.number);
        descriptor.messages.insert(message, fields);
    }
    descriptor
}

// ---------------------------------------------------------------------------------------------
// Rust side: the syn-derived table over `src/proto.rs` (ruling Q4)
// ---------------------------------------------------------------------------------------------

/// The keys of one `#[prost(…)]` attribute.
#[derive(Default)]
struct ProstAttr {
    keyword: Option<String>,
    enumeration: Option<String>,
    label: Option<Label>,
    tag: Option<u32>,
    oneof: Option<String>,
    tags: Option<Vec<u32>>,
}

fn prost_attr(attrs: &[syn::Attribute], item: &str) -> ProstAttr {
    let attr = attrs
        .iter()
        .find(|attr| attr.path().is_ident("prost"))
        .unwrap_or_else(|| panic!("{item} has no #[prost] attribute"));
    let mut parsed = ProstAttr::default();
    attr.parse_nested_meta(|meta| {
        let key = meta
            .path
            .get_ident()
            .map(ToString::to_string)
            .unwrap_or_default();
        let string =
            || -> syn::Result<String> { Ok(meta.value()?.parse::<syn::LitStr>()?.value()) };
        match key.as_str() {
            "tag" => parsed.tag = Some(string()?.parse().expect("numeric tag")),
            "tags" => {
                parsed.tags = Some(
                    string()?
                        .split(',')
                        .map(|tag| tag.trim().parse().expect("numeric tags"))
                        .collect(),
                );
            }
            "oneof" => parsed.oneof = Some(string()?),
            "enumeration" => parsed.enumeration = Some(string()?),
            "optional" => parsed.label = Some(Label::Optional),
            "repeated" => parsed.label = Some(Label::Repeated),
            "message" => parsed.keyword = Some(key),
            "bytes" => {
                assert_eq!(
                    string()?,
                    "vec",
                    "{item}: bytes fields are `bytes = \"vec\"`"
                );
                parsed.keyword = Some(key);
            }
            scalar if SCALARS.contains(&scalar) => parsed.keyword = Some(key),
            other => panic!("{item}: unknown #[prost] key `{other}`"),
        }
        Ok(())
    })
    .unwrap_or_else(|e| panic!("{item}: #[prost] does not parse: {e}"));
    parsed
}

fn derives(attrs: &[syn::Attribute], wanted: &str) -> bool {
    let mut found = false;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("derive")) {
        attr.parse_nested_meta(|meta| {
            found |= meta.path.segments.last().is_some_and(|s| s.ident == wanted);
            Ok(())
        })
        .expect("derive lists parse");
    }
    found
}

/// The message named by a field type, looking through `Option<…>` and `Vec<…>`.
fn type_name(ty: &syn::Type) -> String {
    let syn::Type::Path(path) = ty else {
        panic!("unexpected field type shape");
    };
    let last = path.path.segments.last().expect("non-empty type path");
    match &last.arguments {
        syn::PathArguments::AngleBracketed(args) => match args.args.first() {
            Some(syn::GenericArgument::Type(inner)) => type_name(inner),
            _ => panic!("unexpected generic arguments"),
        },
        _ => last.ident.to_string(),
    }
}

/// The field type a `#[prost]` keyword declares; `ty` names the message for `message`.
fn declared_type(attr: &ProstAttr, ty: &syn::Type, item: &str) -> FieldType {
    match (attr.keyword.as_deref(), &attr.enumeration) {
        (Some("message"), None) => FieldType::Message(type_name(ty)),
        (Some(scalar), None) => FieldType::Scalar(scalar.to_owned()),
        (None, Some(enumeration)) => FieldType::Enum(enumeration.clone()),
        _ => panic!("{item}: expected exactly one type keyword"),
    }
}

/// A struct's oneof field before expansion: `(oneof path, tags)`.
type OneofRef = (String, Vec<u32>);

#[derive(Default)]
struct RustItems {
    /// `(message, plain fields, oneof fields awaiting expansion)`.
    messages: Vec<(String, Vec<Field>, Vec<OneofRef>)>,
    enums: BTreeMap<String, Vec<(String, i32)>>,
    oneofs: BTreeMap<String, Vec<Field>>,
}

fn collect_items(items: &[syn::Item], module: Option<&str>, out: &mut RustItems) {
    for item in items {
        match item {
            syn::Item::Struct(s) if derives(&s.attrs, "Message") => {
                let message = s.ident.to_string();
                let mut fields = Vec::new();
                let mut oneofs = Vec::new();
                for field in &s.fields {
                    let ident = field.ident.as_ref().expect("named fields").to_string();
                    let name = ident.strip_prefix("r#").unwrap_or(&ident).to_owned();
                    let what = format!("{message}.{name}");
                    let attr = prost_attr(&field.attrs, &what);
                    if let Some(path) = attr.oneof {
                        assert_eq!(
                            path,
                            format!("{}::{}", snake(&message), camel(&name)),
                            "{what}: the oneof path follows prost-build naming"
                        );
                        oneofs.push((path, attr.tags.expect("a oneof field lists its tags")));
                        continue;
                    }
                    fields.push(Field {
                        number: attr.tag.unwrap_or_else(|| panic!("{what} has no tag")),
                        ty: declared_type(&attr, &field.ty, &what),
                        label: attr.label.unwrap_or(Label::Singular),
                        name,
                        oneof: None,
                    });
                }
                out.messages.push((message, fields, oneofs));
            }
            syn::Item::Enum(e) if derives(&e.attrs, "Enumeration") => {
                let values = e
                    .variants
                    .iter()
                    .map(|variant| {
                        let Some((_, syn::Expr::Lit(lit))) = &variant.discriminant else {
                            panic!(
                                "{}::{} needs a literal discriminant",
                                e.ident, variant.ident
                            );
                        };
                        let syn::Lit::Int(int) = &lit.lit else {
                            panic!(
                                "{}::{} needs an integer discriminant",
                                e.ident, variant.ident
                            );
                        };
                        (variant.ident.to_string(), int.base10_parse().expect("i32"))
                    })
                    .collect();
                out.enums.insert(e.ident.to_string(), values);
            }
            syn::Item::Enum(e) if derives(&e.attrs, "Oneof") => {
                let path = format!(
                    "{}::{}",
                    module.expect("a Oneof enum lives in its message's module"),
                    e.ident
                );
                let arms = e
                    .variants
                    .iter()
                    .map(|variant| {
                        let what = format!("{path}::{}", variant.ident);
                        let attr = prost_attr(&variant.attrs, &what);
                        let syn::Fields::Unnamed(inner) = &variant.fields else {
                            panic!("{what} is a one-field tuple variant");
                        };
                        let ty = &inner.unnamed.first().expect("one field").ty;
                        assert!(attr.label.is_none(), "{what}: oneof arms carry no label");
                        Field {
                            name: variant.ident.to_string(),
                            number: attr.tag.unwrap_or_else(|| panic!("{what} has no tag")),
                            ty: declared_type(&attr, ty, &what),
                            label: Label::Singular,
                            oneof: Some(path.clone()),
                        }
                    })
                    .collect();
                out.oneofs.insert(path, arms);
            }
            syn::Item::Mod(m) => {
                if let Some((_, content)) = &m.content {
                    collect_items(content, Some(&m.ident.to_string()), out);
                }
            }
            _ => {}
        }
    }
}

fn rust_table() -> Descriptor {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/proto.rs");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    let file = syn::parse_file(&text).expect("src/proto.rs parses");
    let mut items = RustItems::default();
    collect_items(&file.items, None, &mut items);

    let mut descriptor = Descriptor {
        enums: items.enums,
        ..Descriptor::default()
    };
    let mut referenced = BTreeSet::new();
    for (message, mut fields, oneofs) in items.messages {
        for (path, tags) in oneofs {
            referenced.insert(path.clone());
            let arms = items
                .oneofs
                .get(&path)
                .unwrap_or_else(|| panic!("{message}: no Oneof enum `{path}`"));
            let arm_tags: Vec<u32> = arms.iter().map(|arm| arm.number).collect();
            assert_eq!(
                tags, arm_tags,
                "{message}: `tags` must list {path}'s arm tags"
            );
            fields.extend(arms.iter().cloned());
        }
        fields.sort_by_key(|field| field.number);
        descriptor.messages.insert(message, fields);
    }
    // An unreferenced Oneof enum would otherwise drop out of the comparison silently.
    let unreferenced: Vec<&String> = items
        .oneofs
        .keys()
        .filter(|path| !referenced.contains(*path))
        .collect();
    assert!(
        unreferenced.is_empty(),
        "Oneof enums no message references: {unreferenced:?}"
    );
    descriptor
}

// ---------------------------------------------------------------------------------------------
// Spec :646-658 `Value` arm table
// ---------------------------------------------------------------------------------------------

/// The spec's arms as `Value` fields, plus the logical `WireCell` names in table order.
fn spec_value_arms() -> (Vec<Field>, Vec<String>) {
    let header = "| # | case | logical `WireCell` |";
    let mut lines = SPEC.lines().skip_while(|line| line.trim() != header);
    assert!(
        lines.next().is_some(),
        "spec/wire-format.md has no `{header}` table"
    );
    let separator = lines.next().expect("the table has a separator row");
    assert!(separator.starts_with("|---"), "malformed separator row");
    let mut arms = Vec::new();
    let mut cells = Vec::new();
    for row in lines.take_while(|line| line.starts_with('|')) {
        let columns: Vec<&str> = row
            .trim()
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        let [number, case, cell] = columns[..] else {
            panic!("spec arm row `{row}` does not have 3 columns");
        };
        let case: Vec<&str> = case.trim_matches('`').split_whitespace().collect();
        let [type_name, name] = case[..] else {
            panic!("spec arm case `{row}` is not `<type> <name>`");
        };
        arms.push(Field {
            name: camel(name),
            number: number.parse().expect("arm number"),
            ty: scalar_or_message(type_name),
            label: Label::Singular,
            oneof: Some("value::Kind".to_owned()),
        });
        cells.push(cell.trim_matches('`').to_owned());
    }
    assert_eq!(
        arms.len(),
        11,
        "the spec's Value arm table has exactly 11 rows"
    );
    (arms, cells)
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

#[test]
fn proto_tag_numbers_match_descriptor_contract() {
    let proto = parse_proto(PROTO);
    let rust = rust_table();

    for (side, descriptor) in [("grax.proto", &proto), ("Rust", &rust)] {
        assert_eq!(descriptor.messages.len(), 43, "{side}: messages");
        let fields: usize = descriptor.messages.values().map(Vec::len).sum();
        assert_eq!(fields, 130, "{side}: fields");
        let enums: Vec<(&str, usize)> = descriptor
            .enums
            .iter()
            .map(|(name, values)| (name.as_str(), values.len()))
            .collect();
        assert_eq!(enums, ENUM_VALUES, "{side}: enums and their values");
        let mut oneofs: BTreeMap<&str, usize> = BTreeMap::new();
        for field in descriptor.messages.values().flatten() {
            if let Some(oneof) = &field.oneof {
                *oneofs.entry(oneof).or_default() += 1;
            }
        }
        let oneofs: Vec<(&str, usize)> = oneofs.into_iter().collect();
        assert_eq!(oneofs, ONEOF_ARMS, "{side}: oneofs and their arms");
    }

    let found = mismatches(&proto, &rust);
    assert!(
        found.is_empty(),
        "tag contract drift:\n{}",
        found.join("\n")
    );
}

#[test]
fn comment_stripper_respects_string_literals() {
    let cases = [
        ("a // x \"y\nb", "a \nb"),
        ("\"a//b\" c", "\"a//b\" c"),
        ("'/* x */' y", "'/* x */' y"),
        ("\"a\\\"//b\" // c", "\"a\\\"//b\" "),
        ("'it\\'s' // c", "'it\\'s' "),
        ("x /* \" */ y", "x   y"),
        ("x /* ' */ y", "x   y"),
        ("x /* a\nb\n */y", "x  y"),
        ("x /*/ still a comment */y", "x  y"),
        ("x // a /* b\ny */", "x \ny */"),
    ];
    for (input, expected) in cases {
        assert_eq!(
            strip_comments(input).as_deref(),
            Ok(expected),
            "input {input:?}"
        );
    }
}

#[test]
fn comment_stripper_rejects_unterminated_input() {
    for input in ["a /* b", "a /* b *", "\"abc", "'abc\n'", "\"abc\\"] {
        assert!(strip_comments(input).is_err(), "input {input:?}");
    }
}

#[test]
fn parser_accepts_the_closed_grammar_and_rejects_the_rest() {
    let parsed = parse_proto(
        "syntax = \"proto3\"; package a.b; \
         enum Mode { MODE_UNSPECIFIED = 0; MODE_FAST_LANE = 2; } \
         message M { repeated uint64 xs = 1; M next = 2; Mode mode = 3; \
                     oneof pick { bytes raw = 4; M other = 5; } } \
         service S { rpc Go(M) returns (stream M); }",
    );
    let field = |name: &str, number, ty, label, oneof: Option<&str>| Field {
        name: name.to_owned(),
        number,
        ty,
        label,
        oneof: oneof.map(str::to_owned),
    };
    let message = || FieldType::Message("M".to_owned());
    assert_eq!(
        parsed.messages["M"],
        [
            field("xs", 1, scalar_or_message("uint64"), Label::Repeated, None),
            field("next", 2, message(), Label::Optional, None),
            field(
                "mode",
                3,
                FieldType::Enum("Mode".to_owned()),
                Label::Singular,
                None
            ),
            field(
                "Raw",
                4,
                scalar_or_message("bytes"),
                Label::Singular,
                Some("m::Pick")
            ),
            field("Other", 5, message(), Label::Singular, Some("m::Pick")),
        ]
    );
    assert_eq!(
        parsed.enums["Mode"],
        [("Unspecified".to_owned(), 0), ("FastLane".to_owned(), 2)]
    );

    for outside in [
        "message M { uint32 a = 1 [packed = false]; }",
        "message M { map<string, string> a = 1; }",
        "message M { required uint32 a = 1; }",
        "message M { oneof o { optional uint32 a = 1; } }",
        "message M { message N {} }",
        "message M { Unknown a = 1; }",
        "import \"other.proto\";",
        "enum E { OTHER_X = 0; }",
        "option java_package = \"x\";",
    ] {
        let result = catch_unwind(AssertUnwindSafe(|| parse_proto(outside)));
        assert!(result.is_err(), "accepted outside the grammar: {outside}");
    }
}

type FieldEdit = fn(&mut Field);

fn field_mut<'a>(descriptor: &'a mut Descriptor, message: &str, name: &str) -> &'a mut Field {
    descriptor
        .messages
        .get_mut(message)
        .and_then(|fields| fields.iter_mut().find(|field| field.name == name))
        .unwrap_or_else(|| panic!("no field {message}.{name}"))
}

#[test]
fn comparator_reports_a_changed_tag() {
    let proto = parse_proto(PROTO);
    let rust = rust_table();
    assert!(mismatches(&proto, &rust).is_empty());

    let edits: [(&str, &str, FieldEdit); 4] = [
        ("RunRequest", "mode", |f| f.number = 7),
        ("Value", "IntValue", |f| f.oneof = None),
        ("Parameter", "value", |f| f.label = Label::Singular),
        ("Path", "nodes", |f| {
            f.ty = FieldType::Scalar("uint32".to_owned())
        }),
    ];
    for (message, name, edit) in edits {
        let mut changed = proto.clone();
        edit(field_mut(&mut changed, message, name));
        let found = mismatches(&changed, &rust);
        assert_eq!(found.len(), 1, "{message}.{name}: {found:?}");
        assert!(found[0].starts_with(&format!("message {message}:")));
    }

    let mut changed = proto.clone();
    changed.enums.get_mut("ExecutionMode").expect("enum")[2].1 = 9;
    let found = mismatches(&changed, &rust);
    assert_eq!(found.len(), 1);
    assert!(found[0].starts_with("enum ExecutionMode:"));

    let mut changed = proto.clone();
    changed.messages.remove("CancelRequest");
    assert_eq!(
        mismatches(&changed, &rust),
        ["message CancelRequest is not declared in grax.proto"]
    );

    let mut short = rust_table();
    short.messages.remove("Committed");
    short.enums.remove("ServiceState");
    assert_eq!(
        mismatches(&proto, &short),
        [
            "message Committed is not authored in src/proto.rs",
            "enum ServiceState is not authored in src/proto.rs",
        ]
    );
}

/// What tonic's generated service requires of its request and response types.
fn assert_rpc<T: prost::Message + Default + Send + Sync + 'static>() {}

#[test]
fn rpc_types_have_the_tonic_bounds() {
    assert_rpc::<proto::RunRequest>();
    assert_rpc::<proto::RowBatch>();
    assert_rpc::<proto::AdminRequest>();
    assert_rpc::<proto::SchemaResponse>();
    assert_rpc::<proto::HealthResponse>();
    assert_rpc::<proto::CancelRequest>();
    assert_rpc::<proto::CancelResponse>();
}

#[test]
fn value_arms_match_the_spec_table() {
    let (arms, cells) = spec_value_arms();
    let distinct: BTreeSet<&String> = cells.iter().collect();
    assert_eq!(
        distinct.len(),
        11,
        "each arm maps to a distinct WireCell case"
    );
    assert_eq!(
        parse_proto(PROTO).messages["Value"],
        arms,
        "grax.proto Value"
    );
    assert_eq!(rust_table().messages["Value"], arms, "proto::Value");
}

// ---------------------------------------------------------------------------------------------
// Encode leg: prost's own output, walked as raw bytes
// ---------------------------------------------------------------------------------------------

const VARINT: u8 = 0;
const I64: u8 = 1;
const LEN: u8 = 2;
const I32: u8 = 5;

fn varint(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut out = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*pos).ok_or("truncated varint")?;
        *pos += 1;
        out |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(out);
        }
    }
    Err("over-long varint".to_owned())
}

/// The top-level `(field number, wire type)` keys of one encoded message, in order.
fn keys(bytes: &[u8]) -> Result<Vec<(u32, u8)>, String> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let key = varint(bytes, &mut pos)?;
        let number = u32::try_from(key >> 3).map_err(|_| "field number overflows")?;
        let wire_type = (key & 7) as u8;
        if number == 0 {
            return Err("field number 0".to_owned());
        }
        let skip = match wire_type {
            VARINT => {
                varint(bytes, &mut pos)?;
                0
            }
            I64 => 8,
            LEN => usize::try_from(varint(bytes, &mut pos)?).map_err(|_| "length overflows")?,
            I32 => 4,
            other => return Err(format!("unexpected wire type {other}")),
        };
        pos = pos
            .checked_add(skip)
            .filter(|end| *end <= bytes.len())
            .ok_or("truncated payload")?;
        out.push((number, wire_type));
    }
    Ok(out)
}

/// The wire type prost must use for a descriptor field (proto3 packs repeated numerics, F6).
fn expected_wire_type(field: &Field) -> u8 {
    match &field.ty {
        _ if field.label == Label::Repeated => LEN,
        FieldType::Message(_) => LEN,
        FieldType::Enum(_) => VARINT,
        FieldType::Scalar(scalar) => match scalar.as_str() {
            "double" | "fixed64" | "sfixed64" => I64,
            "float" | "fixed32" | "sfixed32" => I32,
            "string" | "bytes" => LEN,
            _ => VARINT,
        },
    }
}

fn expected_keys(fields: &[Field]) -> BTreeSet<(u32, u8)> {
    fields
        .iter()
        .map(|field| (field.number, expected_wire_type(field)))
        .collect()
}

fn d<T: Default>() -> T {
    T::default()
}

fn s() -> String {
    "x".to_owned()
}

fn enc(message: &'static str, encoded: Vec<u8>) -> (&'static str, Vec<u8>) {
    (message, encoded)
}

fn value_arms() -> Vec<value::Kind> {
    vec![
        value::Kind::NullValue(proto::NullValue {}),
        value::Kind::BoolValue(true),
        value::Kind::IntValue(7),
        value::Kind::DoubleValue(1.5),
        value::Kind::StringValue(s()),
        value::Kind::BytesValue(vec![1]),
        value::Kind::ListValue(d()),
        value::Kind::MapValue(d()),
        value::Kind::Node(d()),
        value::Kind::Edge(d()),
        value::Kind::Path(d()),
    ]
}

fn terminal_envelope_arms() -> Vec<terminal_envelope::Body> {
    vec![
        terminal_envelope::Body::Clean(d()),
        terminal_envelope::Body::Error(d()),
        terminal_envelope::Body::Reason(d()),
    ]
}

fn row_batch_arms() -> Vec<row_batch::Body> {
    vec![
        row_batch::Body::Header(d()),
        row_batch::Body::Rows(d()),
        row_batch::Body::Terminal(d()),
        row_batch::Body::WriteResult(d()),
        row_batch::Body::DdlResult(d()),
        row_batch::Body::Plan(d()),
        row_batch::Body::Committed(d()),
    ]
}

/// One exhaustive literal per message (one per arm for the three oneof owners). No
/// `..Default::default()`: a new field fails to compile here.
fn exhaustive_instances() -> Vec<(&'static str, Vec<u8>)> {
    use proto::*;
    let mut out = vec![
        enc(
            "RunRequest",
            RunRequest {
                format_version: 7,
                statement: s(),
                parameters: vec![d()],
                mode: 1,
                query_handle: Some(d()),
                requested_deadline: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "Parameter",
            Parameter {
                name: s(),
                value: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "AdminRequest",
            AdminRequest { format_version: 7 }.encode_to_vec(),
        ),
        enc("NullValue", NullValue {}.encode_to_vec()),
        enc("ListValue", ListValue { values: vec![d()] }.encode_to_vec()),
        enc("MapValue", MapValue { entries: vec![d()] }.encode_to_vec()),
        enc(
            "MapEntry",
            MapEntry {
                key: s(),
                value: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc("QueryHandle", QueryHandle { value: s() }.encode_to_vec()),
        enc(
            "ControlMetadata",
            ControlMetadata {
                reserved: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "ControlMetadataEntry",
            ControlMetadataEntry {
                key: s(),
                value: s(),
            }
            .encode_to_vec(),
        ),
        enc(
            "RequestedDeadline",
            RequestedDeadline { timeout_ms: 7 }.encode_to_vec(),
        ),
        enc(
            "EffectiveDeadline",
            EffectiveDeadline {
                timeout_ms: 7,
                clamped: true,
            }
            .encode_to_vec(),
        ),
        enc(
            "CancelRequest",
            CancelRequest {
                format_version: 7,
                handle: Some(d()),
                control: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "CancelResponse",
            CancelResponse { format_version: 7 }.encode_to_vec(),
        ),
        enc(
            "Node",
            Node {
                db: vec![1],
                id: 7,
                labels: vec![s()],
                properties: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "Edge",
            Edge {
                db: vec![1],
                id: 7,
                r#type: s(),
                src: 7,
                dst: 7,
                properties: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "Path",
            Path {
                db: vec![1],
                nodes: vec![7],
                edges: vec![7],
            }
            .encode_to_vec(),
        ),
        enc("CapabilityId", CapabilityId { value: s() }.encode_to_vec()),
        enc(
            "CapabilityMetadataEntry",
            CapabilityMetadataEntry {
                key: s(),
                value: s(),
            }
            .encode_to_vec(),
        ),
        enc(
            "CapabilityMetadata",
            CapabilityMetadata {
                reserved: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "CapabilityEntry",
            CapabilityEntry {
                id: Some(d()),
                metadata: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "CapabilityAdvertisement",
            CapabilityAdvertisement {
                format_version: 7,
                entries: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "TerminalStats",
            TerminalStats { rows_returned: 7 }.encode_to_vec(),
        ),
        enc(
            "TerminalError",
            TerminalError {
                code: 1,
                message: s(),
            }
            .encode_to_vec(),
        ),
        enc(
            "TerminalReasonBody",
            TerminalReasonBody {
                reason: 1,
                stats: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "RunHeader",
            RunHeader { columns: vec![s()] }.encode_to_vec(),
        ),
        enc("Row", Row { values: vec![d()] }.encode_to_vec()),
        enc("Rows", Rows { rows: vec![d()] }.encode_to_vec()),
        enc(
            "WriteResult",
            WriteResult {
                columns: vec![s()],
                rows: vec![d()],
                rows_returned: 7,
            }
            .encode_to_vec(),
        ),
        enc(
            "DdlResult",
            DdlResult {
                job_id: 7,
                index_id: 7,
                generation: 7,
                state: 1,
            }
            .encode_to_vec(),
        ),
        enc("Committed", Committed {}.encode_to_vec()),
        enc(
            "PlanDocument",
            PlanDocument {
                segments: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "PlanNode",
            PlanNode {
                id: 7,
                name: s(),
                args: vec![d()],
                children: vec![d()],
                profile: Some(d()),
            }
            .encode_to_vec(),
        ),
        enc(
            "PlanArg",
            PlanArg {
                name: s(),
                value: s(),
            }
            .encode_to_vec(),
        ),
        enc(
            "PlanProfile",
            PlanProfile {
                rows: 7,
                work: 7,
                time_coarse: s(),
            }
            .encode_to_vec(),
        ),
        enc(
            "SchemaResponse",
            SchemaResponse {
                format_version: 7,
                labels: vec![s()],
                relationship_types: vec![s()],
                property_keys: vec![s()],
            }
            .encode_to_vec(),
        ),
        enc(
            "HealthResponse",
            HealthResponse {
                format_version: 7,
                state: 1,
                active_reads: 7,
                active_writes: 7,
                read_queue_depth: 7,
                reserved_bytes: 7,
                scheduler_id: 7,
                config_fingerprint: 7,
                capabilities: Some(d()),
                storage_engine: s(),
                schema_version: 7,
                build_version: s(),
                storage_health: Some(d()),
                memory_pressure: 1,
                readiness: 1,
                reasons: vec![1],
                generation: 7,
                holds: vec![d()],
            }
            .encode_to_vec(),
        ),
        enc(
            "ReadinessHold",
            ReadinessHold {
                reason: 1,
                condition_observed: 1,
                remaining_ms: 7,
            }
            .encode_to_vec(),
        ),
        enc(
            "StorageHealth",
            StorageHealth {
                state: 1,
                observed_state: Some(1),
                observed_age_ms: Some(7),
                background_errors: Some(7),
            }
            .encode_to_vec(),
        ),
        enc(
            "ErrorDetail",
            ErrorDetail {
                format_version: 7,
                code: 1,
                message: s(),
                partial_plan: Some(d()),
            }
            .encode_to_vec(),
        ),
    ];
    for kind in value_arms() {
        out.push(enc("Value", Value { kind: Some(kind) }.encode_to_vec()));
    }
    for body in terminal_envelope_arms() {
        out.push(enc(
            "TerminalEnvelope",
            TerminalEnvelope {
                format_version: 7,
                handle: Some(d()),
                effective_deadline: Some(d()),
                body: Some(body),
            }
            .encode_to_vec(),
        ));
    }
    for body in row_batch_arms() {
        out.push(enc(
            "RowBatch",
            RowBatch {
                format_version: 7,
                handle: Some(d()),
                body: Some(body),
            }
            .encode_to_vec(),
        ));
    }
    out
}

/// One plain field set on an otherwise default message.
macro_rules! field {
    ($message:ident, $field:ident, $sentinel:expr) => {
        (
            stringify!($message),
            stringify!($field).trim_start_matches("r#"),
            proto::$message {
                $field: $sentinel,
                ..Default::default()
            }
            .encode_to_vec(),
        )
    };
}

/// One oneof arm set on an otherwise default message; named by its variant, as in the descriptor.
macro_rules! arm {
    ($message:ident, $oneof:ident, $module:ident :: $enum:ident :: $arm:ident, $sentinel:expr) => {
        (
            stringify!($message),
            stringify!($arm),
            proto::$message {
                $oneof: Some($module::$enum::$arm($sentinel)),
                ..Default::default()
            }
            .encode_to_vec(),
        )
    };
}

/// Every `(message, field)` with exactly that field set.
// One-field messages make `..Default::default()` redundant; every row keeps the same
// "default, then one field" shape.
#[allow(clippy::needless_update)]
fn per_field_instances() -> Vec<(&'static str, &'static str, Vec<u8>)> {
    vec![
        field!(RunRequest, format_version, 7),
        field!(RunRequest, statement, s()),
        field!(RunRequest, parameters, vec![d()]),
        field!(RunRequest, mode, 1),
        field!(RunRequest, query_handle, Some(d())),
        field!(RunRequest, requested_deadline, Some(d())),
        field!(Parameter, name, s()),
        field!(Parameter, value, Some(d())),
        field!(AdminRequest, format_version, 7),
        arm!(Value, kind, value::Kind::NullValue, d()),
        arm!(Value, kind, value::Kind::BoolValue, true),
        arm!(Value, kind, value::Kind::IntValue, 7),
        arm!(Value, kind, value::Kind::DoubleValue, 1.5),
        arm!(Value, kind, value::Kind::StringValue, s()),
        arm!(Value, kind, value::Kind::BytesValue, vec![1]),
        arm!(Value, kind, value::Kind::ListValue, d()),
        arm!(Value, kind, value::Kind::MapValue, d()),
        arm!(Value, kind, value::Kind::Node, d()),
        arm!(Value, kind, value::Kind::Edge, d()),
        arm!(Value, kind, value::Kind::Path, d()),
        field!(ListValue, values, vec![d()]),
        field!(MapValue, entries, vec![d()]),
        field!(MapEntry, key, s()),
        field!(MapEntry, value, Some(d())),
        field!(QueryHandle, value, s()),
        field!(ControlMetadata, reserved, vec![d()]),
        field!(ControlMetadataEntry, key, s()),
        field!(ControlMetadataEntry, value, s()),
        field!(RequestedDeadline, timeout_ms, 7),
        field!(EffectiveDeadline, timeout_ms, 7),
        field!(EffectiveDeadline, clamped, true),
        field!(CancelRequest, format_version, 7),
        field!(CancelRequest, handle, Some(d())),
        field!(CancelRequest, control, Some(d())),
        field!(CancelResponse, format_version, 7),
        field!(Node, db, vec![1]),
        field!(Node, id, 7),
        field!(Node, labels, vec![s()]),
        field!(Node, properties, vec![d()]),
        field!(Edge, db, vec![1]),
        field!(Edge, id, 7),
        field!(Edge, r#type, s()),
        field!(Edge, src, 7),
        field!(Edge, dst, 7),
        field!(Edge, properties, vec![d()]),
        field!(Path, db, vec![1]),
        field!(Path, nodes, vec![7]),
        field!(Path, edges, vec![7]),
        field!(CapabilityId, value, s()),
        field!(CapabilityMetadataEntry, key, s()),
        field!(CapabilityMetadataEntry, value, s()),
        field!(CapabilityMetadata, reserved, vec![d()]),
        field!(CapabilityEntry, id, Some(d())),
        field!(CapabilityEntry, metadata, Some(d())),
        field!(CapabilityAdvertisement, format_version, 7),
        field!(CapabilityAdvertisement, entries, vec![d()]),
        field!(TerminalStats, rows_returned, 7),
        field!(TerminalError, code, 1),
        field!(TerminalError, message, s()),
        field!(TerminalReasonBody, reason, 1),
        field!(TerminalReasonBody, stats, Some(d())),
        field!(TerminalEnvelope, format_version, 7),
        field!(TerminalEnvelope, handle, Some(d())),
        field!(TerminalEnvelope, effective_deadline, Some(d())),
        arm!(TerminalEnvelope, body, terminal_envelope::Body::Clean, d()),
        arm!(TerminalEnvelope, body, terminal_envelope::Body::Error, d()),
        arm!(TerminalEnvelope, body, terminal_envelope::Body::Reason, d()),
        field!(RowBatch, format_version, 7),
        field!(RowBatch, handle, Some(d())),
        arm!(RowBatch, body, row_batch::Body::Header, d()),
        arm!(RowBatch, body, row_batch::Body::Rows, d()),
        arm!(RowBatch, body, row_batch::Body::Terminal, d()),
        arm!(RowBatch, body, row_batch::Body::WriteResult, d()),
        arm!(RowBatch, body, row_batch::Body::DdlResult, d()),
        arm!(RowBatch, body, row_batch::Body::Plan, d()),
        arm!(RowBatch, body, row_batch::Body::Committed, d()),
        field!(RunHeader, columns, vec![s()]),
        field!(Row, values, vec![d()]),
        field!(Rows, rows, vec![d()]),
        field!(WriteResult, columns, vec![s()]),
        field!(WriteResult, rows, vec![d()]),
        field!(WriteResult, rows_returned, 7),
        field!(DdlResult, job_id, 7),
        field!(DdlResult, index_id, 7),
        field!(DdlResult, generation, 7),
        field!(DdlResult, state, 1),
        field!(PlanDocument, segments, vec![d()]),
        field!(PlanNode, id, 7),
        field!(PlanNode, name, s()),
        field!(PlanNode, args, vec![d()]),
        field!(PlanNode, children, vec![d()]),
        field!(PlanNode, profile, Some(d())),
        field!(PlanArg, name, s()),
        field!(PlanArg, value, s()),
        field!(PlanProfile, rows, 7),
        field!(PlanProfile, work, 7),
        field!(PlanProfile, time_coarse, s()),
        field!(SchemaResponse, format_version, 7),
        field!(SchemaResponse, labels, vec![s()]),
        field!(SchemaResponse, relationship_types, vec![s()]),
        field!(SchemaResponse, property_keys, vec![s()]),
        field!(HealthResponse, format_version, 7),
        field!(HealthResponse, state, 1),
        field!(HealthResponse, active_reads, 7),
        field!(HealthResponse, active_writes, 7),
        field!(HealthResponse, read_queue_depth, 7),
        field!(HealthResponse, reserved_bytes, 7),
        field!(HealthResponse, scheduler_id, 7),
        field!(HealthResponse, config_fingerprint, 7),
        field!(HealthResponse, capabilities, Some(d())),
        field!(HealthResponse, storage_engine, s()),
        field!(HealthResponse, schema_version, 7),
        field!(HealthResponse, build_version, s()),
        field!(HealthResponse, storage_health, Some(d())),
        field!(HealthResponse, memory_pressure, 1),
        field!(HealthResponse, readiness, 1),
        field!(HealthResponse, reasons, vec![1]),
        field!(HealthResponse, generation, 7),
        field!(HealthResponse, holds, vec![d()]),
        field!(ReadinessHold, reason, 1),
        field!(ReadinessHold, condition_observed, 1),
        field!(ReadinessHold, remaining_ms, 7),
        field!(StorageHealth, state, 1),
        field!(StorageHealth, observed_state, Some(1)),
        field!(StorageHealth, observed_age_ms, Some(7)),
        field!(StorageHealth, background_errors, Some(7)),
        field!(ErrorDetail, format_version, 7),
        field!(ErrorDetail, code, 1),
        field!(ErrorDetail, message, s()),
        field!(ErrorDetail, partial_plan, Some(d())),
    ]
}

/// Every key of `bytes` that `expected` does not contain, or the walker's error.
fn unexpected_keys(bytes: &[u8], expected: &BTreeSet<(u32, u8)>) -> Result<Vec<(u32, u8)>, String> {
    Ok(keys(bytes)?
        .into_iter()
        .filter(|key| !expected.contains(key))
        .collect())
}

#[test]
fn encode_leg_exhaustive_mode_matches_the_descriptor() {
    let proto = parse_proto(PROTO);
    let instances = exhaustive_instances();
    assert_eq!(
        instances.len(),
        61,
        "40 messages plus 21 oneof-arm instances"
    );
    let covered: BTreeSet<&str> = instances.iter().map(|(name, _)| *name).collect();
    let parsed: BTreeSet<&str> = proto.messages.keys().map(String::as_str).collect();
    assert_eq!(
        covered, parsed,
        "the exhaustive literals cover exactly the parsed messages"
    );

    let mut observed: BTreeMap<&str, BTreeSet<(u32, u8)>> = BTreeMap::new();
    for (message, bytes) in &instances {
        let expected = expected_keys(&proto.messages[*message]);
        assert_eq!(unexpected_keys(bytes, &expected), Ok(vec![]), "{message}");
        observed
            .entry(message)
            .or_default()
            .extend(keys(bytes).expect("prost output walks"));
    }
    for (message, fields) in &proto.messages {
        assert_eq!(
            observed[message.as_str()],
            expected_keys(fields),
            "{message}"
        );
    }
}

#[test]
fn encode_leg_per_field_mode_sets_exactly_one_key() {
    let proto = parse_proto(PROTO);
    let instances = per_field_instances();
    let covered: BTreeSet<(&str, &str)> = instances.iter().map(|(m, f, _)| (*m, *f)).collect();
    let parsed: BTreeSet<(&str, &str)> = proto
        .messages
        .iter()
        .flat_map(|(m, fields)| fields.iter().map(move |f| (m.as_str(), f.name.as_str())))
        .collect();
    assert_eq!(parsed.len(), 130);
    assert_eq!(instances.len(), 130, "one row per field");
    assert_eq!(
        covered, parsed,
        "the setters cover exactly the parsed fields"
    );

    for (message, name, bytes) in &instances {
        let field = proto.messages[*message]
            .iter()
            .find(|field| field.name == *name)
            .expect("covered above");
        let observed: BTreeSet<(u32, u8)> = keys(bytes)
            .expect("prost output walks")
            .into_iter()
            .collect();
        assert_eq!(
            observed,
            BTreeSet::from([(field.number, expected_wire_type(field))]),
            "{message}.{name}"
        );
    }
}

#[test]
fn encode_leg_comparator_rejects_wrong_keys() {
    let proto = parse_proto(PROTO);
    let run_request = expected_keys(&proto.messages["RunRequest"]);
    let mut bytes = proto::RunRequest {
        statement: s(),
        ..Default::default()
    }
    .encode_to_vec();
    assert_eq!(unexpected_keys(&bytes, &run_request), Ok(vec![]));
    bytes.extend([15 << 3 | VARINT, 1]);
    assert_eq!(
        unexpected_keys(&bytes, &run_request),
        Ok(vec![(15, VARINT)])
    );

    // `Parameter.name` with the wrong wire type.
    let parameter = expected_keys(&proto.messages["Parameter"]);
    assert_eq!(
        unexpected_keys(&[1 << 3 | VARINT, 1], &parameter),
        Ok(vec![(1, VARINT)])
    );

    // Two `Node` tags swapped in the descriptor: the exhaustive union still matches, the
    // per-field mode does not.
    let mut swapped = proto.clone();
    let node = swapped.messages.get_mut("Node").expect("Node");
    let labels = node
        .iter()
        .position(|f| f.name == "labels")
        .expect("labels");
    let properties = node
        .iter()
        .position(|f| f.name == "properties")
        .expect("properties");
    node[labels].number = 4;
    node[properties].number = 3;
    assert_eq!(expected_keys(node), expected_keys(&proto.messages["Node"]));
    let labels_only = proto::Node {
        labels: vec![s()],
        ..Default::default()
    }
    .encode_to_vec();
    let field = &node[labels];
    assert_ne!(
        keys(&labels_only).expect("walks"),
        vec![(field.number, expected_wire_type(field))]
    );

    for malformed in [&[2 << 3 | LEN, 5, 1][..], &[1 << 3 | 3], &[0x80], &[0, 1]] {
        assert!(keys(malformed).is_err(), "{malformed:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// `ErrorCode` order
// ---------------------------------------------------------------------------------------------

const CORE_CODES: [grax_core::ErrorCode; 42] = {
    use grax_core::ErrorCode::*;
    [
        SyntaxError,
        UnsupportedStatement,
        UnsupportedVersion,
        ResourceLimit,
        UndefinedVariable,
        UnknownFunction,
        InvalidQuery,
        UnknownParameter,
        InvalidArgument,
        TypeError,
        DdlRequiresAutoCommit,
        RequestTooLarge,
        WriteTooLarge,
        ArithmeticOverflow,
        CapacityError,
        Cancelled,
        DeadlineExceeded,
        Busy,
        DatabaseBusy,
        SchedulerAlreadyRunning,
        SchedulerPanicked,
        AlreadyServing,
        InvalidConfiguration,
        UnsupportedFile,
        MigrationRequired,
        IoError,
        CodecError,
        Corruption,
        NodeNotFound,
        EdgeNotFound,
        MissingEndpoint,
        NodeHasEdges,
        IndexEncodingError,
        IndexAlreadyExists,
        IndexNotFound,
        IndexJobNotFound,
        InternalError,
        ResponseBufferOverflow,
        SchedulerStopped,
        StorageUnavailable,
        NotPermitted,
        OutcomeUnknown,
    ]
};

/// `grax_core::ErrorCode`'s variant names in declaration order, read from its source.
fn core_error_code_order() -> Vec<String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../grax-core/src/error.rs");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    let file = syn::parse_file(&text).expect("grax-core/src/error.rs parses");
    file.items
        .iter()
        .find_map(|item| match item {
            syn::Item::Enum(e) if e.ident == "ErrorCode" => Some(e),
            _ => None,
        })
        .expect("grax-core declares `enum ErrorCode`")
        .variants
        .iter()
        .map(|variant| variant.ident.to_string())
        .collect()
}

#[test]
fn error_code_order_is_grax_core_declaration_order() {
    let order = core_error_code_order();
    assert_eq!(order.len(), 42);
    let runtime: Vec<String> = CORE_CODES.iter().map(|code| format!("{code:?}")).collect();
    assert_eq!(runtime, order, "the runtime list is the declaration order");

    let proto = parse_proto(PROTO);
    let parsed: BTreeMap<&str, i32> = proto.enums["ErrorCode"]
        .iter()
        .map(|(name, number)| (name.as_str(), *number))
        .collect();
    assert_eq!(parsed.len(), 43);
    assert_eq!(parsed.get("Unspecified"), Some(&0));
    for (position, (name, core)) in order.iter().zip(CORE_CODES).enumerate() {
        let number = i32::try_from(position + 1).expect("small");
        assert_eq!(
            parsed.get(name.as_str()),
            Some(&number),
            "ERROR_CODE_{} must be {number}",
            snake(name).to_ascii_uppercase()
        );
        assert_eq!(
            proto::wire_error_code_to_proto(WireErrorCode::from(core)) as i32,
            number,
            "{name}"
        );
    }
}
