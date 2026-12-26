//! The error tables of `spec/wire-format.md` against the code: each code's spelling on the wire,
//! its HTTP status and its gRPC status.

use std::collections::BTreeMap;

use grax_core::ErrorCode;
use grax_server::{grpc_code_for, http_status_for};
use grax_wire::WireErrorCode;

const SPEC: &str = include_str!("../../../spec/wire-format.md");

/// Every code, with a match that does not compile until a new one is listed.
macro_rules! every_code {
    ($($code:ident),* $(,)?) => {
        const EVERY_CODE: &[ErrorCode] = &[$(ErrorCode::$code),*];

        const _: fn(ErrorCode) = |code| match code {
            $(ErrorCode::$code => (),)*
        };
    };
}

every_code!(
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
);

/// The cells of each row of the table that begins with `header`.
fn table(header: &str) -> Vec<Vec<&'static str>> {
    let mut lines = SPEC.lines().skip_while(|line| *line != header);
    assert!(lines.next().is_some(), "no table `{header}`");
    lines
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .map(|line| line.trim_matches('|').split('|').map(str::trim).collect())
        .collect()
}

fn name(cell: &str) -> &str {
    cell.trim_matches('`')
}

/// The wire spelling of `code`, as a client reads it.
fn spelled(code: ErrorCode) -> String {
    let quoted = grax_wire::to_json(&WireErrorCode::from(code)).expect("a code");
    quoted.trim_matches('"').to_owned()
}

/// Each row once, so that a repeated one cannot hide a missing one.
fn pairs<'a>(rows: impl IntoIterator<Item = (&'a str, &'a str)>) -> BTreeMap<String, String> {
    let mut pairs = BTreeMap::new();
    for (key, value) in rows {
        let before = pairs.insert(key.to_owned(), value.to_owned());
        assert_eq!(before, None, "{key} has two rows");
    }
    pairs
}

#[test]
fn the_table_of_spellings_is_the_codes() {
    let rows = table("| Core `ErrorCode` | Wire `code` |");
    let said = pairs(rows.iter().map(|row| (name(row[0]), name(row[1]))));
    let meant = EVERY_CODE
        .iter()
        .map(|&code| (format!("{code:?}"), spelled(code)))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(said, meant);
}

#[test]
fn the_table_of_http_statuses_is_the_mapping() {
    let rows = table("| Status | Codes |");
    let said = pairs(
        rows.iter()
            .flat_map(|row| row[1].split(',').map(|code| (name(code.trim()), row[0]))),
    );
    let meant = EVERY_CODE
        .iter()
        .map(|&code| {
            let status = http_status_for(code).as_u16().to_string();
            (spelled(code), status)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(said, meant);
}

#[test]
fn the_table_of_grpc_statuses_is_the_mapping() {
    let rows = table("| ErrorCode | gRPC Code | | ErrorCode | gRPC Code |");
    // Two pairs of columns side by side, the second shorter.
    let said = pairs(
        rows.iter()
            .flat_map(|row| [(row[0], row[1]), (row[3], row[4])])
            .filter(|(code, _)| !code.is_empty()),
    );
    let meant = EVERY_CODE
        .iter()
        .map(|&code| (format!("{code:?}"), format!("{:?}", grpc_code_for(code))))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(said, meant);
}
