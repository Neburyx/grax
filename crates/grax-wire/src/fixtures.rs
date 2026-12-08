//! Canonical wire fixture descriptors and their producer.

mod bounds;
mod build;
mod control;
mod error;
mod health_admin;
mod response;
mod seed;

/// The protocol document family a fixture belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixtureFamily {
    Request,
    Value,
    Cell,
    Control,
    Response,
    Ndjson,
    Error,
    Health,
    Admin,
}

/// The encoding of a fixture's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixtureEncoding {
    Json,
    Protobuf,
}

/// One canonical fixture: its identity, corpus-relative path and exact bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixtureCase {
    pub family: FixtureFamily,
    pub encoding: FixtureEncoding,
    pub id: String,
    pub path: String,
    pub bytes: Vec<u8>,
}

/// Every canonical fixture case, sorted strictly by id.
pub fn all_cases() -> Vec<FixtureCase> {
    let mut cases = seed::cases();
    cases.extend(error::cases());
    cases.extend(response::cases());
    cases.extend(health_admin::cases());
    cases.extend(control::cases());
    let invalid = bounds::cases(&cases);
    cases.extend(invalid);
    build::sorted(cases)
}
