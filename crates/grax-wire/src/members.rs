//! The member names this crate's strict decoders accept, for the check of the public surface.

use crate::{cell, codec, dto, operator};

/// The members of the types whose derived decoders deny unknown fields, and the tag of
/// `WireTerminalBody`.
const DERIVED_MEMBERS: [&str; 18] = [
    "timeout_ms",
    "clamped",
    "kind",
    "stats",
    "code",
    "message",
    "reason",
    "rows_returned",
    "rows",
    "work",
    "time_coarse",
    "segments",
    "id",
    "name",
    "args",
    "children",
    "profile",
    "value",
];

/// Every member name a strict decoder of this crate accepts. A name appears once for each list
/// which holds it.
pub fn accepted_members() -> Vec<&'static str> {
    [
        &DERIVED_MEMBERS[..],
        &codec::MEMBER_LISTS.concat(),
        &cell::NODE_MEMBERS,
        &cell::EDGE_MEMBERS,
        &cell::PATH_MEMBERS,
        &[cell::TAG_KEY, cell::PAYLOAD_KEY],
        &[dto::RESERVED_KEY],
        &operator::REFUSAL_MEMBERS,
        &operator::AGE_MEMBERS,
        &operator::FIGURE_MEMBERS,
        &operator::COMPACTION_REQUEST_MEMBERS,
        &operator::COMPACTION_REPORT_MEMBERS,
        &operator::BACKUP_REQUEST_MEMBERS,
        &operator::BACKUP_REPORT_MEMBERS,
    ]
    .concat()
}
