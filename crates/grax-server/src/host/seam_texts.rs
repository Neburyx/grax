//! Texts that only the test seams of the server hold.
//!
//! The server takes them from here, and `cargo xtask production-binary` includes this file: none
//! may be in the release server, and every one must be in a release build that has the seams.
//! Keep it free of anything but constants. An optimised build may drop the text of a short string
//! that is only compared or copied, so the server passes such a one through `black_box`; the
//! check's second build says when one is dropped.

pub const SELECTOR_VARIABLE: &str = "GRAX_HOST_SELECTOR";
pub const HOLD_DIRECTORY_VARIABLE: &str = "GRAX_HOST_HOLD_DIR";
/// Written again where the thread is spawned, as the thread policy asks for a literal there.
pub const HOLDS_THREAD: &str = "grax-test-holds";
pub const LISTENER_PANIC: &str = "selected panic of the listener";
pub const LISTENER_JOIN_FAILURE: &str = "selected failure at the join";
pub const STEP_FAILURE: &str = "selected failure of a shutdown step";
pub const COORDINATOR_PANIC: &str = "selected panic of the shutdown coordinator";
/// Written again in `grax-query`, whose hook at a chunk of a split statement it is.
pub const CHUNK_PANIC: &str = "grax-query test hook: a panic at a chunk";

/// The failures of a start.
pub const NAMES: [&str; 12] = [
    "scheduler-fail",
    "scheduler-panic",
    "facade-refused",
    "facade-panic",
    "log-refused",
    "identity-line",
    "grpc-line",
    "report-line",
    "service-claimed",
    "service-panic",
    "handover-panic",
    "serving-panic",
];

/// What acts on a server that has started: the listener's failures, the holds and the shutdown's
/// failures.
pub const SERVING_NAMES: [&str; 9] = [
    "listener-panic",
    "listener-join-fail",
    "hold-read",
    "hold-commit",
    "hold-maintenance",
    "hold-read-and-commit",
    "hold-backup",
    "step-fail",
    "barrier-panic",
];

/// The texts above that are not names of selectors.
#[allow(dead_code)] // read by the check
pub const TEXTS: [&str; 8] = [
    SELECTOR_VARIABLE,
    HOLD_DIRECTORY_VARIABLE,
    HOLDS_THREAD,
    LISTENER_PANIC,
    LISTENER_JOIN_FAILURE,
    STEP_FAILURE,
    COORDINATOR_PANIC,
    CHUNK_PANIC,
];
