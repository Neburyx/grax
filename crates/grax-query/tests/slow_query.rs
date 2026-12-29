//! The slow-statement mark of the query log. The threshold is the whole process's, so this file
//! holds the one test that sets it.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grax_core::{MemoryGovernor, Value};
use grax_query::{execute_statement, set_slow_query_threshold, QueryLogCtx};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::Caps;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

type Captured = (String, Level, BTreeMap<String, String>);

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Captured>>>);

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let metadata = event.metadata();
        if !metadata.target().starts_with("grax_query::querylog") {
            return;
        }
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        let target = metadata.target().to_owned();
        self.0
            .lock()
            .unwrap()
            .push((target, *metadata.level(), fields));
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

#[test]
fn a_statement_at_the_threshold_is_marked_and_still_shows_no_value() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("slow-query").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let governor = MemoryGovernor::new(1 << 20);

    // The one event of a statement that succeeds, or fails on a parameter's value.
    let run = |source: &str, value: Value, succeeds: bool| -> Captured {
        let params = HashMap::from([("n".to_owned(), value)]);
        let capture = Capture::default();
        let events = Arc::clone(&capture.0);
        let outcome = tracing::subscriber::with_default(capture, || {
            execute_statement(
                db,
                source,
                &params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            )
        });
        assert_eq!(outcome.is_ok(), succeeds, "{source}");
        let mut events = events.lock().unwrap().clone();
        assert_eq!(events.len(), 1, "{events:?}");
        events.pop().unwrap()
    };
    let succeeding = || run("RETURN $n", Value::Str("hidden-7c1".into()), true);
    let failing = || run("RETURN 1 SKIP $n", Value::Str("hidden-7c1".into()), false);

    let hour = Some(Duration::from_secs(3600));
    for threshold in [None, hour] {
        set_slow_query_threshold(threshold);
        for (event, level) in [(succeeding(), Level::INFO), (failing(), Level::WARN)] {
            assert_eq!(event.0, "grax_query::querylog", "{threshold:?}");
            assert_eq!(event.1, level, "{threshold:?}");
        }
    }

    set_slow_query_threshold(hour);
    let fast_keys: Vec<String> = succeeding().2.into_keys().collect();
    set_slow_query_threshold(Some(Duration::ZERO));
    for (event, status) in [(succeeding(), "\"ok\""), (failing(), "\"error\"")] {
        let (target, level, fields) = &event;
        assert_eq!(target, "grax_query::querylog::slow");
        assert_eq!(*level, Level::WARN);
        assert_eq!(fields["status"], status);
        assert_eq!(fields["param_names"], "[\"n\"]");
        assert!(!format!("{fields:?}").contains("hidden-7c1"), "{fields:?}");
    }
    assert_eq!(succeeding().2.into_keys().collect::<Vec<_>>(), fast_keys);

    set_slow_query_threshold(None);
    assert_eq!(succeeding().0, "grax_query::querylog");
    drop(borrowed);
    owned.close().unwrap();
}
