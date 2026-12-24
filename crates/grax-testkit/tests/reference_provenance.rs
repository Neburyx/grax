//! The committed reference files are unchanged, and a row recorded later is accepted only when it
//! says it was recorded from the reference tag.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use grax_testkit::reference::provenance::{check, file_digest, Pins, Violation};
use grax_testkit::reference::{self, Fixture, Row, REFERENCE_DIR, ROWS};
use serde_json::{json, Map, Value as Json};

const NEW_ROW: Row = Row {
    family: "state",
    row: "added_later",
    fixture: "added_later",
    binary: false,
    target: "reference_state",
    test: Some("added_later_matches_reference"),
    unix_only: false,
};
const NEW_PATH: &str = "state/added_later.json";
const TAG_COMMIT: &str = "60fb0bfcbc9764b9611e55b7be28ba238981e9bd";
const OLDER_COMMIT: &str = "818b47a0fa20a3ea0934e7b66fbd3ab0fcb9ef21";

/// A copy of the committed reference directory that a case may damage.
struct CopiedDir(PathBuf);

impl CopiedDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grax-reference-pins-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        copy(Path::new(REFERENCE_DIR), &dir);
        Self(dir)
    }

    fn read(&self, path: &str) -> Vec<u8> {
        std::fs::read(self.0.join(path)).expect("read a copied file")
    }

    fn write(&self, path: &str, bytes: &[u8]) {
        std::fs::write(self.0.join(path), bytes).expect("write a copied file");
    }

    /// Change one value and leave every other byte as it was.
    fn replace_once(&self, path: &str, from: &str, to: &str) {
        let text = String::from_utf8(self.read(path)).expect("UTF-8");
        assert_eq!(text.matches(from).count(), 1, "{path}: {from}");
        self.write(path, text.replace(from, to).as_bytes());
    }

    fn check(&self, rows: &[Row], pins: &Pins) -> Vec<Violation> {
        check(&self.0, rows, pins)
    }
}

impl Drop for CopiedDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir(to).expect("create the copy");
    for entry in std::fs::read_dir(from).expect("read the reference directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy a reference file");
        }
    }
}

fn with_new_row() -> Vec<Row> {
    let mut rows = ROWS.to_vec();
    rows.push(NEW_ROW);
    rows
}

fn tag_marks() -> Map<String, Json> {
    object(json!({
        "tag": "redb-final", "tag_commit": TAG_COMMIT, "grax_commit": TAG_COMMIT,
        "engine": "redb", "redb": "4.2.0", "build": "backend-redb",
    }))
}

fn object(json: Json) -> Map<String, Json> {
    json.as_object().expect("an object").clone()
}

/// Write the new row's fixture with this provenance.
fn record(copy: &CopiedDir, provenance: Map<String, Json>) {
    let fixture = json!({ "provenance": provenance, "digest": "", "lines": ["node_count 0"] });
    copy.write(
        NEW_PATH,
        &serde_json::to_vec_pretty(&fixture).expect("JSON"),
    );
}

fn pinned(copy: &CopiedDir) -> Pins {
    let mut pins = Pins::committed();
    pins.tag_recorded.push_str(&format!(
        "file {} {NEW_PATH}\n",
        file_digest(&copy.read(NEW_PATH))
    ));
    pins
}

fn mark(field: &'static str, found: Option<&str>) -> Violation {
    Violation::Mark {
        row: "state/added_later".to_owned(),
        field,
        found: found.map(str::to_owned),
    }
}

/// What a fixture marked only as the historical ones are is refused for.
fn unmarked() -> Vec<Violation> {
    vec![
        mark("tag", None),
        mark("tag_commit", None),
        mark("grax_commit", Some(OLDER_COMMIT)),
        mark("engine", None),
        mark("build", None),
    ]
}

fn historical_provenance() -> Map<String, Json> {
    object(json!({
        "target": "reference_state", "family": "state", "row": "added_later",
        "redb": "4.2.0", "grax_commit": OLDER_COMMIT, "seed": "none",
    }))
}

#[test]
fn a_marked_and_pinned_new_row_is_accepted() {
    let copy = CopiedDir::new();
    record(&copy, tag_marks());
    assert_eq!(copy.check(&with_new_row(), &pinned(&copy)), []);
}

#[test]
fn a_new_row_without_the_mark_is_refused_whether_or_not_it_is_pinned() {
    let copy = CopiedDir::new();
    record(&copy, historical_provenance());

    let mut expected = vec![Violation::Unpinned(NEW_PATH.to_owned())];
    expected.extend(unmarked());
    assert_eq!(copy.check(&with_new_row(), &Pins::committed()), expected);

    assert_eq!(copy.check(&with_new_row(), &pinned(&copy)), unmarked());
}

#[test]
fn each_wrong_mark_is_refused() {
    let wrong = [
        ("tag", "redb-next"),
        ("tag_commit", "0000000000000000000000000000000000000000"),
        ("grax_commit", OLDER_COMMIT),
        ("engine", "rocksdb"),
        ("redb", "4.1.0"),
        ("build", "backend-rocksdb"),
    ];
    for (field, value) in wrong {
        let copy = CopiedDir::new();
        let mut provenance = tag_marks();
        provenance.insert(field.to_owned(), json!(value));
        record(&copy, provenance);
        assert_eq!(
            copy.check(&with_new_row(), &pinned(&copy)),
            [mark(field, Some(value))]
        );
    }
}

#[test]
fn a_new_row_without_a_readable_fixture_is_refused() {
    let copy = CopiedDir::new();
    let unreadable = [Violation::Unreadable(NEW_PATH.to_owned())];
    assert_eq!(copy.check(&with_new_row(), &Pins::committed()), unreadable);

    copy.write(NEW_PATH, b"{");
    assert_eq!(copy.check(&with_new_row(), &pinned(&copy)), unreadable);
}

/// Change the first recorded value and make the fixture's own digest match it.
fn alter_and_reseal(copy: &CopiedDir, row: &Row) {
    let mut fixture = Fixture::read(&copy.0, row).expect("committed reference");
    let line = fixture.lines[0].clone();
    let digest = fixture.digest.clone();
    fixture.lines[0].push('0');
    fixture.reseal();
    let path = &format!("{}/{}.json", row.family, row.fixture);
    copy.replace_once(
        path,
        &format!("\"{line}\""),
        &format!("\"{}\"", fixture.lines[0]),
    );
    copy.replace_once(path, &digest, &fixture.digest);
}

#[test]
fn a_later_pin_cannot_hide_a_changed_historical_file() {
    let copy = CopiedDir::new();
    alter_and_reseal(&copy, reference::row("state", "empty"));
    let mut pins = Pins::committed();
    pins.tag_recorded.push_str(&format!(
        "file {} state/empty.json\n",
        file_digest(&copy.read("state/empty.json"))
    ));

    assert_eq!(
        copy.check(ROWS, &pins),
        ["state/empty.json"; 2]
            .into_iter()
            .zip([Violation::PinnedTwice, Violation::Altered])
            .map(|(path, violation)| violation(path.to_owned()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_row_without_a_test_may_hold_only_its_reason() {
    let new_row = Row {
        test: None,
        ..NEW_ROW
    };
    let mut rows = ROWS.to_vec();
    rows.push(new_row);
    let copy = CopiedDir::new();
    let reason = json!({ "row": "added_later", "no_reference": "a reason" });
    copy.write(NEW_PATH, reason.to_string().as_bytes());
    assert_eq!(copy.check(&rows, &pinned(&copy)), []);

    let mut mixed = reason;
    mixed["lines"] = json!(["node_count 0"]);
    copy.write(NEW_PATH, mixed.to_string().as_bytes());
    assert_eq!(
        copy.check(&rows, &pinned(&copy)),
        [Violation::NotOnlyReason("state/added_later".to_owned())]
    );
}

#[test]
fn a_row_without_a_test_may_not_have_a_byte_file() {
    let mut rows = ROWS.to_vec();
    let row = rows
        .iter_mut()
        .find(|r| r.row == "capacity_error")
        .expect("registered");
    row.binary = true;
    assert_eq!(
        check(Path::new(REFERENCE_DIR), &rows, &Pins::committed()),
        [Violation::NotOnlyReason("errors/capacity_error".to_owned())]
    );
}

#[test]
fn a_byte_file_added_to_a_historical_row_needs_the_mark() {
    let mut rows = ROWS.to_vec();
    let row = rows
        .iter_mut()
        .find(|r| (r.family, r.row) == ("state", "empty"))
        .expect("registered");
    row.binary = true;
    let copy = CopiedDir::new();
    copy.write("state/empty.bin", b"bytes");
    let mut pins = Pins::committed();
    pins.tag_recorded
        .push_str(&format!("file {} state/empty.bin\n", file_digest(b"bytes")));

    let found = copy.check(&rows, &pins);
    let fields: Vec<_> = found
        .iter()
        .map(|violation| match violation {
            Violation::Mark { row, field, .. } if row == "state/empty" => *field,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        fields,
        ["tag", "tag_commit", "grax_commit", "engine", "build"]
    );
}

#[test]
fn an_altered_and_resealed_reference_is_refused() {
    let copy = CopiedDir::new();
    let row = reference::row("state", "empty");
    alter_and_reseal(&copy, row);
    let fixture = Fixture::read(&copy.0, row).expect("the altered fixture");
    // The row's own check accepts the altered values once the digest matches them.
    fixture
        .verify(row, None, &fixture.lines)
        .expect("the seal holds");

    assert_eq!(
        copy.check(ROWS, &Pins::committed()),
        [Violation::Altered("state/empty.json".to_owned())]
    );
}

#[test]
fn an_altered_outcome_reason_or_byte_file_is_refused() {
    let outcome = "recovery/durability_stage_panic.json";
    let reason = "errors/capacity_error.json";
    let bytes = "header/redb-magic.bin";
    let copy = CopiedDir::new();
    copy.replace_once(outcome, r#""committed","#, r#""other","#);
    copy.replace_once(reason, "is not feasible", "is not possible");
    let mut altered = copy.read(bytes);
    altered[0] ^= 1;
    copy.write(bytes, &altered);

    assert_eq!(
        copy.check(ROWS, &Pins::committed()),
        [reason, bytes, outcome].map(|path| Violation::Altered(path.to_owned()))
    );
}

#[test]
fn a_file_added_removed_or_pinned_twice_is_refused() {
    let copy = CopiedDir::new();
    copy.write("state/extra.json", b"{}");
    std::fs::remove_file(copy.0.join("state/empty.json")).expect("remove a file");
    let mut pins = Pins::committed();
    let chain = file_digest(&copy.read("state/chain.json"));
    pins.tag_recorded
        .push_str(&format!("file {chain} state/chain.json\nrow state x x\n"));

    assert_eq!(
        copy.check(ROWS, &pins),
        [
            Violation::PinnedTwice("state/chain.json".to_owned()),
            Violation::BadManifestLine("row state x x".to_owned()),
            Violation::Unpinned("state/extra.json".to_owned()),
            Violation::Absent("state/empty.json".to_owned()),
        ]
    );
}

#[test]
fn a_row_added_to_the_historical_list_is_refused() {
    let copy = CopiedDir::new();
    record(&copy, historical_provenance());
    // The row and its file are both listed, so only the list's own digest can tell.
    let mut pins = Pins::committed();
    pins.historical.push_str(&format!(
        "file {} {NEW_PATH}\nrow state added_later added_later\n",
        file_digest(&copy.read(NEW_PATH))
    ));

    assert_eq!(
        copy.check(&with_new_row(), &pins),
        [Violation::HistoricalManifestAltered]
    );
}

#[test]
fn a_historical_row_that_is_no_longer_registered_is_refused() {
    let rows: Vec<Row> = ROWS
        .iter()
        .copied()
        .filter(|r| (r.family, r.row) != ("state", "empty"))
        .collect();
    assert_eq!(
        check(Path::new(REFERENCE_DIR), &rows, &Pins::committed()),
        [Violation::RowRemoved("state/empty".to_owned())]
    );
}
