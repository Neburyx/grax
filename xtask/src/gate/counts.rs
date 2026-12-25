//! The test-count record: how many tests each test stage runs for each package. The gate prints
//! what it counted, and its last stage fails if a count is below the committed record.
//!
//! That is all it guarantees. A count above the record passes and is printed, because tests are
//! added all the time: until the next update, that many can be removed again unnoticed. A test
//! replaced by another in the same package and stage does not change a count.
//!
//! The record is written only from the log of a finished gate, by
//! `cargo xtask test-counts update <log>`. Until the first update it says `unfilled`; then, and
//! on another platform than the record's (counts differ between platforms), the gate reports next
//! to its verdict that it checked nothing.
//!
//! Not counted: the `trybuild-warm`, `wire-contract` and `coverage` stages, which run tests that
//! the runtime legs also run.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::path::Path;

pub const RECORD: &str = "xtask/test-counts.txt";
pub const STAGE: &str = "test-counts";
pub const USAGE: &str = "usage: cargo xtask test-counts update <gate log>";

const COUNT: &str = "gate: count ";
const PLATFORM: &str = "gate: count-platform ";
/// The number of count lines and the sum of their tests, by which a cut log is known.
const TOTAL: &str = "gate: count-total ";
/// The line of a record that no update has written yet.
const UNFILLED: &str = "unfilled";
const HEADER: &str = "\
# Tests run by each gate stage, per package or test file. The gate fails if a count is lower.
# Written from a gate log by `cargo xtask test-counts update <log>`; do not edit by hand.
# Lines: `platform <os>`, then `<stage> <name> <tests>`; `unfilled` before the first update.
";

/// `(stage, package or file)` to the number of tests.
pub type Counts = BTreeMap<(String, String), u64>;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Record {
    pub unfilled: bool,
    pub platform: String,
    pub counts: Counts,
}

/// Records one count and prints it in the form [`from_log`] reads. A zero is left out: a recorded
/// entry that is not counted is a drop to zero.
pub fn add(counts: &mut Counts, stage: &str, name: &str, tests: u64) {
    if tests > 0 {
        println!("{COUNT}{stage} {name} {tests}");
        counts.insert((stage.to_owned(), name.to_owned()), tests);
    }
}

/// The tests per package of a `cargo nextest list --message-format oneline` listing.
pub fn listed(listing: &str) -> BTreeMap<String, u64> {
    let mut packages = BTreeMap::new();
    for line in listing.lines() {
        let mut words = line.split_whitespace();
        if let (Some(binary), Some(_)) = (words.next(), words.next()) {
            let package = binary.split("::").next().unwrap_or(binary);
            *packages.entry(package.to_owned()).or_insert(0) += 1;
        }
    }
    packages
}

/// The tests that passed, over every `test result:` line of a `cargo test` run.
pub fn passed(stdout: &str) -> u64 {
    stdout
        .lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("test result: ok. ")?;
            rest.split_once(" passed;")?.0.parse::<u64>().ok()
        })
        .sum()
}

fn entry(counts: &mut Counts, line: &str) -> Result<(), String> {
    let malformed = || format!("malformed count `{line}`");
    let [stage, name, tests] = line.split_whitespace().collect::<Vec<_>>()[..] else {
        return Err(malformed());
    };
    let tests = tests.parse().map_err(|_| malformed())?;
    match counts.insert((stage.to_owned(), name.to_owned()), tests) {
        None => Ok(()),
        Some(_) => Err(format!("`{stage} {name}` is counted twice")),
    }
}

impl Record {
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut record = Self::default();
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if line == UNFILLED {
                record.unfilled = true;
            } else if let Some(platform) = line.strip_prefix("platform ") {
                record.platform = platform.to_owned();
            } else {
                entry(&mut record.counts, line)?;
            }
        }
        if record.unfilled && !record.counts.is_empty() {
            return Err(format!("the record says `{UNFILLED}` and holds counts"));
        }
        if !record.unfilled && record.counts.is_empty() {
            return Err(format!(
                "the record holds no counts and does not say `{UNFILLED}`"
            ));
        }
        if !record.counts.is_empty() && record.platform.is_empty() {
            return Err("the record names no platform".to_owned());
        }
        Ok(record)
    }

    pub fn render(&self) -> String {
        let mut text = format!("{HEADER}platform {}\n", self.platform);
        for ((stage, name), tests) in &self.counts {
            text.push_str(&format!("{stage} {name} {tests}\n"));
        }
        text
    }
}

/// One line per entry that differs: `stage name: old -> new`.
fn differences(old: &Counts, new: &Counts) -> Vec<(String, u64, u64)> {
    let keys: BTreeSet<_> = old.keys().chain(new.keys()).collect();
    keys.into_iter()
        .filter_map(|key| {
            let was = old.get(key).copied().unwrap_or(0);
            let is = new.get(key).copied().unwrap_or(0);
            (was != is).then(|| (format!("{} {}", key.0, key.1), was, is))
        })
        .collect()
}

/// Why nothing can be compared on `platform`, if so.
fn not_checked(record: &Record, platform: &str) -> Option<String> {
    let why = if record.unfilled {
        format!(
            "{RECORD} holds no counts yet; fill it from the log of a green gate with \
             `cargo xtask test-counts update <log>`"
        )
    } else if record.platform != platform {
        format!(
            "{RECORD} was counted on {}, this gate runs on {platform}",
            record.platform
        )
    } else {
        return None;
    };
    Some(format!("NOT CHECKED: {why}"))
}

/// What the gate prints about `counted`, and whether no count dropped.
fn compare(record: &Record, counted: &Counts) -> (Vec<String>, bool) {
    let changes = differences(&record.counts, counted);
    let dropped = changes.iter().filter(|(_, was, is)| is < was).count();
    let mut lines: Vec<String> = changes
        .iter()
        .map(|(entry, was, is)| {
            let what = if is < was { "DROPPED" } else { "added" };
            format!("{what}: {entry}: {was} -> {is}")
        })
        .collect();
    lines.push(if dropped > 0 {
        format!(
            "{dropped} count(s) below {RECORD}; if the tests were removed on purpose, record it \
             with `cargo xtask test-counts update <this log>`"
        )
    } else if changes.is_empty() {
        "every count equals the record".to_owned()
    } else {
        "no count is below the record; added tests are not yet recorded".to_owned()
    });
    (lines, dropped == 0)
}

fn total(counts: &Counts) -> String {
    format!("{} {}", counts.len(), counts.values().sum::<u64>())
}

/// The `test-counts` stage. A missing record, or an empty one that does not say `unfilled`,
/// fails. When nothing could be compared, the returned note says so.
pub fn check(root: &Path, counted: &Counts) -> Result<Option<String>, String> {
    let platform = std::env::consts::OS;
    println!("{PLATFORM}{platform}");
    println!("{TOTAL}{}", total(counted));
    let text = fs::read_to_string(root.join(RECORD))
        .map_err(|error| format!("cannot read {RECORD}: {error}"))?;
    let record = Record::parse(&text).map_err(|error| format!("{RECORD}: {error}"))?;
    if let Some(note) = not_checked(&record, platform) {
        println!("gate: {STAGE}: {note}");
        return Ok(Some(format!("{STAGE}: {note}")));
    }
    let (lines, ok) = compare(&record, counted);
    for line in lines {
        println!("gate: {STAGE}: {line}");
    }
    if ok {
        Ok(None)
    } else {
        Err("the set of tests shrank".to_owned())
    }
}

/// The counts of a finished gate's log. The gate must have passed every stage, or failed only
/// `test-counts`, the last stage that runs tests: anything else may have left stages uncounted.
pub fn from_log(log: &str) -> Result<Record, String> {
    let mut record = Record::default();
    let mut statuses: Vec<(&str, &str)> = Vec::new();
    let mut in_summary = false;
    let mut summaries = 0;
    let mut opened: Vec<usize> = Vec::new();
    let mut totals: Vec<&str> = Vec::new();
    for line in log.lines().map(str::trim_end) {
        if let Some(platform) = line.strip_prefix(PLATFORM) {
            record.platform = platform.to_owned();
        } else if let Some(printed) = line.strip_prefix(TOTAL) {
            totals.push(printed);
        } else if let Some(count) = line.strip_prefix(COUNT) {
            entry(&mut record.counts, count)?;
        } else if let Some((_, rest)) = line
            .strip_prefix("gate ")
            .and_then(|line| line.split_once(": "))
        {
            if rest == "summary" {
                in_summary = true;
                summaries += 1;
            } else if let Some(stage) = rest.strip_prefix("  ").filter(|_| in_summary) {
                statuses.extend(stage.split_once(": "));
            } else if let Some(stages) = rest.strip_suffix(" stages") {
                opened.extend(stages.parse::<usize>());
            }
        }
    }
    if summaries != 1 {
        return Err(format!(
            "the log holds {summaries} gate summaries, not one: give the log of one finished gate"
        ));
    }
    if opened != [statuses.len()] {
        return Err(format!(
            "the log is cut: its summary lists {} stages, its opening line(s) say {opened:?}",
            statuses.len()
        ));
    }
    let mut counts_failed = false;
    for (stage, status) in statuses.iter().copied() {
        match status {
            "pass" => {}
            "fail" if stage == STAGE => counts_failed = true,
            "not run" if counts_failed => {}
            _ => return Err(format!("the gate did not pass: {stage}: {status}")),
        }
    }
    if !statuses.iter().any(|(stage, _)| *stage == STAGE) {
        return Err(format!("the gate of this log has no {STAGE} stage"));
    }
    if record.platform.is_empty() || record.counts.is_empty() {
        return Err("the log holds no test counts".to_owned());
    }
    let counted = total(&record.counts);
    if totals != [counted.as_str()] {
        return Err(format!(
            "the log is cut: it holds counts (entries, tests) `{counted}`, its {STAGE} stage \
             printed {totals:?}"
        ));
    }
    Ok(record)
}

/// Replaces the record with the counts of the log and returns what changed.
pub fn update(root: &Path, log: &Path) -> Result<Vec<String>, String> {
    let text = fs::read(log).map_err(|error| format!("cannot read {}: {error}", log.display()))?;
    let new = from_log(&String::from_utf8_lossy(&text))?;
    let path = root.join(RECORD);
    let old = match fs::read_to_string(&path) {
        // An unreadable record is not replaced: what it held could not be compared.
        Ok(text) => Record::parse(&text).map_err(|error| format!("{RECORD}: {error}"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Record::default(),
        Err(error) => return Err(format!("cannot read {RECORD}: {error}")),
    };
    if !old.platform.is_empty() && old.platform != new.platform {
        return Err(format!(
            "{RECORD} was counted on {}, the log is from {}; give a log from {}",
            old.platform, new.platform, old.platform
        ));
    }
    if old == new {
        return Ok(vec![format!("{RECORD} is unchanged")]);
    }
    let changes = differences(&old.counts, &new.counts);
    let dropped = changes.iter().filter(|(_, was, is)| is < was).count();
    let mut lines: Vec<String> = changes
        .iter()
        .map(|(entry, was, is)| {
            let mark = if is < was { "DROPPED: " } else { "" };
            format!("{mark}{entry}: {was} -> {is}")
        })
        .collect();
    fs::write(&path, new.render()).map_err(|error| format!("cannot write {RECORD}: {error}"))?;
    lines.push(format!(
        "{RECORD} written, commit it; {} change(s), DROPPED: {dropped}",
        changes.len()
    ));
    Ok(lines)
}

/// `cargo xtask test-counts update <log>`.
pub fn run(args: &[OsString]) -> i32 {
    let [verb, log] = args else {
        eprintln!("{USAGE}");
        return 2;
    };
    if verb != "update" {
        eprintln!("{USAGE}");
        return 2;
    }
    match update(&crate::feature_policy::workspace_root(), Path::new(log)) {
        Ok(lines) => {
            for line in lines {
                println!("test-counts: {line}");
            }
            0
        }
        Err(error) => {
            eprintln!("test-counts: {error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counts(list: &[(&str, &str, u64)]) -> Counts {
        list.iter()
            .map(|(stage, name, tests)| (((*stage).to_owned(), (*name).to_owned()), *tests))
            .collect()
    }

    fn record(list: &[(&str, &str, u64)]) -> Record {
        Record {
            unfilled: false,
            platform: "linux".to_owned(),
            counts: counts(list),
        }
    }

    /// A finished gate's log with the count lines and the statuses of the last two stages.
    fn log(count: &str, tests: &str, counts_status: &str) -> String {
        let stages = 2 + counts_status.matches('\n').count();
        let total = if count.is_empty() { "0 0" } else { "1 7" };
        format!(
            "gate all: {stages} stages\n    PASS [ 0.1s] a::b c\n{count}gate: count-platform linux\n\
             gate: count-total {total}\ngate all: summary\ngate all:   runtime-workspace: {tests}\n\
             gate all:   test-counts: {counts_status}\ngate all: PASS\n"
        )
    }

    const LINE: &str = "gate: count runtime-workspace grax-core 7\n";

    #[test]
    fn a_listing_is_counted_by_package() {
        let listing = "grax-storage::crash a\ngrax-storage::crash b\ngrax-storage db::t\n\
                       grax-cli::bin/grax t\n\n";
        assert_eq!(
            listed(listing),
            BTreeMap::from([("grax-storage".to_owned(), 3), ("grax-cli".to_owned(), 1)])
        );
    }

    #[test]
    fn passed_doctests_are_summed_over_every_result_line() {
        let stdout = "running 2 tests\ntest result: ok. 2 passed; 0 failed; 1 ignored\n\
                      test result: ok. 3 passed; 0 failed; 0 ignored\n";
        assert_eq!(passed(stdout), 5);
        assert_eq!(passed("running 0 tests\n"), 0);
    }

    #[test]
    fn a_drop_fails_and_a_rise_passes_and_both_are_named() {
        let old = record(&[("leg", "a", 5), ("leg", "gone", 2)]);
        let same = counts(&[("leg", "a", 5), ("leg", "gone", 2)]);
        assert_eq!(
            compare(&old, &same),
            (vec!["every count equals the record".to_owned()], true)
        );

        let more = counts(&[("leg", "a", 6), ("leg", "gone", 2), ("leg", "new", 1)]);
        let (lines, ok) = compare(&old, &more);
        assert!(ok);
        assert_eq!(
            lines[..2],
            ["added: leg a: 5 -> 6", "added: leg new: 0 -> 1"]
        );

        let (lines, ok) = compare(&old, &counts(&[("leg", "a", 4)]));
        assert!(!ok);
        assert_eq!(
            lines[..2],
            ["DROPPED: leg a: 5 -> 4", "DROPPED: leg gone: 2 -> 0"]
        );
    }

    #[test]
    fn an_unfilled_record_or_another_platform_is_reported_as_not_checked() {
        let unfilled = Record::parse(&format!("{HEADER}{UNFILLED}\n")).unwrap();
        let filled = record(&[("leg", "a", 5)]);
        for (record, platform) in [(&unfilled, "linux"), (&filled, "macos")] {
            let note = not_checked(record, platform).unwrap();
            assert!(note.starts_with("NOT CHECKED: "), "{note}");
        }
        assert_eq!(not_checked(&filled, "linux"), None);
    }

    #[test]
    fn a_record_without_counts_must_say_unfilled() {
        for bad in [
            "",
            HEADER,
            "platform linux\n",
            "unfilled\nplatform l\nleg a 1",
        ] {
            assert!(Record::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_record_survives_a_render_and_rejects_bad_lines() {
        let written = record(&[("leg", "a", 5), ("python-tests", "b/c.py", 9)]);
        assert_eq!(Record::parse(&written.render()), Ok(written));
        for bad in [
            "platform linux\nleg a",
            "platform linux\nleg a x",
            "platform linux\nleg a 1\nleg a 2",
            "leg a 1",
        ] {
            assert!(Record::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn counts_are_read_from_a_gate_that_passed_or_failed_only_on_them() {
        let expected = record(&[("runtime-workspace", "grax-core", 7)]);
        for status in ["pass", "fail"] {
            assert_eq!(from_log(&log(LINE, "pass", status)).as_ref(), Ok(&expected));
        }
        // `ci` runs its release build after the counts.
        let ci = log(LINE, "pass", "fail\ngate all:   release: not run");
        assert_eq!(from_log(&ci), Ok(expected));
    }

    /// A log whose first lines, with the opening line and a count, are gone.
    fn cut_at_start() -> String {
        let second = "gate: count runtime-workspace grax-cli 2\n";
        let whole =
            log(&format!("{LINE}{second}"), "pass", "pass").replace("total 1 7", "total 2 9");
        assert!(from_log(&whole).is_ok());
        whole[whole.find(second).unwrap()..].to_owned()
    }

    #[test]
    fn an_unfinished_failed_or_countless_log_is_refused() {
        let cut = log(LINE, "pass", "pass").replace("summary", "");
        let twice = log(LINE, "pass", "pass").repeat(2);
        for (text, why) in [
            (cut, "0 gate summaries"),
            (twice, "counted twice"),
            (log(LINE, "fail", "not run"), "runtime-workspace: fail"),
            (log(LINE, "pass", "not run"), "test-counts: not run"),
            (log("", "pass", "pass"), "no test counts"),
            (cut_at_start(), "its opening line(s) say []"),
            (
                log(LINE, "pass", "pass").replace("2 stages", "3 stages"),
                "say [3]",
            ),
            (
                log(LINE, "pass", "pass").replace("total 1 7", "total 2 9"),
                "printed [\"2 9\"]",
            ),
        ] {
            let error = from_log(&text).unwrap_err();
            assert!(error.contains(why), "{why}: {error}");
        }
    }

    #[test]
    fn an_update_writes_the_record_and_says_what_changed() {
        let root = std::env::temp_dir().join(format!("xtask-counts-{}", std::process::id()));
        fs::create_dir_all(root.join("xtask")).unwrap();
        fs::write(root.join(RECORD), format!("{HEADER}{UNFILLED}\n")).unwrap();
        let path = root.join("gate.log");
        fs::write(&path, log(LINE, "pass", "pass")).unwrap();

        let lines = update(&root, &path).unwrap();
        assert_eq!(lines[0], "runtime-workspace grax-core: 0 -> 7");
        let written = fs::read_to_string(root.join(RECORD)).unwrap();
        assert_eq!(
            Record::parse(&written),
            Ok(record(&[("runtime-workspace", "grax-core", 7)]))
        );
        assert_eq!(
            update(&root, &path).unwrap(),
            [format!("{RECORD} is unchanged")]
        );

        let fewer = log(LINE, "pass", "fail")
            .replace("grax-core 7", "grax-core 6")
            .replace("total 1 7", "total 1 6");
        fs::write(&path, &fewer).unwrap();
        let lines = update(&root, &path).unwrap();
        assert_eq!(lines[0], "DROPPED: runtime-workspace grax-core: 7 -> 6");
        assert!(lines[1].ends_with("DROPPED: 1"), "{lines:?}");

        let written = fs::read_to_string(root.join(RECORD)).unwrap();
        fs::write(&path, fewer.replace("platform linux", "platform macos")).unwrap();
        let error = update(&root, &path).unwrap_err();
        assert!(error.contains("the log is from macos"), "{error}");
        assert_eq!(fs::read_to_string(root.join(RECORD)).unwrap(), written);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_missing_record_fails_and_the_committed_one_parses() {
        let missing = Path::new("/nonexistent/xtask-test-counts-root");
        assert!(check(missing, &Counts::new())
            .unwrap_err()
            .starts_with("cannot read "));
        let root = crate::feature_policy::workspace_root();
        let committed = fs::read_to_string(root.join(RECORD)).unwrap();
        Record::parse(&committed).unwrap();
    }
}
