//! The evidence probe for the memory conformance check: the five workloads in order, in this one
//! process, for one configuration, printing one complete record to stdout. It does not supervise
//! itself: a supervisor starts it, gives it an empty directory, keeps its output and decides
//! about kills, disk and cleanup. **The gate never runs it**: the probe is `#[ignore]` and
//! refuses to start without the opt-in variables (see `workload_support::evidence`). The tests
//! below cover only the pure parts, with injected inputs; they start no process and open no store.
//!
//! Limits: the minimum budget is the gate configuration; resident readings come from the
//! library's Linux source or `ps`; the 100 ms cadence misses shorter peaks; the close and reopen
//! witness limit is quoted in the record; no timing is kept.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod commit_matrix;
mod workload_support;

use grax_storage::{resident_size, Availability, ConformanceReport};
use std::path::Path;
use workload_support::evidence as ev;
use workload_support::{
    workload_backup, workload_close_reopen, workload_maintenance, workload_readers,
    workload_writes, Config,
};

type Workload = fn(&Config, &Path) -> ConformanceReport;

const SEQUENCE: [(&str, Workload); 5] = [
    ("writes", workload_writes),
    ("readers", workload_readers),
    ("maintenance", workload_maintenance),
    ("backup", workload_backup),
    ("close-reopen", workload_close_reopen),
];

fn text_of(payload: &(dyn std::any::Any + Send)) -> String {
    let text = payload.downcast_ref::<String>().cloned();
    text.or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_else(|| "a panic with no text".to_owned())
}

fn is_empty_dir(path: &Path) -> bool {
    std::fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_none())
}

/// Runs only with the opt-in variables set; the probe makes stores under the given directory and
/// deletes nothing.
#[test]
#[ignore = "an evidence run: needs the opt-in variables"]
fn evidence_probe() {
    let var = |name: &str| std::env::var(name).ok();
    let plan = ev::parse_optin(&var, &is_empty_dir).unwrap_or_else(|e| panic!("refused: {e}"));
    ev::enable();
    let mut config = ev::evidence_config(plan.which);
    let identity = ev::Identity {
        pid: std::process::id(),
        command_line: std::env::args().collect::<Vec<_>>().join(" "),
        arch: std::env::consts::ARCH.to_owned(),
        os: std::env::consts::OS.to_owned(),
        revision: ev::git_revision(&plan.checkout, &ev::run_within),
    };
    ev::emit(&ev::render_head(&identity, plan.which, &config));
    // Read before the first open; an unread baseline runs nothing.
    let baseline = config.resident();
    let mut run = ev::RunRecord {
        resident_source: match resident_size() {
            Ok(Availability::NotExposed(_)) => "`ps -o rss=` (no library source on this platform)",
            _ => "the library's source (/proc/self/status)",
        }
        .to_owned(),
        baseline: format!("{baseline:?}"),
        ..Default::default()
    };
    if let Ok(Availability::Available(bytes)) = &baseline {
        (config.baseline, run.baseline_ok) = (Some(*bytes), true);
    }
    ev::emit(&ev::render_baseline(&run));
    for (name, workload) in SEQUENCE.into_iter().filter(|_| run.baseline_ok) {
        if ev::stuck().is_some() {
            break;
        }
        let dir = plan.dir.join(name);
        std::fs::create_dir(&dir).expect("workload directory");
        ev::set_workload(name);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            workload(&config, &dir.join("db"))
        }));
        // Any sampler has stopped and joined by now: it does so as the workload unwinds.
        let mut record = ev::CAPTURED
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| ev::unassessed(name));
        record.name = name.to_owned();
        let failed = result.is_err();
        if let Err(payload) = result {
            record.failure = Some(ev::scrub(&text_of(&*payload)));
        }
        ev::emit(&ev::render_workload(&record));
        run.workloads.push(record);
        if failed {
            break;
        }
    }
    // Every sampler thread has been joined by now, so this is the only print of the end marker.
    (run.output_failure, run.stuck) = (ev::output_failure(), ev::stuck());
    ev::emit(&ev::render_end(&run));
    if let Some(failure) = ev::output_failure() {
        panic!("the final block could not be written: {failure}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_core::MemoryGovernor;
    use grax_storage::{
        assess, AssessOptions, ConformanceSample, EngineAbsence, LifecycleOperation, StorageError,
        Verdict,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use workload_support::evidence::*;

    fn optin(changes: &[(&'static str, Option<&'static str>)]) -> Result<Plan, String> {
        let mut vars: BTreeMap<&str, &str> = BTreeMap::from([
            ("GRAX_EVIDENCE_RUN", TOKEN),
            ("GRAX_EVIDENCE_CONFIG", "minimum"),
            ("GRAX_EVIDENCE_CHECKOUT", "/work/checkout"),
            ("GRAX_EVIDENCE_DIR", "/work/run"),
        ]);
        for (name, value) in changes {
            match value {
                Some(v) => vars.insert(name, v),
                None => vars.remove(name),
            };
        }
        let env = |name: &str| vars.get(name).map(|v| (*v).to_owned());
        let probe = |path: &Path| {
            assert!(
                env("GRAX_EVIDENCE_RUN").as_deref() == Some(TOKEN),
                "the directory was probed before the guard passed"
            );
            path == Path::new("/work/run")
        };
        parse_optin(&env, &probe)
    }

    #[test]
    fn the_probe_refuses_without_the_opt_in_before_touching_anything() {
        // The environment is injected: nothing is read, created or spawned.
        assert!(optin(&[("GRAX_EVIDENCE_RUN", None)])
            .unwrap_err()
            .contains("GRAX_EVIDENCE_RUN"));
        assert!(optin(&[("GRAX_EVIDENCE_RUN", Some("yes"))])
            .unwrap_err()
            .contains("opt-in token"));
        for (name, bad) in [
            ("GRAX_EVIDENCE_CONFIG", None),
            ("GRAX_EVIDENCE_CONFIG", Some("large")),
            ("GRAX_EVIDENCE_CHECKOUT", None),
            ("GRAX_EVIDENCE_CHECKOUT", Some("relative/path")),
            ("GRAX_EVIDENCE_DIR", None),
            ("GRAX_EVIDENCE_DIR", Some("/work/other")),
        ] {
            let message = optin(&[(name, bad)]).unwrap_err();
            assert!(message.contains(name), "{name}: {message}");
        }
        assert_eq!(
            optin(&[]),
            Ok(Plan {
                which: Which::Minimum,
                checkout: PathBuf::from("/work/checkout"),
                dir: PathBuf::from("/work/run"),
            })
        );
        assert_eq!(
            optin(&[("GRAX_EVIDENCE_CONFIG", Some("default"))])
                .unwrap()
                .which,
            Which::Default
        );
    }

    #[test]
    fn the_configurations_and_readers_parse_as_specified() {
        let (min, def) = (
            evidence_config(Which::Minimum),
            evidence_config(Which::Default),
        );
        assert_eq!((min.total_ceiling, min.store_cache), (64 << 20, 16 << 20));
        assert_eq!((def.total_ceiling, def.store_cache), (1 << 30, 256 << 20));
        assert_eq!(def.changed, (512 << 20, 128 << 20, 64 << 20));
        assert!(!min.quiet_governed && def.sample_every.as_millis() == 100);
        let text = describe_config(&min);
        for needed in [
            "total_ceiling: 67108864",
            "write_buffer_percent: 25",
            "governed_percent: 80",
            "pinned_percent_of_capacity: 50",
            "derived write buffer limit 4194304",
            "max_write_bytes: 8388608",
            "max_write_mutations",
            "max_index_job_history",
            "reopen leg: MemoryConfig { total_ceiling: 134217728",
            "derived write buffer limit 8388608",
        ] {
            assert!(text.contains(needed), "{needed}: {text}");
        }
        assert_eq!(parse_ps_rss(" 2048\n"), Ok(2048 * 1024));
        assert!(parse_ps_rss("RSS").is_err());
        let clean = "# branch.oid 0123456789abcdef\n# branch.head main\n";
        assert_eq!(
            parse_git_status(clean).as_deref(),
            Some("0123456789abcdef (clean)")
        );
        let dirty = format!("{clean}1 .M N... 100644 100644 100644 a b src/x.rs\n? new.txt\n");
        assert_eq!(
            parse_git_status(&dirty).as_deref(),
            Some("0123456789abcdef (dirty)")
        );
        assert_eq!(parse_git_status("fatal: not a repository"), None);
        let fails = |_: &str, _: &[&str]| Err("no git".to_owned());
        assert_eq!(git_revision(Path::new("/c"), &fails), "unavailable");
    }

    fn workload(name: &str, verdict: Verdict) -> WorkloadRecord {
        WorkloadRecord {
            name: name.to_owned(),
            verdict: Some(verdict),
            samples: 3,
            maxima: vec![("resident", 7)],
            defects: vec!["end: GovernedUsage observed 9 bound 4 excess 5".to_owned()],
            drift: vec!["end: WriteBufferUsage observed 9 bound 4 excess 5".to_owned()],
            ..Default::default()
        }
    }

    fn run(verdicts: [Verdict; 5]) -> RunRecord {
        RunRecord {
            resident_source: "ps".into(),
            baseline: "Ok(Available(1))".into(),
            baseline_ok: true,
            output_failure: None,
            stuck: None,
            workloads: WORKLOADS
                .iter()
                .zip(verdicts)
                .map(|(n, v)| workload(n, v))
                .collect(),
        }
    }

    fn status(run: &RunRecord) -> String {
        render_end(run)
            .lines()
            .find(|l| l.starts_with("status: "))
            .unwrap()
            .to_owned()
    }

    #[test]
    fn a_record_is_valid_only_with_the_baseline_the_order_the_witnesses_and_no_defect() {
        let all = [
            Verdict::Conforms,
            Verdict::Drift,
            Verdict::Drift,
            Verdict::Conforms,
            Verdict::Drift,
        ];
        assert_eq!(validity(&run(all)), Ok(()));
        assert_eq!(status(&run(all)), "status: valid");
        for bad in [Verdict::Defect, Verdict::Incomplete] {
            let mut verdicts = all;
            verdicts[3] = bad;
            assert!(validity(&run(verdicts)).unwrap_err().contains("backup"));
        }
        let broken = |change: fn(&mut RunRecord), word: &str| {
            let mut record = run(all);
            change(&mut record);
            assert!(validity(&record).unwrap_err().contains(word), "{word}");
            assert!(status(&record).starts_with("status: invalid: "));
        };
        broken(
            |r| r.workloads[1].failure = Some("witness".into()),
            "readers",
        );
        broken(|r| r.workloads.swap(0, 1), "expected");
        broken(|r| r.workloads[2].name = "again".into(), "expected");
        broken(|r| r.workloads.truncate(3), "expected");
        broken(|r| r.baseline_ok = false, "baseline unread");
    }

    #[test]
    fn the_record_has_the_identity_every_finding_the_status_last_and_no_timing() {
        let id = Identity {
            pid: 99,
            command_line: "probe --ignored".into(),
            arch: "aarch64".into(),
            os: "macos".into(),
            revision: "unavailable".into(),
        };
        let config = evidence_config(Which::Default);
        let mut record = run([Verdict::Drift; 5]);
        record.workloads[0].unread = vec!["end: ResidentSize: no source".into()];
        let text = render_head(&id, Which::Default, &config)
            + &render_baseline(&record)
            + &record
                .workloads
                .iter()
                .map(render_workload)
                .collect::<String>()
            + &render_end(&record);
        for needed in [
            "pid 99",
            "probe --ignored",
            "aarch64",
            "macos",
            "grax revision: unavailable",
            "configuration default: MemoryConfig { total_ceiling: 1073741824",
            workload_support::LIFECYCLE_LIMIT,
            "resident source ps; baseline Ok(Available(1))",
            "max resident: 7",
            "unread: end: ResidentSize",
            "pressure:",
            "workload close-reopen",
            "not run: []",
            "run maxima",
        ] {
            assert!(text.contains(needed), "{needed}");
        }
        assert_eq!(
            (
                text.matches("  drift: end").count(),
                text.matches("  defect: end").count()
            ),
            (5, 5)
        );
        let lines: Vec<&str> = text.lines().collect();
        assert!(lines[lines.len() - 2].starts_with("status: "));
        assert!(text.starts_with(&format!("\n{BEGIN}\n")) && text.ends_with(&format!("{END}\n")));
        assert!(["elapsed", "Duration", "took"]
            .iter()
            .all(|w| !text.contains(w)));
    }

    #[test]
    fn an_early_end_or_a_lost_write_makes_the_record_invalid_and_says_so() {
        let mut early = run([Verdict::Conforms; 5]);
        early.workloads[2] = unassessed("maintenance");
        assert!(validity(&early).unwrap_err().contains("no assessment"));
        let mut lost = run([Verdict::Conforms; 5]);
        lost.output_failure = Some("broken pipe".into());
        assert!(status(&lost).starts_with("status: invalid: the record could not be written"));
    }

    #[test]
    fn a_pressured_partial_workload_keeps_its_pressure_outcomes_and_a_stuck_command_is_invalid() {
        let mut partial = WorkloadRecord::default();
        for (resident, pressured, kinds) in [(5, false, vec![]), (9, true, vec!["GovernedUsage"])] {
            partial.samples += 1;
            see(&mut partial, "resident", resident);
            press(
                &mut partial,
                pressured,
                kinds.into_iter().map(str::to_owned).collect(),
            );
        }
        let text = render_workload(&WorkloadRecord {
            name: "readers".into(),
            ..partial
        });
        for needed in [
            "2 samples",
            "max resident: 9",
            "1 samples in the pressure state",
            "GovernedUsage\": 1",
            "assessment unavailable",
        ] {
            assert!(text.contains(needed), "{needed}: {text}");
        }
        let mut stuck = run([Verdict::Conforms; 5]);
        stuck.stuck = Some("ps did not finish".into());
        assert!(status(&stuck).starts_with("status: invalid: a command was left running"));
    }

    #[test]
    fn a_sample_line_names_its_workload_and_keeps_every_figure_and_error() {
        let governor = MemoryGovernor::new(100);
        let reading = Err(StorageError::Io("no source".into()));
        let sample =
            ConformanceSample::without_engine("window", EngineAbsence::Closed, &governor, reading);
        let line = raw_line("backup", 4, &sample);
        for needed in [
            "workload=backup",
            "index=4",
            "label=window",
            "resident=unread",
            "ceiling=100",
            "in_use=0",
            "no source",
            "engine=Closed",
        ] {
            assert!(line.contains(needed), "{needed}: {line}");
        }
        assert!(line.ends_with('\n') && line.matches('\n').count() == 1);
    }

    #[test]
    fn scrubbing_removes_only_duration_values_and_keeps_the_rest_whole() {
        assert_eq!(
            scrub("no sample after 12ms and 1.5s of 3 tries"),
            "no sample after and of 3 tries"
        );
        assert_eq!(
            scrub("elapsed: 5, limit 2 Duration { secs: 1, nanos: 500}"),
            "elapsed: , limit 2 Duration { secs: , nanos: }"
        );
    }

    #[test]
    fn a_report_is_summarised_with_its_unread_rows_and_makes_the_record_invalid() {
        let governor = MemoryGovernor::new(1 << 20);
        let sample = |resident| {
            ConformanceSample::without_engine(
                "window",
                EngineAbsence::Exclusive(LifecycleOperation::Close),
                &governor,
                resident,
            )
        };
        let options = AssessOptions {
            baseline_resident: Ok(Availability::Available(10)),
            require_resident: true,
        };
        let unreadable = Err(StorageError::Io("no source".into()));
        let report = assess(
            &options,
            &[sample(Ok(Availability::Available(20))), sample(unreadable)],
        );
        let record = summarise("close-reopen", &report, (0, BTreeMap::new()));
        assert_eq!(record.samples, 2);
        assert!(record.unread.iter().any(|line| line.contains("no source")));
        assert!(record
            .maxima
            .iter()
            .any(|(label, value)| *label == "resident" && *value == 20));
        assert_eq!(report.verdict, Verdict::Incomplete);
        let mut incomplete = run([Verdict::Conforms; 5]);
        incomplete.workloads[4] = WorkloadRecord {
            verdict: Some(report.verdict),
            ..record
        };
        assert!(validity(&incomplete).is_err());
    }
}
