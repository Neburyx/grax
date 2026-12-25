use rocksdb_spike_redb_baseline::admission::{admit_raw, publish_admission, publish_summary};
use rocksdb_spike_redb_baseline::artifact::{
    read_verified_artifact, validate_admission_document, validate_raw_document,
    validate_summary_document, AdmissionDecision, CellSummary, RawAttempt, ADMISSION_KIND,
    CANDIDATE_KIND, PUBLICATION_KIND, RAW_KIND, SUMMARY_KIND,
};
use rocksdb_spike_redb_baseline::provenance::read_json;
use rocksdb_spike_redb_baseline::{
    assess_comparison, build_campaign_plan, capture_and_publish_preflight, exact_rerun_selection,
    execute_campaign_worker, finalize_campaign, initialize_campaign, publish_baseline,
    publish_redb_candidate, record_attempt, run_bounded, run_campaign, status_report,
    validate_baseline_publication, validate_candidate_with_sources, validate_preflight_record,
    verify_baseline_publication, verify_campaign_plan, AdmissionStatus, AttemptStarted,
    AttemptTerminal, BaselinePublication, BlockComplete, BoundedRunRequest, CampaignBlock,
    CampaignComplete, CampaignPlan, CellComplete, ColdCacheEvidence, ComparisonCandidate,
    DatabaseCleanup, EligibilityStatus, ExecutionOrder, HostPreflightFailure, HostPreflightRecord,
    HostQualification, ProvenanceInputs, ResourceEnvelope, WorkerReceipt,
};
use rocksdb_spike_workload::{PayloadKind, Regime};
use std::path::{Path, PathBuf};

fn main() {
    if let Err(error) = real_main() {
        eprintln!("redb-baseline: {error}");
        std::process::exit(1);
    }
}

fn real_main() -> Result<(), String> {
    let mut args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.is_empty() || args == ["--help"] {
        println!("redb-baseline: run | record-attempt | admit | summarize | verify-artifact | candidate | comparison-eligibility | rerun-selection | publish-baseline | verify-baseline | preflight | campaign-init | campaign-run | campaign-status | campaign-verify | campaign-finalize");
        return Ok(());
    }
    let command = if args[0].starts_with("--") {
        "run".to_string()
    } else {
        args.remove(0)
    };
    if args == ["--help"] {
        print_command_help(&command);
        return Ok(());
    }
    match command.as_str() {
        "run" => {
            validate_args(&args, RUN_VALUE_FLAGS, &["--delete-after-verify"])?;
            println!("{}", pretty(&run_bounded(&parse_run(&args)?)?)?);
        }
        "record-attempt" => {
            validate_args(&args, RECORD_VALUE_FLAGS, &[])?;
            let request = parse_run(&args)?;
            let inputs = ProvenanceInputs {
                operator: value(&args, "--operator")?.into(),
                attempt_id: value(&args, "--attempt-id")?.into(),
                host: read_json::<HostQualification>(Path::new(value(
                    &args,
                    "--host-qualification",
                )?))?,
                resources: read_json::<ResourceEnvelope>(Path::new(value(
                    &args,
                    "--resource-envelope",
                )?))?,
                cold_cache: read_json::<ColdCacheEvidence>(Path::new(value(
                    &args,
                    "--cold-cache-evidence",
                )?))?,
                order: ExecutionOrder {
                    schedule_version: 1,
                    repetition: parse(&args, "--repetition")?,
                    planned_block: parse(&args, "--planned-block")?,
                    planned_position: parse(&args, "--planned-position")?,
                    actual_sequence: parse(&args, "--actual-sequence")?,
                },
            };
            let identity = record_attempt(
                Path::new(value(&args, "--repository")?),
                Path::new(value(&args, "--artifact-dir")?),
                &request,
                inputs,
            )?;
            println!("{}", pretty(&identity)?);
        }
        "admit" => {
            validate_args(&args, &["--raw", "--artifact-dir"], &[])?;
            let raw = Path::new(value(&args, "--raw")?);
            let (decision, _) = admit_raw(raw)?;
            let identity = publish_admission(Path::new(value(&args, "--artifact-dir")?), raw)?;
            println!("{}", pretty(&identity)?);
            if decision.status != AdmissionStatus::Accepted {
                return Err(format!(
                    "attempt was {:?}: {:?}; immutable decision persisted",
                    decision.status, decision.reason_codes
                ));
            }
        }
        "summarize" => {
            validate_args(&args, &["--artifact-dir", "--pair"], &[])?;
            let pairs = values(&args, "--pair")?
                .into_iter()
                .map(|pair| {
                    pair.split_once("::")
                        .map(|(raw, decision)| (PathBuf::from(raw), PathBuf::from(decision)))
                        .ok_or_else(|| "--pair must be RAW::ADMISSION".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            println!(
                "{}",
                pretty(&publish_summary(
                    Path::new(value(&args, "--artifact-dir")?),
                    &pairs
                )?)?
            );
        }
        "verify-artifact" => {
            validate_args(&args, &["--artifact"], &[])?;
            verify_artifact(Path::new(value(&args, "--artifact")?))?;
        }
        "candidate" => {
            validate_args(&args, &["--artifact-dir", "--summary", "--pair"], &[])?;
            let pairs = parse_pairs(&args)?;
            println!(
                "{}",
                pretty(&publish_redb_candidate(
                    Path::new(value(&args, "--artifact-dir")?),
                    Path::new(value(&args, "--summary")?),
                    &pairs,
                )?)?
            );
        }
        "comparison-eligibility" => {
            validate_args(&args, &["--left", "--right"], &[])?;
            let (left, _) =
                read_verified_artifact::<ComparisonCandidate>(Path::new(value(&args, "--left")?))?;
            let (right, _) =
                read_verified_artifact::<ComparisonCandidate>(Path::new(value(&args, "--right")?))?;
            let left_store = Path::new(value(&args, "--left")?)
                .parent()
                .ok_or_else(|| "left candidate has no artifact directory".to_string())?;
            let right_store = Path::new(value(&args, "--right")?)
                .parent()
                .ok_or_else(|| "right candidate has no artifact directory".to_string())?;
            let result = assess_comparison(&left, left_store, &right, right_store);
            println!("{}", pretty(&result)?);
            if result.status == EligibilityStatus::Incompatible {
                return Err(format!(
                    "comparison candidates are incompatible: {:?}",
                    result.reason_codes
                ));
            }
        }
        "rerun-selection" => {
            validate_args(&args, &["--candidate"], &[])?;
            let (candidate, _) = read_verified_artifact::<ComparisonCandidate>(Path::new(value(
                &args,
                "--candidate",
            )?))?;
            let store = Path::new(value(&args, "--candidate")?)
                .parent()
                .ok_or_else(|| "candidate has no artifact directory".to_string())?;
            validate_candidate_with_sources(&candidate, store)?;
            println!("{}", pretty(&exact_rerun_selection(&candidate)?)?);
        }
        "publish-baseline" => {
            validate_args(&args, &["--artifact-dir", "--summary"], &[])?;
            let summaries = values(&args, "--summary")?
                .into_iter()
                .map(PathBuf::from)
                .collect::<Vec<_>>();
            println!(
                "{}",
                pretty(&publish_baseline(
                    Path::new(value(&args, "--artifact-dir")?),
                    &summaries,
                )?)?
            );
        }
        "verify-baseline" => {
            validate_args(&args, &["--artifact", "--summary"], &[])?;
            let summaries = values(&args, "--summary")?
                .into_iter()
                .map(PathBuf::from)
                .collect::<Vec<_>>();
            verify_baseline_publication(Path::new(value(&args, "--artifact")?), &summaries)?;
            println!("verified baseline {}", value(&args, "--artifact")?);
        }
        "preflight" => {
            validate_args(
                &args,
                &["--artifact-dir", "--repository", "--operator"],
                &[],
            )?;
            let artifact_dir = Path::new(value(&args, "--artifact-dir")?);
            ensure_artifact_directory(artifact_dir)?;
            println!(
                "{}",
                pretty(&capture_and_publish_preflight(
                    value(&args, "--operator")?,
                    Path::new(value(&args, "--repository")?),
                    artifact_dir,
                )?)?
            );
        }
        "campaign-init" => {
            validate_args(
                &args,
                &[
                    "--artifact-dir",
                    "--database-dir",
                    "--repository",
                    "--operator",
                    "--campaign-id",
                ],
                &[],
            )?;
            let artifact_dir = Path::new(value(&args, "--artifact-dir")?);
            ensure_artifact_directory(artifact_dir)?;
            let repository = Path::new(value(&args, "--repository")?);
            let preflight = capture_and_publish_preflight(
                value(&args, "--operator")?,
                repository,
                artifact_dir,
            )?;
            let plan = build_campaign_plan(
                value(&args, "--campaign-id")?.into(),
                artifact_dir,
                Path::new(value(&args, "--database-dir")?),
                repository,
                value(&args, "--operator")?.into(),
                &preflight,
            )?;
            println!("{}", pretty(&initialize_campaign(&plan)?)?);
        }
        "campaign-run" => {
            validate_args(&args, &["--plan", "--through-block"], &[])?;
            let through = optional_value(&args, "--through-block")?
                .map(CampaignBlock::parse)
                .transpose()?;
            println!(
                "{}",
                pretty(&run_campaign(Path::new(value(&args, "--plan")?), through)?)?
            );
        }
        "campaign-status" => {
            validate_args(&args, &["--plan"], &[])?;
            println!(
                "{}",
                pretty(&status_report(Path::new(value(&args, "--plan")?))?)?
            );
        }
        "campaign-verify" => {
            validate_args(&args, &["--plan"], &[])?;
            let plan_path = Path::new(value(&args, "--plan")?);
            let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
            verify_campaign_plan(&plan)?;
            rocksdb_spike_redb_baseline::verify_campaign_state(
                &plan,
                &plan_id.sha256,
                &rocksdb_spike_redb_baseline::load_campaign_state(&plan, &plan_id.sha256)?,
            )?;
            println!("{}", pretty(&status_report(plan_path)?)?);
        }
        "campaign-finalize" => {
            validate_args(&args, &["--plan"], &[])?;
            println!(
                "{}",
                pretty(&finalize_campaign(Path::new(value(&args, "--plan")?))?)?
            );
        }
        "__campaign-worker" => {
            validate_args(&args, &["--plan", "--attempt-id"], &[])?;
            println!(
                "{}",
                pretty(&execute_campaign_worker(
                    Path::new(value(&args, "--plan")?),
                    value(&args, "--attempt-id")?,
                )?)?
            );
        }
        _ => return Err(format!("unknown subcommand {command:?}")),
    }
    Ok(())
}

const RUN_VALUE_FLAGS: &[&str] = &[
    "--database",
    "--device",
    "--payload",
    "--regime",
    "--sync",
    "--growth-edges",
    "--grouping",
    "--edge-count",
    "--cache-mib",
];

const RECORD_VALUE_FLAGS: &[&str] = &[
    "--database",
    "--device",
    "--payload",
    "--regime",
    "--sync",
    "--growth-edges",
    "--grouping",
    "--edge-count",
    "--cache-mib",
    "--artifact-dir",
    "--repository",
    "--attempt-id",
    "--operator",
    "--repetition",
    "--planned-block",
    "--planned-position",
    "--actual-sequence",
    "--host-qualification",
    "--resource-envelope",
    "--cold-cache-evidence",
];

fn validate_args(args: &[String], value_flags: &[&str], bool_flags: &[&str]) -> Result<(), String> {
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].as_str();
        if bool_flags.contains(&flag) {
            if args[..index].iter().any(|previous| previous == flag) {
                return Err(format!("duplicate {flag}"));
            }
            index += 1;
        } else if value_flags.contains(&flag) {
            let value = args
                .get(index + 1)
                .ok_or_else(|| format!("missing value for {flag}"))?;
            if value.starts_with("--") {
                return Err(format!("missing value for {flag}"));
            }
            index += 2;
        } else {
            return Err(format!("unknown argument {flag:?}"));
        }
    }
    Ok(())
}

fn parse_run(args: &[String]) -> Result<BoundedRunRequest, String> {
    let payload = match value(args, "--payload")? {
        "imdb" => PayloadKind::ImdbThreeProperty,
        "graxbench" => PayloadKind::GraxbenchOneProperty,
        _ => return Err("--payload must be imdb or graxbench".into()),
    };
    let regime = match value(args, "--regime")? {
        "server" => Regime::Server,
        "ingest" => Regime::Ingest,
        _ => return Err("--regime must be server or ingest".into()),
    };
    let sync = match value(args, "--sync")? {
        "true" => true,
        "false" => false,
        _ => return Err("--sync must be true or false".into()),
    };
    let cache_mib = optional_value(args, "--cache-mib")?
        .map(|v| {
            v.parse::<u64>()
                .map_err(|_| "--cache-mib is not a u64".to_string())
        })
        .transpose()?
        .unwrap_or(128);
    Ok(BoundedRunRequest {
        database_path: PathBuf::from(value(args, "--database")?),
        payload,
        sync,
        growth_edges: parse(args, "--growth-edges")?,
        regime,
        grouping_setting: parse(args, "--grouping")?,
        edge_count: parse(args, "--edge-count")?,
        cache_bytes: usize::try_from(cache_mib.checked_mul(1024 * 1024).ok_or("cache overflow")?)
            .map_err(|_| "cache does not fit usize")?,
        device_name: value(args, "--device")?.into(),
        delete_after_verify: args.iter().any(|arg| arg == "--delete-after-verify"),
    })
}

fn value<'a>(args: &'a [String], name: &str) -> Result<&'a str, String> {
    let found = values(args, name)?;
    match found.as_slice() {
        [value] if !value.starts_with("--") => Ok(value),
        [] => Err(format!("missing {name}")),
        [_] => Err(format!("missing value for {name}")),
        _ => Err(format!("duplicate {name}")),
    }
}

fn values<'a>(args: &'a [String], name: &str) -> Result<Vec<&'a str>, String> {
    args.iter()
        .enumerate()
        .filter(|(_, arg)| *arg == name)
        .map(|(index, _)| {
            args.get(index + 1)
                .map(String::as_str)
                .ok_or_else(|| format!("missing value for {name}"))
        })
        .collect()
}

fn parse_pairs(args: &[String]) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    values(args, "--pair")?
        .into_iter()
        .map(|pair| {
            pair.split_once("::")
                .map(|(raw, admission)| (PathBuf::from(raw), PathBuf::from(admission)))
                .ok_or_else(|| "--pair must be RAW::ADMISSION".to_string())
        })
        .collect()
}

fn optional_value<'a>(args: &'a [String], name: &str) -> Result<Option<&'a str>, String> {
    let found = values(args, name)?;
    match found.as_slice() {
        [] => Ok(None),
        [value] if !value.starts_with("--") => Ok(Some(value)),
        [_] => Err(format!("missing value for {name}")),
        _ => Err(format!("duplicate {name}")),
    }
}

fn parse<T: std::str::FromStr>(args: &[String], name: &str) -> Result<T, String> {
    value(args, name)?
        .parse()
        .map_err(|_| format!("{name} has the wrong type"))
}

fn pretty<T: serde::Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string_pretty(value).map_err(|error| format!("JSON failed: {error}"))
}

fn verify_artifact(path: &Path) -> Result<(), String> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| "artifact filename is not UTF-8".to_string())?;
    if name.starts_with(&format!("{RAW_KIND}-")) {
        let (document, _) = read_verified_artifact::<RawAttempt>(path)?;
        validate_raw_document(&document)?;
    } else if name.starts_with(&format!("{ADMISSION_KIND}-")) {
        let (document, _) = read_verified_artifact::<AdmissionDecision>(path)?;
        validate_admission_document(&document)?;
    } else if name.starts_with(&format!("{SUMMARY_KIND}-")) {
        let (document, _) = read_verified_artifact::<CellSummary>(path)?;
        validate_summary_document(&document)?;
    } else if name.starts_with(&format!("{CANDIDATE_KIND}-")) {
        let (document, _) = read_verified_artifact::<ComparisonCandidate>(path)?;
        let store = path
            .parent()
            .ok_or_else(|| "candidate has no artifact directory".to_string())?;
        validate_candidate_with_sources(&document, store)?;
    } else if name.starts_with(&format!("{PUBLICATION_KIND}-")) {
        let (document, _) = read_verified_artifact::<BaselinePublication>(path)?;
        validate_baseline_publication(&document)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::preflight::PREFLIGHT_FAILURE_KIND
    )) {
        let (document, _) = read_verified_artifact::<HostPreflightFailure>(path)?;
        if document.outcome != rocksdb_spike_redb_baseline::PreflightOutcome::NotAuthoritative {
            return Err("preflight failure has an authoritative outcome".into());
        }
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::preflight::PREFLIGHT_KIND
    )) {
        let (document, _) = read_verified_artifact::<HostPreflightRecord>(path)?;
        validate_preflight_record(&document)
            .map_err(|reasons| format!("preflight is invalid: {}", reasons.join(",")))?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::CAMPAIGN_PLAN_KIND
    )) {
        let (document, _) = read_verified_artifact::<CampaignPlan>(path)?;
        verify_campaign_plan(&document)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::ATTEMPT_STARTED_KIND
    )) {
        let _: (AttemptStarted, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::ATTEMPT_TERMINAL_KIND
    )) {
        let _: (AttemptTerminal, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::WORKER_RECEIPT_KIND
    )) {
        let _: (WorkerReceipt, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::DATABASE_CLEANUP_KIND
    )) {
        let _: (DatabaseCleanup, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::CELL_COMPLETE_KIND
    )) {
        let _: (CellComplete, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::BLOCK_COMPLETE_KIND
    )) {
        let _: (BlockComplete, _) = read_verified_artifact(path)?;
    } else if name.starts_with(&format!(
        "{}-",
        rocksdb_spike_redb_baseline::campaign::CAMPAIGN_COMPLETE_KIND
    )) {
        let _: (CampaignComplete, _) = read_verified_artifact(path)?;
    } else {
        return Err("unknown artifact filename prefix".into());
    }
    println!("verified {}", path.display());
    Ok(())
}

fn print_command_help(command: &str) {
    match command {
        "run" => println!("run --database PATH --device NAME --payload imdb|graxbench --regime server|ingest --sync BOOL --growth-edges N --grouping N --edge-count N"),
        "record-attempt" => println!("record-attempt RUN-ARGS --artifact-dir DIR --repository DIR --attempt-id ID --operator TEXT --repetition N --planned-block N --planned-position N --actual-sequence N --host-qualification FILE --resource-envelope FILE --cold-cache-evidence FILE"),
        "admit" => println!("admit --raw FILE --artifact-dir DIR"),
        "summarize" => println!("summarize --artifact-dir DIR --pair RAW::ADMISSION [--pair ...]"),
        "verify-artifact" => println!("verify-artifact --artifact FILE"),
        "candidate" => println!("candidate --artifact-dir DIR --summary FILE --pair RAW::ADMISSION [--pair ...]"),
        "comparison-eligibility" => println!("comparison-eligibility --left FILE --right FILE"),
        "rerun-selection" => println!("rerun-selection --candidate FILE"),
        "publish-baseline" => println!("publish-baseline --artifact-dir DIR --summary FILE [--summary ...]"),
        "verify-baseline" => println!("verify-baseline --artifact FILE --summary FILE [--summary ...]"),
        "preflight" => println!("preflight --artifact-dir DIR --repository /bench/grax --operator TEXT"),
        "campaign-init" => println!("campaign-init --artifact-dir DIR --database-dir DIR --repository /bench/grax --operator TEXT --campaign-id ID"),
        "campaign-run" => println!("campaign-run --plan FILE [--through-block base|growth-1m|growth-5m|growth-10m]"),
        "campaign-status" => println!("campaign-status --plan FILE"),
        "campaign-verify" => println!("campaign-verify --plan FILE"),
        "campaign-finalize" => println!("campaign-finalize --plan FILE"),
        _ => println!("unknown subcommand"),
    }
}

fn ensure_artifact_directory(path: &Path) -> Result<(), String> {
    if path.exists() {
        return Ok(());
    }
    let parent = path
        .parent()
        .ok_or_else(|| "artifact directory has no parent".to_string())?;
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| format!("artifact parent is unavailable: {error}"))?;
    if canonical_parent != parent || !canonical_parent.starts_with("/bench") {
        return Err("artifact directory parent is aliased or outside /bench".into());
    }
    std::fs::create_dir(path)
        .map_err(|error| format!("artifact directory creation failed: {error}"))
}
