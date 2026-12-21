//! The named workloads for writes up to the batch bound and for concurrent readers holding
//! cursors, each run in a child process the parent waits for under a bound and kills if it runs
//! over, each asserting its own witnesses and its own conformance.
//!
//! Limits: the gate configuration is a minimum budget only; resident readings are injected, or
//! read from `/proc/self/status` on Linux only; the 25 ms sampling cadence misses shorter peaks;
//! the write-buffer overshoot is an observation of these workloads, not a bound; no timing is
//! kept. These are tests, not benchmarks, and the evidence matrix is not run.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;
mod workload_support;

use grax_storage::PressureKind;
use workload_support::{
    assert_conforms, assert_overshoot_recorded, assert_sampler_ran, print_memory_figures,
    run_bounded_child, run_readers, run_writes, Config, Recorder, Sampler, DONE,
};

/// Runs in the child of each scenario.
#[test]
fn workload_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = std::path::PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let config = Config::gate();
    let recorder = Recorder::new(config);
    let db = config.create(&path);
    let sampler = Sampler::spawn(&db, &recorder, config.sample_every);
    match scenario.as_str() {
        "writes" => {
            run_writes(&config, &db, &recorder);
        }
        "readers" => {
            run_readers(&config, &db, &recorder);
        }
        _ => return,
    }
    sampler.finish();
    recorder.sample(&db, "end");
    assert_eq!(
        recorder.raised(PressureKind::GovernedUsage),
        0,
        "the governed signal is not expected at this configuration"
    );
    let report = recorder.report();
    assert_conforms(&scenario, &report);
    assert_sampler_ran(&report);
    if scenario == "writes" {
        assert_overshoot_recorded(&report);
    }
    print_memory_figures(&report);
    std::process::exit(DONE);
}

fn run(scenario: &str, name: &str) {
    let (status, _output) = run_bounded_child("workload_child_entrypoint", scenario, name);
    assert_eq!(status.code(), Some(DONE), "{status:?}");
}

#[test]
fn writes_up_to_the_batch_bound_stay_within_the_soft_ceiling_or_report_drift() {
    run("writes", "workload-writes");
}

#[test]
fn readers_holding_cursors_while_writes_carry_on_stay_within_the_soft_ceiling_or_report_drift() {
    run("readers", "workload-readers");
}
