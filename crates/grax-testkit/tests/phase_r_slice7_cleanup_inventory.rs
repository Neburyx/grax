//! Incremental semantic inventory for Phase R Slice 7 database-fixture cleanup.

use std::collections::BTreeSet;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SemanticInventory {
    units: usize,
    constructors: usize,
    database_cleanup: usize,
    companion_cleanup: usize,
    falsification_cleanup: usize,
}

impl SemanticInventory {
    const fn new(
        units: usize,
        constructors: usize,
        database_cleanup: usize,
        companion_cleanup: usize,
        falsification_cleanup: usize,
    ) -> Self {
        Self {
            units,
            constructors,
            database_cleanup,
            companion_cleanup,
            falsification_cleanup,
        }
    }

    const fn cleanup(self) -> usize {
        self.database_cleanup + self.companion_cleanup + self.falsification_cleanup
    }

    const fn add(self, other: Self) -> Self {
        Self::new(
            self.units + other.units,
            self.constructors + other.constructors,
            self.database_cleanup + other.database_cleanup,
            self.companion_cleanup + other.companion_cleanup,
            self.falsification_cleanup + other.falsification_cleanup,
        )
    }
}

const PHASE0C_DATABASE_CLEANUP: [&str; 6] = [
    "topology-enum/pre-create",
    "topology-enum/post-owner",
    "snapshot-product/pre-create",
    "snapshot-product/post-owner",
    "write-gate/pre-create",
    "write-gate/post-owner",
];

const SLICE_7E: SemanticInventory = SemanticInventory::new(1, 3, 6, 0, 0);
const SLICE_7F: SemanticInventory = SemanticInventory::new(1, 87, 57, 0, 1);
const SLICE_7G: SemanticInventory = SemanticInventory::new(4, 66, 55, 0, 0);
const SLICE_7H: SemanticInventory = SemanticInventory::new(5, 50, 59, 26, 32);
const SLICE_7I: SemanticInventory = SemanticInventory::new(29, 169, 146, 10, 30);
const SLICE_7J: SemanticInventory = SemanticInventory::new(19, 92, 121, 0, 0);
const SLICE_7K: SemanticInventory = SemanticInventory::new(56, 777, 692, 0, 0);
const SLICE_7L: SemanticInventory = SemanticInventory::new(47, 742, 391, 76, 9);
const SLICE_7M_STORY_1: SemanticInventory = SemanticInventory::new(5, 4, 1, 2, 2);
const SLICE_7M_STORY_2: SemanticInventory = SemanticInventory::new(2, 10, 0, 1, 0);
const SLICE_7M_STORY_3: SemanticInventory = SemanticInventory::new(3, 0, 6, 0, 0);
const SLICE_7M_STORY_4: SemanticInventory = SemanticInventory::new(5, 0, 0, 6, 0);
const SLICE_7M_STORY_5: SemanticInventory = SemanticInventory::new(6, 0, 3, 8, 0);
const SLICE_7M_STORY_6: SemanticInventory = SemanticInventory::new(4, 0, 3, 8, 1);
const SLICE_7M_STORY_7: SemanticInventory = SemanticInventory::new(9, 0, 6, 16, 0);

// These three broader-ledger figures come from
// `plan/rocksdb/phases/R/phase-R-slice-7-sub-slices.md`, "Semantic inventory method",
// specifically its live-baseline classified ledger and the derivation immediately below it. This
// terminal fix does not claim to have independently re-enumerated all 108 spans. The Pass 4 record
// names the source-backed proportional samples checked here: 10/38 selected-destruction consumers,
// 4/16 copy operations, and 15/54 measurement operations, spanning D/C/F where applicable.
// The 38D row was spot-checked through ten live selected-destruction consumers.
const ALREADY_PORTABLE_SELECTED_DESTRUCTION: SemanticInventory =
    SemanticInventory::new(0, 0, 38, 0, 0);
// Unlike the three larger rows, E is small and acceptance-critical, so its seven identities and
// source witnesses are fully proved below rather than merely cited and sampled.
const SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS: SemanticInventory =
    SemanticInventory::new(0, 0, 7, 0, 0);
// The 14D/2C row was spot-checked through four live operations spanning both classifications.
const COPY_OPERATIONS: SemanticInventory = SemanticInventory::new(0, 0, 14, 2, 0);
// The 37D/2C/15F row was spot-checked through fifteen live operations spanning all classifications.
const MEASUREMENT_OPERATIONS: SemanticInventory = SemanticInventory::new(0, 0, 37, 2, 15);

const E_IMPLEMENTATION_SPANS: [&str; 7] = [
    "redb/mod.rs::SelectedDatabaseLifecycle::destroy/existing-file-remove",
    "lifecycle.rs::DatabaseCopyAttempt::cleanup/file-staging-remove",
    "lifecycle.rs::publish_file_no_replace/windows-staging-name-remove",
    "lifecycle.rs::quarantine_and_remove_owned_directory/rename-failure-quarantine-remove",
    "lifecycle.rs::quarantine_and_remove_owned_directory/validation-failure-quarantine-remove",
    "lifecycle.rs::quarantine_and_remove_owned_directory/success-quarantine-remove",
    "lifecycle.rs::remove_owned_directory_in_place/non-unix-selected-root-recursive-remove",
];

const STORY_7_DRIVER_UNITS: [&str; 9] = [
    "bench/run-all.sh",
    "bench/run-imdb.sh",
    "bench/run-phase6b-diff.sh",
    "bench/py/run_bolt.py",
    "bench/py/run_writes.py",
    "bench/py/runner.py",
    "bench/py/resource_envelope.py",
    "bench/run-r16-authoritative.sh",
    "bench/resume-r16-authoritative.sh",
];

const STORY_7_DATABASE_SPANS: [&str; 6] = [
    "run-all/grax-reload",
    "run-all/l1-grax-statement",
    "run-all/l2-l4-grax-full",
    "run-all/l6-grax-tuned",
    "run-imdb/direct-load",
    "run-imdb/unwind-load",
];

const STORY_7_COMPANION_SPANS: [&str; 16] = [
    "run-all/common-acceptance",
    "run-all/r15-acceptance",
    "run-all/r16-primary-acceptance",
    "run-all/r16-secondary-acceptance",
    "run-all/final-report",
    "run-all/optional-supplemental",
    "run-all/neo4j-container",
    "run-all/neo4j-store",
    "run-phase6b-diff/neo4j-container",
    "run-phase6b-diff/scratch-tree",
    "run-bolt/temporary",
    "run-bolt/output",
    "run-writes/temporary",
    "run-writes/output",
    "runner/output",
    "resource-envelope/temporary",
];

const STORY_7_FALSIFICATION_SPANS: [&str; 0] = [];

#[test]
fn slice_7m_story_5_database_and_companion_split_matches_the_corrected_ledger() {
    // Holistic review found three real databases hidden inside Story 5's former all-companion
    // classification. Each now has one generic reservation, one generic owned construction, and
    // one checked database terminal. The remaining raw cleanup calls are ordinary companion
    // terminals; the other three C operations are the already-recorded delegated stale-output
    // wrapper terminals in the R15, R16 Bolt, and R16 Grax producer tests.
    let files = [
        "bench/graxbench/tests/phase6b_diff.rs",
        "bench/graxbench/tests/phase6b_r15_producers.rs",
        "bench/graxbench/tests/phase6b_r16_bolt_producer.rs",
        "bench/graxbench/tests/phase6b_r16_grax_producers.rs",
        "bench/graxbench/tests/phase6b_r16_parity.rs",
        "bench/graxbench/tests/phase6b_r16_resume.rs",
    ];
    let root = workspace_root();
    let mut reservations = 0usize;
    let mut owned_constructions = 0usize;
    let mut database_terminals = 0usize;
    let mut raw_companion_terminals = 0usize;
    for file in files {
        let source = std::fs::read_to_string(root.join(file)).unwrap();
        reservations += occurrences(&source, "TemporaryDatabaseTarget::reserve(");
        owned_constructions += occurrences(&source, "OwnedTemporaryDatabase::create(");
        database_terminals += occurrences(&source, "owned.close()");
        database_terminals += occurrences(&source, "checked_cleanup()");
        raw_companion_terminals += occurrences(&source, "remove_file(");
        raw_companion_terminals += occurrences(&source, "remove_dir_all(");
    }
    assert_eq!(reservations, 3);
    assert_eq!(owned_constructions, 3);
    assert_eq!(database_terminals, SLICE_7M_STORY_5.database_cleanup);
    assert_eq!(
        raw_companion_terminals + 3,
        SLICE_7M_STORY_5.companion_cleanup
    );
    assert_eq!(
        database_terminals + raw_companion_terminals + 3,
        SLICE_7M_STORY_5.cleanup()
    );
}

#[test]
fn slice_7m_story_6_raw_cleanup_token_count_matches_the_recorded_ledger() {
    // Guards against exactly the drift a round-1 review caught in this story: a raw fs-cleanup
    // call present in source but never added to `SLICE_7M_STORY_6`/the pass doc's ledger. Counts
    // every recognized cleanup-shaped token across the story's four files and asserts the total
    // matches the recorded `12 (3D/8C/1F)`, independent of how any future edit reclassifies which
    // specific call is `D` vs `C` vs `F`.
    let files = [
        "bench/graxbench/tests/phase6b_http_read_clients.rs",
        "bench/graxbench/tests/phase6b_r15_resource_envelope.rs",
        "bench/graxbench/tests/phase6b_r15_isolation.rs",
        "bench/graxbench/tests/phase6b_r16_isolation.rs",
    ];
    let root = workspace_root();
    let mut total = 0usize;
    for file in files {
        let source = std::fs::read_to_string(root.join(file)).unwrap();
        let remove_file = occurrences(&source, "remove_file(");
        let remove_dir_all = occurrences(&source, "remove_dir_all(");
        let remove_dir = occurrences(&source, "remove_dir(");
        let checked_cleanup = occurrences(&source, "checked_cleanup(");
        total += remove_file + remove_dir_all + remove_dir + checked_cleanup;
    }
    assert_eq!(
        total,
        SLICE_7M_STORY_6.cleanup(),
        "Story 6's raw cleanup-token count drifted from its recorded semantic ledger"
    );
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn occurrences(source: &str, needle: &str) -> usize {
    source.match_indices(needle).count()
}

fn executable_lines(source: &str) -> impl Iterator<Item = &str> {
    source
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
}

#[test]
fn phase0c_fixture_cleanup_inventory_is_exact() {
    let source =
        std::fs::read_to_string(workspace_root().join("crates/grax-testkit/tests/phase0c_gate.rs"))
            .unwrap();

    assert_eq!(PHASE0C_DATABASE_CLEANUP.len(), 6);
    assert_eq!(occurrences(&source, "Database::create("), 3);
    assert_eq!(occurrences(&source, "TemporaryDatabaseTarget::reserve("), 3);
    assert_eq!(occurrences(&source, "target.cleanup().unwrap();"), 2);
    assert_eq!(occurrences(&source, "drop(target);"), 1);

    for forbidden in [
        "remove_file(",
        "remove_dir(",
        "remove_dir_all(",
        "std::env::temp_dir()",
        "std::process::id()",
        "SystemTime::now()",
    ] {
        assert_eq!(
            occurrences(&source, forbidden),
            0,
            "phase0c database fixture retained forbidden lifecycle operation {forbidden}"
        );
    }
}

#[test]
fn phase0c_baseline_classifies_only_database_cleanup() {
    let database_cleanup = PHASE0C_DATABASE_CLEANUP.len();
    let companion_cleanup = 0;
    let falsification_cleanup = 0;
    assert_eq!(
        (database_cleanup, companion_cleanup, falsification_cleanup),
        (6, 0, 0)
    );
}

#[test]
fn completed_slice7_cohorts_and_7m_increments_are_exact() {
    assert_eq!(SLICE_7E.cleanup(), 6);
    assert_eq!(SLICE_7F.cleanup(), 58);
    assert_eq!(SLICE_7G.cleanup(), 55);
    assert_eq!(SLICE_7H.cleanup(), 117);
    assert_eq!(SLICE_7I.cleanup(), 186);
    assert_eq!(SLICE_7J.cleanup(), 121);
    assert_eq!(SLICE_7K.cleanup(), 692);
    assert_eq!(SLICE_7L.cleanup(), 476);
    assert_eq!(SLICE_7M_STORY_1.cleanup(), 5);
    assert_eq!(SLICE_7M_STORY_2.cleanup(), 1);
    assert_eq!(SLICE_7M_STORY_3.cleanup(), 6);
    assert_eq!(SLICE_7M_STORY_4.cleanup(), 6);
    assert_eq!(SLICE_7M_STORY_5.cleanup(), 11);
    assert_eq!(SLICE_7M_STORY_6.cleanup(), 12);
    assert_eq!(SLICE_7M_STORY_7.cleanup(), 22);

    let foundational = SLICE_7E
        .add(SLICE_7F)
        .add(SLICE_7G)
        .add(SLICE_7H)
        .add(SLICE_7I)
        .add(SLICE_7J);
    assert_eq!(foundational, SemanticInventory::new(59, 467, 444, 36, 63));

    let closed_through_7l = foundational.add(SLICE_7K).add(SLICE_7L);
    assert_eq!(
        closed_through_7l,
        SemanticInventory::new(162, 1_986, 1_527, 112, 72)
    );

    let pass1 = SLICE_7M_STORY_1.add(SLICE_7M_STORY_2);
    assert_eq!(pass1, SemanticInventory::new(7, 14, 1, 3, 2));
    assert_eq!(
        closed_through_7l.add(pass1),
        SemanticInventory::new(169, 2_000, 1_528, 115, 74)
    );

    let pass2 = SLICE_7M_STORY_3.add(SLICE_7M_STORY_4);
    assert_eq!(pass2, SemanticInventory::new(8, 0, 6, 6, 0));
    assert_eq!(
        closed_through_7l.add(pass1).add(pass2),
        SemanticInventory::new(177, 2_000, 1_534, 121, 74)
    );

    let pass3 = SLICE_7M_STORY_5.add(SLICE_7M_STORY_6);
    assert_eq!(pass3, SemanticInventory::new(10, 0, 6, 16, 1));
    assert_eq!(
        closed_through_7l.add(pass1).add(pass2).add(pass3),
        SemanticInventory::new(187, 2_000, 1_540, 137, 75)
    );

    let pass4 = SLICE_7M_STORY_7;
    assert_eq!(pass4, SemanticInventory::new(9, 0, 6, 16, 0));

    let whole_slice7 = closed_through_7l
        .add(pass1)
        .add(pass2)
        .add(pass3)
        .add(pass4);
    // Proof scope: this is aggregate bookkeeping over cohort totals whose D/C/F classifications
    // were independently checked span-by-span against real source when each cohort closed. The
    // historical evidence is recorded in 7j-closeout.md, 7k-closeout.md, 7l-closeout.md, and the
    // 7m-p1 through 7m-p4 pass records. Thus G = D ∪ C ∪ F and pairwise disjointness hold by the
    // counting method used at those reviews: every counted source span entered exactly one column.
    // This assertion does not pretend to freshly re-enumerate all 1,774 spans in this file. Story
    // 7, the new contribution in this pass, additionally has the full named BTreeSet/source proof
    // below.
    assert_eq!(
        whole_slice7,
        SemanticInventory::new(196, 2_000, 1_546, 153, 75)
    );
    assert_eq!(whole_slice7.cleanup(), 1_774);
    assert_eq!(
        whole_slice7.cleanup(),
        whole_slice7.database_cleanup
            + whole_slice7.companion_cleanup
            + whole_slice7.falsification_cleanup,
        "the unfinished Slice 7 operation set G must equal its D/C/F partition"
    );

    // The complete ledger adds the three cited-and-proportionally-spot-checked broader rows plus
    // E, whose complete seven-span identity and E ⊆ D proof is executable below. This remains an
    // arithmetic aggregation of historically verified cohorts, not a new monolithic identity
    // proof for all 1,889 operations.
    let complete_operation_ledger = whole_slice7
        .add(ALREADY_PORTABLE_SELECTED_DESTRUCTION)
        .add(SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS)
        .add(COPY_OPERATIONS)
        .add(MEASUREMENT_OPERATIONS);
    assert_eq!(
        complete_operation_ledger,
        SemanticInventory::new(196, 2_000, 1_642, 157, 90)
    );
    assert_eq!(complete_operation_ledger.cleanup(), 1_889);
}

#[test]
fn slice_7m_story_7_external_driver_partition_and_source_ledger_are_exact() {
    assert_eq!(STORY_7_DRIVER_UNITS.len(), SLICE_7M_STORY_7.units);
    let database: BTreeSet<_> = STORY_7_DATABASE_SPANS.into_iter().collect();
    let companion: BTreeSet<_> = STORY_7_COMPANION_SPANS.into_iter().collect();
    let falsification: BTreeSet<_> = STORY_7_FALSIFICATION_SPANS.into_iter().collect();
    assert_eq!(database.len(), SLICE_7M_STORY_7.database_cleanup);
    assert_eq!(companion.len(), SLICE_7M_STORY_7.companion_cleanup);
    assert_eq!(falsification.len(), SLICE_7M_STORY_7.falsification_cleanup);
    assert!(database.is_disjoint(&companion));
    assert!(database.is_disjoint(&falsification));
    assert!(companion.is_disjoint(&falsification));
    let classified: BTreeSet<_> = database
        .union(&companion)
        .copied()
        .chain(falsification.iter().copied())
        .collect();
    assert_eq!(classified.len(), SLICE_7M_STORY_7.cleanup());

    let root = workspace_root();
    let run_all = std::fs::read_to_string(root.join("bench/run-all.sh")).unwrap();
    assert_eq!(
        occurrences(&run_all, "\"$BIN/db-space\" destroy --db \"$GRAXDB\""),
        4
    );
    assert!(!run_all.contains("rm -f \"$GRAXDB\""));
    assert!(!run_all.contains("rm -rf \"$GRAXDB\""));
    let reload_body =
        &run_all[run_all.find("grax_reload() {").unwrap()..run_all.find("r15_event() {").unwrap()];
    assert!(
        reload_body.find("grax_serve_stop").unwrap()
            < reload_body
                .find("\"$BIN/db-space\" destroy --db \"$GRAXDB\"")
                .unwrap()
    );
    assert!(
        reload_body
            .find("\"$BIN/db-space\" destroy --db \"$GRAXDB\"")
            .unwrap()
            < reload_body.find("grax_load --node-mode batch").unwrap()
    );
    let run_all_lines: Vec<_> = executable_lines(&run_all).collect();
    assert_eq!(
        run_all_lines
            .iter()
            .filter(|line| line.starts_with("rm -f "))
            .count(),
        6
    );
    assert_eq!(
        run_all_lines
            .iter()
            .filter(|line| line.contains("docker rm -f graxbench-neo4j"))
            .count(),
        1
    );
    assert_eq!(
        run_all_lines
            .iter()
            .filter(|line| line.starts_with("rm -rf \"$NEO4J_DATA/data\""))
            .count(),
        1
    );

    let run_imdb = std::fs::read_to_string(root.join("bench/run-imdb.sh")).unwrap();
    assert!(run_imdb.contains("BUILD_BINS=(--bin db-space --bin imdb-load --bin imdb-read)"));
    assert_eq!(
        occurrences(&run_imdb, "\"$BIN/db-space\" destroy --db \"$DB\""),
        1
    );
    assert_eq!(
        occurrences(&run_imdb, "\"$BIN/db-space\" destroy --db \"$UNWIND_DB\""),
        1
    );
    assert!(!run_imdb.contains("rm -rf \"$DB\""));
    assert!(!run_imdb.contains("rm -rf \"$UNWIND_DB\""));

    let diff = std::fs::read_to_string(root.join("bench/run-phase6b-diff.sh")).unwrap();
    let diff_lines: Vec<_> = executable_lines(&diff).collect();
    assert_eq!(
        diff_lines
            .iter()
            .filter(|line| line.contains("docker rm -f \"$NAME\""))
            .count(),
        1
    );
    assert_eq!(
        diff_lines
            .iter()
            .filter(|line| line.starts_with("rm -rf \"$DATA\""))
            .count(),
        1
    );

    for (file, token, expected) in [
        ("bench/py/run_bolt.py", "os.remove(", 2),
        ("bench/py/run_writes.py", "os.remove(", 2),
        ("bench/py/runner.py", "os.remove(", 1),
        ("bench/py/resource_envelope.py", "os.unlink(", 1),
    ] {
        let source = std::fs::read_to_string(root.join(file)).unwrap();
        assert_eq!(
            occurrences(&source, token),
            expected,
            "{file}'s cleanup span count drifted"
        );
    }

    for wrapper in [
        "bench/run-r16-authoritative.sh",
        "bench/resume-r16-authoritative.sh",
    ] {
        let source = std::fs::read_to_string(root.join(wrapper)).unwrap();
        assert_eq!(occurrences(&source, "rm -f "), 0, "{wrapper}");
        assert_eq!(occurrences(&source, "rm -rf "), 0, "{wrapper}");
        assert_eq!(occurrences(&source, "os.remove("), 0, "{wrapper}");
        assert_eq!(occurrences(&source, "os.unlink("), 0, "{wrapper}");
    }
}

#[test]
fn selected_lifecycle_implementation_exception_set_remains_exactly_seven_d_spans() {
    let database: BTreeSet<_> = E_IMPLEMENTATION_SPANS.into_iter().collect();
    let companion: BTreeSet<&str> = BTreeSet::new();
    let falsification: BTreeSet<&str> = BTreeSet::new();
    assert_eq!(
        database.len(),
        SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS.database_cleanup
    );
    assert_eq!(
        companion.len(),
        SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS.companion_cleanup
    );
    assert_eq!(
        falsification.len(),
        SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS.falsification_cleanup
    );
    assert!(database.is_disjoint(&companion));
    assert!(database.is_disjoint(&falsification));
    assert!(companion.is_disjoint(&falsification));
    let classified: BTreeSet<_> = database
        .union(&companion)
        .copied()
        .chain(falsification.iter().copied())
        .collect();
    assert_eq!(
        classified.len(),
        SELECTED_LIFECYCLE_IMPLEMENTATION_TERMINALS.cleanup()
    );

    let root = workspace_root();
    let redb =
        std::fs::read_to_string(root.join("crates/grax-storage/src/kv/redb/mod.rs")).unwrap();
    let lifecycle =
        std::fs::read_to_string(root.join("crates/grax-storage/src/kv/lifecycle.rs")).unwrap();
    let source_witnesses = [
        (
            E_IMPLEMENTATION_SPANS[0],
            &redb,
            "std::fs::remove_file(target.path()).map_err(io)",
        ),
        (
            E_IMPLEMENTATION_SPANS[1],
            &lifecycle,
            "std::fs::remove_file(staging_path).map_err(io_error)",
        ),
        (
            E_IMPLEMENTATION_SPANS[2],
            &lifecycle,
            "std::fs::remove_file(source).map_err(io_error)",
        ),
        (
            E_IMPLEMENTATION_SPANS[3],
            &lifecycle,
            "if let Err(error) = rename_no_replace(root, &staged) {\n        let _ = std::fs::remove_dir(&quarantine);",
        ),
        (
            E_IMPLEMENTATION_SPANS[4],
            &lifecycle,
            "let _ = rename_no_replace(&staged, root);\n        let _ = std::fs::remove_dir(&quarantine);",
        ),
        (
            E_IMPLEMENTATION_SPANS[5],
            &lifecycle,
            "std::fs::remove_dir(&quarantine).map_err(|error| StorageError::Io(error.to_string()))",
        ),
        (
            E_IMPLEMENTATION_SPANS[6],
            &lifecycle,
            "std::fs::remove_dir_all(root).map_err(|error| StorageError::Io(error.to_string()))",
        ),
    ];
    for (span, source, witness) in source_witnesses {
        assert_eq!(
            occurrences(source, witness),
            1,
            "named E implementation span is missing or no longer unique: {span}"
        );
    }
}
