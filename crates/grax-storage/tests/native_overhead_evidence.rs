//! The observation carries the recorded native-overhead readings and nothing is reserved or
//! validated against them: no floor is established.
#![forbid(unsafe_code)]

use grax_core::MemoryOwner;
use grax_storage::{
    CommitEffects, Database, EffectsSink, MemoryConfig, NativeOverheadEvidence, StorageError,
    WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::path::Path;

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

const MIB: usize = 1 << 20;
const DICTIONARY: usize = MIB;

fn config(total_ceiling: usize, store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling,
        store_cache,
        ..MemoryConfig::default()
    }
}

fn create(path: &Path, total_ceiling: usize, store_cache: usize) -> Database {
    Database::create_with_config(
        path,
        WriteLimits::default(),
        config(total_ceiling, store_cache),
        Box::new(Discard),
    )
    .unwrap()
}

fn assert_only_the_two_fixed_reservations(db: &Database) {
    assert_eq!(db.fixed_floor_bytes(), DICTIONARY);
    let accounting = db.memory_accounting().unwrap();
    assert_eq!(
        accounting.governor_in_use,
        db.block_cache_bytes() + db.fixed_floor_bytes(),
        "no reservation is held for a native-overhead figure"
    );
    assert_eq!(
        accounting.native_overhead,
        NativeOverheadEvidence::recorded()
    );
    assert_eq!(accounting.native_overhead.established_floor, None);
}

#[test]
fn a_created_and_a_reopened_database_carry_the_record_and_reserve_nothing_for_it() {
    let mut target = TemporaryDatabaseTarget::reserve("native-evidence-reopen").unwrap();
    let db = create(target.path(), 1 << 30, 32 * MIB);
    assert_only_the_two_fixed_reservations(&db);
    db.close().unwrap();
    let db = Database::open_with_config(
        target.path(),
        WriteLimits::default(),
        config(1 << 30, 64 * MIB),
        Box::new(Discard),
    )
    .unwrap();
    assert_only_the_two_fixed_reservations(&db);
    assert_eq!(db.block_cache_bytes(), 64 * MIB);
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn the_record_is_the_same_value_at_every_budget() {
    let mut records = Vec::new();
    for budget in [16, 256] {
        let mut target = TemporaryDatabaseTarget::reserve("native-evidence-budget").unwrap();
        let db = create(target.path(), 1 << 30, budget * MIB);
        records.push(db.memory_accounting().unwrap().native_overhead);
        db.close().unwrap();
        target.cleanup().unwrap();
    }
    assert_eq!(records[0], records[1]);
}

/// Create and reopen at the exact-fit ceiling (store budget + dictionary floor + write lane) for
/// each measured budget: no refusal comes from a native-overhead figure, and the live governor
/// holds exactly the two fixed reservations.
#[test]
fn a_budget_that_exactly_fills_the_ceiling_is_accepted_at_both_measured_budgets() {
    let lane = WriteLimits::default().max_write_bytes as usize;
    for budget in [16 * MIB, 256 * MIB] {
        let ceiling = budget + DICTIONARY + lane;
        let mut target = TemporaryDatabaseTarget::reserve("native-evidence-exact").unwrap();
        let db = create(target.path(), ceiling, budget);
        assert_only_the_two_fixed_reservations(&db);
        assert_eq!(db.governor().in_use(), budget + DICTIONARY);
        assert_eq!(db.governor().in_use_by(MemoryOwner::StoreCache), budget);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Dictionaries),
            DICTIONARY
        );
        db.close().unwrap();
        let db = Database::open_with_config(
            target.path(),
            WriteLimits::default(),
            config(ceiling, budget),
            Box::new(Discard),
        )
        .unwrap();
        assert_only_the_two_fixed_reservations(&db);
        assert_eq!(db.governor().in_use(), budget + DICTIONARY);
        assert_eq!(db.governor().in_use_by(MemoryOwner::StoreCache), budget);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Dictionaries),
            DICTIONARY
        );
        db.close().unwrap();
        // One byte less of ceiling is refused for the configured figures alone.
        let refused = Database::open_with_config(
            target.path(),
            WriteLimits::default(),
            config(ceiling - 1, budget),
            Box::new(Discard),
        )
        .err()
        .expect("one byte over the ceiling");
        assert!(matches!(refused, StorageError::MemoryConfigInvalid { .. }));
        target.cleanup().unwrap();
    }
}

const EXPECTED_OWNERS: [&str; 14] = [
    "StoreCache",
    "Dictionaries",
    "Logging",
    "ServerChannels",
    "Query",
    "OutputChannel",
    "CacheBuild",
    "WriteOverlay",
    "EffectSet",
    "EagerFrontier",
    "DetachStaging",
    "JobStaging",
    "WriteWaiter",
    "Unwind",
];
const EXPECTED_FIXED: &str = "pubfnis_fixed(self)->bool{matches!(self,MemoryOwner::StoreCache|MemoryOwner::Dictionaries|MemoryOwner::Logging|MemoryOwner::ServerChannels)}";
/// The memory validation with its message texts removed and its whitespace dropped.
const EXPECTED_VALIDATE: &str = "fnvalidate(&self,limits:&WriteLimits)->Result<(),StorageError>{letinvalid=|reason:String|Err(StorageError::MemoryConfigInvalid{reason});ifletErr(reason)=self.thresholds.validate(){returninvalid(reason);}letSome(floors)=self.store_cache.checked_add(DICT_CACHE_BUDGET_BYTES)else{returninvalid(format!(\"\",self.store_cache,DICT_CACHE_BUDGET_BYTES));};iffloors>self.total_ceiling{returninvalid(format!(\"\",self.store_cache,DICT_CACHE_BUDGET_BYTES,floors,self.total_ceiling));}letOk(lane)=usize::try_from(limits.max_write_bytes)else{returninvalid(format!(\"\",limits.max_write_bytes));};matchfloors.checked_add(lane){Some(total)iftotal<=self.total_ceiling=>{self.write_buffer_split().map(drop).or_else(invalid)}Some(total)=>invalid(format!(\"\",self.store_cache,DICT_CACHE_BUDGET_BYTES,lane,total,self.total_ceiling)),None=>invalid(format!(\"\",self.store_cache,DICT_CACHE_BUDGET_BYTES,lane)),}}";

fn compact(text: &str) -> String {
    let mut in_string = false;
    text.chars()
        .filter(|ch| {
            if *ch == '"' {
                in_string = !in_string;
                return true;
            }
            !in_string && !ch.is_whitespace()
        })
        .collect()
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> &'a str {
    let from = text.find(start).expect(start);
    let rest = &text[from..];
    &rest[..rest.find(end).expect(end) + end.len()]
}

/// Source guard: the owners, the fixed classification and the memory validation are exactly what
/// they were, so no native-overhead owner, reservation or validation term exists.
fn findings(owners: &str, db: &str) -> Vec<String> {
    let mut found = Vec::new();
    let variants: Vec<String> = between(owners, "pub enum MemoryOwner {", "\n}")
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("//") && !line.contains('{'))
        .filter(|line| *line != "}")
        .map(|line| line.trim_end_matches(',').to_owned())
        .collect();
    if variants != EXPECTED_OWNERS {
        found.push(format!("the memory owners changed: {variants:?}"));
    }
    if !owners.contains("const N_OWNERS: usize = 14;") {
        found.push("the owner count changed".to_owned());
    }
    let fixed = compact(between(owners, "pub fn is_fixed(self)", "\n    }"));
    if fixed != EXPECTED_FIXED {
        found.push("the fixed-owner classification changed".to_owned());
    }
    let validate = compact(between(
        db,
        "fn validate(&self, limits: &WriteLimits)",
        "\n    }\n",
    ));
    if validate != EXPECTED_VALIDATE {
        found.push("the memory validation changed".to_owned());
    }
    found
}

fn sources() -> (String, String) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    (
        std::fs::read_to_string(root.join("../grax-core/src/resource.rs")).unwrap(),
        std::fs::read_to_string(root.join("src/db.rs")).unwrap(),
    )
}

#[test]
fn no_owner_or_validation_term_exists_for_native_overhead() {
    let (owners, db) = sources();
    assert_eq!(findings(&owners, &db), Vec::<String>::new());
}

#[test]
fn the_guard_rejects_each_mutation() {
    let (owners, db) = sources();
    let mutations: [(String, String, &str); 7] = [
        (
            owners.replacen(
                "    StoreCache,\n",
                "    StoreCache,\n    NativeOverhead,\n",
                1,
            ),
            db.clone(),
            "owners changed",
        ),
        (
            owners.replacen("    Unwind,\n}", "    Unwound,\n}", 1),
            db.clone(),
            "owners changed",
        ),
        (
            owners.replacen(
                "MemoryOwner::ServerChannels\n",
                "MemoryOwner::ServerChannels\n                | MemoryOwner::Query\n",
                1,
            ),
            db.clone(),
            "fixed-owner classification",
        ),
        (
            owners.replacen(
                "MemoryOwner::ServerChannels\n        )\n    }",
                "MemoryOwner::ServerChannels\n        ) || matches!(self, MemoryOwner::Query)\n    }",
                1,
            ),
            db.clone(),
            "fixed-owner classification",
        ),
        (
            owners.replacen(
                "const N_OWNERS: usize = 14;",
                "const N_OWNERS: usize = 15;",
                1,
            ),
            db.clone(),
            "owner count",
        ),
        (
            owners.clone(),
            db.replacen(
                "match floors.checked_add(lane) {",
                "match floors.checked_add(lane).and_then(|total| total.checked_add(1)) {",
                1,
            ),
            "memory validation changed",
        ),
        (
            owners.clone(),
            db.replacen(
                "if floors > self.total_ceiling {",
                "if floors + 1 > self.total_ceiling {",
                1,
            ),
            "memory validation changed",
        ),
    ];
    for (mutated_owners, mutated_db, _) in &mutations {
        assert!(
            *mutated_owners != owners || *mutated_db != db,
            "a mutation changed nothing"
        );
    }
    for (owners, db, expected) in mutations {
        let found = findings(&owners, &db);
        assert!(
            found.iter().any(|finding| finding.contains(expected)),
            "{expected}: {found:?}"
        );
    }
}
