//! Fail-closed proof for the one post-load R16 Bolt recovery point.
#![forbid(unsafe_code)]

use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir() -> TempDir {
    let path = std::env::temp_dir().join(format!(
        "grax-r16-resume-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn python(source: &str) {
    let output = Command::new("python3")
        .args(["-c", source, root().join("bench/py").to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn exact_fourteen_event_prefix_and_machine_proof_are_the_only_resume_boundary() {
    python(
        r#"
import hashlib,json,sys
sys.path.insert(0,sys.argv[1]); import r16_resume as r
assert 'crates/grax-cli/tests/terminal_shell.rs' in r.RECOVERY_ALLOWLIST
run='r15-'+'1'*32
digests={'embedded':'a'*64,'http':'b'*64,'bolt':'c'*64}
events=[]
for kind in r.expected_prefix():
    row={'kind':kind,'run_id':run,'ok':True}
    if kind.startswith('fresh_reload_'): row['artifact_sha256']=digests[kind.removeprefix('fresh_reload_')]
    events.append(row)
ledger={'schema_version':1,'run_id':run,'events':events}
assert len(events)==14 and events[-1]['kind']=='fresh_reload_bolt'
r.validate_prefix(ledger,run,digests)
for bad in (events[:-1], events+[{'kind':'anchors_created_bolt','run_id':run,'ok':True}]):
    try: r.validate_prefix({'schema_version':1,'run_id':run,'events':bad},run,digests)
    except r.ResumeError: pass
    else: raise AssertionError('invalid prefix accepted')
assert r.BOUNDARY_PROOF['ledger_prefix_events']==14
assert r.BOUNDARY_PROOF['post_boundary_outputs_absent'] is True
"#,
    );
}

#[test]
fn dual_commit_lineage_binds_preserved_inputs_prefix_and_provenance_preview() {
    python(
        r#"
import hashlib,json,sys
sys.path.insert(0,sys.argv[1]); import r16_package as p
producer='1'*40; recovery='2'*40; run='r15-'+'3'*32
names={'R15_common_provenance.json':'R16_common_provenance.json','R15_health.json':'R16_health.json'}
preserved=['R15_common_provenance.json','R15_health.json','R16_isolation.json',
'R16_grax_embedded.json','R16_grax_http.json','R16_grax_embedded_capture.json',
'R16_grax_http_capture.json','R16_grax_embedded_plan.json','R16_grax_http_plan.json',
'R16_embedded_resource.json','R16_http_resource.json','R16_embedded_reload.json',
'R16_http_reload.json','R16_bolt_reload.json']
raws={names.get(n,n):(n+'\n').encode() for n in preserved if n!='R16_isolation.json'}
raws['R16_neo4j_provenance.json']=b'neo\n'
events=[]
for kind in ['reads_and_parity_complete']+[f'{phase}_{cell}' for cell in ('embedded','http') for phase in
('fresh_reload','anchors_created','mutation','closed','reopened','captured')]+['fresh_reload_bolt']:
    row={'kind':kind,'run_id':run,'ok':True}
    if kind.startswith('fresh_reload_'): row['artifact_sha256']='a'*64
    events.append(row)
prefix={'schema_version':1,'run_id':run,'events':events}
pd={n:(p.sha(p.canonical(prefix)) if n=='R16_isolation.json' else p.sha(raws[names.get(n,n)])) for n in preserved}
lineage={'schema_version':2,'kind':'r16_bolt_resume_lineage','run_id':run,
'producer_commit':producer,'recovery_commit':recovery,'resume_after':'fresh_reload_bolt',
'boundary_proof':p.RECOVERY_BOUNDARY_PROOF,'preserved_sha256':pd,'ledger_prefix':prefix,
'unchanged_source_sha256':{name:'b'*64 for name in p.RECOVERY_UNCHANGED_SOURCES},
'live_neo4j':{'nodes':10000000,'edges':40000000,'reserved_anchors':0,
'reserved_relationships':0,'person_key_online':True,'sampled_nodes':3,'sampled_relationships':8,
'container_mounts_verified':True},
'neo4j_provenance_preview_sha256':p.sha(raws['R16_neo4j_provenance.json'])}
p.validate_lineage(lineage,raws,producer,recovery,
                   {'events':events+[{'kind':'anchors_created_bolt'}]})
lineage['boundary_proof']=dict(p.RECOVERY_BOUNDARY_PROOF,post_boundary_outputs_absent=False)
try: p.validate_lineage(lineage,raws,producer,recovery,{'events':events})
except p.PackageError: pass
else: raise AssertionError('false boundary proof accepted')
lineage['boundary_proof']=p.RECOVERY_BOUNDARY_PROOF
lineage['recovery_commit']='f'*40
try: p.validate_lineage(lineage,raws,producer,recovery,{'events':events})
except p.PackageError: pass
else: raise AssertionError('spliced recovery commit accepted')
"#,
    );
}

#[test]
fn live_store_preflight_checks_full_counts_samples_index_and_reserved_ranges() {
    python(
        r#"
import sys,types
sys.path.insert(0,sys.argv[1]); import r16_resume as r
bad=False; closed=[]
class Session:
  def run(self,q,**params):
    if 'RETURN n.key AS key' in q:
      return [{'key':k,'name':f'p{k}','age':r.spec.node_age(k),'country':r.spec.node_country(k)} for k in params['keys']]
    if 'RETURN a.key AS s' in q:
      return sorted([{'s':k,'d':r.spec.edge_dst(k,j),'w':r.spec.edge_weight(k,j)} for k in params['keys'] for j in range(4)],key=lambda x:(x['s'],x['d'],x['w']))
    if q.startswith('MATCH (n:Person) RETURN'): n=10_000_000
    elif q.startswith('MATCH (n) RETURN'): n=10_000_000
    elif q.startswith('MATCH (:Person)-'): n=40_000_000
    elif q.startswith('MATCH ()-'): n=40_000_000
    elif q.startswith('MATCH (n:Person) WHERE'): n=1 if bad else 0
    elif q.startswith('MATCH (a:Person)-'): n=0
    elif q.startswith('SHOW INDEXES'): n=1
    else: raise AssertionError(q)
    return [{'n':n}]
  def close(self): closed.append('session')
class Driver:
  def verify_connectivity(self): pass
  def session(self,database): assert database=='neo4j'; return Session()
  def close(self): closed.append('driver')
class GraphDatabase:
  @staticmethod
  def driver(uri,auth): return Driver()
sys.modules['neo4j']=types.SimpleNamespace(GraphDatabase=GraphDatabase)
facts=r.validate_live_store('bolt://fixture','neo4j','not-printed')
assert facts['nodes']==10_000_000 and facts['sampled_relationships']==8
bad=True
try: r.validate_live_store('bolt://fixture','neo4j','not-printed')
except r.ResumeError: pass
else: raise AssertionError('reserved anchor accepted')
assert closed==['session','driver','session','driver']
"#,
    );
}

#[test]
fn recovery_wrapper_preflights_before_mutation_and_has_no_reload_or_delete_path() {
    let source = std::fs::read_to_string(root().join("bench/resume-r16-authoritative.sh")).unwrap();
    let line = |needle: &str| {
        source
            .lines()
            .position(|text| text.contains(needle))
            .unwrap()
    };
    assert!(line("r16_resume.py") < line("--r16-setup-only"));
    assert!(line("RUST_TEST_THREADS=1 cargo run") < line("r16_resume.py"));
    assert!(line("neo4j_provenance.py") < line("--r16-setup-only"));
    assert!(line("--r16-setup-only") < line("--r16-measure-only"));
    assert!(line("--r16-measure-only") < line("r16_capture.py"));
    for forbidden in [
        "neo4j_reset",
        "load_neo4j.py",
        "docker pull",
        "rm -rf",
        "grax-load",
    ] {
        assert!(
            !source.contains(forbidden),
            "recovery path contains {forbidden}"
        );
    }
    assert!(source.contains("set +x"));
    assert!(!source.contains("export RUST_TEST_THREADS"));
    assert!(!source.contains("trap "));
    assert!(!source.contains("failed-transcript"));
    assert!(!source.contains("R16_AUTHORITATIVE_"));
    assert!(!source.contains("R16_GATE_OK"));
    assert!(!source.contains("R16_HARNESS_OK"));
    let output = Command::new("bash")
        .args([
            root()
                .join("bench/resume-r16-authoritative.sh")
                .to_str()
                .unwrap(),
            "--bad",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
}

#[cfg(unix)]
#[test]
fn stubbed_recovery_flow_stops_at_failed_preflight_and_success_runs_only_bolt_tail() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir();
    let recovery = dir.0.join("recovery");
    let producer = dir.0.join("producer");
    let fakebin = dir.0.join("bin");
    for path in [
        recovery.join("bench"),
        producer.join("bench/results"),
        fakebin.clone(),
    ] {
        std::fs::create_dir_all(path).unwrap();
    }
    std::fs::copy(
        root().join("bench/resume-r16-authoritative.sh"),
        recovery.join("bench/resume-r16-authoritative.sh"),
    )
    .unwrap();
    let python = fakebin.join("python3");
    std::fs::write(
        &python,
        r#"#!/usr/bin/env bash
printf 'python3 RUST_TEST_THREADS=%s %s\n' "${RUST_TEST_THREADS-unset}" "$*" >> "$CALL_LOG"
case "$*" in
  *commonpath*) echo /outside ;;
  *r16_resume.py*) [[ "${FAIL_PREFLIGHT:-0}" == 1 ]] && exit 9 ;;
  *json.load*run_id*) echo r15-11111111111111111111111111111111 ;;
esac
exit 0
"#,
    )
    .unwrap();
    for name in ["cargo", "docker"] {
        let path = fakebin.join(name);
        std::fs::write(
            &path,
            if name == "cargo" {
                "#!/usr/bin/env bash\nprintf 'cargo RUST_TEST_THREADS=%s %s\\n' \"${RUST_TEST_THREADS-unset}\" \"$*\" >> \"$CALL_LOG\"\n".to_owned()
            } else {
                format!("#!/usr/bin/env bash\nprintf '{name} %s\\n' \"$*\" >> \"$CALL_LOG\"\n")
            },
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
    let calls = dir.0.join("calls.log");
    let producer_commit = "1".repeat(40);
    let recovery_commit = "2".repeat(40);
    let run = |transcript: &Path, fail: bool| {
        Command::new("bash")
            .arg(recovery.join("bench/resume-r16-authoritative.sh"))
            .args([
                "--producer-root",
                producer.to_str().unwrap(),
                "--producer-commit",
                &producer_commit,
                "--recovery-commit",
                &recovery_commit,
                "--transcript",
                transcript.to_str().unwrap(),
                "--storage-medium",
                "instance-store-nvme",
                "--instance-type",
                "c6id.4xlarge",
            ])
            .env(
                "PATH",
                format!("{}:{}", fakebin.display(), std::env::var("PATH").unwrap()),
            )
            .env("CALL_LOG", &calls)
            .env_remove("RUST_TEST_THREADS")
            .env("FAIL_PREFLIGHT", if fail { "1" } else { "0" })
            .status()
            .unwrap()
    };
    let rejected = run(&dir.0.join("rejected.log"), true);
    assert!(!rejected.success());
    let rejected_calls = std::fs::read_to_string(&calls).unwrap();
    let python_unset = |log: &str, needle: &str| {
        log.lines().any(|line| {
            line.starts_with("python3 RUST_TEST_THREADS=unset ") && line.contains(needle)
        })
    };
    assert!(python_unset(&rejected_calls, "r16_resume.py"));
    assert!(rejected_calls.contains("cargo RUST_TEST_THREADS=1 run --manifest-path"));
    assert!(!rejected_calls.contains("run_bolt.py"));

    std::fs::write(&calls, "").unwrap();
    let accepted = run(&dir.0.join("accepted.log"), false);
    assert!(accepted.success());
    let accepted_calls = std::fs::read_to_string(&calls).unwrap();
    assert!(python_unset(&accepted_calls, "r16_resume.py"));
    assert!(accepted_calls.contains("cargo RUST_TEST_THREADS=1 run --manifest-path"));
    assert!(python_unset(
        &accepted_calls,
        "run_bolt.py --r16-write --r16-setup-only"
    ));
    assert!(python_unset(
        &accepted_calls,
        "run_bolt.py --r16-write --r16-measure-only"
    ));
    assert!(python_unset(
        &accepted_calls,
        "r16_capture.py --engine bolt"
    ));
    for forbidden in ["load_neo4j.py", "grax-load", "neo4j_reset", "docker pull"] {
        assert!(!accepted_calls.contains(forbidden));
    }
}
