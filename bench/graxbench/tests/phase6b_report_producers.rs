//! Focused proofs for the P7 producer-to-report boundary; no benchmark workload is run here.
#![forbid(unsafe_code)]

use graxbench::{EmittedTuple, Stats};
use serde_json::json;
use std::{
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn exact_grax_write_provenance() -> serde_json::Value {
    json!({"common": {
        "schema_version": 1, "run_id": "rep-0123456789abcdef0123456789abcdef",
        "commit_id": "0123456789abcdef0123456789abcdef01234567", "hostname": "bench-host",
        "cpu_ram_spec": {"architecture":"x86_64","cpu_model":"fixture_cpu","logical_cpus":16,"ram_bytes":68719476736u64},
        "toolchain": {"rustc":"rustc_1.90.0","cargo":"cargo_1.90.0","python":"3.13.5"},
        "storage_medium":"nvme", "dedicated_host_ack":true, "storage_medium_verified":true,
        "host_equivalence":{"instance_type":"c7i.4xlarge","kernel_version":"6.8.0","mount_options":"rw,noatime"},
        "durability":{"grax_mode":"Immediate"},
        "dataset_config":{"nodes":10000000,"edges_per_node":4,"seed":6840143425043995324u64},
        "grax_artifact":{"commit_id":"0123456789abcdef0123456789abcdef01234567","binaries":{"grax_write_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","grax_serve_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}
    }, "resource_envelope": {"os": {"schema_version":1,"platform":"linux","architecture":"x86_64","memory_max_bytes":12884901888u64,"memory_swap_max_bytes":0,"memory_accounting":true,"cpu_quota_micros_per_sec":16000000,"cpu_quota_cores":16,"cpu_accounting":true}, "application":{"ceiling_mib":11264,"cache_mib":4096}}, "write_caps":{"max_mutations":1000000,"max_write_mib":256}})
}

fn assert_live_validator_accepts(rows: &impl serde::Serialize) {
    let mut child = Command::new("python3")
        .args(["-c", "import json,os,sys; sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py')); import report_artifact; report_artifact.validate_rows(json.load(sys.stdin))"])
        .arg(root())
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(&serde_json::to_vec(rows).unwrap())
        .unwrap();
    assert!(
        child.wait().unwrap().success(),
        "live report validator rejected Rust-emitted rows"
    );
}

#[test]
fn embedded_stats_bind_exactly_eight_finite_metric_rows() {
    let stats = Stats::from_samples(
        vec![Duration::from_millis(1); 1_000],
        Duration::from_secs(1),
        1_000,
    );
    let rows = stats
        .emitted_rows(
            "cell.write.update_embedded",
            EmittedTuple {
                engine: "grax".into(),
                transport: "embedded".into(),
                leg: Some("update".into()),
                workload: None,
                dialect: None,
                concurrency: None,
                batch_size: None,
            },
            json!({}),
            &exact_grax_write_provenance(),
        )
        .expect("nonzero finite Stats bind");
    assert_eq!(rows.len(), 8);
    assert!(rows.iter().all(|row| row.metric_id.starts_with("metric.")));
    assert!(rows.iter().all(|row| row.provenance["sample_ops"] == 1_000));
    assert_live_validator_accepts(&rows);
    assert!(
        Stats::from_samples(vec![Duration::from_millis(1)], Duration::from_secs(1), 0)
            .emitted_rows("x", rows[0].tuple.clone(), json!({}), &json!({}))
            .is_err(),
        "zero rows_total cannot become a publishable metric group"
    );
}

#[test]
fn python_conversion_uses_only_ready_families_and_closed_metadata() {
    let source = r#"
import json, os, sys
sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py'))
import producer_rows, report_artifact, run_writes, runner, tempfile

common = {
 'schema_version': 1, 'run_id': 'rep-0123456789abcdef0123456789abcdef',
 'commit_id': '0123456789abcdef0123456789abcdef01234567', 'hostname': 'bench-host',
 'cpu_ram_spec': {'architecture':'x86_64','cpu_model':'fixture_cpu','logical_cpus':16,'ram_bytes':68719476736},
 'toolchain': {'rustc':'rustc_1.90.0','cargo':'cargo_1.90.0','python':'3.13.5'},
 'storage_medium':'nvme','dedicated_host_ack':True,'storage_medium_verified':True,
 'host_equivalence': {'instance_type':'c7i.4xlarge','kernel_version':'6.8.0','mount_options':'rw,noatime'},
 'durability': {'grax_mode':'Immediate'}, 'dataset_config': {'nodes':10000000,'edges_per_node':4,'seed':6840143425043995324},
 'grax_artifact': {'commit_id':'0123456789abcdef0123456789abcdef01234567','binaries': {'grax_write_sha256':'a'*64,'grax_serve_sha256':'b'*64}},
}
base = {'common':common, 'resource_envelope': {'os': {'schema_version':1,'platform':'linux','architecture':'x86_64','memory_max_bytes':12884901888,'memory_swap_max_bytes':0,'memory_accounting':True,'cpu_quota_micros_per_sec':16000000,'cpu_quota_cores':16,'cpu_accounting':True}, 'application': {'ceiling_mib':11264,'cache_mib':4096}}}
stats = {'ops':1000, 'ops_per_sec':1.0, 'mean_ms':1.0, 'p50_ms':1.0, 'p90_ms':1.0, 'p99_ms':1.0, 'max_ms':1.0, 'rows_total':1.0, 'wall_secs':1.0}
rows = producer_rows.rows_from_stats(stats, engine='grax', transport='embedded', leg='update', workload=None, dialect=None, concurrency=None, batch_size=None, cache_state=None, base_provenance=base)
assert len(rows) == 8 and rows[0]['provenance']['sample_ops'] == 1000
for coordinate in [
  dict(engine='grax', transport='http', leg='batch_txn', workload=None, dialect=None, concurrency=None, batch_size=1000, cache_state=None),
  dict(engine='grax', transport='http', leg='update_unwind', workload=None, dialect=None, concurrency=None, batch_size=1000, cache_state=None),
]:
  try: producer_rows.rows_from_stats(stats, base_provenance=base, **coordinate)
  except producer_rows.ProducerRowError: pass
  else: raise AssertionError('non-ready or excluded family became a row')
try: producer_rows.rows_from_stats(dict(stats, endpoint='private'), engine='grax', transport='embedded', leg='update', workload=None, dialect=None, concurrency=None, batch_size=None, cache_state=None, base_provenance=base)
except producer_rows.ProducerRowError: pass
else: raise AssertionError('free-form producer metadata became a row')

# Exercise the real structured Bolt UNWIND path using an in-process no-op transport.  This catches
# accidental reuse of the report accumulator for request parameter rows without measuring a server.
neo4j_common = dict(common)
neo4j_common.pop('grax_artifact')
neo4j_common['neo4j_image'] = {'tag':'neo4j:5.26-community','registry_digest':'sha256:'+'c'*64,
  'pulled_local_image_id':'sha256:'+'d'*64,'container_image_id':'sha256:'+'d'*64}
neo4j_common['durability'] = {'grax_mode':'Immediate','neo4j_settings':[
  {'name':'db.tx_log.rotation.size','value':'256M','startupValue':'256M','isExplicitlySet':False},
  {'name':'server.memory.heap.max_size','value':'8G','startupValue':'8G','isExplicitlySet':True}]}
def fake_bolt(_extra):
  return (lambda _stmt, _params: 0), (lambda _statements: None), (lambda _request_rows: None), (lambda: None)
with tempfile.TemporaryDirectory() as directory:
  common_path, resource_path, out_path = [os.path.join(directory, item) for item in ('common.json','resource.json','out.json')]
  json.dump(neo4j_common, open(common_path, 'w'))
  json.dump({'schema_version':1,'platform':'linux','architecture':'x86_64','memory_bytes':12884901888,'memory_swap_bytes':12884901888,'cpus':16}, open(resource_path, 'w'))
  original = run_writes.bolt_backend
  run_writes.bolt_backend = fake_bolt
  try:
    run_writes.main(['--engine','bolt','--ops','1000','--batch','1000','--legs','unwind', '--provenance',common_path,'--resource-facts',resource_path,'--out',out_path])
  finally: run_writes.bolt_backend = original
  emitted = json.load(open(out_path))
  assert len(emitted['rows']) == 8
  report_artifact.validate_rows(emitted['rows'])

def fake_read(_extra): return (lambda _statement, _params: 1), (lambda: None)
with tempfile.TemporaryDirectory() as directory:
  grax_common, grax_resource, grax_out = [os.path.join(directory, item) for item in ('grax-common.json','grax-resource.json','grax-out.json')]
  neo_common, neo_resource, neo_out = [os.path.join(directory, item) for item in ('neo-common.json','neo-resource.json','neo-out.json')]
  json.dump(common, open(grax_common, 'w'))
  json.dump(base['resource_envelope']['os'], open(grax_resource, 'w'))
  json.dump(neo4j_common, open(neo_common, 'w'))
  json.dump({'schema_version':1,'platform':'linux','architecture':'x86_64','memory_bytes':12884901888,'memory_swap_bytes':12884901888,'cpus':16}, open(neo_resource, 'w'))
  runner.main('grax', 'http', fake_read, ['--ops','2000','--threads','1','--dialect','grax_literal','--workloads','point_lookup','--cache-state','warm','--ceiling-mib','11264','--cache-mib','4096','--provenance',grax_common,'--resource-facts',grax_resource,'--out',grax_out])
  runner.main('neo4j', 'bolt', fake_read, ['--ops','2000','--threads','1','--dialect','neo4j_param','--workloads','point_lookup','--cache-state','warm','--provenance',neo_common,'--resource-facts',neo_resource,'--out',neo_out])
  for path in (grax_out, neo_out):
    emitted = json.load(open(path)); assert len(emitted['rows']) == 8; report_artifact.validate_rows(emitted['rows'])
    assert 'meta' not in emitted and 'endpoint' not in json.dumps(emitted)
  def fake_http(_extra): return (lambda _statement, _params: 0), (lambda _statements: (_ for _ in ()).throw(NotImplementedError())), (lambda _request_rows: (_ for _ in ()).throw(NotImplementedError())), (lambda: None)
  original_http = run_writes.http_backend
  run_writes.http_backend = fake_http
  try:
    run_writes.main(['--engine','http','--ops','1000','--batch','1000','--legs','autocommit','--ceiling-mib','11264','--cache-mib','4096','--provenance',grax_common,'--resource-facts',grax_resource,'--out',grax_out])
  finally: run_writes.http_backend = original_http
  emitted = json.load(open(grax_out)); assert len(emitted['rows']) == 8; report_artifact.validate_rows(emitted['rows'])
  original_http = run_writes.http_backend
  run_writes.http_backend = fake_http
  try:
    run_writes.main(['--engine','http','--ops','1000','--batch','1000','--legs','update_unwind','--ceiling-mib','11264','--cache-mib','4096','--provenance',grax_common,'--resource-facts',grax_resource,'--out',grax_out])
  finally: run_writes.http_backend = original_http
  emitted = json.load(open(grax_out)); assert emitted['rows'] == []
  assert emitted['legs']['update_unwind']['producer']['statement_id'] == 'r15.update_unwind.v1'

  stale = os.path.join(directory, 'stale.json')
  open(stale, 'w').write('stale')
  try: runner.main('grax', 'http', fake_read, ['--provenance',stale,'--out',stale])
  except ValueError: pass
  else: raise AssertionError('unpaired structured input was accepted')
  assert not os.path.exists(stale), 'failed structured input left stale report output'
  open(stale, 'w').write('stale')
  try: run_writes.main(['--engine','bolt','--resource-facts',neo_resource,'--out',stale])
  except ValueError: pass
  else: raise AssertionError('unpaired write structured input was accepted')
  assert not os.path.exists(stale), 'failed write input left stale report output'
  for bad_argv in [
    ['--ops','2000','--threads','1','--cache-state','warm','--provenance',grax_common,'--resource-facts',grax_resource],
    ['--ops','2000','--threads','2','--dialect','grax_literal','--cache-state','warm','--ceiling-mib','11264','--cache-mib','4096','--provenance',grax_common,'--resource-facts',grax_resource],
  ]:
    try: runner.main('grax', 'http', fake_read, bad_argv)
    except (ValueError, producer_rows.ProducerRowError): pass
    else: raise AssertionError('implicit dialect or wrong concurrency was accepted')
  try: run_writes.main(['--engine','bolt','--ops','1000','--batch','500','--legs','batch_txn','--provenance',neo_common,'--resource-facts',neo_resource])
  except producer_rows.ProducerRowError: pass
  else: raise AssertionError('wrong batch was accepted')
  try: producer_rows.rows_from_stats({key:value for key,value in stats.items() if key != 'p99_ms'}, engine='grax', transport='embedded', leg='update', workload=None, dialect=None, concurrency=None, batch_size=None, cache_state=None, base_provenance=base)
  except producer_rows.ProducerRowError: pass
  else: raise AssertionError('incomplete Stats were accepted')
  bad_common = os.path.join(directory, 'bad-common.json'); open(bad_common, 'w').write('{')
  open(stale, 'w').write('stale')
  try: runner.main('grax', 'http', fake_read, ['--ops','2000','--threads','1','--dialect','grax_literal','--cache-state','warm','--ceiling-mib','11264','--cache-mib','4096','--provenance',bad_common,'--resource-facts',grax_resource,'--out',stale])
  except producer_rows.ProducerRowError: pass
  else: raise AssertionError('malformed provenance was accepted')
  assert not os.path.exists(stale), 'malformed provenance left stale report output'
"#;
    let output = Command::new("python3")
        .arg("-c")
        .arg(source)
        .arg(root())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn all_real_producers_use_the_closed_seam_and_network_adapters_hide_connection_details() {
    let root = root();
    let text = |relative: &str| std::fs::read_to_string(root.join(relative)).unwrap();
    for relative in [
        "bench/graxbench/src/bin/grax-read.rs",
        "bench/graxbench/src/bin/grax-write.rs",
        "bench/py/runner.py",
        "bench/py/run_writes.py",
    ] {
        let source = text(relative);
        assert!(
            source.contains("emitted_rows") || source.contains("rows_from_stats"),
            "{relative} bypasses the shared structured-row conversion"
        );
        assert!(
            source.contains("remove_stale_output") || source.contains("os.remove(args[\"out\"])"),
            "{relative} does not clear stale structured output before work"
        );
    }
    for relative in ["bench/py/run_http.py", "bench/py/run_bolt.py"] {
        let source = text(relative);
        assert!(
            source.contains("return execute, close"),
            "{relative} returns report metadata"
        );
        assert!(
            !source.contains("return execute, close,"),
            "{relative} leaks adapter metadata"
        );
    }
}
