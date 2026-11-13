//! Focused P8 final-orchestration proofs. These tests use synthetic rows and no benchmark/network.
#![forbid(unsafe_code)]

use std::{
    path::{Path, PathBuf},
    process::Command,
};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

const DRIVER: &str = r#"
import copy, json, pathlib, subprocess, sys, tempfile
sys.path.insert(0, str(pathlib.Path(sys.argv[1]) / 'bench/py'))
import assemble_report_artifact as ar, r15_accept, report_artifact as ra, report_surface as rs
import r16_accept, r16_evidence, r16_isolation

mode = sys.argv[2]
grax_common = {
 'schema_version':1,'run_id':'r15-0123456789abcdef0123456789abcdef',
 'commit_id':'0123456789abcdef0123456789abcdef01234567','hostname':'bench-host',
 'cpu_ram_spec':{'architecture':'x86_64','cpu_model':'fixture','logical_cpus':16,'ram_bytes':68719476736},
 'toolchain':{'rustc':'rustc 1','cargo':'cargo 1','python':'3.13'},'storage_medium':'nvme',
 'dedicated_host_ack':True,'storage_medium_verified':True,
 'host_equivalence':{'instance_type':'c7i.4xlarge','kernel_version':'6.8','mount_options':'rw,noatime'},
 'durability':{'grax_mode':'Immediate'},
 'dataset_config':{'nodes':10000000,'edges_per_node':4,'seed':6840143425043995324},
 'grax_artifact':{'commit_id':'0123456789abcdef0123456789abcdef01234567',
   'binaries':{'grax_write_sha256':'a'*64,'grax_serve_sha256':'b'*64,'grax_read_sha256':'e'*64}}}
r15_common=copy.deepcopy(grax_common); r15_common['grax_artifact']['binaries'].pop('grax_read_sha256')
neo_common = copy.deepcopy(grax_common); neo_common.pop('grax_artifact')
neo_common['durability']={'grax_mode':'Immediate','neo4j_settings':[
 {'name':'server.memory.heap.max_size','value':'3G','startupValue':'3G','isExplicitlySet':True}]}
neo_common['neo4j_image']={'tag':'neo4j:5.26-community','registry_digest':'sha256:'+'c'*64,
 'pulled_local_image_id':'sha256:'+'d'*64,'container_image_id':'sha256:'+'d'*64}
grax_os={'schema_version':1,'platform':'linux','architecture':'x86_64','memory_max_bytes':12884901888,
 'memory_swap_max_bytes':0,'memory_accounting':True,'cpu_quota_micros_per_sec':16000000,
 'cpu_quota_cores':16,'cpu_accounting':True}
neo_os={'schema_version':1,'platform':'linux','architecture':'x86_64','memory_bytes':12884901888,
 'memory_swap_bytes':12884901888,'cpus':16}

def provenance(family, coordinate):
  p={'common':copy.deepcopy(neo_common if family.engine=='neo4j' else grax_common),
     'resource_envelope':{'os':copy.deepcopy(neo_os if family.engine=='neo4j' else grax_os),
       'application':copy.deepcopy(ra.NEO4J_APPLICATION_ENVELOPE if family.engine=='neo4j' else ra.GRAX_APPLICATION_ENVELOPE)},
     'sample_ops':rs.expected_sample_ops(family, coordinate)}
  if family.engine=='grax' and family.transport=='http': p['http_byte_caps']=copy.deepcopy(ra.HTTP_BYTE_CAPS)
  if family.engine=='grax' and family.kind=='write': p['write_caps']=copy.deepcopy(ra.WRITE_CAPS)
  if family.engine=='grax' and family.leg in rs.UNWIND_LEGS: p['unwind_caps']=copy.deepcopy(ra.UNWIND_CAPS)
  return p

def ready_rows():
  rows=[]
  for family in rs.FAMILIES.values():
    if family.classification!='publishable' or family.producer_readiness!='ready' or family.leg in rs.ADJACENCY_LEGS: continue
    qualifiers={} if family.cache_state is None else {'cache_state':family.cache_state}
    for coordinate in rs.coordinates(family):
      for metric in family.metrics:
        rows.append({'cell_id':family.cell_id,'tuple':copy.deepcopy(coordinate),'qualifiers':copy.deepcopy(qualifiers),
          'metric_id':metric,'value':1.0,'provenance':provenance(family,coordinate)})
  return rows

matrix=[{'id':identifier,'metadata':[{'key':k,'value':v} for k,v in sorted(dict(meta,status='supported').items())]}
        for identifier,meta in sorted(ra.EXPECTED_MATRIX_METADATA.items())]
supplemental=[{'fact_id':fact_id,'value':(7 if fact_id=='parity.checks' else 0 if fact_id=='parity.failures' else None)}
              for fact_id in ra.SUPPLEMENTAL_FACTS]

def r15():
  cells={'cell.write.update_embedded':('embedded','update',None,10.0),
    'cell.write.update_unwind_embedded':('embedded','update_unwind',1000,1.0),
    'cell.write.update_http':('http','update',None,20.0),
    'cell.write.update_unwind_http':('http','update_unwind',1000,2.0)}
  rows=[]
  for cell,(transport,leg,batch,wall) in cells.items():
    values={'ops_per_sec':1.0,'mean_ms':1.0,'p50_ms':1.0,'p90_ms':1.0,'p99_ms':1.0,
      'max_ms':1.0,'rows_total':1000,'wall_secs':wall}
    coordinate={'engine':'grax','transport':transport,'leg':leg,'workload':None,'dialect':None,
                'concurrency':None,'batch_size':batch}
    family=rs.family_for(cell,None); p=provenance(family,coordinate); p['common']=copy.deepcopy(r15_common)
    for metric,value in values.items(): rows.append({'cell_id':cell,'tuple':coordinate,
      'qualifiers':{},'metric_id':'metric.'+metric,'value':value,'provenance':copy.deepcopy(p)})
  doc={'schema_version':1,'kind':'r15_validated_cells','capability_refs':list(r15_accept.CAPABILITIES),
    'rows':rows,'excluded_cells':[{'cell_id':'cell.write.update_unwind_bolt','classification':'excluded',
      'exclusion_reason':'dimension-inapplicable'}]}
  return doc,r15_accept.evaluate(doc)

def adjacency_candidate(kind, cell_id):
  family=rs.family_for(cell_id,None); coordinate=rs.coordinates(family)[0]
  p=provenance(family,coordinate); p.pop('sample_ops')
  p['baseline_id']=ra.ADJACENCY_BASELINE_ID
  if family.leg=='adjacency_ingest_large_batch':
    p['write_caps']=copy.deepcopy(ra.ADJACENCY_LARGE_WRITE_CAPS)
  repetitions=[]
  for attempt,value in enumerate((9.0,10.0,11.0),1):
    repetitions.append({'attempt_index':attempt,'valid':True,'invalidity_reason':None,
      'decile_10_value':value,'provenance':copy.deepcopy(p)})
  return {'candidate_kind':kind,'cell_id':cell_id,'tuple':copy.deepcopy(coordinate),
    'qualifiers':{},'metric_id':family.metrics[0],'repetitions':repetitions,
    'reported_value':10.0,'provenance':p}

def r16_bolt_provenance_doc():
  return {'schema_version':1,'run_id':r15_common['run_id'],'commit_id':r15_common['commit_id'],
    'engine':'neo4j','transport':'bolt',
    'dataset_config':copy.deepcopy(r15_common['dataset_config']),
    'host_identity':{field:r15_common[field] for field in (
      'hostname','cpu_ram_spec','toolchain','storage_medium','dedicated_host_ack',
      'storage_medium_verified','host_equivalence')},
    'resource_envelope':{'docker':{'memory_bytes':12*1024**3,'memory_swap_bytes':12*1024**3,
      'cpus':16}},
    # r16_neo4j_provenance.py's own validator requires Docker's "name@sha256:..." registry-digest
    # form (unlike the report schema's plain "sha256:..." form neo_common['neo4j_image'] uses);
    # assemble_report_artifact._convert_r16_bolt_provenance strips the "name@" prefix on its way
    # into the report row, exactly as prepare_neo4j()'s own live-capture path already does.
    'neo4j_image':{**copy.deepcopy(neo_common['neo4j_image']),
      'registry_digest':'neo4j@sha256:'+'c'*64},
    'transport_identity':{'uri_scheme':'bolt','driver_version':'5.26.0','server_agent':'Neo4j/5.26.0'},
    'durability':{'neo4j_settings':copy.deepcopy(neo_common['durability']['neo4j_settings'])}}

def r16_cells_and_reload():
  reload_sha256={'embedded':'a'*64,'http':'b'*64,'bolt':'c'*64}
  rows=[]
  for cell_id,engine,transport in r16_evidence.CELLS:
    coordinate={'engine':engine,'transport':transport,'leg':'relationship_create','workload':None,
      'dialect':None,'concurrency':None,'batch_size':1000}
    if engine=='grax':
      provenance={'common':copy.deepcopy(r15_common),
        'resource_envelope':{'os':copy.deepcopy(grax_os),
          'application':copy.deepcopy(ra.GRAX_APPLICATION_ENVELOPE)},
        'write_caps':copy.deepcopy(ra.WRITE_CAPS),'unwind_caps':copy.deepcopy(ra.UNWIND_CAPS),
        'sample_ops':1}
      if transport=='http': provenance['http_byte_caps']=copy.deepcopy(ra.HTTP_BYTE_CAPS)
      requires,semantic=list(r16_evidence.REQUIRES),list(r16_evidence.SEMANTIC)
    else:
      provenance={'common_run_id':r15_common['run_id'],'neo4j':r16_bolt_provenance_doc(),
        'sample_ops':1}
      requires,semantic=[],[]
    for metric in r16_evidence.METRICS:
      value=1000 if metric=='rows_total' else 1.0
      rows.append({'cell_id':cell_id,'tuple':copy.deepcopy(coordinate),'qualifiers':{},
        'metric_id':'metric.'+metric,'value':value,'requires_capabilities':requires,
        'semantic_dependencies':semantic,'provenance':copy.deepcopy(provenance)})
  cells={'schema_version':1,'kind':'r16_validated_cells','run_id':r15_common['run_id'],
    'capability_refs':{'requires_capabilities':list(r16_evidence.REQUIRES),
      'semantic_dependencies':list(r16_evidence.SEMANTIC)},
    'reload_sha256':reload_sha256,'rows':rows}
  return cells,reload_sha256

def r16_isolation_ledger(reload_sha256):
  events=[{'kind':'reads_and_parity_complete','run_id':r15_common['run_id'],'ok':True}]
  for cell in r16_isolation.CELLS:
    events.append({'kind':f'fresh_reload_{cell}','run_id':r15_common['run_id'],'ok':True,
      'artifact_sha256':reload_sha256[cell]})
    for suffix in ('anchors_created','mutation','closed','reopened','captured'):
      events.append({'kind':f'{suffix}_{cell}','run_id':r15_common['run_id'],'ok':True})
  events.append({'kind':'run_sealed','run_id':r15_common['run_id'],'ok':True})
  return {'schema_version':1,'run_id':r15_common['run_id'],'events':events}

def r16_parity_doc(isolation_digest):
  plans=[{'cell':cell,'apply_unwind':1,'apply_seek':2,
    'applied_kinds':['IndexSeekScan','IndexSeekScan'],'accepted':True} for cell in ('embedded','http')]
  comparisons=[{'name':f'r16_edges/generator/{cell}','left':cell,'right':'generator_oracle',
    'rows_left':1000,'rows_right':1000,'equal':True} for cell in ('embedded','http','bolt')]
  comparisons+=[{'name':f'r16_edges/{cell}/bolt','left':cell,'right':'bolt','rows_left':1000,
    'rows_right':1000,'equal':True} for cell in ('embedded','http')]
  counts=[{'name':f'r16_count/expected/{cell}','left':cell,'right':'literal_expected',
    'left_count':1000,'right_count':1000,'equal':True} for cell in ('embedded','http','bolt')]
  counts+=[{'name':f'r16_count/{cell}/bolt','left':cell,'right':'bolt','left_count':1000,
    'right_count':1000,'equal':True} for cell in ('embedded','http')]
  digest='d'*64
  return {'schema_version':1,'kind':'r16_plan_and_parity','run_id':r15_common['run_id'],
    'oracle':{'source':'frozen_generator','rows':1000},'plans':plans,'comparisons':comparisons,
    'count_comparisons':counts,'input_sha256':{'embedded_capture':digest,'http_capture':digest,
      'bolt_capture':digest,'embedded_plan':digest,'http_plan':digest,'isolation':isolation_digest}}

def write_r16_evidence(directory):
  cells,reload_sha256=r16_cells_and_reload()
  isolation=r16_isolation_ledger(reload_sha256)
  cells_path=pathlib.Path(directory,'cells.json'); cells_path.write_text(json.dumps(cells))
  isolation_path=pathlib.Path(directory,'isolation.json'); isolation_path.write_text(json.dumps(isolation))
  _,isolation_digest=r16_accept.read_json(isolation_path)
  parity=r16_parity_doc(isolation_digest)
  parity_path=pathlib.Path(directory,'parity.json'); parity_path.write_text(json.dumps(parity))
  cells_read,cells_digest=r16_accept.read_json(cells_path)
  parity_read,parity_digest=r16_accept.read_json(parity_path)
  isolation_read,_=r16_accept.read_json(isolation_path)
  handoff=r16_accept.seal(cells_read,parity_read,isolation_read,isolation_digest,
    cells_digest,parity_digest)
  return cells_path,parity_path,isolation_path,handoff,len(cells['rows'])

if mode=='complete':
  # sub-slice 4h, Story 6 promoted both update_unwind cells from qualified-unclaimed to ready, so
  # ready_rows() -- which already includes every ordinarily-ready family -- now includes their rows
  # too. This mode now proves the fail-closed half of that promotion: an ordinary producer report
  # must still never be able to smuggle the two R15-gated bulk cells in without going through the
  # accepted evidence handoff, even though they are, in fact, ready. The positive completeness
  # proof (a real published artifact that does contain them) lives entirely in 'final' mode below,
  # which only reaches full publication via the accepted-evidence path.
  # ready_rows() also now includes R16's three cells (Story 8); exclude those here so this
  # specific rejection is unambiguously caused by the R15 half of the gate, not masked by R16's.
  r15_only=[row for row in ready_rows() if row['cell_id'] not in ar.R16_GATED_CELLS]
  try: ar.assemble([{'rows':r15_only}],supplemental,matrix)
  except ar.AssemblyError: pass
  else: raise AssertionError('R15 bulk update_unwind rows were admitted without accepted evidence')
elif mode=='r15':
  doc,handoff=r15(); complete=ready_rows()
  # All four cells _accepted_r15_rows can return, plus all three R16 cells (now also ready and
  # gated the same way, sub-slice 4h Story 8), must be excluded from the ordinary producer rows
  # passed alongside this mode's own R15-only evidence, or the same measurement would be supplied
  # twice. This mode supplies no R16 pair, so the resulting artifact is deliberately missing R16's
  # rows -- it proves R15's own reconciliation in isolation, not full publication completeness
  # (that positive proof, needing both evidence pairs together, lives in 'final' mode below).
  ordinary=[row for row in complete if row['cell_id'] not in ar.GATED_CELLS]
  before=len(ordinary)+len(doc['rows'])
  artifact=ar.assemble([{'rows':ordinary}],supplemental,matrix,doc,handoff)
  assert len(artifact['rows'])==before
  # sub-slice 4h, Story 6: update_unwind rows are now expected here -- accepted R15 evidence
  # really does publish them (that is this story's entire point), so the prior assertion that they
  # never appear was removed, not merely relaxed. Assert the exact two cell IDs, not just any().
  present_unwind=sorted({row['cell_id'] for row in artifact['rows']
    if row['cell_id'].startswith('cell.write.update_unwind_')})
  assert present_unwind==['cell.write.update_unwind_embedded','cell.write.update_unwind_http']
  try: ar.assemble([{'rows':ready_rows()}],supplemental,matrix,doc,None)
  except ar.AssemblyError: pass
  else: raise AssertionError('unpaired R15 accepted')
  stale=copy.deepcopy(doc)
  for row in stale['rows']: row['provenance']['common']['run_id']='r15-ffffffffffffffffffffffffffffffff'
  stale_handoff=r15_accept.evaluate(stale)
  try: ar.assemble([{'rows':ordinary}],supplemental,matrix,stale,stale_handoff)
  except ar.AssemblyError: pass
  else: raise AssertionError('different-run R15 handoff accepted')
  bad_caps=copy.deepcopy(doc)
  next(row for row in bad_caps['rows'] if row['cell_id']=='cell.write.update_unwind_http')[
    'provenance'].pop('unwind_caps')
  bad_caps_handoff=r15_accept.evaluate(bad_caps)
  try: ar.assemble([{'rows':ordinary}],supplemental,matrix,bad_caps,bad_caps_handoff)
  except ar.AssemblyError: pass
  else: raise AssertionError('invalid discarded R15 bulk caps accepted')
  extra_binary=copy.deepcopy(doc)
  for row in extra_binary['rows']:
    row['provenance']['common']['grax_artifact']['binaries']['extra_sha256']='f'*64
  extra_handoff=r15_accept.evaluate(extra_binary)
  try: ar.assemble([{'rows':ordinary}],supplemental,matrix,extra_binary,extra_handoff)
  except ar.AssemblyError: pass
  else: raise AssertionError('non-exact R15 binary identity accepted')
  wrong_namespace=copy.deepcopy(doc)
  for row in wrong_namespace['rows']:
    row['provenance']['common']['run_id']='rep-0123456789abcdef0123456789abcdef'
  wrong_handoff=r15_accept.evaluate(wrong_namespace)
  try: ar.assemble([{'rows':ordinary}],supplemental,matrix,wrong_namespace,wrong_handoff)
  except ar.AssemblyError: pass
  else: raise AssertionError('non-R15 run namespace accepted')
  for binary in ('grax_write_sha256','grax_serve_sha256'):
    changed=copy.deepcopy(doc)
    for row in changed['rows']:
      row['provenance']['common']['grax_artifact']['binaries'][binary]='f'*64
    changed_handoff=r15_accept.evaluate(changed)
    try: ar.assemble([{'rows':ordinary}],supplemental,matrix,changed,changed_handoff)
    except ar.AssemblyError: pass
    else: raise AssertionError('changed accepted R15 binary was substituted')
  for mutation in ('missing_read','extra_report_binary'):
    changed_rows=copy.deepcopy(ordinary)
    for row in changed_rows:
      if row['tuple']['engine']!='grax': continue
      binaries=row['provenance']['common']['grax_artifact']['binaries']
      if mutation=='missing_read': binaries.pop('grax_read_sha256')
      else: binaries['extra_sha256']='f'*64
    try: ar.assemble([{'rows':changed_rows}],supplemental,matrix,doc,r15_accept.evaluate(doc))
    except ar.AssemblyError: pass
    else: raise AssertionError(mutation+' report identity accepted')
  handoff['performance_gate']['ratios'][0]['ratio']=99
  # Pre-existing bug, predating this pass: this call passed unfiltered ready_rows() instead of
  # ordinary, so the ordinary-channel gate (Pass 3's own R15_GATED_CELLS check) rejected it before
  # _accepted_r15_rows ever saw the tampered ratio -- the test passed, but for the wrong reason,
  # never actually exercising the stale-handoff check it claims to prove. Fixed to use ordinary,
  # like every other error-injection case in this mode.
  try: ar.assemble([{'rows':ordinary}],supplemental,matrix,doc,handoff)
  except ar.AssemblyError: pass
  else: raise AssertionError('stale R15 handoff accepted')
elif mode=='r16':
  with tempfile.TemporaryDirectory() as directory:
    cells_path,parity_path,isolation_path,handoff,row_count=write_r16_evidence(directory)
    complete=ready_rows()
    # This mode supplies no R15 pair, so R15's own gated rows must also be excluded from the
    # ordinary channel (they would otherwise trip the R15 half of the same gate); the resulting
    # artifact is deliberately missing R15's rows -- full publication completeness needing both
    # evidence pairs together is proven in 'final' mode below.
    ordinary=[row for row in complete if row['cell_id'] not in ar.GATED_CELLS]
    before=len(ordinary)+row_count
    artifact=ar.assemble([{'rows':ordinary}],supplemental,matrix,
      r16_validated_cells_path=cells_path,r16_parity_path=parity_path,
      r16_isolation_path=isolation_path,r16_handoff=handoff)
    assert len(artifact['rows'])==before
    present_r16=sorted({row['cell_id'] for row in artifact['rows']
      if row['cell_id'] in ar.R16_GATED_CELLS})
    assert present_r16==sorted(ar.R16_GATED_CELLS)
    bolt_row=next(row for row in artifact['rows']
      if row['cell_id']=='cell.write.r16_neo4j_bolt')
    assert set(bolt_row['provenance'])=={'common','resource_envelope','sample_ops'}
    grax_row=next(row for row in artifact['rows']
      if row['cell_id']=='cell.write.r16_grax_embedded')
    # relationship_create is one of rs.UNWIND_LEGS's three legs, so the report schema wants
    # unwind_caps present here, unlike the two dropped row-level dependency fields.
    assert set(grax_row['provenance'])=={'common','resource_envelope','write_caps',
      'unwind_caps','sample_ops'}
    # The bypass Pass 3 closed for R15 must hold identically for R16: the ordinary producer
    # channel can never carry these three cells' rows, evidence or not. Exclude R15's own gated
    # cells here so this rejection is unambiguously caused by the R16 half of the gate, not masked
    # by R15's.
    r16_only=[row for row in ready_rows() if row['cell_id'] not in ar.R15_GATED_CELLS]
    try: ar.assemble([{'rows':r16_only}],supplemental,matrix)
    except ar.AssemblyError: pass
    else: raise AssertionError('R16 rows were admitted without accepted evidence')
    tampered=copy.deepcopy(handoff); tampered['numeric_rows'][0]['value']=999.0
    try:
      ar.assemble([{'rows':ordinary}],supplemental,matrix,
        r16_validated_cells_path=cells_path,r16_parity_path=parity_path,
        r16_isolation_path=isolation_path,r16_handoff=tampered)
    except ar.AssemblyError: pass
    else: raise AssertionError('tampered R16 handoff accepted')
    try:
      ar.assemble([{'rows':ordinary}],supplemental,matrix,
        r16_validated_cells_path=cells_path,r16_parity_path=parity_path,
        r16_isolation_path=isolation_path,r16_handoff=None)
    except ar.AssemblyError: pass
    else: raise AssertionError('unpaired R16 evidence accepted')
elif mode=='final':
  # sub-slice 4h, Story 8's own acceptance proof: the final union, with *both* R15 and R16
  # accepted evidence supplied together (as bench/run-all.sh's real final assembly call now
  # does), is genuinely complete and publishable -- every previously-ready family, both R15 bulk
  # cells, and all three R16 cells, with only the two Slice-5 adjacency cells left unclaimed.
  doc,handoff15=r15()
  with tempfile.TemporaryDirectory() as directory:
    cells_path,parity_path,isolation_path,handoff16,_=write_r16_evidence(directory)
    ordinary=[row for row in ready_rows() if row['cell_id'] not in ar.GATED_CELLS]
    artifact=ar.assemble([{'rows':ordinary}],supplemental,matrix,doc,handoff15,
      r16_validated_cells_path=cells_path,r16_parity_path=parity_path,
      r16_isolation_path=isolation_path,r16_handoff=handoff16)
    canonical=ra.validate_publication(artifact)
    state_by_cell={entry['cell_id']:entry['state'] for entry in canonical['producer_readiness']}
    for cell_id in ar.R16_GATED_CELLS:
      assert state_by_cell[cell_id]=='ready'
    for cell_id in ('cell.write.adjacency_small_batch_grax_embedded',
                    'cell.write.adjacency_large_batch_grax_embedded'):
      assert state_by_cell[cell_id]=='not-ready'
elif mode=='cli':
  # 'final' mode above calls ar.assemble() as a Python function directly; it cannot catch a bug
  # in main()'s own argparse wiring (a flag read into the wrong assemble() parameter, or one
  # forgotten entirely) or in bench/run-all.sh's own command line. This mode instead runs the
  # real CLI as a subprocess, exactly as run-all.sh's own final assembly step does, with every
  # one of its --r15-*/--r16-* flags present.
  doc,handoff15=r15()
  with tempfile.TemporaryDirectory() as directory:
    # R16's own evidence files (parity.json among them) and the report's --results-dir supplemental
    # files (also parity.json, a different document entirely) must not share one directory, or one
    # parity.json silently overwrites the other.
    r16_dir=pathlib.Path(directory,'r16'); r16_dir.mkdir()
    results_dir=pathlib.Path(directory,'results'); results_dir.mkdir()
    cells_path,parity_path,isolation_path,handoff16,_=write_r16_evidence(str(r16_dir))
    ordinary=[row for row in ready_rows() if row['cell_id'] not in ar.GATED_CELLS]
    producer_path=pathlib.Path(directory,'producer.json')
    producer_path.write_text(json.dumps({'rows':ordinary}))
    r15_validated_path=pathlib.Path(directory,'r15_validated.json')
    r15_validated_path.write_text(json.dumps(doc))
    r15_handoff_path=pathlib.Path(directory,'r15_handoff.json')
    r15_handoff_path.write_text(json.dumps(handoff15))
    r16_handoff_path=pathlib.Path(directory,'r16_handoff.json')
    r16_handoff_path.write_text(json.dumps(handoff16))
    health={'format_version':2,'capabilities':{'format_version':2,'entries':[
      {'id':entry['id'],'metadata':{'reserved':dict((pair['key'],pair['value']) for pair in entry['metadata'])}}
      for entry in matrix]}}
    health_path=pathlib.Path(directory,'health.json'); health_path.write_text(json.dumps(health))
    (results_dir/'parity.json').write_text(json.dumps({'checks':7,'failures':[]}))
    out_path=pathlib.Path(directory,'artifact.json')
    script=pathlib.Path(sys.argv[1],'bench','py','assemble_report_artifact.py')
    result=subprocess.run([sys.executable,str(script),'assemble',
      '--producer',str(producer_path),'--results-dir',str(results_dir),'--health',str(health_path),
      '--r15-validated',str(r15_validated_path),'--r15-handoff',str(r15_handoff_path),
      '--r16-validated-cells',str(cells_path),'--r16-parity',str(parity_path),
      '--r16-isolation',str(isolation_path),'--r16-handoff',str(r16_handoff_path),
      '--out',str(out_path)],capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    canonical=ra.validate_publication(json.loads(out_path.read_text()))
    cell_ids={row['cell_id'] for row in canonical['rows']}
    for cell_id in ar.R16_GATED_CELLS|ar.R15_GATED_CELLS:
      assert cell_id in cell_ids
elif mode=='adjacency':
  # This mode's own subject is adjacency-candidate handling, not R15/R16 evidence gating; exclude
  # every gated cell so the ordinary-producer-channel assemble() calls below succeed on their own
  # terms, exactly as 'r15' mode's own 'ordinary' filter already does.
  rows=[row for row in ready_rows() if row['cell_id'] not in ar.GATED_CELLS]
  assert ar.assemble([{'rows':rows}],supplemental,matrix)['adjacency_candidates']==[]
  cell_ids=('cell.write.adjacency_small_batch_grax_embedded',
            'cell.write.adjacency_large_batch_grax_embedded')
  early=[adjacency_candidate('baseline',cell) for cell in cell_ids]
  try: ar.assemble([{'rows':rows}],supplemental,matrix,adjacency_candidates=early)
  except ra.ArtifactError: pass
  else: raise AssertionError('not-ready adjacency evidence accepted')
  keys=[(cell,None) for cell in cell_ids]
  originals={key:rs.FAMILIES[key] for key in keys}
  try:
    for key in keys: rs.FAMILIES[key]=rs.FAMILIES[key]._replace(producer_readiness='ready')
    baseline=[adjacency_candidate('baseline',cell) for cell in cell_ids]
    prototype=[adjacency_candidate('prototype',cell) for cell in cell_ids]
    assert len(ar.assemble([{'rows':rows}],supplemental,matrix,
      adjacency_candidates=baseline)['adjacency_candidates'])==2
    assert len(ar.assemble([{'rows':rows}],supplemental,matrix,
      adjacency_candidates=baseline+prototype)['adjacency_candidates'])==4
    invalid_sets=(baseline[:1],baseline+prototype[:1],prototype,baseline+[copy.deepcopy(baseline[0])])
    for candidates in invalid_sets:
      try: ar.assemble([{'rows':rows}],supplemental,matrix,adjacency_candidates=candidates)
      except ra.ArtifactError: pass
      else: raise AssertionError('incomplete or duplicate adjacency bundle accepted')
    spliced=copy.deepcopy(baseline); spliced[1]['provenance']['common']['hostname']='other-host'
    for repetition in spliced[1]['repetitions']:
      repetition['provenance']['common']['hostname']='other-host'
    try: ar.assemble([{'rows':rows}],supplemental,matrix,adjacency_candidates=spliced)
    except ra.ArtifactError: pass
    else: raise AssertionError('spliced adjacency provenance accepted')
    with tempfile.TemporaryDirectory() as directory:
      paths=[]
      for index,candidate in enumerate(baseline):
        path=pathlib.Path(directory,str(index)+'.json'); path.write_text(json.dumps(candidate)); paths.append(path)
      assert ar._adjacency_candidates(paths)==baseline
      nonobject=pathlib.Path(directory,'nonobject.json'); nonobject.write_text('[]')
      malformed=pathlib.Path(directory,'malformed.json'); malformed.write_text('{')
      partial=pathlib.Path(directory,'partial.json'); partial.write_text('{}')
      for path in (nonobject,malformed,partial):
        try: ar._adjacency_candidates([path])
        except ar.AssemblyError: pass
        else: raise AssertionError('malformed candidate document accepted')
    original_read=ar.read_json; calls=[]
    def bounded_failure(path): calls.append(path); raise ra.ArtifactError('input exceeds bound')
    ar.read_json=bounded_failure
    try:
      try: ar._adjacency_candidates([pathlib.Path('oversized')])
      except ar.AssemblyError: pass
      else: raise AssertionError('oversized candidate accepted')
      assert len(calls)==1
      calls.clear()
      try: ar._adjacency_candidates([pathlib.Path(str(i)) for i in range(5)])
      except ar.AssemblyError: pass
      else: raise AssertionError('five candidate paths accepted')
      assert calls==[]
    finally: ar.read_json=original_read
  finally:
    for key,value in originals.items(): rs.FAMILIES[key]=value
elif mode=='projection':
  health={'format_version':2,'capabilities':{'format_version':2,'entries':[
    {'id':entry['id'],'metadata':{'reserved':dict((pair['key'],pair['value']) for pair in entry['metadata'])}}
    for entry in matrix]}}
  assert ar.capability_projection(health)==matrix
  health['capabilities']['entries'].pop()
  try: ar.capability_projection(health)
  except ar.AssemblyError: pass
  else: raise AssertionError('partial matrix accepted')
elif mode=='supplemental':
  with tempfile.TemporaryDirectory() as directory:
    pathlib.Path(directory,'parity.json').write_text(json.dumps({'checks':7,'failures':[]}))
    facts=ar.supplemental_facts(pathlib.Path(directory))
    assert len(facts)==len(ra.SUPPLEMENTAL_FACTS)
    assert [x['fact_id'] for x in facts]==sorted(ra.SUPPLEMENTAL_FACTS)
    assert next(x for x in facts if x['fact_id']=='parity.checks')['value']==7
    assert all(set(x)=={'fact_id','value'} for x in facts)
    # Phase R Slice 8j-C2: each aliased L2 field resolves under its canonical name, its legacy name,
    # or both when identical, and a conflicting or absent pair fails closed.
    l2=pathlib.Path(directory,'L2_grax_full.json')
    canonical={field:index+1 for index,(filename,field) in enumerate(sorted(set(ar.SUPPLEMENTAL_SOURCES.values()))) if filename=='L2_grax_full.json'}
    def by_field(document):
      l2.write_text(json.dumps(document))
      return {ar.SUPPLEMENTAL_SOURCES[x['fact_id']][1]:x['value'] for x in ar.supplemental_facts(pathlib.Path(directory)) if ar.SUPPLEMENTAL_SOURCES.get(x['fact_id'],('',''))[0]=='L2_grax_full.json'}
    def refused(document):
      l2.write_text(json.dumps(document))
      try: ar.supplemental_facts(pathlib.Path(directory))
      except ar.AssemblyError: return
      raise AssertionError('invalid L2 aliases accepted: '+json.dumps(document,sort_keys=True))
    assert by_field(canonical)==canonical
    for field,legacy in ar.L2_FIELD_ALIASES.items():
      legacy_only={**canonical,legacy:canonical[field]}; del legacy_only[field]
      assert by_field(legacy_only)==canonical
      assert by_field({**canonical,legacy:canonical[field]})==canonical
      refused({**canonical,legacy:canonical[field]+1})
      refused({**canonical,legacy:float(canonical[field])})
      absent=dict(canonical); del absent[field]; refused(absent)
elif mode=='prepare':
  import types
  container={'HostConfig':{'Memory':12884901888,'MemorySwap':12884901888,'NanoCpus':16000000000},
             'Image':'sha256:'+'d'*64}
  image={'Id':'sha256:'+'d'*64,'RepoDigests':['neo4j@sha256:'+'c'*64]}
  ar._docker_json=lambda args: [image] if args[:2]==['image','inspect'] else [container]
  class Record:
    def data(self): return {'name':'server.memory.heap.max_size','value':'3G','startupValue':'3G','isExplicitlySet':True}
  class Result:
    def __iter__(self): return iter([Record()])
  seen=[]
  class FakeQuery:
    def __init__(self,text,timeout): self.text,self.timeout=text,timeout
  class Session:
    def __enter__(self): return self
    def __exit__(self,*_): pass
    def run(self,query):
      assert query.timeout==30.0
      assert query.text=='SHOW SETTINGS YIELD name, value, startupValue, isExplicitlySet RETURN name, value, startupValue, isExplicitlySet ORDER BY name'
      seen.append(query); return Result()
  class Driver:
    def __enter__(self): return self
    def __exit__(self,*_): pass
    def session(self,**_): return Session()
  sys.modules['neo4j']=types.SimpleNamespace(Query=FakeQuery,GraphDatabase=types.SimpleNamespace(
    driver=lambda *_args,**kwargs: (kwargs['connection_timeout']==30 and
      kwargs['connection_acquisition_timeout']==30 and Driver())))
  with tempfile.TemporaryDirectory() as directory:
    read=pathlib.Path(directory,'grax-read'); read.write_bytes(b'read binary')
    report_common=ar.prepare_grax(r15_common,read)
    read.write_bytes(b'')
    try: ar.prepare_grax(r15_common,read)
    except ar.AssemblyError: pass
    else: raise AssertionError('empty Grax read artifact accepted')
  assert report_common['grax_artifact']['binaries']['grax_read_sha256']
  common,resource=ar.prepare_neo4j(report_common,'fixture')
  assert len(seen)==1
  ra.validate_common_identity(common,'neo4j')
  assert resource==neo_os and 'grax_artifact' not in common
else: raise AssertionError(mode)
"#;

fn python(mode: &str) -> std::process::Output {
    Command::new("python3")
        .args(["-c", DRIVER, root().to_str().unwrap(), mode])
        .output()
        .unwrap()
}

#[test]
fn complete_union_and_qualified_r15_reconciliation_are_fail_closed() {
    for mode in ["complete", "r15", "r16", "final", "cli", "adjacency"] {
        let output = python(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn live_matrix_and_closed_supplemental_projection_are_bounded() {
    for mode in ["projection", "supplemental", "prepare"] {
        let output = python(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn run_all_wires_every_ready_family_before_summary_without_bolt_bulk() {
    let source = std::fs::read_to_string(root().join("bench/run-all.sh")).unwrap();
    assert!(source.contains("NODES=${NODES:-10000000}"));
    assert!(source.contains("EPN=${EPN:-4}"));
    assert!(source.contains("assemble_report_artifact.py\" assemble"));
    let assemble_call = source
        .find("assemble_report_artifact.py\" assemble")
        .unwrap();
    let summarize_call = source.find("summarize.py").unwrap();
    assert!(assemble_call < summarize_call);
    // sub-slice 4h, Story 8: the real R16 evidence this same script already produces must reach
    // the final assemble call, exactly like R15's own --r15-validated/--r15-handoff pair already
    // does -- a real assertion against run-all.sh's own text, not just against a test-built
    // command line, since only this file's own content proves the shipped script is wired.
    for flag in [
        "--r16-validated-cells \"$RES/R16_validated_cells.json\"",
        "--r16-parity \"$R16_PARITY\"",
        "--r16-isolation \"$R16_LEDGER\"",
        "--r16-handoff \"$R16_HANDOFF\"",
    ] {
        assert!(source.contains(flag), "missing: {flag}");
        let position = source.find(flag).unwrap();
        assert!(assemble_call < position && position < summarize_call);
    }
    assert!(source.contains("--cache-state cold"));
    assert!(source.contains("--cache-state warm"));
    assert_eq!(source.matches("drop_caches\n").count(), 2);
    assert!(source.contains("docker restart graxbench-neo4j"));
    let cold_restart = source.find("docker restart graxbench-neo4j").unwrap();
    let cold_wait = cold_restart + source[cold_restart..].find("neo4j_wait\n").unwrap();
    let cold_capture = cold_wait
        + source[cold_wait..]
            .find("neo4j_capture_report_identity\n")
            .unwrap();
    let cold_producer = cold_capture + source[cold_capture..].find("run_bolt.py").unwrap();
    assert!(cold_restart < cold_wait && cold_wait < cold_capture && cold_capture < cold_producer);
    assert!(
        source.find("docker pull neo4j:5.26-community").unwrap()
            < source.find("step \"L1 nodes").unwrap()
    );
    let literal_start = source.find("--dialect neo4j_literal").unwrap();
    let literal_end = literal_start + source[literal_start..].find("--out").unwrap();
    assert!(source[literal_start..literal_end].contains(
        "--workloads point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan"
    ));
    assert!(source.contains("--provenance \"$NEO4J_COMMON\" --resource-facts \"$NEO4J_RESOURCE\""));
    assert!(!source.contains("--legs update_unwind --out \"$RES/neo4j"));
    assert!(source.contains("--legs autocommit,unwind --out \"$RES/grax_write_http.json\""));
    assert!(source.contains("--read-artifact \"$BIN/grax-read\""));
    let neo_write_step = source.find("step \"W non-update writes: Neo4j\"").unwrap();
    let neo_write_up = neo_write_step
        + source[neo_write_step..]
            .find("neo4j_up > /dev/null")
            .unwrap();
    let neo_write_capture = neo_write_up
        + source[neo_write_up..]
            .find("neo4j_capture_report_identity\n")
            .unwrap();
    let neo_write_producer = neo_write_capture
        + source[neo_write_capture..]
            .find("run_writes.py\" --engine bolt")
            .unwrap();
    assert!(
        neo_write_step < neo_write_up
            && neo_write_up < neo_write_capture
            && neo_write_capture < neo_write_producer
    );
    let neo_up = std::fs::read_to_string(root().join("bench/neo4j/neo4j-up.sh")).unwrap();
    assert!(
        neo_up.find("docker run -d").unwrap() < neo_up.find("cypher-shell").unwrap()
            && neo_up.find("cypher-shell").unwrap() < neo_up.find("exit 0").unwrap()
    );
    let final_reload = source.find("R15_bolt_baseline_reload.json").unwrap();
    let final_capture = final_reload
        + source[final_reload..]
            .find("neo4j_capture_report_identity\n")
            .unwrap();
    let final_update = final_capture
        + source[final_capture..]
            .find("run_writes.py\" --engine bolt")
            .unwrap();
    assert!(final_reload < final_capture && final_capture < final_update);
    assert!(!source.contains("container_id"));
    assert!(source.contains("rm -f \"$REPORT_ARTIFACT\""));
}
