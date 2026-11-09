"""One B24/B25 mechanism, native C64/w8/RP4/60s AB/BA, original resource gates."""
import copy
import gzip
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
sys.path.insert(0,str(BASE))
SOURCE=Path('C:/Users/33719/.codex/worktrees/routecache-queue-b25/routecache-main-integration-20261102-5c07abf')
spec=importlib.util.spec_from_file_location('_queue_inherited_engine',BASE/'overhead-c64-20261105/enum-extension.py')
parent=importlib.util.module_from_spec(spec);spec.loader.exec_module(parent)
run=parent.run
old_graph=run.graph
run.HERE=HERE;run.CAMPAIGN=BASE/'q25';run.PLAN=HERE/'plan.json'
run.ORDER=('B24','B25','B25','B24');run.SCOPE='queue_C64_actual_metadata_target_proof_v25'

# The only extra observation belongs to an actual newly introduced RPC. The
# original native fields/clocks/exporters and B24 scalar observations are kept.
import acquire_timeout_diag_verify_v4 as observed
prior_validate=observed.validate_semantic


def validate_semantic(value):
    if not isinstance(value,dict) or 'metadata' not in value:
        return prior_validate(value)
    base=copy.deepcopy(value);meta=base.pop('metadata')
    clean,issues=prior_validate(base)
    check=copy.deepcopy(base);check['vector']=meta
    checked,extra=prior_validate(check)
    issues += ['metadata'+p[len('vector'):] for p in extra if p.startswith('vector')]
    if not isinstance(meta,dict) or meta.get('mode')!='direct':issues.append('metadata:actual_direct_read_required')
    if clean is not None:clean['metadata']=checked['vector'] if checked else None
    return clean,issues


observed.validate_semantic=validate_semantic
prior_facts=observed.semantic_has_facts
def has_facts(value):
    meta=(value or {}).get('metadata') or {}
    return prior_facts(value) or any(meta.get(k) is not None for k in ('caller_ns','gate_wait_ns','work_ns'))
observed.semantic_has_facts=has_facts


def graph(kind):
    g=old_graph('F')
    verify=g.acquire.verify_identity
    def identity(*args,**kwargs):
        result=verify(*args,**kwargs)
        if kind=='B25':g.native.ASSETS['gateway']=(HERE/'gateway-b25.exe',run.sha(HERE/'gateway-b25.exe'))
        return result
    g.acquire.verify_identity=identity
    identity(run.engine.ROOT,run.engine.SEAL)
    return g
run.graph=graph

original_inventory=run.inventory
def inventory(roots):return original_inventory([*roots,SOURCE])
run.inventory=inventory
original_local_runner=run.c.local_runner
def local_runner(root,concurrency=64):
    module=original_local_runner(root,concurrency)
    original=module.frozen_roots
    module.frozen_roots=lambda path:[*original(path),SOURCE]
    return module
run.c.local_runner=local_runner


def verify_frozen():
    plan=run.read(run.PLAN)
    for name,digest in plan['files'].items():
        if run.sha(Path(name))!=digest:raise RuntimeError('Frozen queue source/input changed: '+name)
    return plan,graph('B24')
run.verify_frozen=verify_frozen


original_archive=run.archive_own_closed
def archive(root,stackbase):
    value=original_archive(root,stackbase)
    # Lossless closed-only storage, before the 12MiB closed-arm forecast check.
    from archive_replace import LockedFile
    entries=[]
    for filename in ('matrix-integrity-verification.json','backend-cost-verification.json'):
        source=next((root/'batches').glob('*/'+filename));target=source.with_suffix(source.suffix+'.gz')
        with LockedFile(source,delete=True) as locked:
            digest=hashlib.file_digest(locked.stream,'sha256').hexdigest()
            locked.stream.seek(0)
            with target.open('xb') as f,gzip.GzipFile(fileobj=f,mode='wb',compresslevel=6,mtime=0) as z:
                shutil.copyfileobj(locked.stream,z,1024**2)
            with gzip.open(target,'rb') as f:
                assert hashlib.file_digest(f,'sha256').hexdigest()==digest
            entries.append({'source':str(source),'source_sha256':digest,'archive':str(target),'archive_sha256':run.sha(target)})
            run.save(root/'closed-JSON-restore-map.json',{'entries':entries,'byte_exact_roundtrip_verified':True})
            locked.mark_delete()
    return value
run.archive_own_closed=archive


def source_files():
    paths=[p for folder in ('cmd/gateway','internal') for p in (SOURCE/folder).rglob('*.go')]
    paths += [SOURCE/n for n in ('go.mod','go.sum','docs/interfaces/cache.md')]
    return paths


def prepare():
    if run.PLAN.exists() or run.CAMPAIGN.exists():raise FileExistsError('Never overwrite queue experiment')
    old=run.read(run.SOURCE)
    baseline=HERE/'baseline-reproduction.exe'
    assert run.sha(baseline)==old['binary']['sha256']
    # Keep the exact reproduced bytes while deduplicating our new identical copy.
    baseline.unlink();os.link(old['binary']['path'],baseline)
    run.CAMPAIGN.mkdir();(run.CAMPAIGN/'data').mkdir()
    for n in ('requests.jsonl','labels.jsonl','workload-audit.json'):
        shutil.copyfile(BASE/'ov05/data'/n,run.CAMPAIGN/'data'/n)
    oldplan=run.read(BASE/'overhead-c64-20261105/freeze.json')
    files={**oldplan['files'],**{str(p):run.sha(p) for p in source_files()},
           **{str(p):run.sha(p) for p in (Path(__file__),HERE/'gateway-b25.exe',baseline)}}
    plan={**oldplan,'schema':run.SCOPE,'at_utc':run.utc(),'order':run.ORDER,'initial_charge_seconds':44512,
          'arm_charge_seconds':250,'total_precharge_seconds':1000,'protected_seconds':14640,
          'active_prediction_bytes':450*run.MIB,'closed_arm_bound_bytes':12*run.MIB,'report_reserve_bytes':16*run.MIB,
          'extra_source_inventory_root':str(SOURCE),'files':files,'control_binary_sha256':old['binary']['sha256'],
          'candidate_binary_sha256':run.sha(HERE/'gateway-b25.exe'),
          'only_variable':'B25 actual metadata verification of predicted all-target rejection before embedding; B24 immutable',
          'acceptance':{'both_orders_TTFT_mean_P95_P99_must_improve':True,'P99_gain_must_exceed_prior_F_range_ms':13.04,
                        'RPS_and_completion_count_must_not_decrease':True,'zero_client_errors_timeouts_cancels':True,
                        'no_unused_Mock_origin_on_HIT':True,'no_lost_correctness':True,
                        'below_drift':'uncertain; do not retain'},
          'metadata_observation':'Additional actual RPC uses optional scalar metadata with original monotonic helper; overhead included in candidate and disclosed; no native counter/timing/sampling change',
          'original_negative_routes':'No fixed whole-work cap, 25ms predictor, SingleFlight or L3-switch retry',
          'source_baseline_reproduction_sha256':run.sha(baseline)}
    run.save(run.PLAN,plan)
    proto=run.read(BASE/'ov05/a09/protocol.json')
    for i,kind in enumerate(run.ORDER,1):
        root=run.CAMPAIGN/f'a{i:02d}';root.mkdir()
        p=copy.deepcopy(proto);p.update(scope=run.SCOPE,arm_kind=kind,experiment_number=i,
          input_file=str(run.CAMPAIGN/'data/requests.jsonl'),labels_file=str(run.CAMPAIGN/'data/labels.jsonl'),
          plan_sha256=run.sha(run.PLAN),runtime_binary_sha256=plan['candidate_binary_sha256'] if kind=='B25' else plan['control_binary_sha256'])
        p['B24_lineage']=p['candidate']
        p['candidate']={'revision':25 if kind=='B25' else 24,'source_root':str(SOURCE),
                        'source_files':{str(path.relative_to(SOURCE)):run.sha(path) for path in source_files()},
                        'source_commit':old['source_commit'],'runtime_variant':kind,
                        'diagnostic_binary':{'path':str(HERE/'gateway-b25.exe' if kind=='B25' else baseline),
                                             'sha256':p['runtime_binary_sha256']},
                        'source_binding_note':'B24 runtime uses verified original bytes; shared worktree manifest is B25 and parent snapshot/reproduction binds original source'}
        p['script_sha256'][str(Path(__file__))]=run.sha(Path(__file__))
        run.save(root/'protocol.json',p)
    # Config unchanged; validate both exact executables before admitting pressure.
    g=graph('B24');configuration=g.acquire.YAML(typ='safe').load(g.native.ASSETS['business_template'][0].read_text('utf-8'))
    configuration['cache']['l3'].update(execution_core='staged',overlap_upstream=False,acquire_timeout_ms=2)
    config=HERE/'check-config.yaml'
    with config.open('x',encoding='utf-8') as f:g.acquire.YAML().dump(configuration,f)
    for kind,binary in [('B24',baseline),('B25',HERE/'gateway-b25.exe')]:
        completed=subprocess.run([str(binary),'-config',str(config),'-check-config'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW)
        (HERE/f'config-{kind}.log').write_bytes(completed.stdout)
        if completed.returncode:raise RuntimeError(kind+' actual -check-config failed')
    print(json.dumps({'frozen':True,'arms':4,'reserve_seconds':1000,'binary':plan['candidate_binary_sha256']}))


if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    else:
        # Existing full-role cost accounting, corrected known veto enums, applies
        # to both binaries. Always the same staged configuration and topology.
        index=int(sys.argv[1]);assert index in range(1,5)
        run.execute_one(index)
