"""Observed veto modes already emitted by the frozen source; no invented RPCs."""
import copy
import importlib.util
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('_cost_role_extension',HERE/'execute.py')
extension=importlib.util.module_from_spec(spec)
spec.loader.exec_module(extension)
run=extension.run
import acquire_timeout_diag_verify_v4 as observed
original=observed.validate_semantic
VETO=('mixed_veto','shortlist_veto')


def validate_semantic(value):
    rank=(value or {}).get('rerank') or {}
    mode=rank.get('mode')
    if mode not in VETO:
        return original(value)
    normalized=copy.deepcopy(value)
    normalized['rerank']['mode']=''
    clean,issues=original(normalized)
    if clean is not None:
        clean['rerank']['mode']=mode
    if any(rank.get(k) is not None for k in (*observed.DURATION_FIELDS,*observed.RPC_FIELDS)):
        issues.append('veto_must_not_invent_any_timing_or_RPC')
    if rank.get('status')!='' or rank.get('gate')!='' or value.get('rerank_pool') is not None:
        issues.append('veto_must_have_no_status_gate_or_pool')
    return clean,issues


observed.validate_semantic=validate_semantic


def binding(root):
    value={'at_utc':run.utc(),'files':{str(p):run.sha(p) for p in (Path(__file__),HERE/'execute.py')},
           'parent_freeze_sha256':run.sha(run.PLAN),
           'actual_emitter':'internal/cache/semantic.go:semanticRejectionVetoMode',
           'existing_test':'internal/cache/semantic_runtime_regression_test.go',
           'allowed_modes':VETO,'nulls_preserved':True,'original_invalid_postgate_preserved':True,
           'Gateway_and_native_metrics_unchanged':True}
    run.save(root/'veto-enum-verifier-binding.json',value)
    return value


def recover():
    root=run.CAMPAIGN/'a09';batch=root/'batches/c064-gateway'
    binding(root)
    from matrix_timed_verify_v5 import verify
    result=verify(batch,run.CAMPAIGN/'data/labels.jsonl',cap=6000,concurrency=64,arm='l3',protocol=root/'protocol.json')
    run.save(batch/'matrix-integrity-verification-recovered-v5.json',result)
    if not result['passed']:
        raise RuntimeError(repr(result.get('issues')))
    closure=run.c.parent_gate.native_parent_closure(batch)
    run.save(batch/'native-observer-parent-closure.json',closure)
    from record_end_observation_gate_v2 import verify as marker_verify
    marker=marker_verify(batch/'artifacts/native-record-end-v1',result['expected_UUID_start'],expected_count=result['issued_count'])
    run.save(batch/'record-end-observation-verification.json',marker)
    run.c.parent_gate.bind_parent_closure_to_gate(closure,marker)
    assert marker['passed']
    run.save(batch/'native-processor-ownership-verification.json',run.c.processor_links(batch,result,marker))
    physical=extension.original_cost_verify(batch,result,'gateway')
    run.save(batch/'backend-cost-verification.json',physical)
    if not physical.get('passed') or not physical.get('count_complete'):
        raise RuntimeError(repr(physical.get('issues')))
    run.archive_own_closed(root,root/'c064/nt')
    size=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
    if size>28*run.MIB:
        raise RuntimeError('Closed storage ceiling exceeded')
    state={'state':'complete','kind':'F','index':9,'issued':result['issued_count'],'closed_bytes':size,
           'recovery':'Same raw data; source-proven veto-mode contract extension; original rejection retained',
           'new_loads':0,'new_charge_seconds':0,'finished':run.utc()}
    run.save(root/'result-recovered-v5.json',state)
    print(json.dumps(state))


def selftest():
    gate=run.read(run.BASE/'ov05/a09/batches/c064-gateway/matrix-integrity-verification.json')
    sample=None
    # The original rejected gate may normalize an unknown enum to empty; use raw.
    import gzip
    for line in gzip.open(run.BASE/'ov05/a09/batches/c064-gateway/native/gateway.stdout.log.gz','rt',encoding='utf-8'):
        try:d=json.loads(line)
        except json.JSONDecodeError:continue
        value=d.get('semantic_observation') or {}
        if (value.get('rerank') or {}).get('mode')=='shortlist_veto':sample=value;break
    assert sample is not None and not validate_semantic(sample)[1]
    bad=copy.deepcopy(sample);bad['rerank']['work_ns']=0;assert validate_semantic(bad)[1]
    bad=copy.deepcopy(sample);bad['rerank']['rpc_started']=False;bad['rerank']['rpc_done']=False;assert validate_semantic(bad)[1]
    bad=copy.deepcopy(sample);bad['rerank']['mode']='unrecognized';assert validate_semantic(bad)[1]
    assert original(sample)[1]
    print(json.dumps({'passed':True,'cases':5,'scope':'contract enum only; no pressure'}))


if __name__=='__main__':
    if sys.argv[1]=='selftest':selftest()
    elif sys.argv[1]=='recover':recover()
    else:
        index=int(sys.argv[1]);assert index in (10,11,12)
        binding(run.CAMPAIGN/f'a{index:02d}')
        run.execute_one(index)
