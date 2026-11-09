"""Infrastructure retry only: disabled cache has no active Qdrant retry roots."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import sys

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
OLD=BASE/'scheduler-c64-20261105'
spec=importlib.util.spec_from_file_location('_scheduler_infra1_frozen',OLD/'run.py')
prior=importlib.util.module_from_spec(spec);spec.loader.exec_module(prior)
run=prior.run
run.HERE=HERE
run.CAMPAIGN=BASE/'sc64i2'
run.PLAN=HERE/'plan.json'
run.SCOPE='native_C64_scheduler_disabled_ABBA_infra2'
original_local=run.c.local_runner


def no_cache_inventory(parent):
    class NoCacheInventory(parent):
        def __init__(self,*args,allowed_retry_roots=(),**kwargs):
            # The common stack creates only an empty inventory placeholder.
            # No Qdrant producer exists, so no Qdrant disappearance is retryable.
            if any(Path(p).name!='qdrant-storage' for p in allowed_retry_roots):
                raise ValueError('Unexpected legacy retry root')
            super().__init__(*args,allowed_retry_roots=(),**kwargs)

        def set_allowed_retry_roots(self,roots):
            if any(Path(p).name!='qdrant-storage' for p in roots):
                raise ValueError('Unexpected legacy retry root')
            return super().set_allowed_retry_roots(())
    return NoCacheInventory


def local_runner(*args,**kwargs):
    module=original_local(*args,**kwargs)
    module.LiveInventory=no_cache_inventory(module.LiveInventory)
    return module


run.c.local_runner=local_runner


def prepare():
    if run.PLAN.exists() or run.CAMPAIGN.exists():raise FileExistsError('Never reuse failed or prepared campaign')
    closure=run.read(BASE/'sc64/a01/c064/nt/role-closed.json')
    assert closure['closed'] and not closure.get('surviving_owned_pids') and not closure.get('error')
    assert run.read(BASE/'sc64/a01/result.json')['state']=='failed'
    prior_plan=run.read(OLD/'plan.json')
    current=prior.graph('B24').bench.charged()
    assert current>=48512
    run.CAMPAIGN.mkdir()
    shutil.copytree(BASE/'sc64/data',run.CAMPAIGN/'data')
    for name in ('requests.jsonl','labels.jsonl','workload-audit.json'):
        assert run.sha(BASE/'sc64/data'/name)==run.sha(run.CAMPAIGN/'data'/name)
    prior.prepare()
    plan=run.read(run.PLAN)
    plan.update(campaign_root=str(run.CAMPAIGN),infra_revision=2,
        parent_plan_sha256=run.sha(OLD/'plan.json'),prior_failed_activation=str(BASE/'sc64/a01'),
        prior_failed_activation_charge_seconds=250,additional_ABBA_charge_seconds=1000,
        infra_only_difference='cache disabled: empty Qdrant retry allowlist; full scans, high-water, errors, all gates unchanged',
        prospective_total_after_additional_ABBA=current+1000)
    for key in ('input_sha256','labels_sha256','runtime','acceptance','normalized_config_sha256'):
        assert plan[key]==prior_plan[key]
    paths=[Path(__file__),HERE/'test-inventory.py',HERE/'inventory-fixtures.json',
        OLD/'plan.json',BASE/'sc64/a01/result.json',BASE/'sc64/a01/c064/nt/role-closed.json',
        BASE/'sc64/a01/batches/c064-gateway/live-inventory-history.jsonl']
    plan['files'].update({str(p):run.sha(p) for p in paths})
    run.save(run.PLAN,plan)
    for i in range(1,5):
        path=run.CAMPAIGN/f'a{i:02d}/protocol.json';value=run.read(path)
        value.update(plan_sha256=run.sha(run.PLAN),infra_revision=2)
        value['script_sha256'][str(Path(__file__))]=run.sha(Path(__file__))
        run.save(path,value)
    run.save(HERE/'source-candidate-reference.json',{'path':str(OLD/'source-candidate.json'),'sha256':run.sha(OLD/'source-candidate.json')})
    run.save(HERE/'preregistration-reference.json',{'path':str(OLD/'preregistration.json'),'sha256':run.sha(OLD/'preregistration.json'),
        'unchanged_acceptance':True,'additional_ABBA_seconds':1000,'retained_failed_activation_seconds':250})
    print(json.dumps({'frozen':True,'campaign':str(run.CAMPAIGN),'initial_charge':current,'new_ABBA':1000,'plan_sha256':run.sha(run.PLAN)}))


if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    elif sys.argv[1]=='verify':
        plan,g=run.verify_frozen();print(json.dumps({'frozen':True,'files':len(plan['files']),'charged':g.bench.charged()}))
    else:
        i=int(sys.argv[1]);assert i in (1,2,3,4)
        run.execute_one(i)
