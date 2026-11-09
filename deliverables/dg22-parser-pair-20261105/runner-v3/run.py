"""Infrastructure3: same O/P experiment, complete inventory priority only."""
from pathlib import Path
import hashlib
import os

_RETAINED_META2=Path(__file__).resolve().parent.parent/'runner-v2/run.py'
if hashlib.sha256(_RETAINED_META2.read_bytes()).hexdigest()!='83855a1b417a5134f672cb72c88e4f7d143cf638202df2ee3e351cbb55a5b7e0':
    raise RuntimeError('Preserved metadata2 controller changed')


def complete_inventory_roots():
    value=run.read(HERE/'inventory-roots.json')
    roots=[Path(path).resolve(strict=True) for path in value['roots']]
    original=run.frozen_roots(BASE/'constraints-audit.json')
    dg22=Path(run.read(TASK/'prepare/build-inputs-v2.json')['source']['source_root']).resolve(strict=True)
    b25=Path(value['B25_source_root']).resolve(strict=True)
    if (len(roots)!=13 or len(set(roots))!=13 or not set(original).issubset(roots) or dg22 not in roots or b25 not in roots or
        any(left!=right and left in right.parents for left in roots for right in roots)):
        raise RuntimeError('Complete13-root inventory including B25/DG22 source is required')
    return roots


def infra3_frozen_files():
    return [HERE/'inventory-roots.json',TASK/'prepare/priority-inventory.py',
            TASK/'prepare/test-priority-inventory.py',TASK/'prepare/priority-inventory-validation-v2.json',
            TASK/'audit/verify-native-pair-infra3.py']


def input_materialization():
    records={}
    for name in ('requests.jsonl','labels.jsonl','workload-audit.json'):
        original=BASE/'dg30v2/data'/name;new=CAMPAIGN/'data'/name
        left,right=original.stat(),new.stat()
        if ((left.st_dev,left.st_ino)!=(right.st_dev,right.st_ino) or right.st_nlink<2 or
            run.sha(original)!=run.sha(new)):
            raise RuntimeError('New immutable input path must be a byte-identical physical hardlink')
        records[name]={'source':str(original),'new_path':str(new),'sha256':run.sha(new),
                       'physical_id':[right.st_dev,right.st_ino],'links':right.st_nlink}
    return {'method':'hardlinks','immutable':True,'same_frozen_bytes':True,'files':records}


def priority_local_runner(root,concurrency=30):
    module=_local_runner_before_priority(root,concurrency)
    if module.LiveInventory.__name__=='NoCacheInventory':raise RuntimeError('Full cache inventory was not restored')
    priority=load('_infra3_complete_inventory_priority_only',TASK/'prepare/priority-inventory.py')
    module.LiveInventory=priority.bind_live_inventory(module.LiveInventory)
    return module


_RAW=_RETAINED_META2.read_text('utf-8')
for _before,_after in (
    ("_SOURCE=_PIN.read_text('utf-8')", "_SOURCE=_PIN.read_text('utf-8')\n"
     "_SOURCE=_SOURCE.replace('core.graph=run.graph=graph','core.graph=run.graph=graph\\n_local_runner_before_priority=run.c.local_runner\\nrun.c.local_runner=priority_local_runner')\n"
     "_SOURCE=_SOURCE.replace(\"'files':files,'parser_gateway_binaries':records\",\"'files':files,'frozen_inventory_roots':[str(p) for p in complete_inventory_roots()],'input_materialization':input_materialization(),'parser_gateway_binaries':records\")\n"
     "_SOURCE=_SOURCE.replace(\"core.shutil.copytree(BASE/'dg30v2/data',CAMPAIGN/'data')\",\"core.shutil.copytree(BASE/'dg30v2/data',CAMPAIGN/'data',copy_function=os.link)\")"),
    ("native_C30_DG22_full_cache_retained_parser_OPPO_v1_metadata2", "native_C30_DG22_full_cache_retained_parser_OPPO_v1_infra3"),
    ("CAMPAIGN=BASE/'dp30v2'", "CAMPAIGN=BASE/'dp30v3'"),
    ("    inventory_roots=run.frozen_roots(BASE/'constraints-audit.json')\n    source_root=Path(run.read(TASK/'prepare/build-inputs-v2.json')['source']['source_root']).resolve()\n    if source_root not in [Path(path).resolve() for path in inventory_roots]:inventory_roots.append(source_root)",
     "    inventory_roots=complete_inventory_roots()\n    source_root=Path(run.read(TASK/'prepare/build-inputs-v2.json')['source']['source_root']).resolve()"),
    ("plan['interim_report_stop_bytes']!=28*run.MIB:", "plan['interim_report_stop_bytes']!=28*run.MIB or plan['independent_verifier_reserve_bytes']!=8*run.MIB:"),
    ("+plan['interim_report_reserve_bytes']", "+plan['interim_report_reserve_bytes']+plan['independent_verifier_reserve_bytes']"),
    ("'interim_report_stop_bytes':28*1024**2,", "'interim_report_stop_bytes':28*1024**2,'independent_verifier_reserve_bytes':8*1024**2,"),
    ("'initial_four_arm_forecast_bytes':570*1024**2", "'initial_four_arm_forecast_bytes':578*1024**2"),
    ("paths += [_PIN,PARENT_RUNNER/'run.py'", "paths += [_RETAINED_META2,*infra3_frozen_files(),_PIN,PARENT_RUNNER/'run.py'"),
):
    if _RAW.count(_before)!=1:raise RuntimeError('Exact infrastructure-only adapter anchor drift: '+_before)
    _RAW=_RAW.replace(_before,_after)
if _RAW.count('controller-validation-v5.json')!=2:raise RuntimeError('Controller validation anchor drift')
_RAW=_RAW.replace('controller-validation-v5.json','controller-validation-v7.json')
exec(compile(_RAW,str(_RETAINED_META2)+'::infra3-priority-complete-inventory','exec'),globals())
