"""Original C64 native D/O gates and unchanged project target definitions."""
import math
from pathlib import Path
import overlap_oo_verifier_v2 as shared
from admission import TARGETS

VALUE_GATES={k:TARGETS[k] for k in ('ttft_p99_reduction','all_request_tpot_arithmetic_mean_reduction','new_window_p99_reduction')}


def verify(batch,labels_path,*,cap=6000,concurrency=64,arm='l3',protocol=None):
    if type(cap) is not int or cap!=6000 or type(concurrency) is not int or concurrency!=64 or arm not in ('baseline','l3'):raise ValueError('Only original C64/cap6000/w8/RP4 D/O')
    result=shared.inherited_probe.GATE.verify(batch,labels_path,cap=cap,concurrency=concurrency,arm=arm,protocol=protocol)
    result.update(performance_valid=False,formal_pairs_added=0,paired_D_O=True,formal_acceptance=False)
    return result


metrics=shared.metrics


def value_gate(direct,gateway):
    names={'ttft_p99_reduction':'TTFT_P99_ms','all_request_tpot_arithmetic_mean_reduction':'all_TPOT_mean_ms','new_window_p99_reduction':'NEW_window_P99_ms'}
    reductions={}
    for target,name in names.items():
        a,b=direct[name],gateway[name]
        if not all(type(x) in (int,float) and math.isfinite(x) and x>0 for x in (a,b)):raise ValueError('Complete positive same-pair metric required: '+name)
        reductions[target]=(a-b)/a
    checks={name:reductions[name]>=value for name,value in VALUE_GATES.items()}
    return {'project_metric_screen_passed':all(checks.values()),'checks':checks,'reductions':reductions,'unchanged_target_definitions':VALUE_GATES,
        'native60_exploratory_pair':True,'formal_pairs_added':0,'formal_acceptance':False,'project_complete':False,
        'limitations':'Native60 C64 diagnostic D/O cannot satisfy original formal600s/independent3pairs or real-model evidence requirements.'}
