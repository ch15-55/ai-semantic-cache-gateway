"""Original native/HTTP/SSE/scalar gates plus a separately defined O/O A screen."""
from pathlib import Path
import hashlib
import json
import math
import sys

HERE=Path(__file__).resolve().parent
BASE=HERE.parent.parent
for p in (BASE,HERE.parent,HERE):
    if str(p) not in sys.path:sys.path.insert(0,str(p))
import wrapper_verifier as inherited_probe
import independent_verify as strict
from matrix_timed_verify_v2 import rows

VALUE_GATES={'TTFT_P99_min_reduction':.01,'TTFT_P99_min_absolute_ms':10,
             'all_TPOT_mean_max_regression':.02,'NEW_TTFT_P99_max_regression':.02,
             'NEW_window_P99_max_regression':.02,'REPEAT_hit_fraction_max_drop':.02,
             'complete_native_throughput_max_regression':.03}


def verify(batch,labels_path,*,cap=6000,concurrency=64,arm='l3',protocol=None):
    if type(cap) is not int or cap!=6000 or type(concurrency) is not int or concurrency!=64 or arm!='l3':
        raise ValueError('Only same C64/cap6000/w8/RP4 Gateway arms')
    # Bypass only the previous standalone probe's mechanism-specific veto0
    # decision. The inherited GATE is the unchanged complete capture gate.
    result=inherited_probe.GATE.verify(batch,labels_path,cap=cap,concurrency=concurrency,arm=arm,protocol=protocol)
    result.update(performance_valid=False,formal_pairs_added=0,paired_D_O=False,OO_mechanism_diagnostic=True)
    return result


def value_gate(control,treatment):
    def reduction(name):
        a,b=control[name],treatment[name]
        if not all(type(x) in (int,float) and math.isfinite(x) and x>0 for x in (a,b)):
            raise ValueError('Complete positive metric required: '+name)
        return (a-b)/a
    comparisons={name:reduction(name) for name in ('TTFT_P99_ms','all_TPOT_mean_ms','NEW_TTFT_P99_ms','NEW_window_P99_ms','native_complete_throughput')}
    absolute=control['TTFT_P99_ms']-treatment['TTFT_P99_ms']
    hit_drop=control['REPEAT_hit_fraction']-treatment['REPEAT_hit_fraction']
    checks={'TTFT_P99_relative':comparisons['TTFT_P99_ms']>=.01,
            'TTFT_P99_absolute':absolute>=10,
            'all_TPOT_mean_preserved':comparisons['all_TPOT_mean_ms']>=-.02,
            'NEW_TTFT_P99_preserved':comparisons['NEW_TTFT_P99_ms']>=-.02,
            'NEW_window_P99_preserved':comparisons['NEW_window_P99_ms']>=-.02,
            'REPEAT_hit_fraction_preserved':hit_drop<=.02,
            'native_complete_throughput_preserved':comparisons['native_complete_throughput']<=.03}
    return {'A_screen_passed':all(checks.values()),'checks':checks,'comparisons_reduction':comparisons,
            'TTFT_P99_absolute_reduction_ms':absolute,'REPEAT_hit_fraction_drop':hit_drop,
            'frozen_gates':VALUE_GATES,'formal_pairs_added':0,'project_targets_satisfied':False,
            'next':'Only if all capture/cost/resource/value gates pass may a separately admitted fair D/O be considered; no automatic continuation.'}


def metrics(batch,result,labels_path):
    batch=Path(batch);full=result['strict_result']
    native=json.loads((batch/'artifacts/profile_export_aiperf.json').read_text('utf-8'))
    labels={row['session_id']:row['cohort'] for row in rows(labels_path)}
    new=[]
    for row in rows(batch/'artifacts/profile_export_raw.jsonl'):
        if labels[row['metadata']['conversation_id']]=='NEW':
            value=strict.decode_sse(row)['tpot_ms']
            if value is None:raise ValueError('NEW generation window unknown')
            new.append(value)
    if not new:raise ValueError('No NEW denominator')
    group=next(r for r in full['groups'] if r['cohort']=='NEW' and r['path']=='ALL')
    return {'TTFT_P99_ms':native['time_to_first_token']['p99'],
            'all_TPOT_mean_ms':full['independent_request_arithmetic_mean_tpot_ms'],
            'NEW_TTFT_P99_ms':group['ttft_ms']['p99'],
            'NEW_window_P99_ms':sorted(new)[math.ceil(.99*len(new))-1],
            'native_complete_throughput':native['request_throughput']['avg'],
            'REPEAT_hit_fraction':full['repeat_real_l3_hit_rate']['percent']/100,
            'issued':result['issued_count'],'cohorts':full['cohort_counts'],
            'unit':'ms/Mock output work unit; client delivery windows, not real-model decode acceleration'}
