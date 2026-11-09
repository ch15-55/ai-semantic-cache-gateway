"""Closed-only complete Mock attempt/unit accounting; no services or source changes."""
from collections import Counter, defaultdict
from pathlib import Path
import gzip
import hashlib
import json
import math
import re
import sys

HERE=Path(__file__).resolve().parent
BASE=HERE.parent.parent
if str(BASE) not in sys.path:sys.path.insert(0,str(BASE))
import independent_verify as strict

STATUSES=('completed','cancelled_or_incomplete','injected_error','injected_overload','injected_503','capacity_rejected')
FAULTS=set(STATUSES)-{'completed','cancelled_or_incomplete'}
CHANNEL_CAPACITY=4096


def integer(x):return type(x) is int and x>=0
def number(x):return type(x) in (int,float) and math.isfinite(x)
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def stage_values(stage):
    """Scalar zero defaults without a reached-stage witness remain unknown."""
    first=stage.get('first_content_elapsed_ms')
    end=stage.get('generation_done_elapsed_ms')
    decode=stage.get('decode_start_elapsed_ms')
    prefill_end=stage.get('prefill_end_elapsed_ms')
    queue_end=stage.get('queue_end_elapsed_ms')
    observed=lambda x:number(x) and x>0
    queue_seen=any(observed(x) for x in (queue_end,prefill_end,decode,end))
    prefill_seen=any(observed(x) for x in (prefill_end,decode,end))
    decode_done=observed(end) and observed(decode) and end>=decode
    field=lambda name,seen:stage.get(name) if seen and number(stage.get(name)) and stage[name]>=0 else None
    return {'queue_wall_ms':field('queue_wall_ms',queue_seen),
            'prefill_wall_ms':field('prefill_wall_ms',prefill_seen),
            'decode_wall_ms':field('decode_wall_ms',decode_done),
            'decode_sleep_sum_ms':field('decode_sleep_sum_ms',decode_done),
            'first_content_elapsed_ms':first if number(first) and first>=0 else None,
            'generation_done_elapsed_ms':end if observed(end) else None,
            'remote_whole_work_lifetime_ms':None}


def analyze(access,stages,units,prime_ids,role,quiescent,prime_access=None):
    """All real rows, including primes, determine actual calls and delivery."""
    if role not in ('control','treatment'):raise ValueError('Only frozen O/O roles')
    issues=[];per=[];statuses=Counter();by_delivery=Counter();rows=dict(access)
    prime_set=set(prime_ids);provided_prime=dict(prime_access or {})
    if set(provided_prime)-prime_set:issues.append('unexpected_prime_access_IDs')
    for rid,row in provided_prime.items():
        if rid in rows and rows[rid]!=row:issues.append('conflicting_prime_access_row:'+rid)
        rows[rid]=row
    known=set(access)|prime_set
    unexpected=sorted(set(stages)-known)
    duplicate=sorted(rid for rid,records in stages.items() if len(records)>1)
    valid={};known_partial=0;raw_reported=0;invalid_records=[]
    for rid,records in stages.items():
        valid[rid]=[]
        for index,record in enumerate(records):
            state=record.get('status');statuses[state]+=1;work=record.get('output_work_units')
            if integer(work):raw_reported+=work
            okay=(record.get('request_id')==rid and record.get('backend_id')=='mock-a'
                  and record.get('output_unit')=='mock_output_work_unit' and integer(work) and state in STATUSES)
            valid[rid].append(okay)
            if okay:
                known_partial+=work
                if rid not in known:by_delivery['UNEXPECTED']+=work
            else:
                invalid_records.append({'request_id':rid,'record_index':index,'raw_stage':record})
                issues.append('invalid_Mock_identity_unit_status_or_counter:'+str(rid))
            if state in FAULTS:issues.append('actual_Mock_failure:'+str(rid))
    calls_total=0;calls_known=True;unknown=[]
    for rid in sorted(known):
        row=rows.get(rid);records=stages.get(rid,[]);prime=rid in prime_set
        delivery=row.get('cache_status') if isinstance(row,dict) else None
        if delivery not in ('HIT','MISS'):issues.append('actual_delivery_or_access_missing:'+rid)
        group=('PRIME_' if prime else '')+str(delivery or 'UNKNOWN')
        calls=None
        if not isinstance(row,dict):
            issues.append('actual_Gateway_row_missing:'+rid)
        else:
            observation=row.get('gateway_observation') or {};attempts=observation.get('attempts') or []
            if not isinstance(attempts,list):issues.append('actual_attempt_list_invalid:'+rid);attempts=[]
            enabled=row.get('semantic_overlap_enabled') is True
            if role=='treatment':
                if not enabled:issues.append('treatment_overlap_not_active:'+rid)
                calls=row.get('semantic_overlap_do_calls')
                if not integer(calls):issues.append('Do_count_missing:'+rid);calls=None
                if calls is not None and len(attempts)!=calls:issues.append('Do_scalar_attempt_count_mismatch:'+rid)
            else:
                if enabled:issues.append('control_overlap_enabled:'+rid)
                calls=len(attempts)
            if integer(calls) and calls>1:issues.append('duplicate_business_backend_attempt:'+rid)
            if row.get('semantic_overlap_upstream_failed_before_cache_selection') is True:
                issues.append('actual_upstream_failure_hidden_by_cache_delivery:'+rid)
            if delivery=='HIT' and role=='control' and (records or calls):issues.append('control_HIT_has_backend_work:'+rid)
            if role=='treatment':
                begin=row.get('semantic_overlap_lookup_start_elapsed_ns');done=row.get('semantic_overlap_lookup_done_elapsed_ns')
                if not integer(begin) or not integer(done) or done<begin:issues.append('overlap_lookup_event_invalid:'+rid)
                if calls:
                    start=row.get('semantic_overlap_do_start_elapsed_ns');returned=row.get('semantic_overlap_do_return_elapsed_ns')
                    if not integer(start) or not integer(returned) or returned<start:issues.append('Do_interval_invalid:'+rid)
                elif calls==0 and any(row.get(k) is not None for k in ('semantic_overlap_do_start_elapsed_ns','semantic_overlap_do_return_elapsed_ns','semantic_overlap_response_close_elapsed_ns','semantic_overlap_returned_status')):
                    issues.append('zero_Do_has_returned_response_or_Do_events:'+rid)
                if delivery=='HIT':
                    cancel=row.get('semantic_overlap_cancel_requested_elapsed_ns')
                    if not integer(cancel) or not integer(done) or cancel<done:issues.append('cache_winner_cancel_witness_missing:'+rid)
                    released=row.get('semantic_overlap_work_released_elapsed_ns');closed=row.get('semantic_overlap_response_close_elapsed_ns');returned=row.get('semantic_overlap_do_return_elapsed_ns')
                    if calls and (not integer(released) or not integer(returned) or released<returned):issues.append('work_released_before_Do_return:'+rid)
                    if closed is not None and (not integer(closed) or not integer(released) or released<closed):issues.append('work_released_before_response_close:'+rid)
                    if row.get('semantic_overlap_returned_status') is not None and calls and closed is None:issues.append('returned_response_missing_Close_witness:'+rid)
        if integer(calls):calls_total+=calls
        else:calls_known=False
        population_complete=integer(calls) and len(records)==calls
        records_valid=all(valid.get(rid,[]))
        if not population_complete or not records_valid:
            unknown.append(rid)
            issues.append('Do_stage_or_valid_unit_population_incomplete:'+rid)
        if delivery=='MISS':
            if len(records)!=1 or records[0].get('status')!='completed':issues.append('selected_generation_not_complete:'+rid)
            delivered=units.get(rid)
            if not integer(delivered):issues.append('independent_delivered_units_missing:'+rid)
            elif len(records)==1 and records[0].get('output_work_units')!=delivered:issues.append('MISS_work_units_not_delivered_units:'+rid)
        elif delivery=='HIT' and len(records)==1 and records[0].get('status') not in ('completed','cancelled_or_incomplete'):
            issues.append('unused_generation_not_legal_terminal:'+rid)
        if prime and not integer(units.get(rid)):issues.append('prime_original_SSE_usage_missing:'+rid)
        partial=sum(r['output_work_units'] for r,okay in zip(records,valid.get(rid,[])) if okay)
        by_delivery[group]+=partial
        selected_units_known=(integer(units.get(rid)) if prime else True)
        if delivery=='MISS':selected_units_known=selected_units_known and integer(units.get(rid)) and len(records)==1 and records[0].get('output_work_units')==units.get(rid)
        complete=population_complete and records_valid and selected_units_known
        per.append({'request_id':rid,'is_prime':prime,'actual_delivery_path':delivery,
            'Do_calls':calls,'observed_Mock_records':len(records),'executed_Mock_units':partial if complete else None,
            'known_valid_Mock_units_partial':partial,'work_units_complete':complete,
            'independent_delivered_units':units.get(rid),'statuses':[r.get('status') for r in records],
            'raw_stage_records':records,'observed_stage_costs':[stage_values(r) for r in records],
            'precise_remote_lifetime_ms':None})
    if unexpected:issues.append('unexpected_backend_request_IDs')
    if duplicate:issues.append('repeated_backend_stage_IDs')
    no_overflow=calls_known and calls_total<CHANNEL_CAPACITY and not unknown and not unexpected and not duplicate
    if not no_overflow:issues.append('conditional_stage_channel_no_overflow_not_established')
    if not quiescent:issues.append('real_Mock_quiescence_missing_before_stop')
    count_complete=(calls_known and not unknown and not unexpected and not duplicate and not invalid_records
                    and no_overflow and quiescent and all(r['work_units_complete'] for r in per))
    if sum(by_delivery.values())!=known_partial:raise ValueError('Partial valid unit partition is inconsistent')
    return {'schema':'overlap_complete_Mock_cost_v2','passed':not issues,'issues':issues,'role':role,
        'count_complete':count_complete,'precise_remote_lifetime_complete':False,
        'all_observed_Mock_records':sum(len(r) for r in stages.values()),
        'known_valid_Mock_work_units_partial':known_partial,'raw_reported_Mock_work_units_including_untrusted':raw_reported,
        'all_observed_Mock_work_units':known_partial,'all_observed_units_scope':'Valid emitter/unit/status/counter records only; partial when any unknown/invalid attempt exists.',
        'all_executed_Mock_work_units':known_partial if count_complete else None,
        'observed_work_units_by_delivery':dict(by_delivery),'Mock_status_counts':dict(statuses),
        'unknown_Do_only_or_stage_only_IDs':unknown,'duplicate_backend_IDs':duplicate,'unexpected_backend_IDs':unexpected,
        'invalid_backend_records':invalid_records,'total_known_Do_calls_including_four_primes':calls_total,
        'all_Do_call_counts_observed':calls_known,'conditional_no_channel_overflow':no_overflow,
        'channel_capacity':CHANNEL_CAPACITY,'shutdown_flush_ACK':None,'requests':per,
        'limitations':['Every prime uses its actual Gateway row, real delivery and independently decoded original SSE usage; no assumed four generations.',
            'Do/Close is local ownership closure, not per-request remote-stop ACK; quiescence is aggregate only.',
            'Default zero phase fields without stage witnesses remain null; raw values and actual work counters are preserved.',
            'Old backend_new_mock_work_units_observed retains delivery-selected complete MISS scope.']}


def prime_completion_units(raw):
    """Read actual captured prime SSE usage without inventing event timestamps."""
    if len(raw)>8*1024**2:raise ValueError('Original prime decoded body cap exceeded')
    usage=None;done=0
    for frame in re.split(r'\r?\n\r?\n',raw.decode('utf-8-sig')):
        lines=[line[5:].lstrip(' ') for line in frame.splitlines() if line.startswith('data:')]
        if not lines:continue
        data='\n'.join(lines)
        if data.strip()=='[DONE]':done+=1;continue
        item=json.loads(data)
        if done or not isinstance(item,dict) or item.get('error'):raise ValueError('Original prime SSE error/data after DONE')
        value=item.get('usage')
        if value is not None:
            if usage is not None and usage!=value:raise ValueError('Original prime SSE usage changed')
            usage=value
    if done!=1 or not isinstance(usage,dict):raise ValueError('Original prime SSE usage/DONE missing')
    n,p,t=(usage.get(k) for k in ('completion_tokens','prompt_tokens','total_tokens'))
    if not all(integer(x) for x in (n,p,t)) or t!=n+p:raise ValueError('Original prime usage counters invalid')
    return n


def verify(batch,result,role):
    batch=Path(batch).resolve();strict.require_closed(batch)
    if result.get('passed') is not True:raise ValueError('Original whole-population gate must pass first')
    sources={};traces={};units={};access={};primes={};prime_access={};stages=defaultdict(list)
    def bind(path):
        path=Path(path);sources[str(path)]=sha(path);return path
    from matrix_timed_verify_v2 import rows
    path=bind(strict.choose_file(batch/'artifacts/profile_export.jsonl'))
    for row in rows(path):
        headers={str(k).lower():v for k,v in row['trace_data']['response_headers'].items()}
        rid=headers['x-request-id']
        if rid in traces:raise ValueError('Duplicate native response request ID')
        traces[rid]=row['metadata']['conversation_id'];units[rid]=row['metrics']['usage_completion_tokens']['value']
    for i in range(1,5):
        path=bind(batch/f'native/prime/source-{i:02d}.json');p=json.loads(path.read_text('utf-8'));rid=p.get('response_request_id')
        if not rid or rid in primes or rid in traces or p.get('status')!=200 or p.get('sse_done') is not True:raise ValueError('Four original prime identities do not close')
        primes[rid]=p
        body=bind(strict.choose_file(path.with_name(path.stem+'-response.sse')))
        opener=gzip.open if strict.gzip_encoded(body) else open
        with opener(body,'rb') as f:raw=f.read(8*1024**2+1)
        if hashlib.sha256(raw).hexdigest()!=p.get('response_sha256'):raise ValueError('Prime original SSE bytes changed')
        units[rid]=prime_completion_units(raw)
    audit=strict.Audit()
    for _,row in audit.lines(bind(strict.choose_file(batch/'native/gateway.stdout.log')),allow_banner=True):
        if isinstance(row,dict) and row.get('msg')=='request' and row.get('path')=='/v1/chat/completions':
            rid=row.get('request_id')
            if rid in traces:
                if rid in access:raise ValueError('Duplicate selected Gateway access row')
                access[rid]=row
            elif rid in primes:
                if rid in prime_access:raise ValueError('Duplicate original prime access ID')
                prime_access[rid]=row
            else:raise ValueError('Unexpected non-native/non-prime business request')
    if audit.issues or set(access)!=set(traces) or set(prime_access)!=set(primes):raise ValueError('Gateway cost access/prime population incomplete')
    path=bind(strict.choose_file(batch/'native/mock.stderr.log'))
    opener=gzip.open if strict.gzip_encoded(path) else open
    with opener(path,'rt',encoding='utf-8') as stream:
        for line in stream:
            text=re.sub(r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ','',line,count=1)
            if not text.lstrip().startswith('{'):continue
            row=json.loads(text)
            if isinstance(row,dict) and row.get('event')=='mock_request_stages':stages[row.get('request_id')].append(row)
    qpath=bind(batch/'backend-quiescence.json');q=json.loads(qpath.read_text('utf-8'))
    qlog=bind(Path(q['poll_log']['path']))
    if qlog.resolve()!=batch/'backend-quiescence-polls.jsonl':raise ValueError('Quiescence poll belongs to another arm')
    if sha(qlog)!=q['poll_log']['sha256']:raise ValueError('Quiescence original poll log changed')
    quiescent=q.get('passed') is True and q.get('before_Mock_stop') is True and q.get('forced_or_stop_to_reduce_work') is False
    if quiescent:
        last=json.loads(qlog.read_text('utf-8').splitlines()[-1])['status']
        quiescent=all(type(last.get(k)) is int and last[k]==0 for k in ('inflight','waiting','decoding_tokens'))
        poll=json.loads(qlog.read_text('utf-8').splitlines()[-1])
        quiescent=quiescent and poll.get('within_frozen_deadlines') is True and number(poll.get('received_quiescence_elapsed_seconds')) and poll['received_quiescence_elapsed_seconds']<10 and number(poll.get('received_arm_elapsed_seconds')) and poll['received_arm_elapsed_seconds']<240
    value=analyze(access,stages,units,primes,role,quiescent,prime_access=prime_access)
    value['source_sha256']=sources
    value['selected_native_requests']=len(traces)
    value['unmodified_delivery_scope_counters']=result['strict_result']['counts']
    for name,digest in sources.items():
        if sha(name)!=digest:raise ValueError('Cost source changed during closed verification')
    return value
