"""Fair D/O cost boundary: original O per-ID; D native-ID plus anonymous-prime aggregate."""
from collections import Counter,defaultdict
from pathlib import Path
import gzip,json,re
import overlap_cost_gate_v2 as prior

STATUSES=prior.STATUSES


def analyze_direct(native_units,prime_units,stages,before,after,quiescent):
    issues=[];known_partial=0;raw_units=0;invalid=[];native_rows=[];partition=Counter();statuses=Counter()
    native_ids=set(native_units);anonymous=list(stages.get(None,[]));extra=set(stages)-native_ids-{None}
    total_records=sum(map(len,stages.values()))
    for rid,records in stages.items():
        for index,row in enumerate(records):
            work=row.get('output_work_units');status=row.get('status');statuses[status]+=1
            if prior.integer(work):raw_units+=work
            valid=(row.get('request_id')==rid and row.get('backend_id')=='mock-a' and row.get('output_unit')=='mock_output_work_unit' and prior.integer(work) and status in STATUSES)
            if valid:
                known_partial+=work;partition['PRIME_ANONYMOUS' if rid is None else 'NATIVE_DIRECT' if rid in native_ids else 'UNEXPECTED']+=work
            else:invalid.append({'request_id':rid,'record_index':index,'raw_stage':row});issues.append('invalid_Mock_record')
            if status!='completed':issues.append('direct_generation_not_completed')
    missing=[]
    for rid,units in native_units.items():
        records=stages.get(rid,[])
        if len(records)!=1:issues.append('native_stage_population:'+rid);missing.append(rid)
        if not prior.integer(units) or len(records)!=1 or records[0].get('output_work_units')!=units:issues.append('native_delivered_unit_mismatch:'+rid)
        native_rows.append({'request_id':rid,'actual_HTTP_requests':1,'Gateway_Do_calls':None,'Gateway_cache_delivery':None,'raw_stage_records':records,'observed_stage_costs':[prior.stage_values(row) for row in records]})
    primes=len(prime_units)
    if not all(prior.integer(n) for n in prime_units):issues.append('prime_actual_SSE_units_unknown')
    if len(anonymous)!=primes:issues.append('anonymous_prime_stage_population')
    if all(prior.integer(n) for n in prime_units) and sum(row.get('output_work_units',0) for row in anonymous if prior.integer(row.get('output_work_units')))!=sum(prime_units):issues.append('anonymous_prime_aggregate_units')
    if extra:issues.append('unexpected_backend_IDs')
    if total_records!=len(native_ids)+primes:issues.append('whole_owned_stage_population')
    def status_complete(value,completed):
        return isinstance(value,dict) and type(value.get('completed')) is int and value['completed']==completed and all(type(value.get(k)) is int and value[k]==0 for k in ('failed','rejected','inflight','waiting','decoding_tokens'))
    if not status_complete(before,primes):issues.append('initialization_counters_not_closed')
    if not status_complete(after,len(native_ids)+primes):issues.append('whole_interval_counters_not_closed')
    no_overflow=len(native_ids)+primes<prior.CHANNEL_CAPACITY and not issues
    if not no_overflow:issues.append('conditional_channel_no_overflow_not_established')
    if not quiescent:issues.append('real_Mock_quiescence_missing_before_stop')
    complete=not issues
    return {'schema':'fair_DO_direct_Mock_cost_v1','role':'direct','passed':complete,'issues':issues,'count_complete':complete,
        'count_complete_scope':'native_request_IDs_plus_owned_initialization_anonymous_aggregate',
        'native_request_stage_linkage_complete':not missing and not extra and not invalid and all(len(stages.get(rid,[]))==1 for rid in native_ids),
        'per_request_stage_linkage_complete':False,'per_prime_stage_linkage_complete':False,'per_prime_stage_mapping':None,
        'precise_remote_lifetime_complete':False,'precise_remote_lifetimes':None,
        'selected_native_requests':len(native_ids),'actual_prime_requests':primes,'expected_actual_backend_request_count':len(native_ids)+primes,
        'all_observed_Mock_records':total_records,'all_observed_Mock_work_units':known_partial,'known_valid_Mock_work_units_partial':known_partial,
        'raw_reported_Mock_work_units_including_untrusted':raw_units,'all_executed_Mock_work_units':known_partial if complete else None,
        'observed_work_units_by_scope':dict(partition),'Mock_status_counts':dict(statuses),'invalid_backend_records':invalid,
        'missing_or_nonunique_native_stage_IDs':missing,'unexpected_backend_IDs':sorted(extra,key=str),
        'anonymous_prime_stage_records':anonymous,'anonymous_prime_stage_costs':[prior.stage_values(row) for row in anonymous],
        'anonymous_prime_observed_units':partition['PRIME_ANONYMOUS'],'actual_prime_original_SSE_units':prime_units,
        'Gateway_Do_calls':None,'unknown_Do_only_or_stage_only_IDs':None,'requests':native_rows,
        'conditional_no_channel_overflow':no_overflow,'channel_capacity':prior.CHANNEL_CAPACITY,'shutdown_flush_ACK':None,
        'Mock_before_after':{'before':before,'after':after},
        'limitations':['Four actual initialization HTTP/SSE records close only the anonymous stage bucket count and total units; no per-prime assignment or timing is inferred.',
            'Native IDs come from actual sent headers and metadata, not absent direct response headers.',
            'Fresh owned Mock plus all native/prime HTTP, stage count/units/status and before/after counters close aggregate work; exact remote lifetimes remain unknown.',
            'Gateway delivery/Do observations are inapplicable and stay null; old delivery-scope counters are retained unchanged.']}


def verify(batch,result,role):
    if role=='gateway':
        value=prior.verify(batch,result,'treatment');value.update(experiment_role='gateway',count_complete_scope='Gateway_actual_Do_and_all_stage_IDs')
        return value
    if role!='direct':raise ValueError('Only fair direct/gateway roles')
    batch=Path(batch).resolve();prior.strict.require_closed(batch)
    if result.get('passed') is not True:raise ValueError('Original complete native/HTTP/SSE gates must pass')
    sources={};native={};prime_units=[];stages=defaultdict(list)
    def bind(path):
        path=Path(path);sources[str(path)]=prior.sha(path);return path
    def read(path):
        path=bind(path);opener=gzip.open if prior.strict.gzip_encoded(path) else open
        with opener(path,'rt',encoding='utf-8') as f:return json.load(f)
    from matrix_timed_verify_v2 import rows
    for row in rows(bind(prior.strict.choose_file(batch/'artifacts/profile_export.jsonl'))):
        trace=row['trace_data'];headers={str(k).lower():str(v) for k,v in trace['request_headers'].items()};rid=headers.get('x-request-id')
        if not rid or rid!=row['metadata']['x_request_id'] or rid in native or trace['response_status_code']!=200 or row.get('error'):raise ValueError('Actual direct sent-header/native identity invalid')
        native[rid]=row['metrics']['usage_completion_tokens']['value']
    if len(native)!=result['issued_count']:raise ValueError('Native identity denominator incomplete')
    prime=read(batch/'native/prime/result.json');files=sorted((batch/'native/prime').glob('source-??.json'))
    # NativeStack constructor freezes exactly four source_trace rows; actual result/files must agree.
    if prime.get('arm')!='baseline' or prime.get('success') is not True or type(prime.get('source_requests')) is not int or prime['source_requests']!=4 or len(files)!=prime['source_requests']:raise ValueError('Actual original direct prime population incomplete')
    for index,path in enumerate(files,1):
        p=read(path)
        if type(p.get('source_i')) is not int or p['source_i']!=index or p.get('status')!=200 or p.get('sse_done') is not True or p.get('response_request_id') is not None:raise ValueError('Original anonymous direct prime HTTP identity changed')
        body=bind(prior.strict.choose_file(path.with_name(path.stem+'-response.sse')))
        opener=gzip.open if prior.strict.gzip_encoded(body) else open
        with opener(body,'rb') as f:raw=f.read(8*1024**2+1)
        if __import__('hashlib').sha256(raw).hexdigest()!=p.get('response_sha256'):raise ValueError('Original prime SSE digest changed')
        prime_units.append(prior.prime_completion_units(raw))
    path=bind(prior.strict.choose_file(batch/'native/mock.stderr.log'));opener=gzip.open if prior.strict.gzip_encoded(path) else open
    with opener(path,'rt',encoding='utf-8') as stream:
        for line in stream:
            text=re.sub(r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ','',line,count=1)
            if not text.lstrip().startswith('{'):continue
            row=json.loads(text)
            if isinstance(row,dict) and row.get('event')=='mock_request_stages':stages[row.get('request_id')].append(row)
    before=read(prior.strict.choose_file(batch/'native-snapshots/before/mock-status.txt'));after=read(prior.strict.choose_file(batch/'native-snapshots/after/mock-status.txt'))
    q=read(batch/'backend-quiescence.json');qlog=bind(Path(q['poll_log']['path']))
    if qlog.resolve()!=batch/'backend-quiescence-polls.jsonl' or prior.sha(qlog)!=q['poll_log']['sha256']:raise ValueError('Original quiescence log identity invalid')
    poll=json.loads(qlog.read_text('utf-8').splitlines()[-1]);last=poll['status']
    quiescent=(q.get('passed') is True and q.get('before_Mock_stop') is True and q.get('forced_or_stop_to_reduce_work') is False
        and all(type(last.get(k)) is int and last[k]==0 for k in ('inflight','waiting','decoding_tokens'))
        and poll.get('within_frozen_deadlines') is True and prior.number(poll.get('received_quiescence_elapsed_seconds')) and poll['received_quiescence_elapsed_seconds']<10
        and prior.number(poll.get('received_arm_elapsed_seconds')) and poll['received_arm_elapsed_seconds']<240)
    value=analyze_direct(native,prime_units,stages,before,after,quiescent)
    value['source_sha256']=sources;value['unmodified_delivery_scope_counters']=result['strict_result']['counts']
    for name,digest in sources.items():
        if prior.sha(name)!=digest:raise ValueError('Direct cost source drift')
    return value
