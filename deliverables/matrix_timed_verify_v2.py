"""Closed-only whole-population duration verifier; no services or native mutation."""
from __future__ import annotations
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import types
import independent_verify as strict

BASE=Path(__file__).resolve().parent
ANSI=re.compile(r'\x1b\[[0-?]*[ -/]*[@-~]')


def integer(value):return type(value) is int and value>=0
def number(value):return type(value) in (int,float) and value==value and abs(value)!=float('inf')
def rows(path):
    path=strict.choose_file(path);opener=strict.gzip.open if strict.gzip_encoded(path) else open
    with opener(path,'rt',encoding='utf-8-sig') as f:
        for line in f:
            if line.strip():yield json.loads(line)
def notices(text,cap,duration=60):
    normalized=' '.join(ANSI.sub('',text).split())
    patterns={
        'start':r'Phase profiling \(profiling\) started(?: \| phase_index=0)?(?: \| profiling_index=0)? \| target: ([\d,]+) requests, ([\d.]+)s duration',
        'sent':r'Phase profiling \(profiling\) sending complete \| sent=([\d,]+), completed=([\d,]+), in_flight=([\d,]+)',
        'complete':r'Phase profiling \(profiling\) complete \| completed=([\d,]+), cancelled=([\d,]+), errors=([\d,]+).*?elapsed=([\d.]+)s'}
    found={name:list(re.finditer(pattern,normalized)) for name,pattern in patterns.items()}
    if any(len(matches)!=1 for matches in found.values()):raise ValueError('Missing/ambiguous native profiling NOTICE events')
    start,sent,end=(found[name][0] for name in ('start','sent','complete'))
    if not start.start()<sent.start()<end.start():raise ValueError('Native phase event order invalid')
    cap_actual=int(start[1].replace(',',''));duration_actual=float(start[2])
    issued=int(sent[1].replace(',',''));completed=int(end[1].replace(',',''));cancelled=int(end[2].replace(',',''));errors=int(end[3].replace(',',''))
    elapsed=float(end[4])
    snapshot_completed=int(sent[2].replace(',',''));snapshot_in_flight=int(sent[3].replace(',',''))
    if cap_actual!=cap or duration_actual!=duration or not number(elapsed) or elapsed<duration:raise ValueError('Native phase target/elapsed mismatch')
    if 'grace_period_timeout=True' in normalized or 'was_cancelled=True' in normalized:raise ValueError('Native grace/cancel path invalid')
    if snapshot_completed>issued or snapshot_in_flight>issued or (cancelled==0 and snapshot_completed+snapshot_in_flight!=issued):
        raise ValueError('Native issued snapshot counter relationship invalid')
    return {'issued':issued,'completed_including_errors':completed,'cancelled':cancelled,'errors':errors,
        'issued_snapshot_completed':snapshot_completed,'issued_snapshot_in_flight':snapshot_in_flight,
        'elapsed_seconds_including_drain':elapsed,'duration_seconds':duration_actual,'request_safety_cap':cap_actual,
        'source_scope':'Registered native issued credits, before router.send_credit; completed includes noncancel errors. Not independent HTTPstart witness.'}
def once(source,before,after):
    if source.count(before)!=1:raise RuntimeError('Frozen strict adaptation anchor changed: '+before[:80])
    return source.replace(before,after)
def strict_source():
    source=Path(strict.__file__).read_text(encoding='utf-8')
    changes={
        'window.get("planned_requests") != expected_count':'window.get("planned_requests") != _CAP',
        'if expected_count < 2 or expected_count % 2:':'if type(expected_count) is not int or expected_count < 1:',
        '(("--request-count", str(expected_count)),':'(("--request-count", str(_CAP)),',
        'if len(planned) != expected_count:':'if len(planned) != _CAP:',
        '    planned_cohorts = Counter(v.get("cohort") for v in planned.values())':'    planned = {k:v for k,v in planned.items() if k in _ACTIVE_IDS}\n    planned_cohorts = Counter(v.get("cohort") for v in planned.values())',
        'if planned_cohorts != {"NEW": expected_count // 2, "REPEAT": expected_count // 2}:':'if sum(planned_cohorts.values()) != expected_count or set(planned_cohorts) - {"NEW", "REPEAT"}:',
        'if cohorts != {"NEW": expected_count // 2, "REPEAT": expected_count // 2}:':'if cohorts != planned_cohorts:',
        'if successful["peak"] != window.get("concurrency"):':'if not 0 < successful["peak"] <= window.get("concurrency"):',
        '"denominator": expected_count//2,':'"denominator": cohorts["REPEAT"],',
        '"percent": repeat_hits/(expected_count//2)*100 if expected_count >= 2 else None':'"percent": repeat_hits/cohorts["REPEAT"]*100 if cohorts["REPEAT"] else None'}
    for before,after in changes.items():source=once(source,before,after)
    return source
def native_count(export,name,*,optional=False):
    if optional and name not in export:return None
    value=(export.get(name) or {}).get('avg')
    if not number(value) or value<0 or int(value)!=value:raise ValueError('Native whole count invalid: '+name)
    return int(value)
def gateway_observations(batch,traces):
    import acquire_timeout_diag_verify_v4 as observed
    audit=strict.Audit();policy=observed.workflow_policy(batch,'control-2ms',audit)
    selected=set()
    for row in traces:
        headers={str(k).lower():v for k,v in (row.get('trace_data',{}).get('response_headers') or {}).items()}
        selected.add(headers.get('x-request-id'))
    records={}
    for _,record in audit.lines(strict.choose_file(batch/'native/gateway.stdout.log'),allow_banner=True):
        if not isinstance(record,dict) or record.get('msg')!='request' or record.get('request_id') not in selected:continue
        identity=record['request_id'];gateway,issues=observed.validate_gateway(record)
        semantic,semantic_issues=observed.validate_semantic(record.get('semantic_observation'));eligibility=observed.semantic_eligibility(record)
        if identity in records:issues.append('duplicate_selected_access')
        if semantic is not None:
            workflow=semantic['workflow']
            if workflow is not None:
                memo=workflow['memo_hit'];limits=(policy['memo_hit_limit'],) if memo is True else (policy['cold_limit'],) if memo is False else (policy['cold_limit'],policy['memo_hit_limit'])
                if workflow['selected_limit'] not in limits:issues.append('selected_workflow_limit_private_config_mismatch')
            for pool in ('workflow_pool','rerank_pool'):
                if semantic[pool] is not None and semantic[pool]['limit']!=4:issues.append(pool+':resource_limit_not4')
        empty=(record.get('cache_status')=='MISS' and record.get('semantic_reason')=='missing_slot' and semantic is not None
            and not semantic_issues and not observed.semantic_has_facts(semantic) and all(semantic[name] is None for name in observed.SELECTED_OBJECTS))
        if eligibility.startswith('known_') and (semantic is None or (not observed.semantic_has_facts(semantic) and not empty)):issues.append('semantic_snapshot_missing_facts_on_known_path')
        if semantic is not None and record.get('semantic_reason') in observed.SEMANTIC_REASONS[:2] and (not semantic['admission']['site'] or not semantic['admission']['subgate']):issues.append('rejection_site_subgate_missing')
        segments=observed._segments(gateway,issues)
        for issue in issues+semantic_issues:audit.bad('scalar_schema:'+issue,identity)
        records[identity]={'request_id':identity,'handler_enter_unix_ns':record.get('handler_enter_unix_ns'),
            'gateway_observation':gateway,'semantic_observation':semantic,'semantic_eligibility':eligibility,
            'semantic_reason':record.get('semantic_reason'),'segments_ns':segments}
    if set(records)!=selected:audit.bad('selected_gateway_population_mismatch')
    if not any(observed.semantic_has_facts(r['semantic_observation']) for r in records.values()):audit.bad('semantic_whole_arm_unobserved')
    if not any(r['semantic_observation'] is not None and r['semantic_observation']['workflow'] is not None for r in records.values()):audit.bad('workflow_whole_arm_unobserved')
    captures={}
    for tag in ('before','after'):
        captures[tag],problems=observed.validate_slot_stats(audit.json_file(batch/f'native/cache-stats-{tag}.json'))
        for problem in problems:audit.bad('slot_schema:'+problem,tag)
    audit.unchanged()
    return {'passed':not audit.issues,'issues':dict(audit.issues),'coverage':observed._coverage(list(records.values())),
        'slot_coverage':observed.slot_stats_coverage(captures),'scalar_records':list(records.values()),'inputs':audit.inputs}
def verify(batch,labels_path,*,cap=600,concurrency=1,arm='l3',protocol=None):
    batch=Path(batch).resolve();labels_path=Path(labels_path).resolve()
    window,_=strict.require_closed(batch) # Always before raw read.
    issues=[];result={'schema':'matrix_native_duration_whole_verification_v1','passed':False,'batch':str(batch),'arm':arm,
        'cap':cap,'concurrency':concurrency,'expected_UUID_start':{},'issued_count':None,'issues':issues,
        'limitations':['Native read-marker is before response/session context exit; fullHTTPreturn remains unknown.',
                        'Duration NOTICE elapsed includesdrain; use exact native config+source-bound stop semantics, not elapsed alone.']}
    if type(cap) is not int or not 1<=cap<=6000 or type(concurrency) is not int or concurrency not in (1,4,8,16,32,64) or arm not in ('baseline','l3'):
        raise ValueError('Frozen matrix parameter type/range invalid')
    try:
        launch=strict.read_json(batch/'launch.json');argv=launch['argv']
        for flag,value in (('--benchmark-duration','60'),('--benchmark-grace-period','120'),('--request-count',str(cap)),
                           ('--concurrency',str(concurrency)),('--workers-max',str(min(concurrency,16))),('--record-processors','4'),
                           ('--request-timeout-seconds','120'),('--log-level','NOTICE')):
            if strict.cli_option(argv,flag)!=value:issues.append('launch_'+flag)
        if window.get('failure') is not None or window.get('snapshot_failure') is not None or window.get('state')!='complete' or type(window.get('exit_code')) is not int or window['exit_code']!=0:
            issues.append('window_not_clean_complete')
        native_log=batch/'artifacts/logs/aiperf.log'
        log_bytes=native_log.read_bytes();log_sha=hashlib.sha256(log_bytes).hexdigest()
        counter=notices(log_bytes.decode('utf-8'),cap)
        if strict.sha256(native_log)!=log_sha:raise ValueError('Native NOTICE log changed during read')
        result['native_NOTICE_source']={'path':str(native_log.resolve()),'sha256':log_sha,'bytes':len(log_bytes),'source':'Native artifact log, not console metrics output'}
        result['native_counters']=counter;issued=counter['issued'];result['issued_count']=issued
        if not 0<issued<cap or counter['completed_including_errors']!=issued or counter['cancelled'] or counter['errors']:
            issues.append('native_issued_complete_cancel_error_or_cap')
        planned=list(rows(Path(strict.cli_option(argv,'--input-file'))));labels=list(rows(labels_path))
        if len(planned)!=cap or len(labels)!=cap:issues.append('master_capacity_mismatch')
        master={i:r.get('session_id') for i,r in enumerate(planned)}
        if len(set(master.values()))!=len(master) or any(type(v) is not str or not v for v in master.values()):issues.append('master_ID_invalid')
        if any(label.get('session_id')!=master.get(i) or label.get('cohort')!=('NEW' if i%2==0 else 'REPEAT') for i,label in enumerate(labels)):
            issues.append('master_label_pair_contract')
        raw=list(rows(batch/'artifacts/profile_export_raw.jsonl'));traces=list(rows(batch/'artifacts/profile_export.jsonl'))
        result['all_raw_records_including_errors']=len(raw);result['all_trace_records_including_errors']=len(traces)
        result['raw_HTTP_status_counts']=dict(Counter(str(r.get('status')) for r in raw))
        decoded=[strict.decode_sse(r) for r in raw]
        result['all_raw_error_classification']=dict(Counter(error for row in decoded for error in set(row['errors'])))
        result['all_raw_SSE_complete_count']=sum(not row['errors'] for row in decoded)
        expected={};ordinals=set();actual_ids=set();raw_cohorts=Counter();trace_UUIDs=set()
        for row in raw:
            meta=row.get('metadata') or {};ordinal=meta.get('session_num');identity=meta.get('conversation_id');uuid=meta.get('x_request_id');start=row.get('start_perf_ns')
            if not integer(ordinal) or ordinal>=issued or ordinal in ordinals or master.get(ordinal)!=identity:issues.append('raw_actual_issued_ordinal_ID_mismatch')
            if type(uuid) is not str or not uuid or uuid in expected or type(start) is not int or start<=0:issues.append('raw_UUID_start_invalid')
            if type(row.get('status')) is not int or row.get('status')!=200 or meta.get('benchmark_phase')!='profiling':issues.append('raw_status_phase_invalid')
            if integer(ordinal):ordinals.add(ordinal);raw_cohorts[labels[ordinal].get('cohort') if ordinal<len(labels) else 'UNKNOWN']+=1
            expected[uuid]=start;actual_ids.add(identity)
        for row in traces:
            meta=row.get('metadata') or {};uuid=meta.get('x_request_id');ordinal=meta.get('session_num')
            if uuid in trace_UUIDs or uuid not in expected or not integer(ordinal) or ordinal>=issued or meta.get('conversation_id')!=master.get(ordinal):issues.append('trace_actual_issued_UUID_ordinal_ID_mismatch')
            trace_UUIDs.add(uuid)
            trace=row.get('trace_data') or {}
            if type(trace.get('response_status_code')) is not int or trace.get('response_status_code')!=200 or row.get('error'):issues.append('trace_status_error_invalid')
        if ordinals!=set(range(issued)) or len(raw)!=issued or len(traces)!=issued or trace_UUIDs!=set(expected):issues.append('native_issued_record_population_mismatch')
        result.update(expected_UUID_start=expected,actual_issued_cohorts=dict(raw_cohorts),unused_master_count=len(master)-len(actual_ids),
            actual_ID_set_sha256=hashlib.sha256('\n'.join(sorted(x for x in actual_ids if isinstance(x,str))).encode()).hexdigest())
        native=strict.read_json(batch/'artifacts/profile_export_aiperf.json')
        if native.get('is_complete') is not True or native.get('was_cancelled') is not False or native.get('error_summary')!=[]:issues.append('native_terminal_error')
        for name in ('completed_request_count','request_count'):
            if native_count(native,name)!=issued:issues.append('native_'+name+'_mismatch')
        error_rate=(native.get('request_error_rate') or {}).get('avg')
        exported_errors=native_count(native,'error_request_count',optional=True)
        result['native_error_request_count_export']=exported_errors
        if (exported_errors is not None and exported_errors!=0) or not number(error_rate) or error_rate!=0:issues.append('native_errors_nonzero')
        if not issues:
            owned=types.ModuleType('_matrix_owned_strict_v1');owned.__file__=str(Path(strict.__file__))
            owned.__dict__.update(_CAP=cap,_ACTIVE_IDS=set(master[i] for i in range(issued)))
            exec(compile(strict_source(),str(Path(__file__))+'::borrowed-strict','exec'),owned.__dict__)
            full=owned.verify(batch,arm,issued,labels=labels_path,inputs=Path(strict.cli_option(argv,'--input-file')),protocol=protocol)
            result['strict_result']=full
            if full.get('passed') is not True:issues.append('full_SSE_header_cache_intent_integrity')
            elif arm=='l3':
                observation=gateway_observations(batch,traces);result['gateway_scalar_observations']=observation
                if observation.get('passed') is not True:issues.append('gateway_scalar_observation_integrity')
    except Exception as error:
        issues.append(type(error).__name__+': '+str(error))
    if result.get('native_NOTICE_source') and strict.sha256(Path(result['native_NOTICE_source']['path']))!=result['native_NOTICE_source']['sha256']:
        issues.append('native_NOTICE_source_changed_during_verification')
    result['passed']=not issues
    return result
