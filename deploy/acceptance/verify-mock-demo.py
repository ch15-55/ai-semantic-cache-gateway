#!/usr/bin/env python3
"""Run the installed v0.3.0 runtime serially on an isolated validation host."""
import argparse
import datetime
import hashlib
import json
import os
import subprocess
import time
import traceback
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path
from task_evidence import collect_task_evidence, sanitize


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--bundle', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--isolated-build-host', action='store_true')
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument('--scenarios', nargs='+', choices=('normal','cache','backpressure','failure'),
                           default=['normal','cache','backpressure','failure'])
    selection.add_argument('--controls-only', action='store_true')
    args = parser.parse_args()
    requested_scenarios = [] if args.controls_only else args.scenarios
    if not args.isolated_build_host or not args.bundle.is_absolute() or not args.output.is_absolute():
        parser.error('Explicit isolated validation host and absolute bundle/output paths required')
    bundle, output = args.bundle.resolve(strict=True), args.output.resolve()
    if output.exists() or output.is_relative_to(bundle):
        parser.error('Use a fresh output directory outside the installed bundle')
    evidence, private = output/'evidence', output/'private'
    evidence.mkdir(parents=True); private.mkdir(mode=0o700)
    manifest = json.loads((bundle/'local-demo/runtime-manifest.json').read_text())
    assert manifest['schema'] == 'routecache_local_demo_runtime_v1' and manifest['version'] == '0.3.0', 'Bundled runtime schema/version mismatch'
    for entry in manifest['files'] + [manifest['gateway_config']]:
        path = (bundle/entry['path']).resolve(strict=True)
        assert path.is_relative_to(bundle) and path.stat().st_size == entry['bytes'], 'Bundled path/size mismatch: '+entry['path']
        assert hashlib.sha256(path.read_bytes()).hexdigest() == entry['sha256'], 'Bundled SHA256 mismatch: '+entry['path']
    assert {item['role'] for item in manifest['files']} == {'manager','gateway','mock','loadgen'}, 'Bundled executable role inventory mismatch'
    state = private/'runtime-state'
    manager = next(bundle/item['path'] for item in manifest['files'] if item['role'] == 'manager')
    checks, task_ids, comparison_ids, secrets = [], [], [], []
    process = None; failure = None; cleanup = False; base = None; token = None
    last_operation = None; control_sequence = 0; control_retries = 0
    task_audit_complete = False; task_audits = []; association_errors = []

    def save(name, value):
        (evidence/(name+'.json')).write_text(json.dumps(sanitize(value, secrets), ensure_ascii=False, indent=2)+'\n', encoding='utf-8')

    def script_failure(error):
        frames = traceback.extract_tb(error.__traceback__)
        script = next((frame for frame in reversed(frames) if Path(frame.filename).name == Path(__file__).name), frames[-1])
        transport = frames[-1]
        return {'type':type(error).__name__,'message':str(error)[:1000],
                'file':Path(script.filename).name,'line':script.lineno,'function':script.name,
                'caller_operation':dict(last_operation) if last_operation else None,
                'last_frame':{'file':Path(transport.filename).name,'line':transport.lineno,'function':transport.name}}

    def record_control(value):
        nonlocal control_sequence
        control_sequence += 1
        value = {'sequence':control_sequence,'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),**value}
        with (evidence/'control-http-attempts.jsonl').open('a',encoding='utf-8') as log:
            log.write(json.dumps(sanitize(value,secrets),ensure_ascii=False)+'\n')

    def request(method, path, body=None, key=None, expected=200, authenticated=True):
        nonlocal last_operation, control_retries
        caller = traceback.extract_stack(limit=2)[0]
        last_operation = {'method':method,'path':path,'file':Path(caller.filename).name,'line':caller.lineno,'function':caller.name}
        headers = {'Content-Type':'application/json'}
        if authenticated: headers['Authorization'] = 'Bearer '+token
        if key: headers['Idempotency-Key'] = key
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
        safe_retry = method == 'GET' or method == 'POST' and (bool(key) or path.endswith('/stop'))
        for attempt in (1,2):
            status = None
            try:
                req = urllib.request.Request(base+path, data=data, method=method, headers=headers)
                try:
                    response = urllib.request.urlopen(req, timeout=20)
                except urllib.error.HTTPError as error:
                    response = error
                with response:
                    status, raw = response.code, response.read(8*1024*1024+1)
                assert len(raw) <= 8*1024*1024, 'API response exceeds bounded evidence budget'
                assert status in (expected if isinstance(expected, tuple) else (expected,)), f'{method} {path}: HTTP {status}, expected {expected}'
                value = json.loads(raw) if raw else {}
                record_control({**last_operation,'attempt':attempt,'outcome':'response','http_status':status,'bytes':len(raw)})
                return value
            except Exception as error:
                cause = getattr(error,'reason',error)
                transient = isinstance(cause,(ConnectionError,TimeoutError)) or isinstance(cause,OSError) and (
                    getattr(cause,'errno',None) in (54,104,110,111,10053,10054,10060,10061) or
                    getattr(cause,'winerror',None) in (10053,10054,10060,10061))
                retry = attempt == 1 and safe_retry and transient
                record_control({**last_operation,'attempt':attempt,'outcome':'error','http_status':status,
                    'error':script_failure(error),'retry_allowed':safe_retry,'retry_scheduled':retry})
                if not retry: raise
                control_retries += 1
                time.sleep(.2)

    def wait(path, terminal, timeout=150):
        deadline = time.monotonic()+timeout
        while time.monotonic() < deadline:
            value = request('GET',path)
            if value['state'] in terminal: return value
            time.sleep(.25)
        raise AssertionError('Owned runtime did not reach terminal state: '+path)

    def observe_task(identity, scenario, prefix=''):
        if identity not in task_ids: task_ids.append(identity)
        task = request('GET','/tasks/'+identity)
        snapshot = request('GET','/tasks/'+identity+'/snapshot')
        report = request('GET','/tasks/'+identity+'/report')
        save(prefix+identity+'-task',task); save(prefix+identity+'-snapshot',snapshot); save(prefix+identity+'-report',report)
        save(prefix+identity+'-points',request('GET','/tasks/'+identity+'/points?limit=3600'))
        assert task['state'] == 'finalized' and report['accounting_sealed'], f'{scenario} {identity}: task not finalized/accounting sealed'
        assert not report['formal_acceptance'] and not report.get('diagnostic_report',False), f'{scenario} {identity}: unexpected formal/diagnostic report'
        counts = snapshot['cumulative']
        assert not snapshot['provisional'] and counts['http_inflight'] == 0 and counts['unfinished'] == 0, f'{scenario} {identity}: final snapshot still provisional/inflight/unfinished'
        assert counts['planned'] == counts['succeeded']+counts['failed']+counts['unfinished']+counts['not_dispatched'], f'{scenario} {identity}: incomplete planned denominator'
        assert counts['completed'] == counts['succeeded']+counts['failed'], f'{scenario} {identity}: completed does not equal success plus failure'
        assert counts['granted']+counts['not_dispatched'] == counts['planned'], f'{scenario} {identity}: granted/unsent population differs from plan'
        assert counts['failed'] == counts['http_429']+counts['http_503']+counts['other_failures'], f'{scenario} {identity}: failure categories omit failures'
        rendered = json.dumps(report,ensure_ascii=False)
        assert all(secret not in rendered for secret in secrets if secret), f'{scenario} {identity}: report leaked runtime credentials'
        assert 'ci-mock-private-input' not in rendered, f'{scenario} {identity}: report leaked private input'
        details = []
        for index in range(1,int(counts['planned'])+1):
            detail = request('GET',f'/tasks/{identity}/requests/{index}')
            details.append(detail)
        save(prefix+identity+'-requests',details)
        stages = [stage for item in details for stage in item.get('mock_stages') or []]
        if scenario == 'backpressure':
            assert any(stage['status'] == 'capacity_rejected' for stage in stages), 'Missing actual Mock capacity rejection'
            assert any(stage.get('queue_rule_ms',0)>0 and stage.get('queue_wall_ms',0)>0 for stage in stages), 'Missing actual Mock queue wait'
        samples = [item.get('sample') or {} for item in details]
        classifications = {
            'http_status_counts':dict(Counter(str(item.get('status','unknown')) for item in samples)),
            'terminal_class_counts':dict(Counter(item.get('terminal_class') or 'unknown' for item in samples)),
            'transport_error_class_counts':dict(Counter(item.get('transport_error_class') or 'none_or_unobserved' for item in samples))}
        return counts, stages, classifications

    def discover_comparison_tasks():
        complete = True
        for identity in comparison_ids:
            try:
                comparison = request('GET','/mock-demo/comparisons/'+identity)
                save('final-comparison-'+identity,comparison)
                for field in ('direct_task_id','gateway_task_id'):
                    task_id = comparison.get(field)
                    if task_id and task_id not in task_ids: task_ids.append(task_id)
            except Exception as error:
                complete = False
                association_errors.append({'comparison_id':identity,'error':script_failure(error)})
        return complete

    try:
        stdout = (private/'manager.stdout.log').open('wb')
        stderr = (private/'manager.stderr.log').open('wb')
        process = subprocess.Popen([str(manager),'-desktop-mock','-desktop-state',str(state),'-desktop-bundle',str(bundle)],
                                   stdout=stdout,stderr=stderr,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        deadline = time.monotonic()+45
        descriptor = None
        while time.monotonic() < deadline:
            assert process.poll() is None, 'Installed manager exited during bootstrap'
            try:
                descriptor = json.loads((state/'runtime.json').read_text())
                if descriptor.get('state') == 'ready': break
            except (FileNotFoundError,ValueError): pass
            time.sleep(.2)
        assert descriptor and descriptor['state'] == 'ready', 'Installed runtime did not publish a ready descriptor'
        assert descriptor['manager_pid'] == process.pid and descriptor['version'] == '0.3.0', 'Ready descriptor PID/version does not match launched manager'
        token = Path(descriptor['management_token_file']).read_text().strip()
        config = json.loads((state/'manager.json').read_text())
        secrets = [Path(config[key]).read_text().strip() for key in ('management_token_file','gateway_key_file','gateway_admin_key_file')]
        base = descriptor['manager_url']+'/api/v1'
        request('GET','/health',expected=401,authenticated=False)
        health = request('GET','/health'); cap = request('GET','/mock-demo/capabilities')
        assert cap['available'] and cap['runtime_owned'] and not health['standard_start_enabled'], 'Runtime capability unavailable/unowned or formal execution unexpectedly enabled'
        checks.append('installed_runtime_private_bootstrap_authentication_and_capability')
        save('runtime-identity',{'source_commit':manifest['source_commit'],'manifest':manifest,
             'manager_pid':process.pid,'gateway_pid':descriptor['gateway_pid'],'health':health,'capabilities':cap})
        base_request = {'mode':'mock','kind':'custom','model':cap['model_id'],'concurrency':2,'duration_seconds':8,
            'inputs':['ci-mock-private-input-a','ci-mock-private-input-b'],
            'mock_config':{'preset':'轻量正常服务','seed':20261102,'prefill_ms':80,'decode_ms':2,
                'tokens_min':20,'tokens_max':24,'batch_threshold':0,'batch_slope':0,'batch_max':1,
                'queue_threshold':16,'queue_slope_ms':80,'queue_cap_ms':1000,'prefix_cache_capacity':0,
                'prefix_hit_factor':.25,'max_inflight':200,'error_rate':0,'overload_rate':0,'unavailable_rate':0},
            'mock_demo':{'scenario':'normal','path':'direct','max_requests':16,'repeat_ratio':0}}
        before_limits = {path: request('GET',path) for path in ('/tasks?limit=50','/mock-demo/comparisons')}
        for field, value in (('concurrency',-1),('concurrency',int(cap['max_concurrency'])+1),('duration_seconds',-1),('inputs',[])):
            request('POST','/mock-demo/preview',{**base_request,field:value},expected=400)
        request('POST','/mock-demo/preview',{**base_request,'mock_demo':{**base_request['mock_demo'],'max_requests':int(cap['max_requests'])+1}},expected=400)
        request('POST','/mock-demo/preview',{**base_request,'mock_config':{**base_request['mock_config'],'unavailable_rate':1.01}},expected=400)
        after_limits = {path: request('GET',path) for path in before_limits}
        assert all({item['id'] for item in before_limits[path]['items']} ==
                   {item['id'] for item in after_limits[path]['items']} for path in before_limits), 'Invalid preview created a task or comparison'
        save('limits-populations',{'before':before_limits,'after':after_limits})
        checks.append('limits_reject_without_task_or_comparison_creation')
        for scenario in requested_scenarios:
            population = 64 if scenario == 'failure' else 16
            body = {**base_request,'mock_config':dict(base_request['mock_config']),
                    'mock_demo':{**base_request['mock_demo'],'scenario':scenario,'max_requests':population,'repeat_ratio':.5 if scenario=='cache' else 0}}
            if scenario == 'backpressure':
                body['concurrency']=8
                body['mock_config'].update(max_inflight=2,queue_threshold=1,queue_slope_ms=200,prefill_ms=150)
            if scenario == 'failure':
                body['duration_seconds']=30
                body['mock_config'].update(error_rate=.2,overload_rate=.3,unavailable_rate=.3)
            preview = request('POST','/mock-demo/preview',body)
            plan = preview['plan']
            assert plan['planned'] == population and plan['new_requests']+plan['repeat_requests'] == population, scenario+': preview changed NEW/REPEAT population'
            assert len(plan['entries']) == population and len({item['index'] for item in plan['entries']}) == population, scenario+': missing/duplicate preview entries'
            save(scenario+'-preview',preview)
            normalized = preview['normalized_request']
            comparison = request('POST','/mock-demo/comparisons',normalized,'ci-demo-'+scenario,expected=(200,201))
            identity = comparison['id']; comparison_ids.append(identity)
            repeated = request('POST','/mock-demo/comparisons',normalized,'ci-demo-'+scenario,expected=(200,201))
            assert repeated['id'] == identity, scenario+': idempotent comparison created a second identity'
            comparison = wait('/mock-demo/comparisons/'+identity,('finalized','failed','stopped','interrupted'))
            save(scenario+'-comparison',comparison)
            assert comparison['state'] == 'finalized' and not comparison['formal_acceptance'], scenario+': comparison not finalized or incorrectly marked formal'
            assert comparison['plan_sha256'] == plan['plan_sha256'], scenario+': comparison plan differs from preview'
            arms = [observe_task(comparison[key],scenario) for key in ('direct_task_id','gateway_task_id')]
            assert all(arm[0]['planned'] == population for arm in arms), scenario+': arm planned population differs from preview'
            if scenario in ('normal','cache'):
                assert comparison['comparable'], scenario+': comparison not comparable: '+str(comparison.get('reasons'))
                assert all(arm[0]['failed'] == 0 and arm[0]['succeeded'] == population for arm in arms), scenario+': expected complete successful arms'
            elif not comparison['comparable']:
                assert comparison['reasons'] and all(value is None for value in comparison['improvement_percent'].values()), scenario+': incomparable arms lack reasons or retain improvement values'
            if scenario == 'failure':
                observed = {}
                for name, (counts, stages, classifications) in zip(('direct','gateway'),arms):
                    observed[name] = {'task_id':comparison[name+'_task_id'],'cumulative':counts,
                        'mock_stage_count':len(stages),'mock_stage_status_counts':dict(Counter(stage['status'] for stage in stages)),
                        **classifications}
                save('failure-observations',{'schema':'routecache_mock_failure_observations_v1','source_commit':manifest['source_commit'],
                    'comparison_id':identity,'plan_sha256':comparison['plan_sha256'],'arms':observed,
                    'comparable':comparison['comparable'],'reasons':comparison['reasons'],
                    'improvement_percent':comparison['improvement_percent'],'formal_acceptance':False,
                    'gateway_cause_verified':False,'gateway_cause_note':'Actual HTTP classes are retained. Routing rejection, circuit breaking or error translation may change gateway statuses; these samples alone do not establish their cause.'})
                direct, stages, _ = arms[0]
                assert direct['http_429'] > 0 and direct['http_503'] > 0 and direct['failed'] > 0, 'failure direct: controlled 429 and 503 were not both observed'
                assert any(stage['status']=='injected_503' for stage in stages), 'failure direct: actual injected_503 Mock stage missing'
                gateway, _, classes = arms[1]
                assert gateway['failed'] > 0 and any(status.isdigit() and int(status) > 0 and status != '200' and count > 0 for status,count in classes['http_status_counts'].items()), 'failure gateway: no actual non200 HTTP failure observed'
                for name, values in observed.items():
                    assert sum(values['http_status_counts'].values()) == population, 'failure '+name+': request status population does not match full plan'
                    assert values['http_status_counts'].get('429',0) == values['cumulative']['http_429'], 'failure '+name+': HTTP 429 classification differs from snapshot'
                    assert values['http_status_counts'].get('503',0) == values['cumulative']['http_503'], 'failure '+name+': HTTP 503 classification differs from snapshot'
            checks.append(scenario+'_direct_gateway_serial_complete_denominators')
        long_request = {**base_request,'duration_seconds':30,'mock_demo':{**base_request['mock_demo'],'max_requests':64}}
        comparison = request('POST','/mock-demo/comparisons',long_request,'ci-demo-stop',expected=(200,201))
        comparison_ids.append(comparison['id'])
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            comparison=request('GET','/mock-demo/comparisons/'+comparison['id'])
            if comparison.get('direct_task_id'):break
            time.sleep(.2)
        assert comparison.get('direct_task_id'), 'No task started for stop/drain verification'
        time.sleep(.3)
        request('POST','/mock-demo/comparisons/'+comparison['id']+'/stop',{})
        request('POST','/mock-demo/comparisons/'+comparison['id']+'/stop',{})
        stopped=wait('/mock-demo/comparisons/'+comparison['id'],('stopped','failed','interrupted'))
        save('stop-comparison',stopped)
        assert stopped['state']=='stopped' and not stopped.get('gateway_task_id') and not stopped['comparable'], 'Stop did not preserve stopped/incomparable state or launched second arm'
        observe_task(stopped['direct_task_id'],'stop')
        checks.append('idempotent_stop_drain_preserves_unsent_and_never_launches_second_arm')
        history=request('GET','/tasks?limit=50')
        assert set(task_ids).issubset({item['id'] for item in history['items']}), 'Finalized tasks missing from history'
        save('history',history)
        checks.append('history_and_sanitized_report_export')
        request('POST','/mock-demo/runtime/shutdown',{},expected=202)
        process.wait(timeout=30)
        assert process.returncode == 0 and not (state/'runtime.json').exists(), 'Idle shutdown did not exit cleanly/remove owned descriptor'
        previous_pid=process.pid
        process=subprocess.Popen([str(manager),'-desktop-mock','-desktop-state',str(state),'-desktop-bundle',str(bundle)],
                                 stdout=stdout,stderr=stderr,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        deadline=time.monotonic()+45
        descriptor=None
        while time.monotonic()<deadline:
            assert process.poll() is None, 'Installed runtime restart failed'
            try:
                descriptor=json.loads((state/'runtime.json').read_text())
                if descriptor.get('state')=='ready' and descriptor.get('manager_pid')==process.pid:break
            except (FileNotFoundError,ValueError):pass
            time.sleep(.2)
        assert descriptor and descriptor['manager_pid']==process.pid and descriptor['state']=='ready', 'Restart did not publish new manager identity as ready'
        token=Path(descriptor['management_token_file']).read_text().strip()
        config=json.loads((state/'manager.json').read_text())
        secrets.extend(Path(config[key]).read_text().strip() for key in ('management_token_file','gateway_key_file','gateway_admin_key_file'))
        base=descriptor['manager_url']+'/api/v1'
        restarted_history=request('GET','/tasks?limit=50')
        assert set(task_ids).issubset({item['id'] for item in restarted_history['items']}), 'Restart lost original task identities'
        persisted=request('GET','/mock-demo/comparisons')
        assert set(comparison_ids).issubset({item['id'] for item in persisted['items']}), 'Restart lost original comparison identities'
        save('restarted-history',{'previous_manager_pid':previous_pid,'manager_pid':process.pid,
                                  'tasks':restarted_history,'comparisons':persisted})
        checks.append('actual_manager_process_restart_preserves_task_and_comparison_history')
    except Exception as error:
        failure=script_failure(error)
    finally:
        if base and token:
            discover_comparison_tasks()
            for identity in comparison_ids:
                try: request('POST','/mock-demo/comparisons/'+identity+'/stop',{})
                except Exception: pass
            for identity in task_ids:
                try: request('POST','/tasks/'+identity+'/stop',{})
                except Exception: pass
            try:
                deadline=time.monotonic()+125
                idle=False
                while time.monotonic()<deadline:
                    health=request('GET','/health')
                    if not health['resource_busy'] and not health['reconciliation_required']:
                        idle=True
                        break
                    time.sleep(.5)
                assert idle, 'Cleanup did not establish an idle/reconciled owned runtime'
                associations_complete=discover_comparison_tasks()
                for identity in task_ids:
                    try:
                        counts, stages, classifications=observe_task(identity,'final-audit','final-audit-')
                        task_audits.append({'task_id':identity,'success':True,'cumulative':counts,
                            'mock_stage_count':len(stages),**classifications,
                            'evidence_prefix':'final-audit-'+identity})
                    except Exception as error:
                        task_audits.append({'task_id':identity,'success':False,'error':script_failure(error)})
                task_audit_complete=associations_complete and all(item['success'] for item in task_audits) and len(task_audits)==len(task_ids)
                save('complete-task-audit',{'schema':'routecache_all_owned_demo_task_audit_v1',
                    'success':task_audit_complete,'source_commit':manifest['source_commit'],
                    'comparison_ids':comparison_ids,'task_ids':task_ids,'tasks':task_audits,
                    'association_errors':association_errors,'diagnostics_collector_limit_does_not_limit_this_audit':True})
                if not task_audit_complete and failure is None:
                    failure={'type':'IncompleteTaskAudit','message':'A comparison identity or complete sealed task evidence could not be verified; inspect complete-task-audit.json'}
                collect_task_evidence(state/'manager.json',state/'resource.json',evidence/'task-diagnostics',task_ids)
                request('POST','/mock-demo/runtime/shutdown',{},expected=202)
                process.wait(timeout=30)
                cleanup=process.returncode == 0 and not (state/'runtime.json').exists()
            except Exception as error:
                cleanup_error=script_failure(error)
                save('cleanup-error',cleanup_error)
                if failure is None: failure=cleanup_error
        save('mock-demo-http-receipt',{'schema':'routecache_mock_demo_http_receipt_v1','version':'0.3.0',
             'source_commit':manifest['source_commit'],'success':failure is None and cleanup and task_audit_complete,
             'validator_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
             'controls_only':args.controls_only,'requested_scenarios':requested_scenarios,
             'control_http_attempts_file':'control-http-attempts.jsonl','control_http_retries':control_retries,
             'complete_task_audit':task_audit_complete,
             'checks_passed':checks,'failure':failure,'cleanup_audited_idle':cleanup,
             'task_ids':task_ids,'comparison_ids':comparison_ids,'formal_acceptance':False,
             'performance_target_verdict':'not_assessed','real_model_gpu_tokenizer':'not_used'})
        for name in ('stdout','stderr'):
            path=private/('manager.'+name+'.log')
            if path.exists():
                (evidence/path.name).write_text(sanitize(path.read_text(errors='replace'),secrets),encoding='utf-8')
    if failure or not cleanup or not task_audit_complete:
        raise SystemExit('Installed Mock demo validation failed; inspect retained actual receipts')


if __name__ == '__main__':
    main()
