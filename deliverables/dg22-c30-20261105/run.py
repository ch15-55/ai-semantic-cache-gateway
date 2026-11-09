"""Dedicated C30/w4/RP2 adapter. Never calls the C64 activation entrypoint."""
from pathlib import Path
import ast
import copy
import importlib.util
import json
import inspect
import os
import sys
import time

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BASE = HERE.parent
OLD = BASE/'scheduler-followup-20261105/native-dg22'
CAMPAIGN = BASE/'dg30n'
SCOPE = 'native_C30_w4_RP2_DG22_ABBA_v1'
ORDER = ('B24','DG22','DG22','B24')
GIB = 1024**3
PREARM = int(13.5*GIB)
NATIVE_START = 12*GIB
RUNTIME = int(7.5*GIB)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


# Import only static supervision/configuration/lifecycle definitions. Its CLI
# main block is not executed, and its C64 execute()/prepare() are not called.
retained = load('_C30_retained_static_DG22', OLD/'run.py')
run = retained.run
retained.HERE = HERE
retained.CAMPAIGN = CAMPAIGN
retained.prior.RUNTIME = HERE/'candidate-runtime.json'
retained.prior.SOURCE_SEAL = HERE/'source-candidate.json'
run.HERE = HERE
run.CAMPAIGN = CAMPAIGN
run.PLAN = HERE/'plan.json'
run.ORDER = ORDER
run.SCOPE = SCOPE


def tier(concurrency):
    if type(concurrency) is not int or concurrency != 30:
        raise ValueError('Only the registered C30/w4/RP2 tier is authorized')
    return {'C':30,'workers':4,'record_processors':2,'cap':6000,'duration':60,'grace':120}


run.c.LEVELS = (30,)
run.c.tier = tier
run.c.tag = lambda value: 'c030-dg22-w4-rp2' if tier(value) else None
original_runner_source = run.c.runner_source


def runner_source(concurrency=30):
    tier(concurrency)
    source = original_runner_source(concurrency)
    source = source.replace('c064','c030').replace('C64','C30')
    source = retained.prior.once(source,
        'def command(info, out, inputs, count=8192, concurrency=1024, workers=16):',
        'def command(info, out, inputs, count=6000, concurrency=30, workers=4):')
    source = retained.prior.once(source,"'--record-processors', '4'","'--record-processors', '2'")
    source = source.replace('nonscore_c030_native60_route_b_staged_DO_v24_attempt2', SCOPE)
    source = retained.prior.once(source,"'capacity': 1024, 'concurrency': concurrency,",
      "'capacity': 1024, 'concurrency': concurrency, 'workers': workers, 'record_processors': 2,")
    if "count, concurrency, workers = (6000, 30, 4)" not in source or 'c064' in source:
        raise RuntimeError('Generated runner has not become exclusively C30/w4/RP2')
    return source


run.c.runner_source = runner_source


def timed_command(info, out, inputs, count=6000, concurrency=30, workers=4):
    tier(concurrency)
    if type(count) is not int or count != 6000 or type(workers) is not int or workers != 4:
        raise ValueError('C30 cap/workers drift')
    import acquire_timeout_diagnostic_runner_v4 as frozen
    argv = frozen.command(info,out,inputs,count,concurrency,workers)
    argv[argv.index('--record-processors')+1] = '2'
    argv[argv.index('--log-level')+1] = 'NOTICE'
    return argv+['--benchmark-duration','60','--benchmark-grace-period','120']


def validate_cli(argv, concurrency=30):
    tier(concurrency)
    checks.validate_cli_values(argv)
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _,bound,unused = app.parse_args(argv[2:],exit_on_error=False,print_error=False)
    cli = bound.arguments['cli_config']
    cfg = resolve_config(cli,cli.config_file).benchmark
    phases = cfg.get_profiling_phases()
    phase = phases[0]
    dataset = cfg.get_default_dataset()
    if (unused or len(phases)!=1 or str(phase.type)!='concurrency' or
        (phase.requests,phase.concurrency,phase.duration,phase.grace_period)!=(6000,30,60,120) or
        phase.sessions is not None or phase.prefill_concurrency is not None or phase.adaptive_scale or
        cfg.runtime.workers!=4 or cfg.runtime.record_processors!=2 or str(cli.log_level)!='NOTICE' or
        str(dataset.sampling)!='sequential' or str(dataset.format)!='mooncake_trace' or
        not cli.disable_auto_fixed_schedule or str(dataset.cache_bust.target)!='none'):
        raise ValueError('Resolved AIPerf configuration is not exactly C30/w4/RP2/60s')
    return {'passed':True,'concurrency':30,'workers':4,'record_processors':2,'duration':60,'offline_only':True}


run.c.timed_command = timed_command
run.c.validate_cli = validate_cli
checks = load('dg22_c30_verify', HERE/'verify.py')
checks.configure(retained)
identity = load('dg22_c30_service_identity', HERE/'service_identity.py')
checks.WORKER_WITNESS = lambda batch, ids: identity.verify(batch, ids, workers=4, record_processors=2)
original_local_runner = run.c.local_runner


def local_runner(root, concurrency=30):
    tier(concurrency)
    module = original_local_runner(root, concurrency)
    module.command = timed_command
    previous_environment = module.environment
    module.environment = lambda out: identity.bindenv(out, previous_environment(out))
    return module


run.c.local_runner = local_runner


def required_memory(stage, scope=SCOPE):
    if scope != SCOPE:
        raise ValueError('New memory rules apply only to registered C30 scope')
    from admission import LIMITS
    registered = {'prearm':PREARM,'fresh':PREARM,'native_start':NATIVE_START,'runtime':RUNTIME}
    if stage not in registered:
        raise ValueError('Unknown resource stage')
    broader = (LIMITS['prestart_memory_floor_bytes'] if stage != 'runtime' else
               LIMITS['memory_floor_bytes']+LIMITS['next_action_memory_reserve_bytes'])
    return max(registered[stage],broader)


def admission():
    value = run.read(HERE/'native-admission.json')
    if any(value.get(k) is not True for k in ('root_admitted','online_tests_passed','only_routing_difference')):
        raise RuntimeError('Root C30 source/config admission absent')
    for key, expected in {'scope':SCOPE,'concurrency':30,'workers':4,'record_processors':2,'issue_seconds':60}.items():
        if value.get(key) != expected:
            raise RuntimeError('Fresh C30 admission/layout mismatch: '+key)
    assert value['source_seal_sha256'] == run.sha(HERE/'source-candidate.json')
    assert value['runtime_sha256'] == run.sha(HERE/'candidate-runtime.json')
    receipt = Path(value['budget_receipt'])
    assert run.sha(receipt) == value['budget_receipt_sha256']
    budget = run.read(receipt)
    if budget.get('kind') != 'NEW_SEPARATE_RESERVATION_FROM_UNRESERVED':
        raise RuntimeError('This plan requires its own allocation; no double-use/implicit transfer')
    assert budget['new_scope'] == SCOPE and budget['C30_new_reserved_seconds'] == 1000
    assert budget['C64_pending_seconds'] == 1000 and budget['same_reservation_promised_twice'] is False
    return value


retained.admission = admission
original_graph = retained.graph


def graph(kind):
    tier(30)
    return original_graph(kind)


run.graph = graph


def owned_memory(root):
    """Actual live PID+creation identities from this arm's process lifecycle."""
    import psutil
    path = Path(root)/'c030/nt/lifecycle.jsonl'
    samples = {}
    controller = psutil.Process(os.getpid())
    cpu = controller.cpu_times()
    samples[controller.pid,controller.create_time()] = {'pid':controller.pid,'create_time':controller.create_time(),
        'role':'controller_capture','rss':controller.memory_info().rss,'cpu_seconds':cpu.user+cpu.system}
    if path.exists():
        for line in path.read_text('utf-8').splitlines():
            row = json.loads(line)
            if row.get('event') != 'PROCESS_STARTED':
                continue
            try:
                proc = psutil.Process(row['pid'])
                creation = proc.create_time()
                if abs(creation-row['create_time']) > .001:
                    continue
                cpu = proc.cpu_times()
                samples[proc.pid,creation] = {'pid':proc.pid,'create_time':creation,'role':row['name'],
                      'rss':proc.memory_info().rss,'cpu_seconds':cpu.user+cpu.system}
            except (psutil.NoSuchProcess,psutil.AccessDenied):
                continue
    return list(samples.values())


def memory_sample(root):
    return {'at_utc':run.utc(),'available':run.psutil.virtual_memory().available,
            'owned_processes':owned_memory(root),'scope':SCOPE,
            'evidence_source':'Actual PID+creation from this arm lifecycle; [] before any owned service starts'}


def validate_gate_location(root, path=None):
    root = Path(root).resolve()
    if root.parent != CAMPAIGN.resolve() or root.name not in {'a01','a02','a03','a04'}:
        raise ValueError('C30 memory rule cannot be used for an old campaign')
    if path is not None:
        target = Path(path).resolve()
        if not target.is_relative_to(root) or target.parent.name != 'c030-gateway':
            raise ValueError('Native-start memory receipt must belong to this C30 arm')
    return True


def headroom(root, path):
    validate_gate_location(root, path)
    value = memory_sample(root)
    floor = required_memory('native_start')
    value.update(required=floor,stage='services_ready_before_native_Popen')
    observed = {p['role'] for p in value['owned_processes']}
    value['expected_live_owned_roles'] = ['controller_capture','gateway','mock','mock-slow']
    value['owned_RSS_identity_complete'] = observed == set(value['expected_live_owned_roles']) and len(value['owned_processes']) == 4
    run.save(path,value)
    if not value['owned_RSS_identity_complete']:
        raise RuntimeError('C30 native-start owned PID/creation/RSS evidence incomplete')
    if value['available'] < floor:
        raise RuntimeError('C30 services-ready native-start12GiB gate denied')


def verify_frozen():
    admission()
    plan,g = retained.verify_frozen()
    if (plan.get('schema'),plan.get('concurrency'),plan.get('workers'),plan.get('record_processors'),plan.get('issue_seconds')) != (SCOPE,30,4,2,60):
        raise RuntimeError('C30 plan identity mismatch')
    return plan,g


run.verify_frozen = verify_frozen


def preflight(root, remaining):
    validate_gate_location(root)
    plan,g = verify_frozen()
    samples = []
    start = time.monotonic()
    for i in range(7):
        sample = memory_sample(root)
        samples.append(sample)
        if sample['available'] < required_memory('prearm'):
            run.save(Path(root)/'stable-headroom.json',{'passed':False,'required':PREARM,'samples':samples,'scope':SCOPE})
            raise RuntimeError('C30 prearm stable13.5GiB gate denied; no app intervention')
        if i < 6:
            time.sleep(5)
    run.save(Path(root)/'stable-headroom.json',{'passed':True,'required':PREARM,'samples':samples,'seconds':time.monotonic()-start,'scope':SCOPE})
    conflicts = [p.info for p in run.psutil.process_iter(['pid','name'])
                 if (p.info['name'] or '').lower() in {'go.exe','compile.exe','link.exe','aiperf.exe'}]
    if conflicts:
        raise RuntimeError('Concurrent build/test/load; no takeover: '+repr(conflicts))
    stock = run.inventory(run.frozen_roots(BASE/'constraints-audit.json'))
    forecast = plan['active_prediction_bytes']+(remaining-1)*plan['closed_arm_bound_bytes']+plan['report_reserve_bytes']
    # Preserve the old C64 pending1000 independently, plus this C30 remainder.
    reserved = remaining*250+14640+1000
    fresh = memory_sample(root)
    verdict = run.check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],
                        projected_bytes=forecast,available_memory_bytes=fresh['available'],
                        free_disk_bytes=run.psutil.disk_usage(BASE.anchor).free,charged_seconds=g.bench.charged(),
                        reserved_seconds=reserved,candidate_slots_consumed=2,candidate_slot=3)
    verdict.update(at_utc=run.utc(),inventory=stock,forecast_bytes=forecast,remaining=remaining,
                   charge=g.bench.charged(),protected_seconds=14640,fresh_memory=fresh,
                   required_prearm_bytes=PREARM,scope=SCOPE,old_C64_deferred_reserve_seconds=1000)
    run.save(Path(root)/'admission.json',verdict)
    if stock['errors'] or not verdict['admitted'] or fresh['available'] < required_memory('fresh'):
        raise RuntimeError('Fresh C30 resource/budget admission denied: '+repr(verdict['failures']))
    return g


run.preflight = preflight
run.headroom = headroom
# Compile only the original generic supervisor function with pinned C30 changes.
source = (BASE/'overhead-c64-20261105/run.py').read_text('utf-8')
tree = ast.parse(source)
source = ast.get_source_segment(source,next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='execute_one'))
for before,after in (('tier=64','tier=30'),("root / 'c064'","root / 'c030'"),
 ('c.local_runner(root, 64)','c.local_runner(root, 30)'),("f'batches/c064-{role}'","f'batches/c030-{role}'"),
 ('concurrency=64','concurrency=30'),('from matrix_timed_verify_v5 import verify','from dg22_c30_verify import verify'),
 ('closure = c.parent_gate.native_parent_closure(batch)','closure = _C30_NATIVE_CLOSURE(batch)'),
 ('from record_end_observation_gate_v2 import verify as marker_verify','from dg22_c30_verify import marker_verify')):
    source = retained.prior.once(source,before,after)
anchor = "            physical = engine.cost.verify(batch, result, role)"
source = retained.prior.once(source,anchor,"            _C30_LAYOUT(batch, result, marker)\n"+anchor)
run._C30_NATIVE_CLOSURE = checks.native_parent_closure
run._C30_LAYOUT = checks.layout
exec(compile(source,__file__+'::C30-supervisor-only','exec'),run.__dict__)


def prepare():
    admission()
    if run.PLAN.exists() or CAMPAIGN.exists():
        raise FileExistsError('Never reuse C30 plan/campaign')
    identity = retained.prior.runtime()
    source = run.read(HERE/'source-candidate.json')
    reg = run.read(HERE/'preregistration.json')
    old = run.read(OLD/'plan.json')
    initial = graph('B24').bench.charged()
    if initial+1000+1000+14640 > 86400:
        raise RuntimeError('Insufficient unreserved C30 budget without old reserve reuse')
    CAMPAIGN.mkdir()
    import shutil
    shutil.copytree(BASE/'dg22n/data',CAMPAIGN/'data')
    for name in ('requests.jsonl','labels.jsonl','workload-audit.json'):
        assert run.sha(CAMPAIGN/'data'/name) == run.sha(BASE/'dg22n/data'/name)
    plan = copy.deepcopy(old)
    for key in ('candidate_sha256','binary_sha256','old_infra2_plan_sha256'):
        plan.pop(key,None)
    plan.update(schema=SCOPE,at_utc=run.utc(),order=list(ORDER),campaign_root=str(CAMPAIGN),
      concurrency=30,workers=4,record_processors=2,issue_seconds=60,initial_charge_seconds=initial,
      total_precharge_seconds=1000,runtime=identity,acceptance=reg,
      source_seal_sha256=run.sha(HERE/'source-candidate.json'),candidate_binary_sha256=identity['candidate']['sha256'],
      control_binary_sha256=identity['control']['sha256'],mock_binary_sha256=identity['mock']['sha256'],
      memory_gates=reg['memory'],prearm_stable_memory_bytes=PREARM,native_start_memory_bytes=NATIVE_START,
      runtime_memory_floor_bytes=RUNTIME,old_C64_deferred_reservation_seconds=1000,
      input_sha256=run.sha(CAMPAIGN/'data/requests.jsonl'),labels_sha256=run.sha(CAMPAIGN/'data/labels.jsonl'),
      generated_runner_sha256=run.hashlib.sha256(runner_source(30).encode()).hexdigest(),
      standalone_C30=True,not_C64_acceptance=True)
    paths = [HERE/name for name in ('run.py','verify.py','test-runner.py','report.py','evaluate.py','test-report.py',
      'preregistration.json','candidate-runtime.json','source-candidate.json','native-admission.json',
      'budget-reservation.json','memory-audit.json','independent-c30-review.json','runner-freeze.json',
      'service_identity.py','identity_shim/sitecustomize.py','test-service-identity.py','identity-import-smoke.json')]
    base_service = importlib.util.find_spec('aiperf.common.base_service')
    if base_service is None or base_service.origin is None:
        raise RuntimeError('Installed AIPerf BaseService source binding unavailable')
    paths.append(Path(base_service.origin))
    paths += [Path(identity[k]['path']) for k in ('control','candidate','mock')]
    paths += [Path(source['source_root'])/name for name in source['candidate_source_files']]
    paths += [CAMPAIGN/'data'/name for name in ('requests.jsonl','labels.jsonl','workload-audit.json')]
    plan['files'].update({str(p):run.sha(p) for p in paths})
    run.save(run.PLAN,plan)
    for index,kind in enumerate(ORDER,1):
        root = CAMPAIGN/f'a{index:02d}'
        root.mkdir()
        protocol = copy.deepcopy(run.read(BASE/f'dg22n/a{index:02d}/protocol.json'))
        binary = identity['control' if kind=='B24' else 'candidate']
        protocol.update(scope=SCOPE,arm_kind=kind,experiment_number=index,routing='dynamic',
          concurrency=30,workers=4,record_processors=2,requests_per_arm=6000,
          tier=tier(30),schema='DG22_C30_w4_RP2_native_protocol_v1',
          input_file=str(CAMPAIGN/'data/requests.jsonl'),labels_file=str(CAMPAIGN/'data/labels.jsonl'),
          plan_sha256=run.sha(run.PLAN),runtime_variant=kind,candidate=binary,runtime_binary_sha256=binary['sha256'])
        preview = timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline',
                                  'model':'DeepSeek33BV3'},root/'preview-not-created',CAMPAIGN/'data/requests.jsonl',6000,30,4)
        protocol.update(native_cli=preview,native_cli_resolved=validate_cli(preview,30),
                        stack_root=str(root/'c030'),checkpoint_file=str(root/'checkpoint-c030-dg22-w4-rp2.json'),
                        native_start_headroom_bytes=NATIVE_START)
        protocol['script_sha256'].update({str(HERE/'run.py'):run.sha(HERE/'run.py'),str(HERE/'verify.py'):run.sha(HERE/'verify.py')})
        run.save(root/'protocol.json',protocol)
    verify_frozen()
    print(json.dumps({'prepared':True,'scope':SCOPE,'C':30,'workers':4,'RP':2,'initial':initial,'new_reserved':1000,'old_deferred':1000}))


def execute(index):
    verify_frozen()
    stop = HERE/'plan-stop.json'
    if stop.exists():
        value = run.read(stop)
        if value.get('scope') == SCOPE and value.get('no_further_native_arms') is True:
            raise RuntimeError('C30 plan explicitly stopped; no further activation')
    if index > 1:
        previous = CAMPAIGN/f'a{index-1:02d}'
        recovered = previous/'revalidated-v1.json'
        if run.read(previous/'result.json')['state'] != 'complete' and not (recovered.exists() and run.read(recovered).get('passed') is True):
            raise RuntimeError('Previous C30 arm unresolved; no retry or layout adjustment')
    run.execute_one(index)


# Recovery has no service/load entrypoint and retains the original failed
# result. It reruns the complete C30/4/2 gates over the same native exports.
recovery_source = inspect.getsource(retained.recover)
recovery_source = recovery_source.replace('c064-gateway','c030-gateway').replace('c064/nt','c030/nt').replace('concurrency=64','concurrency=30')
recovery_source = retained.prior.once(recovery_source,
    'from record_end_observation_gate_v2 import verify as marker_verify',
    'from dg22_c30_verify import marker_verify')
recovery_source = retained.prior.once(recovery_source,
    'closure = run.c.parent_gate.native_parent_closure(batch)',
    'closure = _C30_NATIVE_CLOSURE(batch)')
recovery_source = retained.prior.once(recovery_source,
    "            physical = run.engine.cost.verify(batch, result, 'gateway')",
    "            _C30_LAYOUT(batch, result, marker)\n            physical = run.engine.cost.verify(batch, result, 'gateway')")
context = dict(retained.__dict__)
context.update(verify_frozen=verify_frozen,HERE=HERE,CAMPAIGN=CAMPAIGN,
               gates=type('C30Gates',(),{'verify':staticmethod(checks.verify)}),
               _C30_NATIVE_CLOSURE=checks.native_parent_closure,_C30_LAYOUT=checks.layout)
exec(compile(recovery_source,__file__+'::C30-existing-data-recovery','exec'),context)
recover = context['recover']


if __name__ == '__main__':
    action = sys.argv[1]
    if action=='check':
        print(json.dumps({'scope':SCOPE,'tier':tier(30),'generated_runner_C30':True,'activation':False}))
    elif action=='prepare':
        prepare()
    elif action=='verify':
        plan,g=verify_frozen();print(json.dumps({'frozen':True,'C':30,'charged':g.bench.charged()}))
    elif action=='activate':
        index=int(sys.argv[2]);assert index in (1,2,3,4);execute(index)
    elif action=='recover':
        index=int(sys.argv[2]);assert index in (1,2,3,4);recover(index)
    else:
        raise ValueError('check | prepare | verify | activate 1..4; C64 is not supported')
