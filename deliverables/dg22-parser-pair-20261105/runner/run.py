"""Native C30 DG22/full-cache O/P/P/O, retaining proven controllers/gates.

Import creates no campaign, process, network request or ledger entry.
Only explicit activation after root admission can start native work.
"""
from pathlib import Path
import ast
import copy
import importlib.util
import json
import sys

sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
TASK=HERE.parent
BASE=TASK.parent
SCOPE='native_C30_DG22_full_cache_retained_parser_OPPO_v1'
CAMPAIGN=BASE/'dp30v1'
ORDER=('O','P','P','O')
VARIANTS={'O':('DG22',True),'P':('DG22',True)}
NORMALIZED_D='a89bdf950543b85c0f7e954acda2fbf4dbabe0506b3c94acbbbc28381becd92a'
ORIGINAL_GATEWAY_SHA='8337d4dfa68ab23ee6bac1430409fa35c4d10c7c7aa32743a36155496aae09e2'
PARENT_RUNNER=BASE/'dg22-cache-c30-infra2-20261105/runner'


def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec)
    sys.modules[name]=m;spec.loader.exec_module(m);return m


retained=load('_parser_pair_retained_native_infra2',PARENT_RUNNER/'run.py')
core=retained.core
parent=core.parent
run=core.run
core.VARIANTS.update(VARIANTS)
_fixture_binaries=None


def verify_build_receipt(receipt_path,records):
    receipt_path=Path(receipt_path)
    if receipt_path.resolve()!=TASK/'prepare/build-receipt.json':raise RuntimeError('Wrong production build receipt path')
    receipt=run.read(receipt_path)
    if (receipt.get('schema')!='DG22_parser_pair_production_build_receipt_v1' or receipt.get('state')!='complete' or
        receipt.get('all_production_input_sha_before_after_equal') is not True or receipt.get('module_cache_unchanged') is not True or
        receipt.get('source_before')!=receipt.get('source_after')):
        raise RuntimeError('Real successful immutable paired production build receipt required')
    binding=receipt['build_inputs'];manifest_path=TASK/'prepare/build-inputs-v2.json'
    if Path(binding['path']).resolve()!=manifest_path or run.sha(manifest_path)!=binding['sha256']:
        raise RuntimeError('Production input manifest binding changed')
    manifest=run.read(manifest_path)
    if manifest.get('source')!=receipt['source_before'] or manifest.get('expected_original_gateway_sha256')!=ORIGINAL_GATEWAY_SHA:
        raise RuntimeError('Build receipt source inputs differ from the frozen manifest')
    if manifest.get('production_build_flags')!=['build','-trimpath','-buildvcs=true','-p','4','-mod=readonly']:
        raise RuntimeError('Original production build flags changed')
    source=Path(manifest['source']['source_root']);follow=BASE/'dg22-cache-c30-followup-20261105/parser'
    names=('semantic_question_fact.go','semantic_embedding_question.go')
    retained_hashes={'original':('e3cd438fedc3221d2bfbbfd4b163d4d501becd9efa2af7bae787b1ac84361a9c','548d747fffbf3231551138a469d35e5ca5f98d3d585191a592c590cb768eaa77'),
                     'patched':('2538ca9797adfabf4daf3be970c7ded2e02059a630a8f857fa3640ca1e335c9a','ccc83befea432909f6492da9dd3b7a59c66ef6cc39d6ec6a3e271c68e5a011b9')}
    for configuration,directory in (('O','original'),('P','patched')):
        row=receipt['builds'][configuration];expected_overlay=TASK/'prepare'/('production-overlay-'+configuration+'.json')
        expected={str(source/'internal/cache'/name):str(follow/directory/name) for name in names}
        if any(run.sha(follow/directory/name)!=digest for name,digest in zip(names,retained_hashes[directory])):
            raise RuntimeError('The retained parser patch/original changed; no second source modification allowed')
        if (row.get('build_exit_code')!=0 or row.get('path')!=records[configuration]['path'] or
            row.get('sha256')!=records[configuration]['sha256'] or
            Path(row['overlay']['path']).resolve()!=expected_overlay or run.sha(expected_overlay)!=row['overlay']['sha256'] or
            run.read(expected_overlay).get('Replace')!=expected or
            manifest['overlays'][configuration]['sha256']!=row['overlay']['sha256']):
            raise RuntimeError('Production build is not exactly the retained two-file '+configuration+' overlay')
        command=row['command'];compiler=Path(receipt['compiler']['path'])
        argv=[str(compiler),*manifest['production_build_flags'],'-overlay',str(expected_overlay),'-o',records[configuration]['path'],'./cmd/gateway']
        if (command.get('argv')!=argv or Path(command.get('cwd','')).resolve()!=source or command.get('exit_code')!=0 or
            command.get('env',{}).get('CGO_ENABLED')!='0' or command['env'].get('GOPROXY')!='off' or command['env'].get('GOSUMDB')!='off' or
            command['env'].get('GOTOOLCHAIN')!='local'):
            raise RuntimeError('Actual production compile command/environment changed')
        for side in ('stdout','stderr'):
            log=command[side]
            if run.sha(Path(log['path']))!=log['sha256']:raise RuntimeError('Compiler output evidence changed')
        inputs=TASK/'prepare/controlled-build-01/resolved-package-inputs.json'
        if run.sha(inputs)!=row['source_inputs_sha256']:raise RuntimeError('Resolved production package inputs changed')
    for path,digest in {**manifest['source']['production_go_and_module_files'],**manifest['overlay_replacement_sha256']}.items():
        if run.sha(Path(path))!=digest:raise RuntimeError('Immutable production source changed: '+path)
    for binding in (manifest['source_seal'],manifest['script'],receipt['compiler']):
        if run.sha(Path(binding['path']))!=binding['sha256']:raise RuntimeError('Production build/compiler/source seal changed')
    return receipt,manifest


def binary_records(verify=False):
    if _fixture_binaries is not None:
        if verify:raise RuntimeError('Fixture identity cannot authorize dispatch')
        return copy.deepcopy(_fixture_binaries)
    value=run.read(HERE/'runtime-identity.json')
    records=value['parser_gateway_binaries']
    if set(records)!=set(VARIANTS):raise RuntimeError('Exactly O/P gateway identities required')
    if records['O']['sha256']!=ORIGINAL_GATEWAY_SHA or records['P']['sha256']==records['O']['sha256']:
        raise RuntimeError('O must reproduce original DG22; P must be its retained parser patch build')
    for key,row in records.items():
        path=Path(row['path']).resolve()
        if path!=TASK/'prepare/builds'/('gateway-'+key+'.exe'):
            raise RuntimeError('Production gateway outside exact new owned build path')
        if verify and run.sha(path)!=row['sha256']:raise RuntimeError('Production gateway changed: '+key)
    receipt=value['build_receipt'];path=Path(receipt['path'])
    if verify and run.sha(path)!=receipt['sha256']:raise RuntimeError('Paired production build receipt changed')
    if verify:verify_build_receipt(path,records)
    return records


def graph(configuration):
    if configuration not in VARIANTS:raise ValueError('Only original/patched DG22 full-cache configurations')
    selected=binary_records()[configuration]
    g=retained.graph('D')
    g.native.ASSETS['gateway']=(Path(selected['path']),selected['sha256'])
    old_identity=g.acquire.verify_identity
    def verify_identity(*args,**kwargs):
        result=old_identity(*args,**kwargs)
        g.native.ASSETS['gateway']=(Path(selected['path']),selected['sha256'])
        return result
    g.acquire.verify_identity=verify_identity
    old=g.Stack
    class Stack(old):
        def start_arm(self,arm,outdir,case_id):
            value=super().start_arm(arm,outdir,case_id)
            plan=run.read(run.PLAN);actual=run.read(Path(outdir)/'configuration-verification.json')
            expected=plan['normalized_config_sha256_by_configuration'][configuration]
            if expected!=NORMALIZED_D or actual.get('passed') is not True or actual.get('normalized_sha256')!=expected:
                raise RuntimeError('Parser pair changed the frozen DG22 full-cache configuration')
            if g.native.ASSETS['gateway']!=(Path(selected['path']),selected['sha256']):
                raise RuntimeError('Actual parser gateway asset binding was overwritten')
            run.save(Path(outdir)/'parser-pair-config-binding-verification.json',{
                'passed':True,'configuration':configuration,'normalized_sha256':expected,
                'gateway':selected,'original_full_cache_validator_retained':True})
            return value
    g.Stack=Stack
    return g


def validate_gate_location(root,path=None):
    root=Path(root).resolve()
    if root.parent!=CAMPAIGN.resolve() or root.name not in {f'a{i:02d}' for i in range(1,5)}:
        raise ValueError('Resource gate limited to the new four-arm parser campaign')
    if path is not None and (not Path(path).resolve().is_relative_to(root) or Path(path).parent.name!='c030-gateway'):
        raise ValueError('Wrong owned native-start gate location')


def admission(activation=False):
    value=run.read(HERE/'native-admission.json');budget=run.read(HERE/'budget-reservation.json')
    if value.get('scope')!=SCOPE or (activation and value.get('root_admitted') is not True):
        raise RuntimeError('Root parser-pair activation admission absent')
    if value.get('preregistration_sha256')!=run.sha(HERE/'preregistration.json'):
        raise RuntimeError('Parser-pair preregistration changed')
    if (budget.get('new_scope'),budget.get('C30_new_reserved_seconds'),budget.get('C64_pending_seconds'),budget.get('protected_seconds'))!=(SCOPE,1000,1000,14640):
        raise RuntimeError('Separate1000 parser-pair reservation required')
    if value.get('budget_receipt_sha256')!=run.sha(HERE/'budget-reservation.json'):
        raise RuntimeError('Parser-pair budget receipt changed')
    return value


def verify_frozen():
    admission();plan=run.read(run.PLAN)
    if plan.get('scope')!=SCOPE or tuple(plan.get('order',()))!=ORDER:raise RuntimeError('Wrong parser pair scope/order')
    for path,digest in plan['files'].items():
        if run.sha(Path(path))!=digest:raise RuntimeError('Frozen parser-pair input changed: '+path)
    records=binary_records(verify=True)
    if plan.get('parser_gateway_binaries')!=records:raise RuntimeError('Frozen parser gateway identities changed')
    if any(plan['normalized_config_sha256_by_configuration'].get(k)!=NORMALIZED_D for k in ('D','O','P')):
        raise RuntimeError('All parser arms must retain original D configuration')
    return plan,graph('O')


# Keep the actual previously compiled supervisor, full cache inventory retries,
# closure/cost/marker/layout contracts and fresh per-arm resource checks.
parent.HERE,parent.CAMPAIGN,parent.SCOPE=HERE,CAMPAIGN,SCOPE
run.HERE,run.CAMPAIGN,run.SCOPE,run.ORDER,run.PLAN=HERE,CAMPAIGN,SCOPE,ORDER,HERE/'plan.json'
core.validate_gate_location=parent.validate_gate_location=validate_gate_location
parent.verify_frozen=run.verify_frozen=verify_frozen
core.graph=run.graph=graph
core.checks.SCOPE=SCOPE
run.preflight=parent.preflight
parent.headroom=run.headroom=core.headroom


def execute(index):
    if not 1<=index<=4:raise ValueError('Arm1..4 required')
    admission(activation=True);verify_frozen()
    stopped=HERE/'plan-stop.json'
    if stopped.exists() and run.read(stopped).get('no_further_native_arms') is True:raise RuntimeError('Parser plan stopped')
    if index>1:
        previous=CAMPAIGN/f'a{index-1:02d}';recovery=previous/'revalidated-v1.json'
        if run.read(previous/'result.json')['state']!='complete' and not (recovery.exists() and run.read(recovery).get('passed') is True):
            raise RuntimeError('Previous parser arm unresolved; no performance-based retry')
        receipt=previous/'post-arm-correctness-verification.json'
        if not receipt.exists() or run.read(receipt).get('passed') is not True:
            raise RuntimeError('Previous arm actual-HIT/cost/correctness audit is unresolved')
    run.execute_one(index)
    post_arm_correctness(index)


def post_arm_correctness(index):
    root=CAMPAIGN/f'a{index:02d}';output=TASK/'interim'/f'after-arm-{index:02d}'
    receipt=root/'post-arm-correctness-verification.json'
    if receipt.exists() or output.exists():raise FileExistsError('Preserve post-arm audit; no silent report retry')
    try:
        report=load('_parser_pair_live_arm_posthoc_report',TASK/'review/report.py')
        evaluator=load('_parser_pair_live_arm_posthoc_qualities',TASK/'review/evaluate.py')
        summary,_=report.generate(run.PLAN,output)
        arm=next((a for a in summary['arms'] if a['index']==index),None)
        checks={k:arm.get('acceptance_checks',{}).get(k) is True for k in evaluator.REQUIRED} if arm else {}
        passed=bool(arm) and bool(checks) and all(checks.values())
        run.save(receipt,{'passed':passed,'arm':index,'quality_checks':checks,'report':str(output/'SUMMARY.json'),
            'report_sha256':run.sha(output/'SUMMARY.json'),'performance_or_noise_does_not_stop_matrix':True,
            'all_actual_HITs_audited_not_only169':True,'new_business_requests':0})
        if not passed:raise RuntimeError('Actual HIT/Do/whole-population quality failed; stop subsequent arms')
    except BaseException as error:
        if not receipt.exists():run.save(receipt,{'passed':False,'arm':index,'error':repr(error),'new_business_requests':0})
        raise


def prepare():
    admission();records=binary_records(verify=True)
    if run.PLAN.exists() or CAMPAIGN.exists():raise FileExistsError('Never overwrite parser campaign/plan')
    current=graph('O').bench.charged();budget=run.read(HERE/'budget-reservation.json')
    if current!=budget['charged_before'] or current+1000+14640+1000>86400:raise RuntimeError('Latest ledger/reservation mismatch')
    if run.read(HERE/'start-arm-validation.json').get('passed') is not True:
        raise RuntimeError('Actual O/P start_arm no-process fixture is required')
    controller=run.read(HERE/'controller-validation-v3.json')
    if controller.get('passed') is not True or controller.get('run_source_sha256')!=run.sha(HERE/'run.py'):
        raise RuntimeError('Current actual clean prepare/controller fixture is required')
    core.shutil.copytree(BASE/'dg30v2/data',CAMPAIGN/'data')
    reg=run.read(HERE/'preregistration.json');parent_plan=run.read(PARENT_RUNNER/'plan.json')
    paths=[HERE/n for n in ('run.py','verify.py','effective-supervisor.py','runtime-identity.json','preregistration.json',
        'native-admission.json','budget-reservation.json','test-start-arm.py','start-arm-validation.json',
        'test-controller.py','controller-validation-v3.json')]
    paths += [TASK/'review'/n for n in ('report.py','evaluate.py','test-report.py','report-validation.json','initial-review.json')]
    identity=run.read(HERE/'runtime-identity.json');paths += [Path(identity['build_receipt']['path'])]
    build_manifest=run.read(TASK/'prepare/build-inputs-v2.json')
    paths += [TASK/'prepare/build-inputs-v2.json',TASK/'prepare/build-controlled.py',
              TASK/'prepare/production-overlay-O.json',TASK/'prepare/production-overlay-P.json']
    paths += [Path(p) for p in build_manifest['overlay_replacement_sha256']]
    paths += [Path(row['path']) for row in records.values()]
    paths += [CAMPAIGN/'data'/n for n in ('requests.jsonl','labels.jsonl','workload-audit.json')]
    paths += [PARENT_RUNNER/'run.py',BASE/'dg22-cache-c30-followup-20261105/runner/run.py',
              BASE/'dg22-cache-c30-followup-20261105/reporting/report.py',
              BASE/'dg22-cache-c30-followup-20261105/review/verify-hit-provenance.py']
    files={**parent_plan['files'],**{str(p):run.sha(p) for p in paths}}
    plan={'schema':'DG22_retained_parser_OPPO_native_plan_v1','scope':SCOPE,'at_utc':run.utc(),
        'order':list(ORDER),'variants':VARIANTS,'campaign_root':str(CAMPAIGN),
        'concurrency':30,'workers':4,'record_processors':2,'issue_seconds':60,'request_safety_cap':6000,
        'benchmark_grace_seconds':120,'outer_seconds':240,'arm_charge_seconds':250,'total_precharge_seconds':1000,
        'initial_charge_seconds':current,'protected_seconds':14640,'C64_separately_pending_seconds':1000,
        'native_start_memory_bytes':12*1024**3,'prearm_stable_memory_bytes':int(13.5*1024**3),
        'runtime_memory_bytes':int(7.5*1024**3),'stable_seconds':30,
        'active_prediction_bytes':450*1024**2,'closed_arm_bound_bytes':24*1024**2,'report_reserve_bytes':16*1024**2,
        'initial_four_arm_forecast_bytes':538*1024**2,
        'single_variable':'Only the retained two-production-file parser overlay; DG22/full cache/input/model/thresholds unchanged',
        'initialization':reg['initialization'],'acceptance':reg,
        'input_sha256':run.sha(CAMPAIGN/'data/requests.jsonl'),'labels_sha256':run.sha(CAMPAIGN/'data/labels.jsonl'),
        'repeat_rule':'O/P/P/O; pairs1,2 and4,3; no performance retry/equal-completion truncation',
        'statistical_rule':'O P99 repeat noise<=5%; each ordered pair independently; common issued subset diagnostic only',
        'files':files,'parser_gateway_binaries':records,'normalized_config_sha256':NORMALIZED_D,
        'normalized_config_sha256_by_configuration':dict.fromkeys(('D','O','P'),NORMALIZED_D),
        'unmeasured':'Contemporaneous B24 and cache-disabled controls, C64, real model',
        'prior_plan_reference':{'path':str(PARENT_RUNNER/'plan.json'),'sha256':run.sha(PARENT_RUNNER/'plan.json'),'use':'dependency identities only'}}
    run.save(run.PLAN,plan)
    inherited=run.read(BASE/'dg30v2/a01/protocol.json')
    keep=('capacity','data','prime_requests_each','limits','configuration_overlay','native_export_source_sha256','read_marker_scope','B24_lineage')
    for index,configuration in enumerate(ORDER,1):
        root=CAMPAIGN/f'a{index:02d}';root.mkdir();selected=records[configuration]
        preview=parent.timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline','model':'DeepSeek33BV3'},
            root/'offline-preview',CAMPAIGN/'data/requests.jsonl',6000,30,4)
        protocol={k:copy.deepcopy(inherited[k]) for k in keep if k in inherited}
        protocol.update(schema='DG22_parser_OPPO_arm_protocol_v1',scope=SCOPE,
            tier={'C':30,'workers':4,'record_processors':2,'cap':6000,'duration':60,'grace':120},
            concurrency=30,workers=4,record_processors=2,requests_per_arm=6000,expected_windows=1,new_native_arms=['gateway'],
            score_eligible=False,formal_acceptance=False,performance_valid=False,formal_pairs_added=0,
            arm_kind=configuration,experiment_number=index,runtime_variant='DG22',candidate=selected,
            cache_enabled=True,L3_enabled=True,plan_sha256=run.sha(run.PLAN),runtime_binary_sha256=selected['sha256'],
            input_file=str(CAMPAIGN/'data/requests.jsonl'),labels_file=str(CAMPAIGN/'data/labels.jsonl'),
            input_sha256=plan['input_sha256'],workload_sha256=plan['input_sha256'],labels_sha256=plan['labels_sha256'],
            stack_root=str(root/'c030'),checkpoint_file=str(root/'checkpoint-c030-dg22-w4-rp2.json'),script_sha256=files,
            native_start_headroom_bytes=12*1024**3,arm_prediction_bytes=450*1024**2,new_native_prediction_bytes=450*1024**2,
            arm_charge_seconds=250,formal_hold_seconds=14640,performance_failure_stops_matrix=False,
            integrity_or_resource_failure_stops_matrix=True,topology='frozen120/240ms two heterogeneous Mock nodes8/16ms',
            routing='dynamic',deterministic_request_seed=True,native_cli=preview,native_cli_resolved=parent.validate_cli(preview,30),
            acceptance_reference=str(HERE/'preregistration.json'),
            source_scope='O original parser; P only frozen two-file patch; identical model/params/finite input and no future-answer prefill')
        run.save(root/'protocol.json',protocol)
    verify_frozen()
    print(json.dumps({'prepared':True,'plan_sha256':run.sha(run.PLAN),'order':ORDER,'reserved_seconds':1000}))


def check():
    if "role = 'gateway'" not in core.SUPERVISOR_SOURCE or "arm='l3'" not in core.SUPERVISOR_SOURCE:
        raise RuntimeError('Actual supervisor must preserve gateway/full-cache path')
    if run.execute_one.__globals__ is not run.__dict__ or tuple(run.ORDER)!=ORDER:raise RuntimeError('Actual supervisor runtime globals differ')
    (HERE/'effective-supervisor.py').write_text(core.SUPERVISOR_SOURCE+'\n','utf-8')
    core.checks.selftest()
    print(json.dumps({'offline':True,'order':ORDER,'services_started':0,'actual_supervisor_globals_bound':True}))


if __name__=='__main__':
    action=sys.argv[1]
    if action=='check':check()
    elif action=='prepare':prepare()
    elif action=='verify':print(json.dumps({'frozen':bool(verify_frozen()),'scope':SCOPE}))
    elif action=='preflight':
        _,g=verify_frozen()
        with g.bench.dispatch_guard(SCOPE+'_preflight_only'):parent.preflight(CAMPAIGN/'a01',4)
    elif action=='activate':execute(int(sys.argv[2]))
    else:raise ValueError('check | prepare | verify | preflight(no services) | activate1..4')
