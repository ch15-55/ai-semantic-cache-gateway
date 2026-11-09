"""Clean C30 factorial plan, unchanged frozen business binaries and gates.

Import/check are offline. prepare only freezes metadata; activate alone can
start owned services/load, after the original resource and budget admission.
"""
from pathlib import Path
import copy
import json
import sys
import types

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
TASK = HERE.parent
BASE = TASK.parent
PARENT_RUNNER = BASE/'dg22-cache-c30-20261105/runner'
SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_followup_v1'
CAMPAIGN = BASE/'dgcf30'
ORDER = ('A','B','C','D','D','C','B','A')

source = (PARENT_RUNNER/'run.py').read_text('utf-8')
for before, after in (
    ("CAMPAIGN = BASE/'dgc30'", "CAMPAIGN = BASE/'dgcf30'"),
    ("SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_factorial_v1'", "SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_followup_v1'"),
    ("if __name__=='__main__':", 'if False:'),
):
    assert source.count(before) == 1
    source = source.replace(before, after)
core = types.ModuleType('_clean_C30_factorial_runtime')
core.__file__ = str(HERE/'run.py')
exec(compile(source, str(__file__)+'::same-effective-native-controller', 'exec'), core.__dict__)


def prepare():
    core.admission()
    if core.run.PLAN.exists() or CAMPAIGN.exists():
        raise FileExistsError('Use a new campaign; do not overwrite an earlier plan')
    current = core.graph('A').bench.charged()
    budget = core.run.read(HERE/'budget-reservation.json')
    if current != budget['charged_before'] or current+2000+14640+1000 > 86400:
        raise RuntimeError('Fresh ledger or protected/C64 budget mismatch')
    core.shutil.copytree(BASE/'dg30v2/data', CAMPAIGN/'data')
    reg = core.run.read(HERE/'preregistration.json')
    parent_plan = core.run.read(PARENT_RUNNER/'plan.json')
    local = [HERE/n for n in ('run.py','verify.py','effective-supervisor.py','preregistration.json',
                              'native-admission.json','budget-reservation.json','runner-validation.json',
                              'test-clean-prepare.py','clean-prepare-validation.json')]
    local += [TASK/n for n in ('evaluate.py','reporting/report.py','reporting/test-report.py','reporting/report-validation.json',
                               'review/verify-hit-provenance.py','review/test-hit-provenance.py','review/HIT-verifier-validation.json')]
    local += [BASE/n for n in ('dg22-cache-c30-20261105/audit/audit_missing.py','dg22-c30-20261105/report.py',
                               'overhead-c64-20261105/report.py','matrix_report_v1.py')]
    local += [PARENT_RUNNER/n for n in ('run.py','verify.py','test-cost-adapters.py','cost-adapter-regression.json')]
    local += [CAMPAIGN/'data'/n for n in ('requests.jsonl','labels.jsonl','workload-audit.json')]
    files = {**parent_plan['files'], **{str(p):core.run.sha(p) for p in local}}
    plan = {
        'schema':'C30_clean_B24_DG22_cache_followup_plan_v1', 'scope':SCOPE, 'at_utc':core.run.utc(),
        'order':list(ORDER), 'variants':core.VARIANTS, 'campaign_root':str(CAMPAIGN),
        'concurrency':30, 'workers':4, 'record_processors':2, 'issue_seconds':60,
        'request_safety_cap':6000, 'benchmark_grace_seconds':120, 'outer_seconds':240,
        'arm_charge_seconds':250, 'total_precharge_seconds':2000, 'initial_charge_seconds':current,
        'protected_seconds':14640, 'C64_separately_pending_seconds':1000,
        'native_start_memory_bytes':12*1024**3, 'prearm_stable_memory_bytes':int(13.5*1024**3),
        'runtime_memory_bytes':int(7.5*1024**3), 'stable_seconds':30,
        'active_prediction_bytes':450*1024**2, 'closed_arm_bound_bytes':24*1024**2, 'report_reserve_bytes':16*1024**2,
        'initial_eight_arm_forecast_bytes':664797184,
        'single_variable':'B24/DG22 x original full cache/off; original parser/binaries/finite input/model/thresholds unchanged',
        'initialization':reg['initialization'], 'acceptance':reg,
        'input_sha256':core.run.sha(CAMPAIGN/'data/requests.jsonl'), 'labels_sha256':core.run.sha(CAMPAIGN/'data/labels.jsonl'),
        'repeat_rule':'exactly A/B/C/D/D/C/B/A, no performance-based arm retry or equal-completion truncation',
        'statistical_rule':'each ordered pair separately; comparison control P99 noise>5% means no winner; independent input-order confirmation remains required',
        'files':files,
        'parent_runtime_plan_reference':{'path':str(PARENT_RUNNER/'plan.json'),'sha256':core.run.sha(PARENT_RUNNER/'plan.json'),
                                         'use':'dependency file identities only; no inherited experiment/budget/layout metadata'},
        'unmeasured':'C64/direct/real model',
    }
    core.run.save(core.run.PLAN, plan)
    identity = core.run.read(core.runtime_path)
    inherited = core.run.read(BASE/'dg30v2/a01/protocol.json')
    # Only runtime contract fields are retained; old experiment geometry,
    # direct-arm labels, tentative budgets and targets are rebuilt explicitly.
    keep = ('capacity','data','prime_requests_each','limits','configuration_overlay',
            'native_export_source_sha256','read_marker_scope','B24_lineage')
    for i, config in enumerate(ORDER, 1):
        root = CAMPAIGN/f'a{i:02d}'
        root.mkdir()
        variant, enabled = core.VARIANTS[config]
        selected = identity['control' if variant == 'B24' else 'candidate']
        preview = core.parent.timed_command(
            {'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline','model':'DeepSeek33BV3'},
            root/'offline-preview',CAMPAIGN/'data/requests.jsonl',6000,30,4)
        parsed = core.parent.validate_cli(preview,30)
        protocol = {k:copy.deepcopy(inherited[k]) for k in keep if k in inherited}
        protocol.update(
            schema='C30_clean_factorial_arm_protocol_v1', scope=SCOPE,
            tier={'C':30,'workers':4,'record_processors':2,'cap':6000,'duration':60,'grace':120},
            concurrency=30,workers=4,record_processors=2,requests_per_arm=6000,
            expected_windows=1,new_native_arms=['gateway'],score_eligible=False,
            formal_acceptance=False,performance_valid=False,formal_pairs_added=0,
            arm_kind=config,experiment_number=i,runtime_variant=variant,candidate=selected,
            cache_enabled=enabled,L3_enabled=enabled,plan_sha256=core.run.sha(core.run.PLAN),
            runtime_binary_sha256=selected['sha256'],input_file=str(CAMPAIGN/'data/requests.jsonl'),
            labels_file=str(CAMPAIGN/'data/labels.jsonl'),input_sha256=plan['input_sha256'],
            workload_sha256=plan['input_sha256'],labels_sha256=plan['labels_sha256'],
            stack_root=str(root/'c030'),checkpoint_file=str(root/'checkpoint-c030-dg22-w4-rp2.json'),
            script_sha256=files,native_start_headroom_bytes=12*1024**3,
            arm_prediction_bytes=450*1024**2,new_native_prediction_bytes=450*1024**2,
            arm_charge_seconds=250,formal_hold_seconds=14640,
            performance_failure_stops_matrix=False,integrity_or_resource_failure_stops_matrix=True,
            topology='frozen two heterogeneous Mock nodes120/240ms prefill8/16ms base TPOT',
            routing='dynamic',deterministic_request_seed=True,
            native_cli=preview,native_cli_resolved=parsed,
            native_cli_scope='offline preview only; actual launch argv/PID and4/2/30 witness required per arm',
            acceptance_reference=str(HERE/'preregistration.json'),
            source_scope='same original model alias/params/parser and frozen raw input; no online labels or future-answer prefill',
        )
        core.run.save(root/'protocol.json', protocol)
    core.verify_frozen()
    print(json.dumps({'prepared':True,'plan_sha256':core.run.sha(core.run.PLAN),'order':ORDER,'charged_before':current,'reserved':2000}))


def check():
    core.check()
    # check() in the retained adapter only assembles graphs/CLI and pure gates.
    value = core.run.read(HERE/'runner-validation.json')
    value.update(clean_schema_builder=True,old_plan_metadata_copied=False,
                 original_parser_and_model_unchanged=True,
                 exact_runtime_source_sha256=core.run.sha(PARENT_RUNNER/'run.py'),
                 new_provenance_rule='actual HIT at-use source/read proof; counterfactual MISS opportunity still requires prearrival availability',
                 accepted_training_global_counts='UNKNOWN unless directly exposed; submitted is not accepted')
    core.run.save(HERE/'runner-validation.json',value)


if __name__ == '__main__':
    action = sys.argv[1]
    if action == 'check':
        check()
    elif action == 'prepare':
        prepare()
    elif action == 'verify':
        print(json.dumps({'frozen':bool(core.verify_frozen()),'scope':SCOPE}))
    elif action == 'preflight':
        plan, graph = core.verify_frozen()
        with graph.bench.dispatch_guard(SCOPE+'_preflight_only'):
            core.parent.preflight(CAMPAIGN/'a01',8)
    elif action == 'activate':
        index = int(sys.argv[2])
        if not 1 <= index <= 8:
            raise ValueError('arm index must be1..8')
        core.execute(index)
    else:
        raise ValueError('check | prepare | verify | preflight(no services/load) | activate1..8')
