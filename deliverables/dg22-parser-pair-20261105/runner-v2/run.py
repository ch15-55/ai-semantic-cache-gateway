"""New untouched-input campaign; correct only scope and derived data metadata."""
from pathlib import Path
import hashlib

_PIN=Path(__file__).resolve().parent.parent/'runner/run.py'
if hashlib.sha256(_PIN.read_bytes()).hexdigest()!='2ff606ab88b79153f8e2dd6ebb836e1c3e8c2c8e4082f8f208860cf59088e75e':
    raise RuntimeError('Preserved original parser-pair controller changed')
_SOURCE=_PIN.read_text('utf-8')


def interim_output_bytes():
    root=TASK/'interim'
    return sum(path.stat().st_size for path in root.rglob('*') if path.is_file()) if root.exists() else 0


def interim_reserved_preflight(root,remaining):
    g=_preflight_before_interim(root,remaining)
    plan=run.read(run.PLAN)
    if plan['interim_report_reserve_bytes']!=32*run.MIB or plan['interim_report_stop_bytes']!=28*run.MIB:
        raise RuntimeError('Exact separate32MiB interim reserve/28MiB stop required')
    spent=interim_output_bytes()
    if spent>=plan['interim_report_stop_bytes']:
        raise RuntimeError('Interim report output approaches32MiB; stop next arm and preserve evidence')
    inventory_roots=run.frozen_roots(BASE/'constraints-audit.json')
    source_root=Path(run.read(TASK/'prepare/build-inputs-v2.json')['source']['source_root']).resolve()
    if source_root not in [Path(path).resolve() for path in inventory_roots]:inventory_roots.append(source_root)
    stock=run.inventory(inventory_roots)
    forecast=plan['active_prediction_bytes']+(remaining-1)*plan['closed_arm_bound_bytes']+plan['report_reserve_bytes']+plan['interim_report_reserve_bytes']
    fresh=parent.memory_sample(root)
    verdict=run.check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],
        projected_bytes=forecast,available_memory_bytes=fresh['available'],
        free_disk_bytes=run.psutil.disk_usage(BASE.anchor).free,charged_seconds=g.bench.charged(),
        reserved_seconds=remaining*250+14640+1000,candidate_slots_consumed=2,candidate_slot=3)
    verdict.update(forecast_bytes=forecast,remaining=remaining,inventory=stock,scope=SCOPE,
        interim_output_bytes=spent,interim_reserve_bytes=32*run.MIB,original_preflight_already_passed=True,fresh_memory=fresh,
        frozen_inventory_roots=[str(path) for path in inventory_roots],immutable_DG22_source_root=str(source_root))
    run.save(Path(root)/'interim-reserve-admission.json',verdict)
    if stock['errors'] or not verdict['admitted'] or fresh['available']<parent.required_memory('fresh'):
        raise RuntimeError('Additional interim32MiB resource admission denied')
    return g


for _before,_after in (
    ("SCOPE='native_C30_DG22_full_cache_retained_parser_OPPO_v1'",
     "SCOPE='native_C30_DG22_full_cache_retained_parser_OPPO_v1_metadata2'"),
    ("CAMPAIGN=BASE/'dp30v1'","CAMPAIGN=BASE/'dp30v2'"),
    ("run.preflight=parent.preflight", "_preflight_before_interim=parent.preflight\nparent.preflight=run.preflight=interim_reserved_preflight"),
    ("'report_reserve_bytes':16*1024**2,", "'report_reserve_bytes':16*1024**2,'interim_report_reserve_bytes':32*1024**2,'interim_report_stop_bytes':28*1024**2,"),
    ("'initial_four_arm_forecast_bytes':538*1024**2", "'initial_four_arm_forecast_bytes':570*1024**2"),
    ("'test-controller.py','controller-validation-v3.json'", "'test-controller.py','controller-validation-v5.json','test-interim-reserve.py','interim-reserve-validation-v2.json'"),
    ("controller=run.read(HERE/'controller-validation-v3.json')", "controller=run.read(HERE/'controller-validation-v5.json')"),
    ("paths += [PARENT_RUNNER/'run.py'", "paths += [_PIN,PARENT_RUNNER/'run.py'"),
    ("        protocol={k:copy.deepcopy(inherited[k]) for k in keep if k in inherited}",
     "        protocol={k:copy.deepcopy(inherited[k]) for k in keep if k in inherited}\n"
     "        protocol['data']['files']={name:run.sha(CAMPAIGN/'data'/name) for name in ('requests.jsonl','labels.jsonl','workload-audit.json')}"),
):
    if _SOURCE.count(_before)!=1:raise RuntimeError('Exact metadata-only adapter anchor drift: '+_before)
    _SOURCE=_SOURCE.replace(_before,_after)
exec(compile(_SOURCE,str(_PIN)+'::metadata2-campaign-derived-hashes','exec'),globals())
