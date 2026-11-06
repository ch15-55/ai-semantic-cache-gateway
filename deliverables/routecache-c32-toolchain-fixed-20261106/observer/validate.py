"""Run only offline observer fixtures and seal their current source identities."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
os.environ['PYTHONUTF8']='1'
command=[sys.executable,'-B','-m','unittest','-v','test_native_end_observer','test_long_observer']
started=time.time()
result=subprocess.run(command,cwd=HERE,capture_output=True,text=True,encoding='utf-8',timeout=120)
log=result.stdout+result.stderr
(HERE/'offline-validation.log').write_text(log,encoding='utf-8')
count=re.search(r'Ran (\d+) tests',log)
validation={'command':command,'returncode':result.returncode,'tests':int(count[1]) if count else None,
    'passed':result.returncode==0 and log.rstrip().endswith('OK'),'seconds':time.time()-started,
    'scope':'synthetic models and subprocesses only; no performance load; no live service constructor',
    'coverage':['8192/8193/48000/48001 actual records','exact byte and line boundaries',
        '47999/1 distribution across two actual subprocesses; exact48000 UUID set; allclosed/accepted',
        'thirdwriter rejection','unchanged native raw/metric bytes and native lifecycle stop',
        'actual interpreter plugin registry and chained gzip/phase import','per-service imported observer identity',
        'full-sidecar verification before/after gzip archive; missing UUID rejection']}
(HERE/'offline-validation.json').write_text(json.dumps(validation,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
from rc_native_end_observer import observer
files=['rc_native_end_observer/__init__.py','rc_native_end_observer/observer.py','rc_native_end_observer/plugins.yaml',
    'rc_native_end_observer-0.1.dist-info/METADATA','rc_native_end_observer-0.1.dist-info/entry_points.txt',
    'fixed_service_identity.py','identity_shim/sitecustomize.py','test_native_end_observer.py','test_long_observer.py',
    'validate.py','offline-validation.log','offline-validation.json']
describe=lambda p:{'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
original=HERE.parents[1]/'native-record-end-observer-v2/rc_native_end_observer/observer.py'
manifest={'schema':'C32_fixed_observer_v1','effective_source':observer.observer_identity(),
    'files':{p:describe(HERE/p) for p in files},'old_observer_unchanged':describe(original),
    'strict_live_campaign_root':str(observer.TASK_BASE),'sidecar_directory':'native-record-end-v1',
    'service_identity_directory':'native-service-identity-v1','observer_name':'rc_native_end_v1',
    'enable_env':observer.ENABLE_ENV+'=1','pythonpath_prepend':str(HERE),
    'binder':'fixed_service_identity.bindenv(batch, original_env)',
    'sidecar_gate':'fixed_service_identity.verify_sidecars(batch, starts_by_UUID, session_by_UUID); require passed',
    'service_gate':'fixed_service_identity.verify(batch, worker_ids, workers=4, record_processors=2); require passed',
    'maximum_storage_bytes_per_arm':observer.MAX_WRITERS*observer.MAX_BYTES+(observer.MAX_WRITERS+1)*observer.MAX_STATUS+1,
    'maximum_storage_explanation':'Both exact native RP2 writers may independently reach48000*1024 bytes; no even allocation assumption. Two4096-byte statuses,4096-byte registry and1-byte lock are additional. Line cap includes newline; oversize rows fail distinctly.',
    'timing_boundary_changed':False,'native_record_or_metric_mutation':False,'offline_validation_passed':validation['passed']}
(HERE/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'passed':validation['passed'],'tests':validation['tests'],'seconds':validation['seconds'],
    'manifest':str(HERE/'manifest.json'),'effective_source':manifest['effective_source'],
    'maximum_storage_bytes_per_arm':manifest['maximum_storage_bytes_per_arm']},ensure_ascii=False))
raise SystemExit(0 if validation['passed'] else 1)
