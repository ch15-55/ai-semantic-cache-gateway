"""Same frozen C30 fast/slow experiment, with native client concurrency64."""
import copy
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
PRIOR=BASE/'heterogeneous-c30-20261105'
path=PRIOR/'run.py'
assert hashlib.sha256(path.read_bytes()).hexdigest()=='c9a6652991fef40238bebb97f3ad8cd7fba57093ec1203ad0d53eb43a6fa933b'
source=path.read_text('utf-8')
for old,new in (("BASE / 'h30'","BASE / 'h64'"),('C30','C64'),('c030','c064'),
                ('LEVELS = (30,)','LEVELS = (64,)'),('c != 30','c != 64'),("'C': 30","'C': 64"),
                ('concurrency=30','concurrency=64'),('tier=30','tier=64'),('root, 30','root, 64')):
    source=source.replace(old,new)
namespace={'__file__':str(__file__),'__name__':'_same_heterogeneous_C64'}
exec(compile(source,str(path)+'::only-client-C64','exec'),namespace)
run=namespace['run']


def prepare():
    if run.PLAN.exists() or run.CAMPAIGN.exists():raise FileExistsError('Never overwrite an experiment')
    import psutil
    from archive_replace import LockedFile
    oldplan=run.read(PRIOR/'plan.json')
    owner=BASE/'diagnostic-acquire-004'
    assert run.read(owner/'checkpoint.json')['state']=='complete'
    for role in ('nc','nt'):
        closed=run.read(owner/role/'role-closed.json')
        assert closed['closed'] and not closed.get('surviving_owned_pids') and not closed.get('error')
        for identity in closed['processes']:
            try:
                p=psutil.Process(identity['pid'])
                assert abs(p.create_time()-identity['create_time'])>=.001 or not p.is_running()
            except psutil.NoSuchProcess:pass
    path=owner/'acquire-observation-verification.json'
    assert path.resolve().is_relative_to(BASE.resolve()) and str(path) not in oldplan['files']
    target=path.with_suffix('.json.gz');assert not target.exists()
    with LockedFile(path,delete=True) as locked:
        digest=hashlib.file_digest(locked.stream,'sha256').hexdigest();locked.stream.seek(0)
        with target.open('xb') as f,gzip.GzipFile(fileobj=f,mode='wb',mtime=0,compresslevel=6) as z:
            shutil.copyfileobj(locked.stream,z)
        with gzip.open(target,'rb') as f:assert hashlib.file_digest(f,'sha256').hexdigest()==digest
        run.save(HERE/'closed-JSON-restore-map.json',{'source':str(path),'source_sha256':digest,
            'archive':str(target),'archive_sha256':run.sha(target),'byte_exact_roundtrip_verified':True,
            'closed_owner':str(owner),'original_native_exports_unchanged':True})
        locked.mark_delete()
    run.CAMPAIGN.mkdir();shutil.copytree(BASE/'h30/data',run.CAMPAIGN/'data')
    plan=copy.deepcopy(oldplan)
    plan.update(schema=run.SCOPE,at_utc=run.utc(),concurrency=64,initial_charge_seconds=47262,
                closed_arm_bound_bytes=18*run.MIB,parent_C30_plan_sha256=run.sha(PRIOR/'plan.json'),
                concurrency_change='30 to64 only; same topology, binaries, clients,workers8,RP4,data,prime,observability and per-arm60s',
                retention='Routing comparison only; no source optimization or change to B25 rejection')
    plan['files'].update({str(p):run.sha(p) for p in [*(HERE/n for n in ('run.py','verify.py','report.py','finish.py')),
        *(PRIOR/n for n in ('run.py','verify.py','report.py','finish.py')),
        *(run.CAMPAIGN/'data'/n for n in ('requests.jsonl','labels.jsonl','workload-audit.json'))]})
    run.save(run.PLAN,plan)
    for i,kind in enumerate(run.ORDER,1):
        root=run.CAMPAIGN/f'a{i:02d}';root.mkdir()
        p=copy.deepcopy(run.read(BASE/f'h30/a{i:02d}/protocol.json'))
        p.update(scope=run.SCOPE,tier=namespace['tier'](64),concurrency=64,
                 input_file=str(run.CAMPAIGN/'data/requests.jsonl'),labels_file=str(run.CAMPAIGN/'data/labels.jsonl'),
                 plan_sha256=run.sha(run.PLAN),parent_C30_protocol_sha256=run.sha(BASE/f'h30/a{i:02d}/protocol.json'))
        p['script_sha256'].update({str(HERE/n):run.sha(HERE/n) for n in ('run.py','verify.py','report.py','finish.py')})
        run.save(root/'protocol.json',p)
    print(json.dumps({'C':64,'order':run.ORDER,'charge':1000,'same_fast_slow_topology':True,'workers':8,'RP':4}))


if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    elif sys.argv[1]=='selftest':
        g=run.graph('DYN')
        argv=run.c.timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'fixture','model':g.native.MODEL},HERE/'fixture',BASE/'h30/data/requests.jsonl',6000,64,8)
        assert run.c.validate_cli(argv,64)['passed']
        namespace['gates'].selftest(namespace['node_args'],namespace['two_endpoints'])
        print('Native C64/w8/RP4/60s and unchanged fast/slow fixtures passed; zero load.')
    else:
        i=int(sys.argv[1]);assert i in (1,2,3,4)
        run.execute_one(i)
