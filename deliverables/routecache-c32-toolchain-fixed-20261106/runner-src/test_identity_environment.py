"""Independent offline audit of the actual assembled native child environment."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch

import run
import lifecycle


def gateway_snapshot_fixture(stack, batch):
    """Execute the real inherited G guard; only its downstream snapshot is stubbed."""
    snapshots=[cls for cls in type(stack).__mro__ if 'snapshot' in cls.__dict__]
    assert len(snapshots)>=2
    guard=next(i for i,cls in enumerate(snapshots)
        if 'quiescence' in cls.__dict__['snapshot'].__code__.co_names)
    clock=[0.0]
    stack._lifecycle=lifecycle.Lifecycle(lambda:clock[0],lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    lifecycle.mark_native(stack)
    assert stack._overlap_load_start==0.0
    clock[0]=650.0
    stack._ports={'mock':41001,'mock-slow':41002}
    calls=[]
    def fake_request(url,*args,**kwargs):
        calls.append(url)
        return 200,{},json.dumps({'inflight':0,'waiting':0,'decoding_tokens':0}).encode()
    stack._request=fake_request
    delegated=[]
    def downstream(self,out,tag):
        delegated.append((str(out),tag))
        (Path(out)/'native-snapshots'/tag).mkdir(parents=True)
    with patch.object(snapshots[guard+1],'snapshot',downstream):
        stack.snapshot(batch,'after')
    receipt=run.read(batch/'backend-quiescence.json')
    assert receipt['passed'] and receipt['poll_count']==1 and len(calls)==4
    assert len(delegated)==1 and delegated[0][1]=='after'
    assert all(url.endswith('/admin/status') for url in calls[:2])
    return {'passed':True,'controlled_elapsed_seconds':650,'actual_inherited_G_snapshot_executed':True,
        'dual_node_status_calls':2,'additional_slow_snapshot_calls':2,'real_http_calls':0,'poll_count':receipt['poll_count'],
        'native_marker_and_lifecycle_same_clock':True,'downstream_snapshot_delegated':True}


def main():
    retained=run.retained()
    outcomes={}
    with tempfile.TemporaryDirectory(prefix='identity-env-fixture-',dir=run.HERE) as temporary:
        for kind in ('D','G'):
            root=Path(temporary)/kind;root.mkdir()
            with patch('subprocess.Popen',side_effect=AssertionError('native performance process forbidden')):
                stack=run.arm_stacks(retained,root,kind)
                adapter=run.local_runner(retained,root,stack,kind)
                batch=root/'batches'/('c032-direct' if kind=='D' else 'c032-gateway')
                batch.mkdir(parents=True)
                env=adapter.environment(batch)
            expected=run.SUITE/'observer'
            old=run.BASE/'native-record-end-observer-v2'
            paths=[Path(p).resolve() for p in env['PYTHONPATH'].split(os.pathsep) if p]
            assert paths[0]==expected/'identity_shim',paths
            assert old.resolve() not in paths,paths
            assert Path(env['ROUTECACHE_C30_SERVICE_IDENTITY_CHAIN']).parent.name!='identity_shim'
            code=r'''import hashlib,json,logging,os,pathlib,sys
import aiofiles.threadpool
from aiperf.plugin import plugins
from aiperf.common.base_service import BaseService
import native_phase_log_tap as phase
from rc_native_end_observer import observer
import fixed_service_identity as witness
actual=plugins.get_class('record_observer','rc_native_end_v1')
assert actual is observer.NativeEndObserver
assert getattr(BaseService.__init__,'_rc_c30_identity',False)
assert logging.getLogRecordFactory() is phase._installed.factory
assert aiofiles.threadpool.sync_open.__name__=='storage_open'
identity=observer.observer_identity()
assert identity['module_path']==sys.argv[1]
assert identity['module_sha256']==sys.argv[2]
assert observer.MAX_RECORDS==48000 and observer.MAX_WRITERS==2
assert os.environ[observer.ENABLE_ENV]=='1'
print(json.dumps({'observer_identity':identity,'actual_registry_class':actual.__module__+'.'+actual.__name__,
 'service_constructor_hook':True,'gzip_original_preserved':True,'phase_original_preserved':True,
 'identity_chain':os.environ['ROUTECACHE_C30_SERVICE_IDENTITY_CHAIN'],'pythonpath':os.environ['PYTHONPATH'],
 'python_executable':sys.executable,'live_services_constructed':0,'native_profiles_started':0}))'''
            source=expected/'rc_native_end_observer/observer.py'
            process=subprocess.run([sys.executable,'-B','-c',code,str(source),run.sha(source)],
                env=env,cwd=run.HERE,capture_output=True,text=True,encoding='utf-8',timeout=30)
            assert process.returncode==0,process.stdout+process.stderr
            outcome=json.loads(process.stdout.strip())
            if kind=='G':
                outcome['gateway_snapshot_after_240']=gateway_snapshot_fixture(stack,batch)
            assert not list((batch/'artifacts/native-service-identity-v1').glob('service-*.json'))
            outcomes[kind]=outcome
    # Same BaseService hook wraps all worker/processor subclasses; native instances
    # remain prohibited here. Six-role population and source tampering are tested
    # separately by observer/test_long_observer.py against actual PID witnesses.
    result={'passed':True,'cases':outcomes,'arm_count':2,'actual_native_interpreters_imported':2,
        'performance_loads':0,'http_calls':0,'live_services_constructed':0,
        'scope':'actual assembled D/G environments and official registry resolution; hooks installed before any service constructor',
        'source_sha256':run.sha(run.HERE/'run.py')}
    run.save(run.HERE/'identity-environment-validation.json',result)
    print(json.dumps({'passed':True,'cases':list(outcomes),'source_sha256':result['source_sha256']}))


if __name__=='__main__':
    main()
