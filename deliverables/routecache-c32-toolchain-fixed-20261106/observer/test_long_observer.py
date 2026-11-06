"""Synthetic records only: exact long-run limits and uneven real subprocesses."""
import asyncio
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

from test_native_end_observer import context, target
import fixed_service_identity as identity

HERE=Path(__file__).resolve().parent


def encoded(ctx):
    # Same JSON policy as the observer, used to exercise exact byte boundaries.
    row=target.NativeEndObserver._extract(None,ctx)
    return (json.dumps(row,ensure_ascii=True,separators=(',',':'))+'\n').encode('ascii')


async def write_records(artifact,count,offset=0):
    artifact=Path(artifact)
    artifact.mkdir(exist_ok=True)
    target.TASK_BASE=artifact.parent
    run=types.SimpleNamespace(cfg=types.SimpleNamespace(artifacts=types.SimpleNamespace(dir=artifact)))
    observer=target.NativeEndObserver(service_id='processor-'+str(os.getpid()),run=run)
    await observer.initialize();await observer.start()
    for i in range(count):
        await observer.observe(context(uuid='fixture-'+str(offset+i).zfill(8)))
    await observer.stop()


class LongObserverTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='long-fixture-',dir=HERE)
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.env=patch.dict(os.environ,{target.ENABLE_ENV:'1'})
        self.env.start();self.addCleanup(self.env.stop)
        self.root_patch=patch.object(target,'TASK_BASE',self.root)
        self.root_patch.start();self.addCleanup(self.root_patch.stop)

    def make(self,label):
        artifact=self.root/label;artifact.mkdir()
        return target.NativeEndObserver(service_id='processor-fixture',run=types.SimpleNamespace(
            cfg=types.SimpleNamespace(artifacts=types.SimpleNamespace(dir=artifact))))

    async def test_actual_8192_8193_48000_and_48001_record_boundaries(self):
        observer=self.make('limits')
        for i in range(48000):
            await observer.observe(context(uuid='fixture-'+str(i).zfill(8)))
            if i+1 in (8192,8193,48000):
                self.assertEqual(observer._written,i+1)
                self.assertFalse(observer._errors)
        self.assertLessEqual(observer._bytes,target.MAX_BYTES)
        await observer.finalize_artifact()
        accepted=json.loads(observer.status_path.read_text())
        self.assertTrue(accepted['closed'] and accepted['accepted'])
        await observer.observe(context(uuid='fixture-over-cap'))
        # A finalized writer rejects further records independently of record cap.
        with self.assertRaisesRegex(RuntimeError,'record_after_finalize'):
            await observer.finalize_artifact()
        other=self.make('plus-one')
        for i in range(48001):
            await other.observe(context(uuid='fixture-'+str(i).zfill(8)))
        with self.assertRaisesRegex(RuntimeError,'record_cap'):
            await other.finalize_artifact()
        self.assertEqual(other._seen,48001);self.assertEqual(other._written,48000)
        self.assertFalse(json.loads(other.status_path.read_text())['accepted'])

    async def test_exact_byte_and_line_boundaries(self):
        ctx=context(uuid='ascii-'+'u'*58)
        ctx.record.request.request_info.conversation_id='s'*64
        ctx.metadata.conversation_id='s'*64
        line=encoded(ctx)
        self.assertLessEqual(len(line),target.MAX_LINE)
        observer=self.make('bytes')
        with patch.object(target,'MAX_BYTES',len(line)):
            await observer.observe(ctx)
            self.assertEqual(observer._written,1)
            self.assertEqual(observer.path.stat().st_size,len(line))
            await observer.observe(ctx)
            with self.assertRaisesRegex(RuntimeError,'byte_cap'):
                await observer.finalize_artifact()
        one=self.make('exact-line')
        with patch.object(target,'MAX_LINE',len(line)):
            await one.observe(ctx);await one.finalize_artifact()
        too_long=self.make('line-plus-one')
        with patch.object(target,'MAX_LINE',len(line)-1):
            await too_long.observe(ctx)
            with self.assertRaisesRegex(RuntimeError,'line_cap'):
                await too_long.finalize_artifact()
        self.assertEqual(too_long.path.stat().st_size,0)

    async def test_uneven_two_real_processes_all_closed_accepted_exact_UUIDs(self):
        artifact=self.root/'uneven/artifacts';artifact.mkdir(parents=True)
        processes=[]
        for count,offset in ((47999,0),(1,47999)):
            processes.append(subprocess.Popen([sys.executable,'-B',str(Path(__file__).resolve()),
                '--writer',str(artifact),str(count),str(offset)],cwd=HERE,env=dict(os.environ),
                stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True))
        for process in processes:
            stdout,stderr=process.communicate(timeout=120)
            self.assertEqual(process.returncode,0,stdout+stderr)
        directory=artifact/'native-record-end-v1'
        registry=json.loads((directory/'registry.json').read_text())
        self.assertTrue(registry['valid']);self.assertEqual(len(registry['writers']),2)
        statuses=[json.loads(p.read_text()) for p in directory.glob('*.status.json')]
        self.assertEqual(sorted(s['records_seen'] for s in statuses),[1,47999])
        self.assertTrue(all(s['closed'] and s['accepted'] and not s['errors'] for s in statuses))
        rows=[json.loads(line) for p in directory.glob('*.jsonl') for line in p.read_text().splitlines()]
        self.assertEqual(len(rows),48000)
        self.assertEqual({r['client_uuid'] for r in rows},{'fixture-'+str(i).zfill(8) for i in range(48000)})
        self.assertTrue(all(r['complete_native_SSE_marker'] for r in rows))
        self.assertEqual(sum(s['bytes_written'] for s in statuses),sum(p.stat().st_size for p in directory.glob('*.jsonl')))
        starts={r['client_uuid']:r['start_perf_ns'] for r in rows}
        sessions={r['client_uuid']:r['session_id'] for r in rows}
        with patch.object(target,'TASK_BASE',artifact.parent):
            report=identity.verify_sidecars(artifact.parent,starts,sessions)
            self.assertTrue(report['passed'],report)
            path=next(directory.glob('*.jsonl'))
            archived=path.with_name(path.name+'.gz')
            archived.write_bytes(gzip.compress(path.read_bytes()));path.unlink()
            restored=identity.verify_sidecars(artifact.parent,starts,sessions)
            self.assertTrue(restored['passed'],restored)
            self.assertEqual(restored['sidecar_unique_requests'],48000)
            # An expected UUID omission cannot become an accepted archive.
            starts['fixture-missing']=100;sessions['fixture-missing']='NEW-00001'
            self.assertFalse(identity.verify_sidecars(artifact.parent,starts,sessions)['passed'])

    async def test_strict_campaign_artifact_root(self):
        with patch.object(target,'TASK_BASE',self.root/'live-only'):
            with self.assertRaisesRegex(RuntimeError,'strict task-owned'):
                self.make('outside')


class ServiceIdentityTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='identity-fixture-',dir=HERE)
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()

    def test_self_loaded_observer_identity_after_original_constructor(self):
        source=self.root/'fixture_base.py';source.write_text('# fixture only\n')
        class BaseService:
            def __init__(self):
                self.service_id='worker-fixture';self.service_type='worker'
                self._process=types.SimpleNamespace(pid=os.getpid())
                self._create_time=target.psutil.Process().create_time()
        module=types.SimpleNamespace(BaseService=BaseService,__file__=str(source))
        identity.patch(module,self.root)
        module.BaseService()
        row=json.loads(next(self.root.glob('service-*.json')).read_text())
        self.assertEqual(row['observer_identity'],target.observer_identity())
        self.assertEqual(row['python_executable'],os.path.realpath(sys.executable))
        self.assertFalse(list(self.root.glob('error-*.json')))

    def test_all_child_roles_validate_actual_source_and_gzip_resource(self):
        batch=self.root/'batch';services=batch/'artifacts/native-service-identity-v1'
        services.mkdir(parents=True)
        rows=[]
        for i,role in enumerate(['worker']*4+['record_processor']*2+['coordinator']):
            row={'schema':'c30_native_service_identity_v1','service_id':role+'-'+str(i),
                'service_type':role,'pid':1000+i,'create_time':100.0+i,'base_service_sha256':'a'*64,
                'observer_identity':target.observer_identity(),'python_executable':os.path.realpath(sys.executable)}
            (services/f'service-{1000+i}.json').write_text(json.dumps(row));rows.append(row)
        sidecars=batch/'artifacts/native-record-end-v1';sidecars.mkdir()
        (sidecars/'registry.json').write_text(json.dumps({'valid':True,'writers':rows[4:6]}))
        (batch/'resources.jsonl').write_bytes(gzip.compress((json.dumps({'processes':rows})+'\n').encode()))
        worker_ids=[row['service_id'] for row in rows[:4]]
        self.assertTrue(identity.verify(batch,worker_ids)['passed'])
        rows[-1]['observer_identity']['module_sha256']='0'*64
        (services/'service-1006.json').write_text(json.dumps(rows[-1]))
        result=identity.verify(batch,worker_ids)
        self.assertFalse(result['passed'])
        self.assertIn('actual_child_observer_identity_mismatch:1006',result['issues'])

    def test_real_lazy_chain_keeps_original_gzip_and_phase_shim(self):
        batch=self.root/'batch'
        original=HERE.parents[1]/'phase-log-tap-v1/io_shim_v2'
        env=identity.bindenv(batch,{**os.environ,'PYTHONPATH':str(HERE)+os.pathsep+str(original),
            'AIPERF_ARTIFACT_GZIP_ROOT':str(batch/'artifacts'),'ROUTECACHE_NATIVE_PHASE_LOG_V1':'1'})
        code="import aiofiles.threadpool,logging; from aiperf.common.base_service import BaseService; import native_phase_log_tap as p; from rc_native_end_observer.observer import observer_identity; assert getattr(BaseService.__init__,'_rc_c30_identity',False); assert aiofiles.threadpool.sync_open.__name__=='storage_open'; assert logging.getLogRecordFactory() is p._installed.factory; print(observer_identity()['module_path'])"
        result=subprocess.run([sys.executable,'-B','-c',code],env=env,cwd=HERE,capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertIn(str(HERE/'rc_native_end_observer/observer.py'),result.stdout)


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--writer':
        asyncio.run(write_records(sys.argv[2],int(sys.argv[3]),int(sys.argv[4])))
    else:
        unittest.main(verbosity=2)
