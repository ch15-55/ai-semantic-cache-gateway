"""Offline actual native model/registry fixtures; no service or profile command."""
import asyncio
import copy
import json
import os
from pathlib import Path
import pickle
import shutil
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
sys.path.insert(1,str(HERE.parents[1]))
from aiperf.common.exceptions import PostProcessorDisabled
from aiperf.common.models import RequestRecord,ParsedResponseRecord,MetricRecordMetadata,SSEMessage,RecordContext,TextResponseData
from aiperf.common.models import ErrorDetails
from aiperf.common.models.record_models import ParsedResponse
from aiperf.common.messages.inference_messages import MetricRecordsData
from aiperf.post_processors.record_observer_context import RecordObserverContext
from aiperf.post_processors.raw_record_writer_processor import RawRecordWriterProcessor
from rc_native_end_observer import observer as target


def context(end=500,uuid='fixture-uuid'):
    info=RecordContext(credit_num=1,credit_phase='profiling',conversation_id='NEW-00001',turn_index=0,
        x_request_id=uuid,x_correlation_id='fixture-correlation',payload_bytes=b'{"public":"fixture"}')
    raw=[SSEMessage.parse('data: {"choices":[{"delta":{"content":"fixture"}}]}',200),SSEMessage.parse('data: [DONE]',400)]
    request=RequestRecord(start_perf_ns=100,end_perf_ns=end,status=200,request_info=info,responses=raw)
    parsed=ParsedResponseRecord(request=request,responses=[ParsedResponse(perf_ns=200,data=TextResponseData('fixture')),ParsedResponse(perf_ns=400)])
    metadata=MetricRecordMetadata(session_num=1,x_request_id=uuid,conversation_id='NEW-00001',
        request_start_ns=1000,request_end_ns=1300,worker_id='worker-fixture',record_processor_id='processor-fixture',benchmark_phase='profiling')
    metrics=MetricRecordsData(metadata=metadata,metrics={'time_to_first_token':100,'request_latency':100,'inter_token_latency':0.0})
    return RecordObserverContext(record=parsed,metadata=metadata,produced={'metric_records':[metrics]})


def output_bytes(ctx):
    raw=RawRecordWriterProcessor._build_export_record(None,ctx.record,ctx.metadata)
    return (raw.model_dump_json().encode(),ctx.produced['metric_records'][0].model_dump_json().encode(),pickle.dumps(ctx.record))


class NativeObserverFixtures(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.parent=HERE/'fixtures';self.parent.mkdir(exist_ok=True);target.reject_reparse(self.parent)
        self.base=Path(tempfile.mkdtemp(prefix='native-end-',dir=self.parent)).resolve()
        self.artifact=self.base/'artifacts';self.artifact.mkdir()
        self.run=SimpleNamespace(cfg=SimpleNamespace(artifacts=SimpleNamespace(dir=self.artifact)))
        self.environment=patch.dict(os.environ,{target.ENABLE_ENV:'1'});self.environment.start()
        self.root_patch=patch.object(target,'TASK_BASE',self.parent.resolve());self.root_patch.start()

    def tearDown(self):
        self.environment.stop()
        self.root_patch.stop()
        absolute=self.base.resolve()
        if absolute==self.parent.resolve() or self.parent.resolve() not in absolute.parents:raise RuntimeError('Unsafe fixture cleanup')
        target.reject_reparse(absolute);shutil.rmtree(absolute)

    def make(self):return target.NativeEndObserver(service_id='processor-fixture',run=self.run)

    async def test_actual_models_exact_raw_export_metric_bytes_and_no_record_mutation(self):
        ctx=context();before=output_bytes(ctx);observer=self.make()
        await observer.observe(ctx);await observer.finalize_artifact()
        self.assertEqual(output_bytes(ctx),before)
        row=json.loads(observer.path.read_text(encoding='ascii'))
        self.assertEqual(row['consumer_sse_loop_finished_perf_ns'],500)
        self.assertEqual(row['last_message_perf_ns'],400);self.assertEqual(row['last_content_perf_ns'],200)
        self.assertTrue(row['complete_native_SSE_marker']);self.assertTrue(json.loads(observer.status_path.read_text())['accepted'])
        self.assertNotIn('payload',row);self.assertNotIn('content_responses',ctx.record.__dict__)

    async def test_none_and_zero_raw_end_never_uses_parsed_fallback(self):
        observer=self.make()
        for end,state in ((None,'null'),(0,'zero')):
            ctx=context(end=end);before=output_bytes(ctx)
            await observer.observe(ctx);self.assertEqual(output_bytes(ctx),before)
        with self.assertRaisesRegex(RuntimeError,'incomplete_row_coverage'):await observer.finalize_artifact()
        rows=[json.loads(s) for s in observer.path.read_text().splitlines()]
        self.assertEqual([r['raw_end_field_state'] for r in rows],['null','zero'])
        self.assertTrue(all(r['consumer_sse_loop_finished_perf_ns'] is None for r in rows))
        self.assertFalse(json.loads(observer.status_path.read_text())['accepted'])

    async def test_metadata_ID_conflict_and_noncomplete_path_are_invalid_without_native_mutation(self):
        observer=self.make();ctx=context()
        ctx.metadata=ctx.metadata.model_copy(update={'x_request_id':'other-uuid'})
        before=output_bytes(ctx);await observer.observe(ctx);self.assertEqual(output_bytes(ctx),before)
        with self.assertRaises(RuntimeError):await observer.finalize_artifact()
        row=json.loads(observer.path.read_text())
        self.assertEqual(row['client_uuid'],'other-uuid');self.assertEqual(row['request_client_uuid'],'fixture-uuid')
        self.assertIn('request_metadata_ID_mismatch',row['reasons'])

    async def test_record_and_byte_cap_sticky_and_existing_evidence_never_overwritten(self):
        observer=self.make()
        with patch.object(target,'MAX_RECORDS',1):
            await observer.observe(context());await observer.observe(context(uuid='second'))
            with self.assertRaisesRegex(RuntimeError,'record_cap'):await observer.finalize_artifact()
        old=observer.path.read_bytes()
        with self.assertRaises(RuntimeError):self.make()
        self.assertEqual(observer.path.read_bytes(),old)
        self.assertFalse(json.loads((observer.directory/'registry.json').read_text())['valid'])
        second_artifact=self.base/'second-artifacts';second_artifact.mkdir();self.run.cfg.artifacts.dir=second_artifact
        other=self.make()
        with patch.object(target,'MAX_BYTES',1):
            await other.observe(context())
            with self.assertRaisesRegex(RuntimeError,'byte_cap'):await other.finalize_artifact()
        self.assertEqual(other.path.stat().st_size,0)

    async def test_global_third_writer_rejected_before_new_sidecar(self):
        identities=[{'pid':i+100,'create_time':float(i+1)} for i in range(3)]
        directory=self.artifact/'registry-fixture';directory.mkdir()
        for item in identities[:2]:target.register_writer(directory,item)
        with self.assertRaises(RuntimeError):target.register_writer(directory,identities[2])
        value=json.loads((directory/'registry.json').read_text())
        self.assertEqual(len(value['writers']),2);self.assertFalse(value['valid'])
        self.assertFalse(list(directory.glob('*.jsonl')))

    async def test_fsync_and_constructor_status_failure_always_close_real_file(self):
        observer=self.make();await observer.observe(context())
        with patch.object(target.os,'fsync',side_effect=OSError('fixture fsync')):
            with self.assertRaises(RuntimeError):await observer.finalize_artifact()
        self.assertTrue(observer._file.closed);self.assertTrue(observer._closed)
        # Remove the failed pending status only in the owned fixture for a new isolated constructor case.
        next_artifact=self.base/'new-artifacts';next_artifact.mkdir();self.run.cfg.artifacts.dir=next_artifact
        original=target.NativeEndObserver._status;opened=[]
        def fail_status(instance):opened.append(instance._file);raise OSError('fixture constructor status')
        with patch.object(target.NativeEndObserver,'_status',fail_status):
            with self.assertRaises(OSError):self.make()
        self.assertEqual(len(opened),1);self.assertTrue(opened[0].closed)

    async def test_default_disabled_has_no_file_side_effects(self):
        before=list(self.artifact.iterdir())
        with patch.dict(os.environ,{target.ENABLE_ENV:'0'}):
            with self.assertRaises(PostProcessorDisabled):self.make()
        self.assertEqual(list(self.artifact.iterdir()),before)

    async def test_native_lifecycle_stop_finalizes_sidecar(self):
        observer=self.make()
        await observer.initialize();await observer.start()
        await observer.observe(context());await observer.stop()
        self.assertTrue(observer._file.closed)
        self.assertTrue(json.loads(observer.status_path.read_text())['accepted'])

    async def test_cancel_error_and_line_cap_fail_only_side_evidence(self):
        observer=self.make();ctx=context()
        ctx.record.request.error=ErrorDetails(type='fixture',message='private-fixture-do-not-copy',code=500)
        ctx.record.request.cancellation_perf_ns=450
        before=output_bytes(ctx);await observer.observe(ctx);self.assertEqual(output_bytes(ctx),before)
        with self.assertRaises(RuntimeError):await observer.finalize_artifact()
        row=json.loads(observer.path.read_text());self.assertTrue(row['cancelled']);self.assertTrue(row['error_present'])
        self.assertFalse(row['complete_native_SSE_marker']);self.assertNotIn('private-fixture',observer.path.read_text())
        second=self.base/'line-artifacts';second.mkdir();self.run.cfg.artifacts.dir=second
        other=self.make()
        with patch.object(target,'MAX_LINE',1):
            await other.observe(context())
            with self.assertRaisesRegex(RuntimeError,'line_cap'):await other.finalize_artifact()
        self.assertEqual(other.path.stat().st_size,0)

    async def test_final_overhead_counter_includes_periodic_status_IO(self):
        observer=self.make();clock=[1000];original_status=observer._status
        def delayed_status():clock[0]+=500;original_status()
        with patch.object(target.time,'perf_counter_ns',side_effect=lambda:clock[0]),patch.object(observer,'_status',side_effect=delayed_status):
            for index in range(64):await observer.observe(context(uuid='uuid-'+str(index)))
        await observer.finalize_artifact()
        status=json.loads(observer.status_path.read_text())
        self.assertEqual(status['observe_wall_ns_sum'],500);self.assertEqual(status['observe_wall_ns_max'],500)

    async def test_inplace_status_and_registry_keep_windows_FileId_and_no_pending(self):
        observer=self.make()
        original=(observer.status_path.stat().st_dev,observer.status_path.stat().st_ino)
        registry=observer.directory/'registry.json';registry_id=(registry.stat().st_dev,registry.stat().st_ino)
        for _ in range(10):observer._status()
        self.assertEqual((observer.status_path.stat().st_dev,observer.status_path.stat().st_ino),original)
        target.register_writer(observer.directory,{'pid':999991,'create_time':1.0})
        self.assertEqual((registry.stat().st_dev,registry.stat().st_ino),registry_id)
        self.assertFalse(list(observer.directory.glob('*.pending')))
        await observer.finalize_artifact()

    async def test_real_windows_inventory_concurrent_inplace_metadata_no_disappearance(self):
        from storage_inventory import inventory
        observer=self.make();errors=[]
        def writer():
            try:
                for _ in range(100):observer._status()
            except BaseException as error:errors.append(repr(error))
        thread=threading.Thread(target=writer);thread.start()
        try:
            for _ in range(30):self.assertEqual(inventory([observer.directory])['errors'],[])
        finally:thread.join(timeout=10)
        self.assertFalse(thread.is_alive());self.assertEqual(errors,[])
        self.assertFalse(list(observer.directory.glob('*.pending')))
        await observer.finalize_artifact()

    async def test_status_fsync_failure_never_leaves_accepted_valid_JSON(self):
        observer=self.make();await observer.observe(context())
        with patch.object(target.os,'fsync',side_effect=OSError('fixture fsync')):
            with self.assertRaises(RuntimeError):await observer.finalize_artifact()
        self.assertTrue(observer._file.closed)
        try:status=json.loads(observer.status_path.read_text())
        except ValueError:status={'accepted':False}
        self.assertFalse(status.get('accepted'))
        self.assertFalse(list(observer.directory.glob('*.pending')))


class ActualRegistryDiscovery(unittest.TestCase):
    def test_fresh_official_registry_discovers_external_manifest_without_install(self):
        env=dict(os.environ);env['PYTHONPATH']=str(HERE);env.pop(target.ENABLE_ENV,None);env['PYTHONDONTWRITEBYTECODE']='1'
        code="from aiperf.plugin import plugins; from aiperf.post_processors.protocols import RecordObserverProtocol; c=plugins.get_class('record_observer','rc_native_end_v1'); assert c.__module__=='rc_native_end_observer.observer'; print('OFFICIAL_REGISTRY_DISCOVERY_PASS')"
        result=subprocess.run([sys.executable,'-B','-c',code],env=env,cwd=HERE,capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertIn('OFFICIAL_REGISTRY_DISCOVERY_PASS',result.stdout)


if __name__=='__main__':unittest.main(verbosity=2)
