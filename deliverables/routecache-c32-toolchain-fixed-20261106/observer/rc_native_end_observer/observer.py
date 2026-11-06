"""Read existing native timestamps only. No record/metrics/export mutation."""
from __future__ import annotations
import json
import hashlib
import os
from pathlib import Path
import stat
import threading
import time
import msvcrt
import psutil

from aiperf.common.exceptions import PostProcessorDisabled
from aiperf.common.hooks import on_stop
from aiperf.common.mixins.aiperf_lifecycle_mixin import AIPerfLifecycleMixin
from aiperf.common.models import SSEMessage

ENABLE_ENV='ROUTECACHE_NATIVE_END_OBSERVER_V1'
TASK_BASE=Path(__file__).resolve().parents[3]/'l32fx'
MAX_RECORDS=48000
MAX_LINE=1024
MAX_BYTES=MAX_RECORDS*MAX_LINE
MAX_WRITERS=2
MAX_STATUS=4096
TIMING_SCOPE='post native SSE-reader-loop marker, before response/session context exit; not OS EOF/connector release'


def observer_identity():
    """Identity of this actually imported module, not a parent-provided claim."""
    source=Path(__file__).resolve()
    caps={'records_per_PID':MAX_RECORDS,'bytes_per_PID':MAX_BYTES,'line_bytes':MAX_LINE,'writers':MAX_WRITERS,'status_bytes':MAX_STATUS}
    config={'caps':caps,'artifact_root':str(TASK_BASE.resolve()),'timing_scope':TIMING_SCOPE}
    return {'module_path':str(source),'module_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),
        'configuration_sha256':hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        'caps':caps,'timing_scope':TIMING_SCOPE}


def reject_reparse(path):
    path=Path(path)
    for p in (path,*path.parents):
        if p.exists() and getattr(p.lstat(),'st_file_attributes',0)&stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise RuntimeError('Observer path contains a reparse point')


def save_status(path,value):
    encoded=(json.dumps(value,ensure_ascii=True,separators=(',',':'))+'\n').encode('ascii')
    if len(encoded)>MAX_STATUS:raise RuntimeError('Bounded observer status exceeded')
    reject_reparse(path.parent)
    if path.exists():reject_reparse(path)
    # Metadata inventories may stat every enumerated path. Keep one persistent
    # FileId; only the closed/quiescent parent is allowed to parse this JSON.
    with path.open('r+b' if path.exists() else 'x+b',buffering=0) as f:
        try:
            f.seek(0)
            if f.write(encoded)!=len(encoded):raise OSError('Observer status short write')
            f.truncate();f.flush();os.fsync(f.fileno())
        except BaseException:
            # A failed final fsync must not leave a superficially accepted JSON.
            try:f.seek(0);f.truncate(0);f.flush()
            except Exception:pass
            raise


def register_writer(directory,identity):
    lock_path=directory/'registry.lock';registry=directory/'registry.json'
    reject_reparse(lock_path);reject_reparse(registry)
    with lock_path.open('a+b') as lock:
        if lock.tell()==0:lock.write(b'0');lock.flush()
        acquired=False
        for _ in range(100):
            lock.seek(0)
            try:msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1);acquired=True;break
            except OSError:time.sleep(.001)
        if not acquired:raise RuntimeError('Observer registration lock unavailable')
        try:
            value=json.loads(registry.read_text(encoding='ascii')) if registry.exists() else {'schema':'native_end_registry_v1','valid':True,'writers':[]}
            writers=value['writers']
            if not value.get('valid') or identity in writers or len(writers)>=MAX_WRITERS:
                value.update(valid=False,rejected_writer=identity,reason='duplicate_or_excess_writer')
                save_status(registry,value)
                raise RuntimeError('Observer writer population rejected')
            writers.append(identity);save_status(registry,value)
        finally:
            lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)


def _ns(value):return value if type(value) is int and 0<value<2**63 else None
def _id(value):return value if isinstance(value,str) and 0<len(value)<=64 and value.isprintable() else None


class NativeEndObserver(AIPerfLifecycleMixin):
    def __init__(self,service_id=None,run=None,**kwargs):
        if os.environ.get(ENABLE_ENV)!='1':raise PostProcessorDisabled('Native end observer explicitly disabled')
        super().__init__(id='rc-native-end-'+str(service_id or 'processor'),**kwargs)
        artifact=Path(run.cfg.artifacts.dir)
        reject_reparse(artifact)
        artifact=artifact.resolve(strict=True)
        if not artifact.is_dir() or TASK_BASE not in artifact.parents:
            raise RuntimeError('Observer artifacts must be a strict task-owned descendant')
        self.directory=artifact/'native-record-end-v1';self.directory.mkdir(exist_ok=True);reject_reparse(self.directory)
        self.identity={'pid':os.getpid(),'create_time':psutil.Process().create_time()}
        self.observer_identity=observer_identity()
        register_writer(self.directory,self.identity)
        self.service_id=_id(service_id) if service_id is not None else None
        self.path=self.directory/f"native-end-{self.identity['pid']}.jsonl"
        self.status_path=self.path.with_suffix('.status.json')
        if self.status_path.exists():raise FileExistsError('Existing observer evidence cannot be replaced')
        self._file=self.path.open('xb',buffering=0)
        self._lock=threading.Lock();self._closed=False;self._errors=set()
        self._seen=0;self._written=0;self._bytes=0;self._observed_ns=0;self._max_observed_ns=0
        try:self._status()
        except Exception:
            try:self._file.close()
            finally:self._closed=self._file.closed
            raise

    def _status(self):
        save_status(self.status_path,{'schema':'native_end_status_v1',**self.identity,'service_id':self.service_id,
            'closed':self._closed,'accepted':self._closed and not self._errors,'errors':sorted(self._errors),
            'records_seen':self._seen,'records_written':self._written,'bytes_written':self._bytes,
            'caps':{'records_per_PID':MAX_RECORDS,'bytes_per_PID':MAX_BYTES,'line_bytes':MAX_LINE,'writers':MAX_WRITERS},
            'observer_identity':self.observer_identity,'python_executable':os.path.realpath(__import__('sys').executable),
            'observe_wall_ns_sum':self._observed_ns,'observe_wall_ns_max':self._max_observed_ns,
            'timing_scope':TIMING_SCOPE,
            'mandatory_collector_gate':'Native local observer/finalizer exceptions can be logged without failing native. Require registry valid, every sidecar closed/accepted, exact full UUID set and all original gates.'})

    def _extract(self,ctx):
        request=ctx.record.request;meta=ctx.metadata
        uuid=_id(getattr(meta,'x_request_id',None));session=_id(getattr(meta,'conversation_id',None))
        original_uuid=_id(getattr(getattr(request,'request_info',None),'x_request_id',None))
        raw_end=getattr(request,'end_perf_ns',None)
        start=_ns(getattr(request,'start_perf_ns',None));end=_ns(raw_end)
        responses=getattr(request,'responses',None) or []
        last=responses[-1] if responses else None
        last_message=_ns(getattr(last,'perf_ns',None));last_content=None
        # Avoid ParsedResponseRecord cached properties: reading them can write caches.
        for response in (getattr(ctx.record,'responses',None) or []):
            if getattr(response,'data',None):last_content=_ns(getattr(response,'perf_ns',None))
        status=getattr(request,'status',None)
        cancelled=getattr(request,'cancellation_perf_ns',None) is not None or getattr(meta,'was_cancelled',False) is True
        error_present=getattr(request,'error',None) is not None
        reasons=[]
        if uuid is None or session is None:reasons.append('missing_or_unbounded_ID')
        if original_uuid is None or uuid!=original_uuid:reasons.append('request_metadata_ID_mismatch')
        if start is None:reasons.append('missing_start')
        if end is None:reasons.append('missing_raw_native_end_no_fallback')
        if last_message is None or last_content is None:reasons.append('missing_last_message_or_content')
        if not isinstance(last,SSEMessage):reasons.append('not_confirmed_SSE')
        if status!=200 or error_present or cancelled:reasons.append('noncomplete_or_error_or_cancel')
        if all(v is not None for v in (start,last_content,last_message,end)) and not start<=last_content<=last_message<=end:
            reasons.append('timestamp_order_invalid')
        return {'v':1,'client_uuid':uuid,'request_client_uuid':original_uuid,'session_id':session,'start_perf_ns':start,
            'consumer_sse_loop_finished_perf_ns':end,'last_message_perf_ns':last_message,'last_content_perf_ns':last_content,
            'raw_end_field_state':'null' if raw_end is None else 'zero' if type(raw_end) is int and raw_end==0 else 'positive_int' if end is not None else 'invalid_type_or_range',
            'status':status if type(status) is int else None,'error_present':error_present,'cancelled':cancelled,
            'complete_native_SSE_marker':not reasons,'reasons':reasons}

    async def observe(self,ctx):
        started=time.perf_counter_ns()
        with self._lock:
            previous_errors=set(self._errors)
            try:
                self._seen+=1
                if self._closed:self._errors.add('record_after_finalize');return
                if self._seen>MAX_RECORDS:self._errors.add('record_cap');return
                row=self._extract(ctx)
                if not row['complete_native_SSE_marker']:self._errors.add('incomplete_row_coverage')
                encoded=(json.dumps(row,ensure_ascii=True,separators=(',',':'))+'\n').encode('ascii')
                if len(encoded)>MAX_LINE:self._errors.add('line_cap');return
                if self._bytes+len(encoded)>MAX_BYTES:self._errors.add('byte_cap');return
                written=self._file.write(encoded)
                if written!=len(encoded):self._errors.add('short_write');return
                self._written+=1;self._bytes+=written
            except Exception:
                self._errors.add('sidecar_extract_or_IO_error')
            finally:
                if self._errors!=previous_errors or self._seen%64==0:
                    try:self._status()
                    except Exception:self._errors.add('status_IO_error')
                elapsed=time.perf_counter_ns()-started
                self._observed_ns+=elapsed;self._max_observed_ns=max(self._max_observed_ns,elapsed)

    @on_stop
    async def finalize_artifact(self):
        with self._lock:
            if not self._closed:
                try:self._file.flush();os.fsync(self._file.fileno())
                except Exception:self._errors.add('finalize_IO_error')
                finally:
                    try:self._file.close()
                    except Exception:self._errors.add('close_IO_error')
                    self._closed=self._file.closed
            try:self._status()
            except Exception:self._errors.add('status_IO_error')
            if self._errors:raise RuntimeError('Native end sidecar invalid: '+','.join(sorted(self._errors)))
