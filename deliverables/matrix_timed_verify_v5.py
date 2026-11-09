"""Pinned v4 whole-population gate; only C64 client worker expectation becomes8."""
from pathlib import Path
import hashlib,inspect,types
import matrix_timed_verify_v2 as prior

BASE=Path(__file__).resolve().parent
V4_SHA='f16c4635bce01ef0a5638a2045f3024ab5791421917151b808950f73af5e8ce2'
PRIOR_SHA='1394fbae2bdb1dc110ad5b0f6840541f92797343b4dc964c62c54d50bd3b03e5'

def worker_source():
 if hashlib.sha256(Path(prior.__file__).read_bytes()).hexdigest()!=PRIOR_SHA:raise RuntimeError('Pinned whole-population source changed')
 source=inspect.getsource(prior.verify);anchor='str(min(concurrency,16))'
 if source.count(anchor)!=1:raise RuntimeError('Worker expectation anchor changed')
 return source.replace(anchor,"'8'")

def adapted_source():
 path=BASE/'matrix_timed_verify_v4.py';source=path.read_text(encoding='utf-8')
 if hashlib.sha256(path.read_bytes()).hexdigest()!=V4_SHA:raise RuntimeError('Pinned v4 verifier changed')
 changes={"source = inspect.getsource(prior.verify)":"source = _WORKER_SOURCE()",
          'or concurrency not in (1,2,4,8,16,32,64) or arm':'or concurrency not in (64,) or arm',
          'matrix_native_duration_whole_verification_v4':'matrix_native_duration_whole_verification_v5'}
 for before,after in changes.items():
  if source.count(before)!=1:raise RuntimeError('V5 verifier adaptation anchor changed')
  source=source.replace(before,after)
 return source

_gate=types.ModuleType('_matrix_whole_v5');_gate.__file__=__file__;_gate._WORKER_SOURCE=worker_source
exec(compile(adapted_source(),__file__+'::pinned-v4-worker8','exec'),_gate.__dict__)

def verify(batch,labels_path,*,cap=6000,concurrency=64,arm='l3',protocol=None):
 if type(cap) is not int or cap!=6000 or type(concurrency) is not int or concurrency!=64:raise ValueError('Only frozen C64 cap6000 worker8 retry')
 return _gate.verify(batch,labels_path,cap=cap,concurrency=concurrency,arm=arm,protocol=protocol)
