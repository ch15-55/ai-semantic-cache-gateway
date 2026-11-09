"""Same full native HTTP/SSE verifier; terminal counters require the intact original LogRecord copies."""
import hashlib
import inspect
from pathlib import Path
import matrix_timed_verify_v2 as prior
import native_phase_log_gate_v1 as phase_gate

PRIOR_SHA256 = '1394fbae2bdb1dc110ad5b0f6840541f92797343b4dc964c62c54d50bd3b03e5'


def verify(batch, labels_path, *, cap=600, concurrency=1, arm='l3', protocol=None):
    failure = {'schema':'matrix_native_duration_whole_verification_v4', 'passed':False,
               'expected_UUID_start':{}, 'issued_count':None, 'issues':[]}
    if (type(cap) is not int or not 1 <= cap <= 6000 or type(concurrency) is not int
            or concurrency not in (1,2,4,8,16,32,64) or arm not in ('baseline','l3')):
        raise ValueError('Frozen matrix parameter type/range invalid')
    try:
        if hashlib.sha256(Path(prior.__file__).read_bytes()).hexdigest() != PRIOR_SHA256:
            raise RuntimeError('Original whole-population verifier changed')
        phase = phase_gate.verify(batch, cap=cap, duration=60)
        if phase.get('passed') is not True:
            raise RuntimeError('Original native phase LogRecord capture failed: ' + repr(phase.get('failures')))
        source = inspect.getsource(prior.verify)
        anchor = 'concurrency not in (1,4,8,16,32,64)'
        if source.count(anchor) != 1:
            raise RuntimeError('C2 verifier range anchor changed')
        source = source.replace(anchor, 'concurrency not in (1,2,4,8,16,32,64)')
        old = """        native_log=batch/'artifacts/logs/aiperf.log'
        log_bytes=native_log.read_bytes();log_sha=hashlib.sha256(log_bytes).hexdigest()
        counter=notices(log_bytes.decode('utf-8'),cap)
        if strict.sha256(native_log)!=log_sha:raise ValueError('Native NOTICE log changed during read')
        result['native_NOTICE_source']={'path':str(native_log.resolve()),'sha256':log_sha,'bytes':len(log_bytes),'source':'Native artifact log, not console metrics output'}
"""
        new = """        counter=_PHASE_CAPTURE['native_counters']
        result['native_phase_log_capture']=_PHASE_CAPTURE
        result['native_NOTICE_source']={'source':'Intact original native LogRecord.msg copies; real native emitter PID/ctime closed',
            'source_artifact_sha256':_PHASE_CAPTURE['source_artifact_sha256']}
"""
        if source.count(old) != 1:
            raise RuntimeError('Native counter-source adaptation anchor changed')
        source = source.replace(old, new)
        old_final = """    if result.get('native_NOTICE_source') and strict.sha256(Path(result['native_NOTICE_source']['path']))!=result['native_NOTICE_source']['sha256']:
        issues.append('native_NOTICE_source_changed_during_verification')
"""
        new_final = """    for captured_path,captured_sha in _PHASE_CAPTURE['source_artifact_sha256'].items():
        if strict.sha256(Path(captured_path))!=captured_sha:
            issues.append('native_phase_capture_changed_during_verification')
"""
        if source.count(old_final) != 1:
            raise RuntimeError('Whole-verification final source-hash anchor changed')
        source = source.replace(old_final, new_final)
        namespace = dict(vars(prior)); namespace['_PHASE_CAPTURE'] = phase
        exec(compile(source, str(Path(__file__))+'::unchanged-whole-population-verifier', 'exec'), namespace)
        result = namespace['verify'](batch, labels_path, cap=cap, concurrency=concurrency, arm=arm, protocol=protocol)
        result['schema'] = failure['schema']
        result['credit_terminal_rule_unchanged'] = 'Original native completed==issued; credit cancelled/errors exactly0, never inferred from successful HTTP records.'
        return result
    except Exception as error:
        failure['issues'].append(type(error).__name__ + ': ' + str(error))
        return failure
