"""Closed-only validation of copied ORIGINAL native PhaseRunner LogRecords."""
from __future__ import annotations
import hashlib
import json
import math
from pathlib import Path
import re

import matrix_timed_verify_v2 as original
import native_end_functional_pilot as parent

NAME = re.compile(r'^phase-log-(\d+)-(\d+)\.jsonl$')
EVENTS = ['started', 'sending_complete', 'complete']
PREFIXES = ['Phase profiling (profiling) started |',
            'Phase profiling (profiling) sending complete |',
            'Phase profiling (profiling) complete |']
CAPS = {'records': 3, 'bytes': 65536, 'line': 8192}


def integer(v):
    return type(v) is int and v >= 0


def number(v):
    return type(v) in (int, float) and math.isfinite(v)


def no_reparse(path):
    for p in [path, *path.parents]:
        if p.exists() and (p.is_symlink() or getattr(p.stat(), 'st_file_attributes', 0) & 1024):
            raise ValueError('Reparse phase-capture path')


def counters(messages, cap, duration):
    if duration is not None:
        result = original.notices('\n'.join(messages), cap, duration)
        if 'timeout_triggered=True' not in messages[1]:
            raise ValueError('Timed native phase did not stop on duration')
        return result
    # A separately declared fixed-count functional probe never borrows the timed rule.
    patterns = [
        r'Phase profiling \(profiling\) started(?: \| phase_index=0)?(?: \| profiling_index=0)? \| target: ([\d,]+) requests$',
        r'Phase profiling \(profiling\) sending complete \| sent=([\d,]+), completed=([\d,]+), in_flight=([\d,]+)',
        r'Phase profiling \(profiling\) complete \| completed=([\d,]+), cancelled=([\d,]+), errors=([\d,]+).*?elapsed=([\d.]+)s']
    matched = [re.search(p, m) for p, m in zip(patterns, messages)]
    if not all(matched):
        raise ValueError('Native fixed-count functional phase format mismatch')
    begin, sent, end = matched
    parse = lambda v: int(v.replace(',', ''))
    issued, complete, cancelled, errors = parse(sent[1]), parse(end[1]), parse(end[2]), parse(end[3])
    snapshot, inflight = parse(sent[2]), parse(sent[3])
    if (parse(begin[1]) != cap or issued != cap or snapshot + inflight != issued
            or 'timeout_triggered=True' in messages[1]):
        raise ValueError('Fixed-count functional native counters mismatch')
    if any('grace_period_timeout=True' in m or 'was_cancelled=True' in m for m in messages):
        raise ValueError('Native grace/cancellation path')
    return {'issued': issued, 'completed_including_errors': complete, 'cancelled': cancelled,
            'errors': errors, 'issued_snapshot_completed': snapshot, 'issued_snapshot_in_flight': inflight,
            'elapsed_seconds_including_drain': float(end[4]), 'duration_seconds': None,
            'request_safety_cap': cap, 'source_scope': 'Original native fixed-count phase messages; functional only.'}


def parse_capture(directory, allowed_identities, *, cap, duration=60):
    """Component parser. Caller must establish real native process closure and source freeze."""
    directory = Path(directory).absolute()
    no_reparse(directory)
    directory = directory.resolve()
    result = {'schema': 'native_phase_log_capture_component_v1', 'passed': False, 'failures': [],
              'source_artifact_sha256': {}, 'formal_acceptance': False,
              'scope': 'Original native LogRecord.msg copies; no fabricated/reassembled terminal event.'}
    try:
        if type(cap) is not int or cap < 1 or (duration is not None and (not number(duration) or duration <= 0)):
            raise ValueError('Invalid declared phase purpose/cap/duration')
        files = sorted(directory.iterdir())
        data = [p for p in files if NAME.fullmatch(p.name)]
        if len(data) != 1:
            raise ValueError('Exactly one native phase-emitter file required')
        path = data[0]; match = NAME.fullmatch(path.name)
        pid, birth = int(match[1]), int(match[2]); status_path = path.with_suffix('.status.json')
        if len(files) != 2 or set(files) != {path, status_path}:
            raise ValueError('Unknown, incomplete or extra phase-capture artifact')
        snapshots = {}
        for p, bound in ((path, CAPS['bytes']), (status_path, 8192)):
            no_reparse(p)
            before = p.stat()
            with p.open('rb') as stream:
                raw = stream.read(bound + 1)
            if len(raw) > bound:
                raise ValueError('Phase-capture byte cap exceeded')
            snapshots[p] = (raw, before.st_ino, before.st_size)
            result['source_artifact_sha256'][str(p)] = hashlib.sha256(raw).hexdigest()
        raw = snapshots[path][0]
        lines = raw.splitlines(keepends=True)
        if len(lines) != 3 or any(not v.endswith(b'\n') or len(v) > CAPS['line'] for v in lines):
            raise ValueError('Missing/truncated/oversize phase message')
        records = [json.loads(v) for v in lines]
        status = json.loads(snapshots[status_path][0])
        created = status.get('create_time')
        if not number(created) or not any(p == pid and abs(t - created) <= .001 for p, t in allowed_identities):
            raise ValueError('Phase emitter lacks a matching resource-observed native PID/creation identity')
        if (type(pid) is not int or pid <= 0 or birth <= 0 or type(status.get('v')) is not int or status['v'] != 1
                or type(status.get('pid')) is not int or status['pid'] != pid
                or not integer(status.get('creation_filetime')) or status['creation_filetime'] != birth):
            raise ValueError('Phase status identity invalid')
        if (status.get('ready_for_parent_closed_gate') is not True or status.get('factory_is_current') is not True
                or status.get('errors') != [] or type(status.get('records_seen')) is not int or status['records_seen'] != 3
                or type(status.get('records_written')) is not int or status['records_written'] != 3
                or type(status.get('bytes_written')) is not int or status['bytes_written'] != len(raw)
                or status.get('caps') != CAPS):
            raise ValueError('Phase capture incomplete, replaced, erroneous or capped')
        for field in ('overhead_ns_sum', 'overhead_ns_max'):
            if not integer(status.get(field)):
                raise ValueError('Capture overhead observation missing')
        messages = []
        for seq, record in enumerate(records, 1):
            if (type(record.get('v')) is not int or record['v'] != 1 or type(record.get('pid')) is not int or record['pid'] != pid
                    or not number(record.get('create_time')) or record['create_time'] != created or type(record.get('creation_filetime')) is not int
                    or record['creation_filetime'] != birth or type(record.get('seq')) is not int or record['seq'] != seq
                    or record.get('event') != EVENTS[seq - 1] or record.get('logger') != 'PhaseRunner'
                    or type(record.get('levelno')) is not int or record['levelno'] != 25
                    or type(record.get('msg')) is not str
                    or not record['msg'].startswith(PREFIXES[seq - 1])
                    or '\r' in record['msg'] or '\n' in record['msg']):
                raise ValueError('Phase LogRecord identity/type/order mismatch')
            messages.append(record['msg'])
        counter = counters(messages, cap, duration)
        if counter['completed_including_errors'] != counter['issued'] or counter['cancelled'] or counter['errors']:
            raise ValueError('Native incomplete/error/cancelled credit phase')
        if duration is not None and not 0 < counter['issued'] < cap:
            raise ValueError('Timed phase exhausted finite data or issued no request')
        for p, (content, identity, size) in snapshots.items():
            current = p.stat()
            if current.st_ino != identity or current.st_size != size or p.read_bytes() != content:
                raise ValueError('Closed phase artifact changed during validation')
        if set(directory.iterdir()) != set(files):
            raise ValueError('Phase directory changed during validation')
        result.update(passed=True, native_counters=counter, messages=messages,
                      emitter={'pid': pid, 'create_time': created, 'creation_filetime': birth},
                      observed_capture_overhead_ns={'sum': status['overhead_ns_sum'], 'max': status['overhead_ns_max'],
                          'scope': 'Collector self observation; excludes final status fsync; external full-call fixture benchmark is separate.'})
    except Exception as error:
        result['failures'].append(type(error).__name__ + ': ' + str(error))
    return result


def verify(batch, *, cap, duration=60):
    batch = Path(batch).resolve()
    # The existing end-observer gate independently verifies original native processes are gone.
    closure = parent.native_parent_closure(batch)
    if closure.get('passed') is not True:
        raise ValueError('Original native process closure not proved')
    identities = [(p['pid'], p['create_time']) for p in closure['actual_native_identities']]
    result = parse_capture(batch / 'artifacts/native-phase-log-v1', identities, cap=cap, duration=duration)
    result['parent_closure'] = closure
    result['validator_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    return result
