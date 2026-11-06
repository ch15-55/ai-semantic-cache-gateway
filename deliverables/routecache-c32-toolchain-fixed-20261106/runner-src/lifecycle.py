"""One bounded lifecycle for startup, native issuance/export and real drain."""
from pathlib import Path
import json
import time

STARTUP_SECONDS = 180
NATIVE_SECONDS = 780  # 600 issue + 120 grace + 60 export
TOTAL_SECONDS = 1290
CLEANUP_RESERVE_SECONDS = 330  # native cleanup, dual drains, six*(5+15+5+5+2*5) service close plus margin
CHARGE_SECONDS = 1300
DRAIN_SECONDS = 10
NODES = ('mock', 'mock-slow')
OCCUPANCY = ('inflight', 'waiting', 'decoding_tokens')


class Lifecycle:
    def __init__(self, clock=time.monotonic, sleep=time.sleep):
        self.clock, self.sleep = clock, sleep
        self.begin = clock()
        self.total_deadline = self.begin + TOTAL_SECONDS
        self.native_begin = None
        self.phase = 'startup'

    def deadline(self):
        if self.phase == 'startup':
            return min(self.begin + STARTUP_SECONDS,
                       self.total_deadline - CLEANUP_RESERVE_SECONDS)
        if self.phase == 'native':
            return min(self.native_begin + NATIVE_SECONDS,
                       self.total_deadline - CLEANUP_RESERVE_SECONDS)
        return self.total_deadline

    def remaining(self):
        value = self.deadline() - self.clock()
        if value <= 0:
            raise TimeoutError('Lifecycle %s deadline exhausted' % self.phase)
        return value

    def mark_native(self):
        if self.native_begin is not None or self.phase != 'startup':
            raise RuntimeError('Native phase may begin only once')
        self.remaining()
        self.native_begin = self.clock()
        self.phase = 'native'
        return self.native_begin

    def cleanup(self):
        self.phase = 'cleanup'
        return self.remaining()

    def identity(self):
        return {'startup_seconds': STARTUP_SECONDS,
                'native_seconds': NATIVE_SECONDS,
                'total_seconds': TOTAL_SECONDS,
                'cleanup_reserve_seconds': CLEANUP_RESERVE_SECONDS,
                'charge_seconds': CHARGE_SECONDS,
                'begin_monotonic': self.begin,
                'native_begin_monotonic': self.native_begin,
                'total_deadline_monotonic': self.total_deadline}


def attach(stack, clock=time.monotonic, sleep=time.sleep):
    """Call before start_dependencies; bound the existing owned HTTP helpers."""
    if hasattr(stack, '_lifecycle'):
        raise RuntimeError('Lifecycle already attached')
    life = stack._lifecycle = Lifecycle(clock, sleep)
    original_request = stack._request

    def request(url, body=None, api_key=None, timeout=15, method=None):
        budget = min(float(timeout), life.remaining())
        value = original_request(url, body, api_key, timeout=budget, method=method)
        life.remaining()  # A response returned beyond the deadline is invalid.
        return value

    stack._request = request
    if hasattr(stack, '_wait'):
        original_wait = stack._wait

        def wait(record, url, timeout=120):
            value = original_wait(record, url,
                                  timeout=min(float(timeout), life.remaining()))
            life.remaining()
            return value

        stack._wait = wait
    return life


def mark_native(stack):
    stack._overlap_load_start=stack._lifecycle.mark_native()
    return stack._overlap_load_start


def native_remaining(stack):
    life = stack._lifecycle
    if life.phase != 'native':
        raise RuntimeError('Native budget requested outside native phase')
    return life.remaining()


def finish(stack):
    life=stack._lifecycle
    life.cleanup()
    value=life.identity()
    value.update(passed=True,actual_wall_seconds=life.clock()-life.begin)
    directory=Path(stack.root).parent if hasattr(stack,'root') else None
    return value


def quiescence(stack, batch, stage='snapshot'):
    """Both live nodes must report zero occupancy before any Mock is stopped."""
    if stage not in ('snapshot', 'stop'):
        raise ValueError(stage)
    batch = Path(batch)
    batch.mkdir(parents=True, exist_ok=True)
    path = batch / ('backend-quiescence.json' if stage == 'snapshot'
                    else 'dual-backend-quiescence.json')
    if path.exists():
        raise FileExistsError('Retain existing drain receipt: ' + str(path))
    life = stack._lifecycle
    begin = life.clock()
    deadline = min(begin + DRAIN_SECONDS, life.total_deadline)
    polls, passed, failure, states = [], False, None, {}
    try:
        life.cleanup()
        if not set(NODES).issubset(stack._ports):
            raise RuntimeError('Both owned Mock ports are required before stop')
        while True:
            states = {}
            row = {'elapsed_seconds': life.clock() - begin, 'nodes': states}
            polls.append(row)
            for node in NODES:
                remaining = min(deadline - life.clock(), life.remaining())
                if remaining <= 0:
                    raise TimeoutError('Dual backend drain deadline exhausted')
                code, _, raw = stack._request(
                    'http://127.0.0.1:%d/admin/status' % stack._ports[node],
                    timeout=min(2, remaining))
                if life.clock() >= deadline:
                    raise TimeoutError('Dual backend status returned beyond drain deadline')
                if code != 200:
                    raise RuntimeError('Mock status HTTP %s' % code)
                status = json.loads(raw)
                states[node] = status
                if any(type(status.get(key)) is not int or status[key] < 0
                       for key in OCCUPANCY):
                    raise RuntimeError('Actual backend occupancy unknown: ' + node)
            row['received_elapsed_seconds'] = life.clock() - begin
            if all(all(status[key] == 0 for key in OCCUPANCY)
                   for status in states.values()):
                passed = True
                break
            remaining = min(deadline - life.clock(), life.remaining())
            if remaining <= 0:
                raise TimeoutError('Dual backend drain deadline exhausted')
            life.sleep(min(.1, remaining))
    except BaseException as exc:
        failure = repr(exc)
    value = {'schema': 'fixed_C32_dual_real_quiescence_v1',
             'stage': stage, 'passed': passed, 'before_stop': True,
             'before_Mock_stop': True, 'forced_or_stop_to_reduce_work': False,
             'forced_or_unverified_terminal_cost': not passed,
             'failure': failure, 'polls': polls, 'poll_count': len(polls),
             'actual_wall_seconds': life.clock() - begin,
             'last_observed_status': states, 'lifecycle': life.identity()}
    with path.open('x', encoding='utf-8') as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write('\n')
    if not passed:
        raise RuntimeError('Dual backend quiescence failed: ' + str(failure))
    return value
