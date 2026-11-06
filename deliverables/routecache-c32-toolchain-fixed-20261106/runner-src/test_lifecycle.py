"""Synthetic lifecycle tests: no processes, HTTP requests or performance load."""
import json
from pathlib import Path
import tempfile
import unittest

import lifecycle as lc


class Clock:
    def __init__(self):
        self.now = 0.

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class Stack:
    def __init__(self, clock, busy=False, delay=0):
        self._ports = {'mock': 12001, 'mock-slow': 12002}
        self.clock, self.busy, self.delay = clock, busy, delay
        self.calls = []

    def _request(self, url, body=None, api_key=None, timeout=15, method=None):
        self.calls.append((url, timeout))
        self.clock.now += self.delay
        return 200, {}, json.dumps({'inflight': int(self.busy),
                                    'waiting': 0, 'decoding_tokens': 0}).encode()

    def _wait(self, record, url, timeout=120):
        self.calls.append(('wait', timeout))


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.batch = Path(self.tmp.name)
        self.clock = Clock()
        self.stack = Stack(self.clock)
        lc.attach(self.stack, self.clock, self.clock.sleep)

    def tearDown(self):
        self.tmp.cleanup()

    def test_after_240_and_both_stage_receipts(self):
        lc.mark_native(self.stack)
        self.clock.now = 650
        self.assertEqual(lc.native_remaining(self.stack), 130)
        self.assertTrue(lc.quiescence(self.stack, self.batch)['passed'])
        self.assertTrue(lc.quiescence(self.stack, self.batch, 'stop')['passed'])
        self.assertEqual(len(self.stack.calls), 4)
        self.assertTrue((self.batch / 'backend-quiescence.json').exists())
        self.assertTrue((self.batch / 'dual-backend-quiescence.json').exists())

    def test_real_busy_timeout(self):
        lc.mark_native(self.stack)
        self.clock.now = 650
        self.stack.busy = True
        with self.assertRaises(RuntimeError):
            lc.quiescence(self.stack, self.batch)
        result = json.loads((self.batch / 'backend-quiescence.json').read_text())
        self.assertFalse(result['passed'])
        self.assertGreater(result['poll_count'], 0)
        self.assertAlmostEqual(result['actual_wall_seconds'], 10)

    def test_late_status_rejected(self):
        lc.mark_native(self.stack)
        self.clock.now = 650
        self.stack.delay = 11
        with self.assertRaises(RuntimeError):
            lc.quiescence(self.stack, self.batch)
        result = json.loads((self.batch / 'backend-quiescence.json').read_text())
        self.assertIn('beyond drain deadline', result['failure'])

    def test_missing_node_rejected(self):
        self.stack._ports.pop('mock-slow')
        with self.assertRaises(RuntimeError):
            lc.quiescence(self.stack, self.batch)
        self.assertEqual(self.stack.calls, [])

    def test_startup_native_and_cleanup_deadlines(self):
        self.clock.now = 179
        self.stack._wait({}, 'http://localhost')
        self.assertEqual(self.stack.calls[-1][1], 1)
        lc.mark_native(self.stack)
        self.assertEqual(lc.native_remaining(self.stack), 780)
        self.clock.now = 959
        with self.assertRaises(TimeoutError):
            lc.native_remaining(self.stack)
        self.stack._lifecycle.cleanup()
        self.assertEqual(self.stack._lifecycle.remaining(), 331)
        self.clock.now = 1290
        with self.assertRaises(TimeoutError):
            self.stack._request('http://localhost')

    def test_startup_expiry_and_late_http_response(self):
        self.clock.now = 180
        with self.assertRaises(TimeoutError):
            lc.mark_native(self.stack)
        self.clock.now = 179
        self.stack.delay = 2
        with self.assertRaises(TimeoutError):
            self.stack._request('http://localhost', timeout=20)
        self.assertEqual(self.stack.calls[-1][1], 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
