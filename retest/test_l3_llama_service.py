import json
from collections import Counter
from http.client import RemoteDisconnected
from pathlib import Path
import sys
import time
import unittest
from unittest.mock import MagicMock, Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "deploy"), *sys.path]):
    import l3_llama_service as service


class AdaptiveMicrobatchTests(unittest.TestCase):
    def assert_dispatch(self, mode, active, expected_wait):
        batcher = service.EquivalenceBatcher(0, .002, 8, 0, mode)
        self.addCleanup(batcher.close)
        batcher.active = active
        job = service.EquivalenceJob(("m", None), ["q"], [0], 1, 1)
        # Score records the dispatch time while the queue lock is held.
        # Stop at the Future wait so tests can drive the worker deterministically.
        job.done = Mock()
        with (patch.object(service, "EquivalenceJob", return_value=job),
              patch.object(service.time, "monotonic", return_value=0)):
            batcher.score(job.key, job.prompts, job.indices, job.count, job.deadline)
        self.assertEqual(job.dispatch_at, expected_wait)

    def test_idle_auto_dispatches_without_window(self):
        self.assert_dispatch("auto", 0, 0)

    def test_busy_auto_caps_window(self):
        self.assert_dispatch("auto", 1, .002)

    def test_legacy_records_fixed_window(self):
        self.assert_dispatch("1", 0, .002)

    def make_queue(self, mode, keys, deadlines, limit=8):
        batcher = service.EquivalenceBatcher(0, .002, limit, 0, mode)
        self.addCleanup(batcher.close)
        for key, deadline in zip(keys, deadlines):
            batcher.pending.append(service.EquivalenceJob(key, ["q"], [0], 1, deadline, .002))
            batcher.pending_docs += 1
        return batcher

    def test_auto_coalesces_after_previous_worker_exits(self):
        key = ("m", None)
        batcher = self.make_queue("auto", [key, key], [1, 1])
        with (patch.object(service.time, "monotonic", side_effect=[.001, .002]),
              patch.object(batcher.condition, "wait") as wait):
            self.assertEqual(len(batcher._take()), 2)
            wait.assert_called_once_with(.001)

    def test_legacy_releases_immediately_after_previous_worker_exits(self):
        key = ("m", None)
        batcher = self.make_queue("1", [key], [1])
        with (patch.object(service.time, "monotonic", return_value=.001),
              patch.object(batcher.condition, "wait") as wait):
            self.assertEqual(len(batcher._take()), 1)
            wait.assert_not_called()

    def test_deadline_and_incompatible_authorization_do_not_wait(self):
        key = ("m", "Bearer t1")
        for keys, deadlines in (([key], [.0025]), ([key, ("m", "Bearer t2")], [1, 1]),
                                ([key, ("other-model", "Bearer t1")], [1, 1])):
            with self.subTest(keys=keys, deadlines=deadlines):
                batcher = self.make_queue("auto", keys, deadlines)
                with (patch.object(service.time, "monotonic", return_value=.001),
                      patch.object(batcher.condition, "wait") as wait):
                    self.assertEqual(len(batcher._take()), 1)
                    wait.assert_not_called()

    def test_expired_and_cancelled_heads_do_not_consume_capacity(self):
        key = ("m", None)
        batcher = self.make_queue("auto", [key] * 3, [.0005, 1, .0025])
        self.assertTrue(batcher.pending[1].done.cancel())
        with patch.object(service.time, "monotonic", return_value=.001):
            self.assertEqual(len(batcher._take()), 1)
        self.assertEqual(batcher.pending_docs, 0)

    def test_merged_documents_map_back_to_each_response(self):
        calls = Counter()

        def upstream(_conn, payload, authorization, deadline):
            calls[tuple(payload["prompt"])] += 1
            self.assertEqual(authorization, "Bearer a")
            self.assertGreater(deadline, time.monotonic())
            return [{"index": i, "completion_probabilities": [{"top_probs": [
                {"token": "YES", "prob": .9 if prompt == "yes" else .1},
                {"token": "NO", "prob": .1 if prompt == "yes" else .9}]}]}
                for i, prompt in reversed(list(enumerate(payload["prompt"])))]

        with patch.object(service, "completion_rows", side_effect=upstream):
            batcher = self.make_queue("auto", [], [])
            key = ("m", "Bearer a")
            d = time.monotonic() + 1
            yes = service.EquivalenceJob(key, ["yes"], [1], 2, d)
            no = service.EquivalenceJob(key, ["no"], [0], 1, d)
            batcher.pending.extend([yes, no])
            batcher.pending_docs = 2
            with patch.object(batcher, "_take", side_effect=iter([[yes, no], None])):
                # _serve normally receives Futures already marked as running.
                batcher.active = 1
                self.assertTrue(yes.done.set_running_or_notify_cancel())
                self.assertTrue(no.done.set_running_or_notify_cancel())
                batcher._serve()
        self.assertEqual(calls, {("yes", "no"): 1})
        self.assertLess(yes.done.result()["results"][0]["relevance_score"], -10)
        self.assertGreater(yes.done.result()["results"][1]["relevance_score"], 0)
        self.assertLess(no.done.result()["results"][0]["relevance_score"], 0)


class EquivalenceModeTests(unittest.TestCase):
    def test_wrapper_configures_llama_unified_kv_only_for_microbatch(self):
        args = ["l3_llama_service.py", "equivalence", "--host", "127.0.0.1", "--port", "0",
                "--", "llama-server", "-np", "8"]
        for mode in ("auto", "1", "0"):
            with (self.subTest(mode=mode), patch.object(sys, "argv", args),
                  patch.dict(service.os.environ, {"L3_EQUIVALENCE_MICROBATCH": mode,
                                                  "L3_EQUIVALENCE_BATCH_WINDOW_MS": "1.5"}),
                  patch.object(service.subprocess, "Popen") as popen,
                  patch.object(service.signal, "signal"), patch.object(service, "warm_equivalence"),
                  patch.object(service, "EquivalenceBatcher") as batcher,
                  self.assertRaises(SystemExit)):
                popen.return_value.poll.return_value = 0
                service.main()
            command, = popen.call_args.args
            self.assertEqual(command.count("--kv-unified"), int(mode != "0"))
            self.assertEqual(command[command.index("-np") + 1], "8")
            if mode != "0":
                self.assertEqual(batcher.call_args.args[1:], (.0015, 8, 2 if mode == "auto" else 1, mode))
                batcher.return_value.close.assert_called_once()
            else:
                batcher.assert_not_called()


class EquivalenceReconnectTests(unittest.TestCase):
    def test_stale_connections_retry_once_with_remaining_timeout(self):
        aborted = ConnectionAbortedError("WinError 10053")
        aborted.winerror = 10053
        for failure in (aborted, RemoteDisconnected()):
            with self.subTest(failure=failure):
                conn = MagicMock(sock=None)
                reply = conn.getresponse.return_value.__enter__.return_value
                reply.status = 200
                reply.read.return_value = json.dumps([1]).encode()
                conn.request.side_effect = [failure, None]
                rows = service.completion_rows(conn, {}, None, time.monotonic() + .2)
                self.assertEqual(rows, [1])
                self.assertEqual(conn.request.call_count, 2)
                conn.close.assert_called_once()
                self.assertGreater(conn.timeout, 0)
                self.assertLessEqual(conn.timeout, .2)

    def test_deadline_disables_retry_and_closes_stale_socket(self):
        conn = Mock(sock=None)
        conn.request.side_effect = RemoteDisconnected()
        with (patch.object(service.time, "monotonic", side_effect=[0, .001, .002, .004]),
              self.assertRaises(TimeoutError)):
            service.completion_rows(conn, {}, None, .003)
        conn.request.assert_called_once()
        self.assertGreaterEqual(conn.close.call_count, 1)
