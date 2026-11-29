"""Bounded control scenarios. Only the loopback fixture below receives traffic."""
import csv
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import client_control as C
import semantic_perf as P

SSE = (b'data: {"choices":[{"delta":{"content":"A"}}]}\n\n'
       b'data: {"choices":[{"delta":{"content":"B"}}],"usage":{"prompt_tokens":1,"completion_tokens":2}}\n\n'
       b'data: [DONE]\n\n')


class Backend:
    def __init__(self, folder, *, block_from=None, failures=False):
        self.folder, self.block_from, self.failures = folder, block_from, failures
        self.cv, self.release = threading.Condition(), threading.Event()
        self.seen, self.active = [], 0
        self.stopped = False
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def handle(self):
                try:
                    super().handle()
                except ConnectionResetError:
                    pass  # Windows closes an idle HTTP/1 connection with RST.

            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", "0")))
                index = int(self.headers["X-Trace-Index"])
                with owner.cv:
                    owner.seen.append(index)
                    owner.active += 1
                    owner.cv.notify_all()
                try:
                    if owner.failures and index == 2:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        self.connection.close()
                        self.close_connection = True
                        return
                    if owner.block_from and index >= owner.block_from:
                        deadline = time.monotonic() + 3
                        while not owner.release.is_set():
                            if time.monotonic() >= deadline:
                                raise RuntimeError("fixture release deadline")
                            ready, _, _ = select.select([self.connection], [], [], .02)
                            if ready and self.connection.recv(1, socket.MSG_PEEK) == b"":
                                return
                    status = 503 if owner.failures and index == 1 else 200
                    body = b'{}' if status == 503 else SSE
                    if owner.failures and index == 3:
                        body = SSE.split(b'data: [DONE]')[0]
                    self.send_response(status)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                except (OSError, RuntimeError):
                    pass
                finally:
                    with owner.cv:
                        owner.active -= 1
                        owner.cv.notify_all()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=lambda: self.server.serve_forever(poll_interval=.02), daemon=True)
        self.thread.start()
        C.save(self.folder/"backend-owner.json", dict(owner="M16 control fixture", pid=os.getpid(),
            host="127.0.0.1", port=self.port, started_monotonic_ns=time.monotonic_ns()))

    def wait_seen(self, count):
        deadline = time.monotonic()+3
        with self.cv:
            while len(self.seen) < count:
                remaining = deadline-time.monotonic()
                if remaining <= 0:
                    raise AssertionError(f"fixture saw {self.seen}, expected {count}")
                self.cv.wait(remaining)

    def stop(self):
        if self.stopped:
            return
        self.stopped = True
        # Inspect real files at the instant the runner asks this backend to stop.
        report, runner, diagnostics, summary, rows, live = {}, {}, {}, {}, [], []
        try:
            report = json.loads((self.folder/"requests_control.json").read_text(encoding="utf-8"))
            runner = json.loads((self.folder/"runner-result.json").read_text(encoding="utf-8"))
            with (self.folder/"requests.csv").open(newline="", encoding="utf-8-sig") as handle:
                rows = list(csv.DictReader(handle))
            live = (self.folder/"samples.jsonl").read_text(encoding="utf-8").splitlines()
            summary = json.loads((self.folder/"requests_summary.json").read_text(encoding="utf-8"))
            diagnostics = json.loads((self.folder/"diagnostics.jsonl.summary.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            pass
        with self.cv:
            deadline = time.monotonic()+1
            while self.active and time.monotonic() < deadline:
                self.cv.wait(deadline-time.monotonic())
            observation = dict(client_finalized=report.get("state") == "FINALIZED",
                runner_collected=runner.get("client_finished", False),
                outputs_flushed=report.get("outputs_flushed", False),
                summary_present=bool(summary), diagnostic_closed=bool(diagnostics.get("closed_unix_ns")),
                csv_rows=len(rows), live_rows=len(live), planned=report.get("planned"),
                active_at_stop=self.active, received=list(self.seen), pid=os.getpid(), port=self.port,
                observed_monotonic_ns=time.monotonic_ns())
        C.save(self.folder/"backend-stop-observation.json", observation)
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=1)
        observation["backend_thread_finished"] = not self.thread.is_alive()
        observation["stopped_monotonic_ns"] = time.monotonic_ns()
        C.save(self.folder/"backend-stop-observation.json", observation)


@unittest.skipUnless(os.environ.get("LOADGEN_CONTROL_BIN"), "set LOADGEN_CONTROL_BIN to the current built client")
class ControlIntegration(unittest.TestCase):
    def setUp(self):
        self.tmp = None
        artifact = os.environ.get("LOADGEN_CONTROL_ARTIFACTS")
        if artifact:
            parent = Path(artifact)
            if not parent.is_absolute():
                self.fail("artifact path must be absolute")
            self.folder = parent/self._testMethodName
            self.folder.mkdir(parents=True)  # no overwriting a previous attempt
        else:
            self.tmp = tempfile.TemporaryDirectory(prefix="loadgen-control-")
            self.folder = Path(self.tmp.name)
        self.binary = Path(os.environ["LOADGEN_CONTROL_BIN"])
        self.assertTrue(self.binary.is_absolute() and self.binary.is_file())
        C.save(self.folder/"ownership.json", dict(runner_pid=os.getpid(), binary=str(self.binary),
            binary_sha256=hashlib.sha256(self.binary.read_bytes()).hexdigest(),
            loadgen_control_bin=os.environ["LOADGEN_CONTROL_BIN"]))
        self.clients, self.backends = [], []

    def tearDown(self):
        for client in self.clients:
            if client.proc.poll() is None:
                client._fallback("test_cleanup")
                client.wait(timeout=1)
        for backend in self.backends:
            backend.stop()
        if self.tmp:
            self.tmp.cleanup()

    def trace(self, count):
        trace = self.folder/"trace.jsonl"
        trace.write_text("".join(json.dumps(dict(i=i, at_ms=0, prompt="control fixture", stream=True, max_tokens=2))+"\n"
                                 for i in range(1,count+1)))
        return trace

    def backend(self, **kwargs):
        backend = Backend(self.folder, **kwargs)
        self.backends.append(backend)
        return backend

    def client(self, backend, count, *, concurrency=1, drain=1):
        trace = self.trace(count)
        cmd = [str(self.binary), "-trace", str(trace), "-url", backend.url, "-concurrency", str(concurrency),
               "-request-timeout", "3s", "-trace-timeout", "5s", "-drain", f"{drain}s", "-control-stdin",
               "-out-dir", str(self.folder), "-csv", "requests.csv", "-live-jsonl", "samples.jsonl", "-diagnostic-events", "diagnostics.jsonl"]
        client = C.ControlledClient(cmd, self.folder, trace, drain_seconds=drain, finalize_grace=2, fallback_timeout=1)
        C.save(self.folder/"client-owner.json", dict(pid=client.proc.pid, runner_pid=os.getpid(),
            binary=str(self.binary), started_monotonic_ns=time.monotonic_ns()))
        self.clients.append(client)
        return client

    def assert_result(self, client, result, *, outcome, planned, granted, terminals):
        self.assertTrue(result["control_accepted"], result)
        self.assertEqual(result["outcome"], outcome)
        report = result["client"]
        C.save(self.folder/"client-owner.json", dict(pid=report["pid"], runner_pid=os.getpid(),
            binary=str(self.binary), exit_code=result["child_returncode"], client_finished=result["client_finished"]))
        self.assertEqual((report["planned"], report["granted"], report["not_dispatched"]), (planned, granted, planned-granted))
        self.assertEqual(report["terminal_count"], granted)
        self.assertEqual(report["terminals"], terminals)
        self.assertEqual(report["granted_after_stop"], 0)
        self.assertLessEqual(report["last_dispatch"]["elapsed_ns"], report["stop_acknowledged"]["elapsed_ns"])
        self.assertEqual(result["performance_valid"], outcome == "completed")
        C.stop_owned_services([("fixture", self.backends[-1].stop)], self.folder, result)
        observation = json.loads((self.folder/"backend-stop-observation.json").read_text(encoding="utf-8"))
        self.assertTrue(observation["client_finalized"] and observation["runner_collected"] and observation["outputs_flushed"], observation)
        self.assertTrue(observation["summary_present"] and observation["diagnostic_closed"] and observation["backend_thread_finished"], observation)
        self.assertEqual(observation["csv_rows"], planned)
        self.assertEqual(observation["live_rows"], planned)
        self.assertEqual(observation["active_at_stop"], 0)
        with socket.socket() as probe:
            probe.settimeout(.5)
            self.assertNotEqual(probe.connect_ex(("127.0.0.1", self.backends[-1].port)), 0)
        stages = [json.loads(x)["event"] for x in (self.folder/"service-lifecycle.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual(stages, ["SERVICE_STOP_REQUESTED", "SERVICE_STOPPED"])

    def assert_rejects_tampered_evidence(self, client, cases=("invalid_200_output", "missing_diagnostics", "journal_write_failure")):
        # Derive negative evidence from this test's completed run; no extra HTTP requests.
        for case in cases:
            with self.subTest(evidence=case):
                folder = self.folder/case
                folder.mkdir()
                for name in ("requests_control.json", "requests.csv", "requests_summary.json", "samples.jsonl",
                             "diagnostics.jsonl", "diagnostics.jsonl.summary.json"):
                    shutil.copyfile(self.folder/name, folder/name)
                journal = folder/"runner-lifecycle.jsonl"
                if case == "invalid_200_output":
                    with (folder/"requests.csv").open(newline="", encoding="utf-8-sig") as handle:
                        reader = csv.DictReader(handle)
                        fields, rows = reader.fieldnames, list(reader)
                    rows[0]["output_units_valid"] = "false"
                    with (folder/"requests.csv").open("w", newline="", encoding="utf-8") as handle:
                        writer = csv.DictWriter(handle, fieldnames=fields)
                        writer.writeheader()
                        writer.writerows(rows)
                    samples = [json.loads(x) for x in (folder/"samples.jsonl").read_text(encoding="utf-8").splitlines()]
                    next(x for x in samples if x["trace_index"] == int(rows[0]["trace_index"]))["output_valid"] = False
                    (folder/"samples.jsonl").write_text("".join(json.dumps(x)+"\n" for x in samples))
                elif case == "missing_diagnostics":
                    (folder/"diagnostics.jsonl.summary.json").unlink()
                elif case == "journal_write_failure":
                    journal.mkdir()
                else:
                    report = json.loads((folder/"requests_control.json").read_text(encoding="utf-8"))
                    summary = json.loads((folder/"requests_summary.json").read_text(encoding="utf-8"))
                    report["performance_valid"] = True
                    summary["performance_valid"] = True
                    C.save(folder/"requests_control.json", report)
                    C.save(folder/"requests_summary.json", summary)
                with patch.object(client, "folder", folder), patch.object(client, "journal_path", journal), \
                        patch.object(client, "errors", []), patch.object(client, "journal", []), patch.object(client, "result", None):
                    if case == "false_performance":
                        with patch.object(client, "events", [{"control_event":"FINALIZED", "control":report}]):
                            result = client._collect(None)
                    else:
                        result = client._collect(None)
                self.assertFalse(result["control_accepted"] or result["performance_valid"], result)
                self.assertTrue(result["client_finished"] and result["evidence_may_be_missing"])
                self.assertFalse(result["forced"] or result["fallback_used"])

    def test_a_normal_and_default_path(self):
        backend = self.backend()
        client = self.client(backend, 6, concurrency=2)
        result = client.wait(timeout=6)
        # The default (uncontrolled) CLI must still replay all planned records.
        default = self.folder/"default"
        default.mkdir()
        proc = subprocess.Popen([str(self.binary), "-trace", str(client.trace), "-url", backend.url,
            "-out-dir", str(default), "-csv", "requests.csv", "-concurrency", "2", "-quiet"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        C.save(default/"client-owner.json", dict(pid=proc.pid, runner_pid=os.getpid(), binary=str(self.binary)))
        try:
            stdout, stderr = proc.communicate(timeout=6)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=1)
        (default/"stdout.log").write_bytes(stdout)
        (default/"stderr.log").write_bytes(stderr)
        C.save(default/"client-owner.json", dict(pid=proc.pid, runner_pid=os.getpid(),
            binary=str(self.binary), exit_code=proc.returncode))
        self.assertEqual(proc.returncode, 0, stderr)
        with (default/"requests.csv").open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            fields, rows = reader.fieldnames, list(reader)
        with (self.folder/"requests.csv").open(newline="", encoding="utf-8-sig") as handle:
            controlled_fields = next(csv.reader(handle))
        control_fields = ["dispatch_granted", "dispatch_granted_at", "dispatch_granted_elapsed_ns",
                          "http_started_at", "terminal_at", "terminal_elapsed_ns", "terminal_class",
                          "transport_error_class", "transport_error", "control_cause"]
        self.assertEqual(fields[-1], "worker_index")
        self.assertEqual(controlled_fields, fields[:-1] + control_fields + ["worker_index"])
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(r["status_code"] == "200" and r["response_complete"] == r["output_units_valid"] == "true"
                            and not r["error"] for r in rows))
        self.assertNotIn("dispatch_granted", rows[0])
        self.assert_result(client, result, outcome="completed", planned=6, granted=6, terminals={"success":6})
        self.assert_rejects_tampered_evidence(client)

    def test_b_stop_preserves_inflight(self):
        backend = self.backend(block_from=1)
        client = self.client(backend, 10, concurrency=2)
        backend.wait_seen(2)
        client.send("stop", "test_budget")
        ack = client.await_event("DISPATCH_STOPPED", 2)
        self.assertIsNone(client.proc.poll())
        backend.release.set()
        result = client.wait(timeout=5)
        self.assertEqual(ack["control"]["granted_at_stop"], 2)
        self.assert_result(client, result, outcome="aborted", planned=10, granted=2, terminals={"success":2})
        self.assert_rejects_tampered_evidence(client, cases=("false_performance",))

    def test_c_drain_deadline(self):
        backend = self.backend(block_from=1)
        client = self.client(backend, 8, drain=.12)
        backend.wait_seen(1)
        client.send("stop", "test_budget")
        client.await_event("DISPATCH_STOPPED", 2)
        result = client.wait(timeout=4)
        report = result["client"]
        self.assertTrue(report["drain_timed_out"])
        actual = report["drain_finished"]["elapsed_ns"]-report["drain_started"]["elapsed_ns"]
        self.assertGreaterEqual(actual, 120000000)
        self.assertLess(actual, 120000000+1000000000)
        self.assert_result(client, result, outcome="drain_timeout", planned=8, granted=1, terminals={"drain_cancelled":1})

    def test_d_repeated_stop(self):
        backend = self.backend(block_from=1)
        client = self.client(backend, 8)
        backend.wait_seen(1)
        client.send("stop", "test_budget")
        first = client.await_event("DISPATCH_STOPPED", 2)
        client.send("stop", "ignored_second_reason")
        backend.release.set()
        result = client.wait(timeout=5)
        acks = [e for e in client.events if e["control_event"] == "DISPATCH_STOPPED"]
        self.assertGreaterEqual(len(acks), 2)
        self.assertTrue(all(e["control"]["stop_acknowledged"] == first["control"]["stop_acknowledged"] for e in acks))
        self.assertEqual(result["client"]["stop_reason"], "test_budget")
        self.assert_result(client, result, outcome="aborted", planned=8, granted=1, terminals={"success":1})

    def test_e_original_failures_with_abort(self):
        backend = self.backend(block_from=4, failures=True)
        client = self.client(backend, 6)
        backend.wait_seen(4)
        client.send("stop", "test_budget")
        client.await_event("DISPATCH_STOPPED", 2)
        backend.release.set()
        result = client.wait(timeout=5)
        self.assertEqual(result["client"]["transport_failures"], {"eof":1})
        self.assert_result(client, result, outcome="aborted", planned=6, granted=4,
                           terminals=dict(http_error=1, transport_failure=1, http_200_incomplete=1, success=1))

    def test_f_runner_simulated_budget(self):
        backend = self.backend(block_from=1)
        trace, abort = self.trace(10), C.BudgetAbort()
        finished = threading.Event()
        result = {}

        def run():
            try:
                P.run_load(self.binary, backend.url, [], trace, self.folder, "fixture", "fixture", "", controlled=True,
                    abort=abort, concurrency=2, drain_seconds=1,
                    control_options=dict(on_ack=lambda _: backend.release.set(), finalize_grace=2, fallback_timeout=1))
                result["unexpected_success"] = True
            except C.ControlledRunError as exc:
                result.update(exc.result)
            except BaseException as exc:
                result["unexpected_error"] = repr(exc)
            finally:
                finished.set()

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        backend.wait_seen(2)
        abort.request("simulated_budget", dict(observed_bytes=17, test_limit_bytes=16, source="fixture_test_event"), test_event=True)
        self.assertTrue(finished.wait(7), "runner did not finish")
        thread.join(timeout=1)
        self.assertNotIn("unexpected_error", result, result)
        self.assertNotIn("unexpected_success", result, result)
        events = [e["event"] for e in result["journal"]]
        self.assertEqual(events, ["BUDGET_TRIGGER", "STOP_REQUESTED", "STOP_ACKNOWLEDGED", "CLIENT_COLLECTED"])
        self.assertTrue(result["journal"][0]["trigger"]["test_event"])
        self.assert_result(None, result, outcome="aborted", planned=10, granted=2, terminals={"success":2})


class RunnerFailureTests(unittest.TestCase):
    @contextmanager
    def scenario(self):
        artifact = os.environ.get("LOADGEN_CONTROL_ARTIFACTS")
        if artifact:
            parent = Path(artifact)
            self.assertTrue(parent.is_absolute())
            folder = parent/self._testMethodName
            folder.mkdir(parents=True)
            yield folder
        else:
            with tempfile.TemporaryDirectory(prefix="loadgen-runner-failure-") as tmp:
                yield Path(tmp)

    def test_reader_failure_does_not_wait_for_normal_run_deadline(self):
        with self.scenario() as folder:
            trace = folder/"trace.jsonl"
            trace.write_text('{"i":1}\n')
            client = C.ControlledClient([sys.executable, "-u", "-c", "import threading; threading.Event().wait(20)"],
                folder, trace, ack_timeout=.08, drain_seconds=.08, finalize_grace=.08, fallback_timeout=.15)
            client.errors.append("injected_reader_failure")
            start = time.monotonic()
            result = client.wait(timeout=20)
            self.assertLess(time.monotonic()-start, 2)
            self.assertTrue(result["forced"])
            self.assertFalse(result["control_accepted"])
            self.assertIsNotNone(client.proc.poll())

    def test_unresponsive_child_has_separate_finite_fallback(self):
        with self.scenario() as folder:
            trace = folder/"trace.jsonl"
            trace.write_text('{"i":1}\n')
            # No HTTP service, no output files, and no fake successful accounting.
            client = C.ControlledClient([sys.executable, "-u", "-c", "import threading; threading.Event().wait(20)"],
                folder, trace, ack_timeout=.08, drain_seconds=.08, finalize_grace=.08, fallback_timeout=.15)
            abort = C.BudgetAbort()
            abort.request("simulated_budget", dict(source="test_event"), test_event=True)
            start = time.monotonic()
            result = client.wait(abort, timeout=1)
            self.assertLess(time.monotonic()-start, 2)
            self.assertTrue(result["forced"] and result["evidence_may_be_missing"])
            self.assertFalse(result["control_accepted"] or result["performance_valid"])
            self.assertEqual(result["outcome"], "control_failed")
            self.assertIsNotNone(client.proc.poll())

    def test_broken_input_pipe_has_finite_rejected_fallback(self):
        with self.scenario() as folder:
            trace = folder/"trace.jsonl"
            trace.write_text('{"i":1}\n')
            command = [sys.executable, "-u", "-c",
                "import os,json,threading; os.close(0); "
                "print(json.dumps(dict(control_event='FIXTURE_READY',control=dict(pid=os.getpid()))),flush=True); "
                "threading.Event().wait(20)"]
            client = C.ControlledClient(command, folder, trace, ack_timeout=.08,
                drain_seconds=.08, finalize_grace=.08, fallback_timeout=.15)
            try:
                client.await_event("FIXTURE_READY", 2)
                abort = C.BudgetAbort()
                abort.request("simulated_budget", dict(source="broken_pipe_fixture"), test_event=True)
                start = time.monotonic()
                result = client.wait(abort, timeout=1)
            finally:
                if client.proc.poll() is None:
                    client._fallback("test_cleanup")
                    client.wait(timeout=1)
            self.assertLess(time.monotonic()-start, 2)
            self.assertTrue(result["forced"] and result["fallback_used"] and result["evidence_may_be_missing"])
            self.assertFalse(result["control_accepted"] or result["performance_valid"])
            self.assertIsNotNone(client.proc.poll())

    def test_services_refuse_running_client(self):
        with self.scenario() as folder:
            with self.assertRaisesRegex(RuntimeError, "before client exit"):
                C.stop_owned_services([("unused", lambda: self.fail("early service stop"))], folder, dict(client_finished=False))


if __name__ == "__main__":
    unittest.main()
