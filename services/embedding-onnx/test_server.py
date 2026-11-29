import concurrent.futures
import http.client
import http.server
import json
import queue
import socket
import threading
import time
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

import numpy as np

from server import Batcher, EmbeddingHTTP, MAX_BODY_BYTES, MAX_QUEUE, pool_states, select_onnx


class BlockingEmbedder:
    model_name, dim, pooling = "unit/model", 2, "mean"

    def __init__(self):
        self.started = threading.Event()
        self.release = threading.Event()
        self.calls = []

    def encode(self, texts):
        self.calls.append(texts)
        if texts == ["running background"]:
            self.started.set()
            if not self.release.wait(2):
                raise RuntimeError("test did not release ONNX")
        return np.zeros((len(texts), 2))


class BatcherPriorityTests(unittest.TestCase):
    def test_worker_reports_expiry_as_timeout(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        result = concurrent.futures.Future()
        with batcher.pending:
            batcher.online.append((["expired"], result, time.monotonic() - 1))
            batcher.pending.notify()
        with self.assertRaises(concurrent.futures.TimeoutError):
            result.result(1)
        self.assertTrue(result.done())
        self.assertIsInstance(result.exception(), concurrent.futures.TimeoutError)
        self.assertEqual(embedder.calls, [])

    def test_queued_lookup_first_and_expired_work_discarded(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            running = pool.submit(batcher.submit, ["running background"], True)
            try:
                self.assertTrue(embedder.started.wait(1))
                profile = pool.submit(batcher.submit, ["queued background"], True)
                expired = pool.submit(batcher.submit, ["expired lookup"], False, 10)
                with self.assertRaises(concurrent.futures.TimeoutError):
                    expired.result(1)
                lookup = pool.submit(batcher.submit, ["lookup"], False)
                with batcher.pending:
                    queued = batcher.pending.wait_for(lambda: len(batcher.online) == 2 and batcher.background, timeout=1)
                self.assertTrue(queued)
            finally:
                embedder.release.set()
            for future in (running, lookup, profile):
                future.result(1)
        self.assertEqual(embedder.calls, [["running background"], ["lookup"], ["queued background"]])


    def test_idle_background_coalesces_up_to_four_texts(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        jobs = [(["one", "two"], concurrent.futures.Future()), (["three"], concurrent.futures.Future()),
                (["four"], concurrent.futures.Future()), (["five", "six"], concurrent.futures.Future())]
        with batcher.pending:
            for texts, future in jobs:
                batcher.background.append((texts, future, time.monotonic() + 1))
            batcher.pending.notify_all()
        for texts, future in jobs:
            self.assertEqual(len(future.result(1)), len(texts))
        self.assertEqual(embedder.calls, [["one", "two", "three", "four"], ["five", "six"]])

    def test_lookup_arriving_during_idle_grace_runs_first(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        waiting = threading.Event()
        wait_for = batcher.pending.wait_for

        def observe_wait(predicate, timeout=None):
            if timeout == 0.2:
                waiting.set()
            return wait_for(predicate, timeout)

        with (
            patch("server.BACKGROUND_IDLE_SECONDS", 0.2),
            patch.object(batcher.pending, "wait_for", side_effect=observe_wait),
            concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool,
        ):
            background = pool.submit(batcher.submit, ["profile"], True)
            self.assertTrue(waiting.wait(1))
            lookup = pool.submit(batcher.submit, ["lookup"])
            lookup.result(1)
            background.result(1)
        self.assertEqual(embedder.calls, [["lookup"], ["profile"]])

    def test_shutdown_drains_admitted_requests(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            first = pool.submit(batcher.submit, ["running background"], True)
            try:
                self.assertTrue(embedder.started.wait(1))
                second = pool.submit(batcher.submit, ["lookup"])
                with batcher.pending:
                    self.assertTrue(batcher.pending.wait_for(lambda: batcher.online, timeout=1))
                closing = pool.submit(batcher.close)
                with batcher.pending:
                    self.assertTrue(batcher.pending.wait_for(lambda: batcher.closing, timeout=1))
                with self.assertRaises(queue.Full):
                    batcher.submit(["too late"])
            finally:
                embedder.release.set()
            for future in (first, second, closing):
                future.result(1)
        self.assertEqual(embedder.calls, [["running background"], ["lookup"]])


class EmbeddingModelTests(unittest.TestCase):
    def test_attention_mask_mean_is_l2_normalized(self):
        vectors = pool_states(np.array([[[3, 0], [0, 4], [1000, 1000]], [[0, 0], [0, 2], [0, 3]]]),
                              np.array([[1, 1, 0], [0, 1, 1]]), "mean")
        np.testing.assert_allclose(vectors, [[.6, .8], [0, 1]])
        cls = pool_states(np.array([[[999, 0], [0, 4]]]), np.array([[0, 1]]), "cls")
        np.testing.assert_allclose(cls, [[0, 1]])

    def test_onnx_file_auto_detection_and_override(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            model = root / "model.onnx"
            quantized = root / "model_int8.onnx"
            model.touch()
            self.assertEqual(select_onnx(root, None), model)
            quantized.touch()
            self.assertEqual(select_onnx(root, None), quantized)
            self.assertEqual(select_onnx(root, Path(model.name)), model)


class EmbeddingHTTPTests(unittest.TestCase):
    def test_thread_start_failure_closes_socket_and_releases_slot(self):
        with EmbeddingHTTP(("127.0.0.1", 0), None) as server:
            server.slots = threading.BoundedSemaphore(1)
            request, peer = socket.socketpair()
            with request, peer:
                with patch.object(http.server.ThreadingHTTPServer, "process_request", side_effect=RuntimeError), \
                        patch.object(server, "handle_error") as log:
                    server.process_request(request, ("127.0.0.1", 1))
                    log.assert_called_once()
                self.assertEqual(request.fileno(), -1)
                self.assertTrue(server.slots.acquire(blocking=False))

    def test_keepalive_capacity_is_independent_of_inference_queue(self):
        batcher = Batcher(BlockingEmbedder())
        self.addCleanup(batcher.close)
        with EmbeddingHTTP(("127.0.0.1", 0), batcher) as server:
            for _ in range(MAX_QUEUE):
                self.assertTrue(server.slots.acquire(blocking=False))
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            client = http.client.HTTPConnection(*server.server_address, timeout=1)
            try:
                for _ in range(2):
                    client.request("GET", "/health")
                    response = client.getresponse()
                    self.assertEqual(response.status, 200)
                    self.assertFalse(response.will_close)
                    response.read()
            finally:
                client.close()
                server.shutdown()
                worker.join()

    def test_health_and_bounded_chunked_input(self):
        batcher = Batcher(BlockingEmbedder())
        self.addCleanup(batcher.close)
        with EmbeddingHTTP(("127.0.0.1", 0), batcher) as server:
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            client = http.client.HTTPConnection(*server.server_address, timeout=1)
            try:
                client.request("GET", "/health")
                response = client.getresponse()
                self.assertEqual(json.loads(response.read()),
                                 {"status": "ready", "model": "unit/model", "dim": 2, "pooling": "mean"})
                client.request("POST", "/v1/embeddings", body=iter([b'{"in', b'put":["one","two"]}']),
                               encode_chunked=True)
                response = client.getresponse()
                self.assertEqual(response.status, 200)
                self.assertEqual([row["index"] for row in json.loads(response.read())["data"]], [0, 1])
                # The server can close as soon as it reads the oversized chunk
                # size. Send the size directly to avoid racing the 413 with
                # http.client's attempted writes of the chunk and terminator.
                client.request("POST", "/v1/embeddings", body=f"{MAX_BODY_BYTES + 1:x}\r\n".encode("ascii"),
                               headers={"Transfer-Encoding": "chunked"})
                response = client.getresponse()
                self.assertEqual(response.status, 413)
                self.assertTrue(response.will_close)
                response.read()
            finally:
                client.close()
                server.shutdown()
                worker.join()
        self.assertEqual(batcher.embedder.calls, [["one", "two"]])

    def test_inference_error_is_logged_and_safe(self):
        embedder = BlockingEmbedder()
        batcher = Batcher(embedder)
        self.addCleanup(batcher.close)
        with (
            patch.object(embedder, "encode", side_effect=RuntimeError("internal model details")),
            self.assertLogs("embedding-onnx", "ERROR") as logs,
        ):
            with self.assertRaisesRegex(RuntimeError, "^embedding inference failed$"):
                batcher.submit(["probe"])
        self.assertIn("Traceback", logs.output[0])


if __name__ == "__main__":
    unittest.main()
