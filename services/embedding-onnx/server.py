#!/usr/bin/env python3
"""Bounded OpenAI-compatible ONNX embedding service."""

# --- 模块边界声明 ---
# 模块: M19 ONNX Embedding 侧车 (services/embedding-onnx/)
# 职责: 承载本地 ONNX 向量推理、动态合批与 HTTP 接口。
# 允许修改: services/embedding-onnx/ 下的文件。
# 禁止修改: 网关缓存准入、语义裁决和路由策略由各自模块维护。
# 接口文档: docs/interfaces/embedding-onnx.md
# 改接口时必须同步: docs/interfaces/embedding-onnx.md
# ---

import argparse
import concurrent.futures
import http.server
import json
import logging
import queue
import re
import signal
import socket
import threading
import time
from collections import deque
from pathlib import Path

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer


LOG = logging.getLogger("embedding-onnx")
MAX_BATCH = 32
MAX_QUEUE = 128
MAX_CONNECTIONS = 512
CONNECTION_IDLE_SECONDS = 2
MAX_BACKGROUND_QUEUE = 4
MAX_BACKGROUND_BATCH = 4
BACKGROUND_IDLE_SECONDS = 0.004
MAX_WAIT_MS = 3000
BATCH_WINDOW_SECONDS = 0.002
MAX_BODY_BYTES = 256 * 1024
MAX_CHUNK_LINE = 1024
MAX_CHUNK_METADATA = 64 * 1024


def select_onnx(model_dir, onnx_file):
    if onnx_file is not None:
        path = model_dir / onnx_file
        if not path.is_file():
            raise FileNotFoundError("configured ONNX model unavailable")
        return path
    for name in ("model_int8.onnx", "model.onnx"):
        path = model_dir / name
        if path.is_file():
            return path
    raise FileNotFoundError("expected model_int8.onnx or model.onnx in model directory")


def pool_states(states, attention_mask, pooling):
    states = np.asarray(states, dtype=np.float32)
    if states.ndim == 2:
        vectors = states  # Model exports a sentence embedding directly.
    elif states.ndim == 3 and states.shape[:2] == attention_mask.shape:
        if pooling == "mean":
            mask = attention_mask.astype(bool)
            counts = mask.sum(axis=1, keepdims=True)
            if not (counts > 0).all():
                raise RuntimeError("embedding attention mask is empty")
            vectors = np.where(mask[:, :, None], states, 0).sum(axis=1) / counts
        else:
            vectors = states[np.arange(len(states)), attention_mask.argmax(axis=1), :]
    else:
        raise RuntimeError("unsupported embedding output shape")
    norms = np.linalg.norm(vectors, axis=1, keepdims=True)
    if not np.isfinite(vectors).all() or not (np.isfinite(norms) & (norms > 0)).all():
        raise RuntimeError("invalid embedding")
    return vectors / norms


class Embedder:
    def __init__(self, model_dir, threads, *, model_name, onnx_file=None, pooling="cls",
                 query_prefix="", max_length=512, provider="CPUExecutionProvider"):
        self.model_name, self.pooling, self.query_prefix = model_name, pooling, query_prefix
        self.tokenizer = Tokenizer.from_file(str(model_dir / "tokenizer.json"))
        self.tokenizer.enable_truncation(max_length)
        if self.tokenizer.padding:
            padding = dict(self.tokenizer.padding)
            padding.pop("length", None)
            self.tokenizer.enable_padding(**padding)
        else:
            for token in ("[PAD]", "<pad>", "<|endoftext|>"):
                pad_id = self.tokenizer.token_to_id(token)
                if pad_id is not None:
                    self.tokenizer.enable_padding(pad_id=pad_id, pad_token=token)
                    break
            else:
                raise ValueError("tokenizer requires a padding token")
        options = ort.SessionOptions()
        options.intra_op_num_threads = threads
        options.inter_op_num_threads = 1
        if provider not in ort.get_available_providers():
            raise RuntimeError(f"ONNX provider unavailable: {provider}")
        self.session = ort.InferenceSession(
            str(select_onnx(model_dir, onnx_file)), options, providers=[provider]
        )
        if self.session.get_providers()[0] != provider:
            raise RuntimeError(f"ONNX provider failed to initialize: {provider}")
        dtypes = {"tensor(int64)": np.int64, "tensor(int32)": np.int32}
        self.inputs = {item.name: dtypes[item.type] for item in self.session.get_inputs()}
        outputs = [item.name for item in self.session.get_outputs() if len(item.shape) in (2, 3)]
        if not outputs:
            raise RuntimeError("ONNX model has no supported embedding output")
        self.output = next((name for name in ("last_hidden_state", "sentence_embedding", "pooler_output")
                            if name in outputs), outputs[0])
        warm = self.encode(["embedding warmup"])
        if warm.shape[0] != 1 or warm.shape[1] == 0:
            raise RuntimeError("invalid embedding dimensions")
        self.dim = warm.shape[1]

    def encode(self, texts):
        encoded = self.tokenizer.encode_batch([self.query_prefix + text for text in texts])
        mask = np.asarray([item.attention_mask for item in encoded])
        fields = {
            "input_ids": [item.ids for item in encoded],
            "attention_mask": mask,
            "token_type_ids": [item.type_ids for item in encoded],
            "position_ids": np.broadcast_to(np.arange(mask.shape[1]), mask.shape),
        }
        inputs = {name: np.asarray(fields[name], dtype=dtype) for name, dtype in self.inputs.items()}
        states = self.session.run([self.output], inputs)[0]
        vectors = pool_states(states, mask, self.pooling)
        if len(vectors) != len(texts):
            raise RuntimeError("embedding batch size mismatch")
        return vectors


class Batcher:
    def __init__(self, embedder):
        self.embedder = embedder
        self.online = deque()
        self.background = deque()
        self.pending = threading.Condition()
        self.closing = False
        self.worker = threading.Thread(target=self.run, name="embedding-batch")
        self.worker.start()

    def close(self):
        with self.pending:
            self.closing = True
            self.pending.notify_all()
        self.worker.join()

    def submit(self, texts, background=False, timeout_ms=MAX_WAIT_MS):
        if not 0 < len(texts) <= (MAX_BACKGROUND_BATCH if background else MAX_BATCH):
            raise ValueError("invalid embedding batch size")
        result = concurrent.futures.Future()
        timeout = timeout_ms / 1000
        with self.pending:
            lane = self.background if background else self.online
            limit = MAX_BACKGROUND_QUEUE if background else MAX_QUEUE
            if self.closing or len(lane) >= limit:
                raise queue.Full
            lane.append((texts, result, time.monotonic() + timeout))
            self.pending.notify_all()
        try:
            return result.result(timeout=timeout)
        except concurrent.futures.TimeoutError:
            result.cancel()
            raise

    def next_batch(self):
        with self.pending:
            self.pending.wait_for(lambda: self.closing or self.online or self.background)
            if self.closing and not (self.online or self.background):
                return None
            if not self.online:
                # Give fresh online work a chance to arrive before a
                # nonpreemptible background forward. Never wait in front of it.
                self.pending.wait_for(lambda: self.closing or self.online, timeout=BACKGROUND_IDLE_SECONDS)
                if not self.online:
                    batches = []
                    count = 0
                    while self.background:
                        item = self.background[0]
                        size = len(item[0])
                        if count + size > MAX_BACKGROUND_BATCH:
                            break
                        batches.append(self.background.popleft())
                        count += size
                    return batches
            head = self.online.popleft()
            batches = [head]
            count = len(head[0])
            deadline = time.monotonic() + BATCH_WINDOW_SECONDS
            while count < MAX_BATCH:
                if not self.online:
                    remaining = deadline - time.monotonic()
                    if self.closing or remaining <= 0:
                        break
                    self.pending.wait(remaining)
                    continue
                item = self.online[0]
                if count + len(item[0]) > MAX_BATCH:
                    break
                batches.append(self.online.popleft())
                count += len(item[0])
            return batches

    def run(self):
        while True:
            batch = self.next_batch()
            if batch is None:
                return
            active = []
            for items, result, expires in batch:
                if not result.set_running_or_notify_cancel():
                    continue
                if time.monotonic() >= expires:
                    result.set_exception(concurrent.futures.TimeoutError())
                else:
                    active.append((items, result))
            if not active:
                continue
            try:
                vectors = self.embedder.encode([text for items, _ in active for text in items])
                offset = 0
                for items, result in active:
                    end = offset + len(items)
                    result.set_result(vectors[offset:end].tolist())
                    offset = end
            except Exception:
                LOG.exception("event=inference_failed texts=%d", sum(len(items) for items, _ in active))
                for _, result in active:
                    if not result.done():
                        result.set_exception(RuntimeError("embedding inference failed"))


class EmbeddingHTTP(http.server.ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = MAX_CONNECTIONS

    def __init__(self, address, batcher):
        super().__init__(address, Handler)
        self.batcher = batcher
        self.draining = threading.Event()
        self.slots = threading.BoundedSemaphore(MAX_CONNECTIONS)
        self.connections = set()
        self.connection_lock = threading.Lock()

    def begin_shutdown(self):
        self.draining.set()
        with self.connection_lock:
            connections = tuple(self.connections)
        for connection in connections:
            try:
                connection.shutdown(socket.SHUT_RD)
            except OSError:
                pass

    def release_connection(self, request):
        with self.connection_lock:
            self.connections.discard(request)
        self.slots.release()

    def handle_error(self, request, client_address):
        LOG.exception("event=connection_failed")

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        with self.connection_lock:
            self.connections.add(request)
        try:
            super().process_request(request, client_address)
        except Exception:
            self.release_connection(request)
            try:
                self.handle_error(request, client_address)
            finally:
                self.shutdown_request(request)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.release_connection(request)


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = CONNECTION_IDLE_SECONDS

    def handle(self):
        try:
            super().handle()
        except (ConnectionError, TimeoutError):
            self.close_connection = True

    def handle_one_request(self):
        if self.server.draining.is_set():
            self.close_connection = True
            return
        super().handle_one_request()

    def log_request(self, code="-", size="-"):
        LOG.info("event=http_request method=%r status=%s", self.command, code)

    def log_error(self, *_):
        LOG.warning("event=http_protocol_error")

    def respond(self, status, payload):
        data = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if self.close_connection or self.server.draining.is_set():
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            embedder = self.server.batcher.embedder
            self.respond(200, {"status": "ready", "model": embedder.model_name,
                               "dim": embedder.dim, "pooling": embedder.pooling})
        else:
            self.respond(404, {"error": "unknown endpoint"})

    def read_body(self):
        encoding = self.headers.get_all("Transfer-Encoding", [])
        lengths = self.headers.get_all("Content-Length", [])
        if encoding:
            if len(encoding) != 1 or encoding[0].strip().lower() != "chunked" or lengths:
                raise ValueError("invalid transfer framing")
            return self.read_chunks()
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0]):
            raise ValueError("invalid content length")
        size = int(lengths[0])
        if size > MAX_BODY_BYTES:
            raise OverflowError("request body too large")
        body = self.rfile.read(size)
        if len(body) != size:
            raise ValueError("incomplete body")
        return body

    def read_chunks(self):
        body = bytearray()
        metadata = 0

        def read_line():
            nonlocal metadata
            line = self.rfile.readline(MAX_CHUNK_LINE + 1)
            metadata += len(line)
            if len(line) > MAX_CHUNK_LINE or metadata > MAX_CHUNK_METADATA:
                raise OverflowError("chunk metadata too large")
            if not line.endswith(b"\r\n"):
                raise ValueError("incomplete chunk framing")
            return line[:-2]

        while True:
            length = read_line().split(b";", 1)[0]
            if not re.fullmatch(rb"[0-9a-fA-F]+", length):
                raise ValueError("invalid chunk size")
            size = int(length, 16)
            if not size:
                while line := read_line():
                    if b":" not in line:
                        raise ValueError("invalid chunk trailer")
                return body
            if size > MAX_BODY_BYTES - len(body):
                raise OverflowError("request body too large")
            data = self.rfile.read(size)
            if len(data) != size or self.rfile.read(2) != b"\r\n":
                raise ValueError("incomplete chunk")
            body.extend(data)

    def do_POST(self):
        if self.path != "/v1/embeddings":
            self.close_connection = True
            self.respond(404, {"error": "unknown endpoint"})
            return
        model = self.server.batcher.embedder.model_name
        try:
            body = self.read_body()
        except OverflowError:
            self.close_connection = True
            self.respond(413, {"error": "request body too large"})
            return
        except ValueError:
            self.close_connection = True
            self.respond(400, {"error": "invalid request framing"})
            return
        try:
            request = json.loads(body)
            if not isinstance(request, dict) or request.get("model", model) != model:
                raise ValueError("invalid model")
            items = request.get("input")
            if isinstance(items, str):
                items = [items]
            if not isinstance(items, list) or not 0 < len(items) <= MAX_BATCH or not all(
                isinstance(item, str) and item.strip() for item in items
            ):
                raise ValueError("invalid input")
        except (ValueError, UnicodeError):
            self.respond(400, {"error": "expected nonempty embedding text"})
            return
        try:
            priority = self.headers.get("X-RouteCache-Embedding-Priority", "lookup")
            timeout_ms = int(self.headers.get("X-RouteCache-Embedding-Timeout-Ms", str(MAX_WAIT_MS)))
            if (priority not in ("lookup", "background") or timeout_ms < 1
                    or priority == "background" and len(items) > MAX_BACKGROUND_BATCH):
                raise ValueError
        except ValueError:
            self.respond(400, {"error": "invalid embedding priority or timeout"})
            return
        try:
            vectors = self.server.batcher.submit(items, priority == "background", min(timeout_ms, MAX_WAIT_MS))
        except (queue.Full, concurrent.futures.TimeoutError):
            self.respond(503, {"error": "embedding capacity unavailable"})
            return
        except (RuntimeError, ValueError, KeyError):
            self.respond(502, {"error": "embedding inference failed"})
            return
        self.respond(200, {"object": "list", "model": model, "data": [
            {"object": "embedding", "index": i, "embedding": vector}
            for i, vector in enumerate(vectors)
        ]})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", type=Path, default=Path("/opt/bge"))
    parser.add_argument("--listen", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--model-name", required=True)
    parser.add_argument("--onnx-file", type=Path)
    parser.add_argument("--pooling", choices=("cls", "mean"), default="cls")
    parser.add_argument("--query-prefix", default="")
    parser.add_argument("--max-length", type=int, default=512)
    parser.add_argument("--provider", choices=("CPUExecutionProvider", "CUDAExecutionProvider"),
                        default="CPUExecutionProvider")
    args = parser.parse_args()
    if not args.model_name.strip() or args.threads < 1 or args.max_length < 1:
        parser.error("model name, threads and max length must be valid")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    embedder = Embedder(args.model_dir, args.threads, model_name=args.model_name, onnx_file=args.onnx_file,
                        pooling=args.pooling, query_prefix=args.query_prefix, max_length=args.max_length,
                        provider=args.provider)
    stopping = threading.Event()

    def stop(_signum, _frame):
        stopping.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, stop)
    with EmbeddingHTTP((args.listen, args.port), None) as server:
        server.batcher = Batcher(embedder)
        server.timeout = .25
        LOG.info("event=ready model=%r dim=%d pooling=%s provider=%s",
                 embedder.model_name, embedder.dim, embedder.pooling, args.provider)
        try:
            while not stopping.is_set():
                server.handle_request()
        finally:
            server.begin_shutdown()
            server.batcher.close()
            LOG.info("event=drained")


if __name__ == "__main__":
    main()
