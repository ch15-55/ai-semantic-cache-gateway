"""Serve local L3 embedding, retrieval ranking and equivalence models."""

import argparse
from collections import deque
from concurrent.futures import CancelledError, Future
from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import signal
import socket
import subprocess
from threading import Condition, Thread
import time

from l3_equivalence import REJECT_LOG_ODDS, SCORE_KIND, cross_lingual_requested, render_pair


# Leave room for BGE's pair separators, CLS and sentence end tokens.
TEXT_TOKENS = 504
EQUIVALENCE_TIMEOUT = .5
RERANK_BUDGET_HEADER = "X-RouteCache-Rerank-Budget-Ms"


def limit_payload(payload, role, tokenize, detokenize):
    def size(text):
        return len(text.encode("utf-8"))

    def clip(text, limit, tokens=None):
        if size(text) <= limit:
            return text
        tokens = tokenize(text) if tokens is None else tokens
        if len(tokens) <= limit:
            return text
        clipped = detokenize(tokens[:limit])
        if len(tokenize(clipped)) > limit:
            # Detokenization can change normalization at a token boundary.
            # Fall back to a prefix of the original text verified by the tokenizer.
            low, high = 0, len(text)
            while high - low > 1:
                middle = (low + high) // 2
                if len(tokenize(text[:middle])) <= limit:
                    low = middle
                else:
                    high = middle
            return text[:low]
        return clipped

    if role == "embedding":
        source = payload.get("input")
        if isinstance(source, str):
            return dict(payload, input=clip(source, TEXT_TOKENS))
        if isinstance(source, list) and all(isinstance(item, str) for item in source):
            return dict(payload, input=[clip(item, TEXT_TOKENS) for item in source])
        return payload

    query = payload.get("query")
    docs = payload.get("documents", payload.get("texts"))
    if not isinstance(query, str) or not isinstance(docs, list) or not all(isinstance(item, str) for item in docs):
        return payload
    if size(query) + max(map(size, docs), default=0) <= TEXT_TOKENS:
        return payload
    query_ids = tokenize(query)
    doc_ids = [tokenize(doc) if size(doc) + len(query_ids) > TEXT_TOKENS else None for doc in docs]
    if len(query_ids) <= TEXT_TOKENS and all(
            tokens is None or len(query_ids) + len(tokens) <= TEXT_TOKENS for tokens in doc_ids):
        return payload
    if len(query_ids) > TEXT_TOKENS // 2:
        query = clip(query, TEXT_TOKENS // 2, query_ids)
        query_ids = tokenize(query)
    remaining = TEXT_TOKENS - len(query_ids)
    limited = [clip(doc, remaining, ids) for doc, ids in zip(docs, doc_ids)]
    output = dict(payload, query=query)
    for key in ("documents", "texts"):
        if key in output:
            output[key] = limited
    return output


def equivalence_payload(query, documents, allow_cross_lingual=False):
    prompts = []
    indices = []
    for index, doc in enumerate(documents):
        # A truncated pair cannot prove equivalence. Return a negative score
        # for inputs beyond this service's single-pair context bound.
        prompt = render_pair(query, doc, allow_cross_lingual=allow_cross_lingual)
        if prompt is None:
            continue
        prompts.append(prompt)
        indices.append(index)
    return completion_payload(prompts), indices


def completion_payload(prompts):
    return {
        "prompt": prompts, "max_tokens": 1, "n_predict": 1, "temperature": 0,
        "stream": False, "seed": 0, "n_probs": 2, "post_sampling_probs": True, "cache_prompt": True,
        "samplers": ["top_k"], "top_k": 2,
        "logit_bias": [["YES", 100.0], ["NO", 100.0]],
    }


def equivalence_response(data, indices, count):
    return scored_response(equivalence_logits(data, indices, count))


def equivalence_logits(data, indices, count):
    logits = [REJECT_LOG_ODDS] * count
    if not isinstance(data, list):
        data = [data]
    if len(data) != len(indices):
        raise ValueError("incomplete equivalence batch")
    seen = set()
    for row in data:
        position = row["index"]
        if type(position) is not int or not 0 <= position < len(indices) or position in seen:
            raise ValueError("invalid equivalence response index")
        seen.add(position)
        index = indices[position]
        if row.get("truncated"):
            continue
        completion, = row["completion_probabilities"]
        probabilities = {token["token"]: token["prob"] for token in completion["top_probs"]}
        if not all(0 < probabilities.get(label, 0) <= 1 for label in ("YES", "NO")):
            raise ValueError("invalid equivalence log probability")
        logits[index] = math.log(probabilities["YES"]) - math.log(probabilities["NO"])
    return logits


def scored_response(logits):
    return {"score_kind": SCORE_KIND,
            "results": [{"index": index, "relevance_score": score} for index, score in enumerate(logits)]}


def forward(conn, method, path, payload=None, authorization=None, reconnect=False, deadline=None):
    headers = {"Content-Type": "application/json"}
    if authorization:
        headers["Authorization"] = authorization
    body = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None

    def set_timeout():
        if deadline is None:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("equivalence budget exhausted")
        conn.timeout = remaining
        if conn.sock is not None:
            conn.sock.settimeout(remaining)

    def send():
        set_timeout()
        conn.request(method, path, body, headers)
        set_timeout()
        return conn.getresponse()

    started = time.monotonic()
    try:
        try:
            reply = send()
        except ConnectionError:
            # Reconnect once when a stale keep-alive fails immediately.
            if not reconnect or time.monotonic() - started > .02:
                raise
            conn.close()
            reply = send()
        with reply as response:
            set_timeout()
            data = response.read((4 << 20) + 1)
            if len(data) > 4 << 20:
                raise OSError("llama-server response exceeds the L3 limit")
            return response.status, response.getheader("Content-Type", "application/json"), data
    except (OSError, HTTPException):
        conn.close()
        raise


def completion_rows(conn, payload, authorization, deadline):
    status, _, data = forward(conn, "POST", "/completion", payload, authorization, True, deadline)
    if status != 200:
        raise OSError(f"equivalence model returned HTTP {status}")
    return json.loads(data)


@dataclass
class EquivalenceJob:
    key: tuple
    prompts: list
    indices: list
    count: int
    deadline: float
    dispatch_at: float = 0
    done: Future = field(default_factory=Future)


class EquivalenceBatcher:
    def __init__(self, port, window, limit, workers, mode="auto"):
        self.port, self.window, self.limit = port, window, limit
        self.mode = mode
        self.condition = Condition()
        self.pending = deque()
        self.pending_docs = 0
        self.active = 0
        self.closed = False
        self.workers = [Thread(target=self._serve, daemon=True) for _ in range(workers)]
        for worker in self.workers:
            worker.start()

    def score(self, key, prompts, indices, count, deadline):
        job = EquivalenceJob(key, prompts, indices, count, deadline)
        with self.condition:
            if self.closed or self.pending_docs + len(prompts) > self.limit * 2:
                raise OSError("equivalence batch queue is full or closed")
            now = time.monotonic()
            # Capture whether this arrival had to wait behind other work.
            # A worker finishing before the window ends does not change it.
            busy = self.active or self.pending
            job.dispatch_at = now + self.window if self.mode == "1" or busy else now
            self.pending.append(job)
            self.pending_docs += len(prompts)
            self.condition.notify()
        try:
            return job.done.result(max(0, deadline - time.monotonic()))
        except TimeoutError:
            job.done.cancel()
            raise
        except CancelledError as exc:
            raise OSError("equivalence batch queue is closed") from exc

    def _take(self):
        with self.condition:
            while not self.closed:
                now = time.monotonic()
                while self.pending and (self.pending[0].done.cancelled() or self.pending[0].deadline <= now):
                    self.pending_docs -= len(self.pending.popleft().prompts)
                if not self.pending:
                    self.condition.wait()
                    continue
                head = self.pending[0]
                docs, jobs = 0, 0
                dispatch_at = head.dispatch_at
                for job in self.pending:
                    if job.key != head.key or docs + len(job.prompts) > self.limit:
                        break
                    docs += len(job.prompts)
                    jobs += 1
                    # Do not coalesce at the end of a caller's budget.
                    dispatch_at = min(dispatch_at, job.deadline - self.window)
                wait_for_batch = self.mode == "auto" or self.active
                if wait_for_batch and jobs == len(self.pending) and docs < self.limit and now < dispatch_at:
                    self.condition.wait(dispatch_at - now)
                    continue
                batch = []
                for _ in range(jobs):
                    job = self.pending.popleft()
                    self.pending_docs -= len(job.prompts)
                    if job.deadline > now and job.done.set_running_or_notify_cancel():
                        batch.append(job)
                if batch:
                    self.active += 1
                    return batch
        return None

    def _serve(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=EQUIVALENCE_TIMEOUT)
        try:
            while batch := self._take():
                try:
                    prompts = [prompt for job in batch for prompt in job.prompts]
                    rows = completion_rows(conn, completion_payload(prompts), batch[0].key[1],
                                           max(job.deadline for job in batch))
                    scores = iter(equivalence_logits(rows, range(len(prompts)), len(prompts)))
                    for job in batch:
                        logits = [REJECT_LOG_ODDS] * job.count
                        for index in job.indices:
                            logits[index] = next(scores)
                        if time.monotonic() < job.deadline:
                            job.done.set_result(scored_response(logits))
                        else:
                            job.done.set_exception(TimeoutError("equivalence budget exhausted"))
                except (OSError, HTTPException, ValueError, KeyError, TypeError) as exc:
                    for job in batch:
                        if not job.done.done():
                            job.done.set_exception(exc)
                finally:
                    with self.condition:
                        self.active -= 1
                        self.condition.notify_all()
        finally:
            conn.close()

    def close(self):
        with self.condition:
            self.closed = True
            while self.pending:
                self.pending.popleft().done.cancel()
            self.pending_docs = 0
            self.condition.notify_all()
        for worker in self.workers:
            worker.join()


def rerank_deadline(received, budget):
    try:
        seconds = int(budget) / 1000 if budget else EQUIVALENCE_TIMEOUT
    except (ValueError, OverflowError):
        seconds = EQUIVALENCE_TIMEOUT
    return received + max(0, min(seconds, EQUIVALENCE_TIMEOUT))


def warm_equivalence(child, port):
    deadline = time.monotonic() + 90
    while child.poll() is None and time.monotonic() < deadline:
        conn = HTTPConnection("127.0.0.1", port, timeout=1)
        try:
            conn.request("GET", "/health")
            reply = conn.getresponse()
            reply.read()
            if reply.status == 200:
                break
        except (OSError, HTTPException):
            pass
        finally:
            conn.close()
        time.sleep(0.1)
    else:
        raise RuntimeError("llama-server did not become healthy for equivalence warmup")

    text = "核对档案登记日期"
    batch, indices = equivalence_payload(text, [text])
    started = time.monotonic()
    conn = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request("POST", "/completion", json.dumps(batch), {"Content-Type": "application/json"})
        reply = conn.getresponse()
        if reply.status != 200:
            raise RuntimeError(f"equivalence warmup returned HTTP {reply.status}")
        scores = equivalence_response(json.load(reply), indices, 1)
        if scores["results"][0]["relevance_score"] <= 0:
            raise RuntimeError("equivalence warmup failed the short identical pair")
    finally:
        conn.close()
    print(f"equivalence warmup complete in {(time.monotonic() - started) * 1000:.1f} ms", flush=True)


class Server(ThreadingHTTPServer):
    request_queue_size = 128


def service_handler(role, allow_cross_lingual=False):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle = role == "equivalence"

        def handle(self):
            # The gateway owns request deadlines, including its longer
            # concurrent startup probe. Bound the local socket separately.
            timeout = EQUIVALENCE_TIMEOUT if role == "equivalence" else 5
            self.upstream = HTTPConnection("127.0.0.1", self.server.upstream_port, timeout=timeout)
            try:
                super().handle()
            finally:
                self.upstream.close()

        def forward(self, method, path, payload=None):
            return forward(self.upstream, method, path, payload, self.headers.get("Authorization"),
                           role in ("embedding", "equivalence"))

        def send_upstream(self, response):
            status, data_type, data = response
            self.send_response(status)
            self.send_header("Content-Type", data_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                self.close_connection = True

        def do_GET(self):
            if self.path != "/health":
                self.send_error(404)
                return
            try:
                self.send_upstream(self.forward("GET", self.path))
            except (OSError, HTTPException):
                self.send_error(502, "llama-server unavailable")

        def do_POST(self):
            received = time.monotonic()
            paths = ("/v1/embeddings",) if role == "embedding" else ("/rerank", "/v1/rerank")
            if self.path not in paths:
                self.send_error(404)
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1 << 20:
                    self.send_error(413, "invalid L3 request size")
                    return
                payload = json.loads(self.rfile.read(size))
                if not isinstance(payload, dict):
                    raise ValueError("request must be a JSON object")
            except (ValueError, OSError):
                self.send_error(400, "invalid L3 JSON")
                return

            def tokenize(text):
                status, _, data = self.forward("POST", "/tokenize", {"content": text, "add_special": False})
                if status != 200:
                    raise OSError(f"llama-server tokenizer HTTP {status}")
                return json.loads(data)["tokens"]

            def detokenize(tokens):
                status, _, data = self.forward("POST", "/detokenize", {"tokens": tokens})
                if status != 200:
                    raise OSError(f"llama-server detokenizer HTTP {status}")
                return json.loads(data)["content"]

            try:
                if role == "equivalence":
                    query, docs = payload.get("query"), payload.get("documents", payload.get("texts"))
                    if not isinstance(query, str) or not isinstance(docs, list) or not 0 < len(docs) <= 16 or not all(
                            isinstance(doc, str) for doc in docs):
                        self.send_error(400, "invalid equivalence batch")
                        return
                    cross_lingual = allow_cross_lingual or cross_lingual_requested(self.headers)
                    batch, indices = equivalence_payload(query, docs, cross_lingual)
                    authorization = self.headers.get("Authorization")
                    deadline = rerank_deadline(received, self.headers.get(RERANK_BUDGET_HEADER))
                    model = payload.get("model")
                    batcher = self.server.batcher
                    if not indices:
                        scores = equivalence_response([], indices, len(docs))
                    elif (batcher is not None and len(indices) <= batcher.limit
                          and (model is None or isinstance(model, str))):
                        scores = batcher.score((model, authorization, cross_lingual), batch["prompt"], indices, len(docs), deadline)
                    else:
                        rows = completion_rows(self.upstream, batch, authorization, deadline)
                        scores = equivalence_response(rows, indices, len(docs))
                    response = 200, "application/json", json.dumps(scores).encode()
                else:
                    bounded = limit_payload(payload, role, tokenize, detokenize)
                    response = self.forward("POST", self.path, bounded)
            except (OSError, HTTPException, ValueError, KeyError, TypeError) as exc:
                self.log_error("L3 request failed: %s", exc)
                self.send_error(502, "llama-server unavailable or tokenizer request failed")
                return
            self.send_upstream(response)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("embedding", "reranker", "equivalence"))
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--allow-cross-lingual", action="store_true",
                        help="use the multilingual equivalence prompt by default")
    parser.add_argument("--equivalence-microbatch", action="store_true",
                        help="enable the legacy equivalence microbatch schedule")
    parser.add_argument("--equivalence-batch-window-ms", type=float,
                        default=os.environ.get("L3_EQUIVALENCE_BATCH_WINDOW_MS", "2"))
    parser.add_argument("--equivalence-batch-max-docs", type=int, choices=range(2, 17), default=8)
    parser.add_argument("--equivalence-batch-workers", type=int, choices=range(1, 9))
    args, command = parser.parse_known_args()
    if not 0 <= args.equivalence_batch_window_ms <= 4:
        parser.error("equivalence batch window must be between 0 and 4 ms")
    if args.equivalence_microbatch and args.role != "equivalence":
        parser.error("microbatching is only available for equivalence")
    if command[:1] != ["--"] or len(command) == 1:
        parser.error("pass llama-server and its options after --")
    if args.role == "equivalence":
        mode = "1" if args.equivalence_microbatch else os.environ.get("L3_EQUIVALENCE_MICROBATCH", "auto")
        if mode not in ("auto", "1", "0"):
            parser.error("L3_EQUIVALENCE_MICROBATCH must be auto, 1 or 0")
        if mode != "0":
            if "--no-kv-unified" in command or "-kvu0" in command:
                parser.error("equivalence microbatching requires llama-server unified KV")
            if "--kv-unified" not in command and "-kvu" not in command:
                command.append("--kv-unified")
        if "--no-cache-prompt" in command:
            parser.error("equivalence requires llama-server prompt caching")
        if "--cache-prompt" not in command:
            command.append("--cache-prompt")

    with Server((args.host, args.port), service_handler(args.role, args.allow_cross_lingual)) as service:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            upstream_port = sock.getsockname()[1]
        service.upstream_port = upstream_port
        service.batcher = None
        child = subprocess.Popen([*command[1:], "--host", "127.0.0.1", "--port", str(upstream_port)])

        def stop(_signum, _frame):
            raise SystemExit(0)

        signal.signal(signal.SIGTERM, stop)
        if hasattr(signal, "SIGBREAK"):
            signal.signal(signal.SIGBREAK, stop)
        batcher = None
        try:
            if args.role == "equivalence":
                warm_equivalence(child, upstream_port)
                if mode != "0":
                    workers = args.equivalence_batch_workers or (2 if mode == "auto" else 1)
                    batcher = EquivalenceBatcher(upstream_port, args.equivalence_batch_window_ms / 1000,
                                                 args.equivalence_batch_max_docs, workers, mode)
                    service.batcher = batcher
            service.timeout = .25
            while child.poll() is None:
                service.handle_request()
            raise SystemExit(child.returncode or 1)
        finally:
            if batcher is not None:
                batcher.close()
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


if __name__ == "__main__":
    main()
