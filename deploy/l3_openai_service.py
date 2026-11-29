"""Serve L3 equivalence scores from an OpenAI-compatible completions server."""

import argparse
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from sys import float_info
import time
from urllib.parse import urlsplit

from l3_equivalence import REJECT_LOG_ODDS, SCORE_KIND, cross_lingual_requested, render_pair


MAX_BODY_BYTES = 1 << 20
MAX_DOCUMENTS = 16
DEFAULT_MODEL = "Qwen/Qwen2.5-1.5B-Instruct"


class CompletionBackend:
    def __init__(self, endpoint, model, yes_token_id, no_token_id, timeout, api_key="", *, vllm=False):
        self.endpoint = urlsplit(endpoint)
        if (
            self.endpoint.scheme not in ("http", "https")
            or not self.endpoint.hostname
            or self.endpoint.username is not None
            or self.endpoint.query
            or self.endpoint.fragment
            or not self.endpoint.path.endswith("/v1/completions")
        ):
            raise ValueError("endpoint must be an HTTP(S) /v1/completions URL")
        self.port = self.endpoint.port
        if yes_token_id == no_token_id or min(yes_token_id, no_token_id) < 0:
            raise ValueError("YES and NO must be distinct nonnegative token IDs")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be positive")
        self.model = model
        self.labels = (yes_token_id, no_token_id)
        self.timeout = timeout
        self.vllm = vllm
        self.headers = {"Content-Type": "application/json"}
        if api_key:
            self.headers["Authorization"] = f"Bearer {api_key}"

    def score(self, query, documents, *, timeout=None, allow_cross_lingual=False):
        indices, prompts = [], []
        for index, document in enumerate(documents):
            prompt = render_pair(query, document, allow_cross_lingual=allow_cross_lingual)
            if prompt is not None:
                indices.append(index)
                prompts.append(prompt)
        scores = [REJECT_LOG_ODDS] * len(documents)
        if prompts:
            for index, log_odds in zip(indices, self.complete(prompts, timeout), strict=True):
                scores[index] = log_odds
        return {
            "score_kind": SCORE_KIND,
            "results": [{"index": index, "relevance_score": score} for index, score in enumerate(scores)],
        }

    def complete(self, prompts, timeout):
        request = {
            "model": self.model,
            "prompt": prompts,
            "max_tokens": 1,
            "logprobs": 2,
            "n": 1,
            "temperature": 0,
            "top_p": 1,
            "stream": False,
            "echo": False,
            "logit_bias": {str(token_id): 100 for token_id in self.labels},
        }
        if self.vllm:
            request["allowed_token_ids"] = list(self.labels)
            request["add_special_tokens"] = False
        connection = HTTPSConnection if self.endpoint.scheme == "https" else HTTPConnection
        conn = connection(self.endpoint.hostname, self.port, timeout=self.timeout if timeout is None else timeout)
        try:
            conn.request("POST", self.endpoint.path, json.dumps(request).encode(), self.headers)
            with conn.getresponse() as response:
                if 400 <= response.status < 500 and response.status != 429:
                    raise ValueError(f"completions server rejected the classification request with HTTP {response.status}")
                if response.status != 200:
                    raise OSError(f"completions server returned HTTP {response.status}")
                raw = response.read(MAX_BODY_BYTES + 1)
                if len(raw) > MAX_BODY_BYTES:
                    raise ValueError("completions response exceeds limit")
            return self.decode(json.loads(raw), len(prompts))
        finally:
            conn.close()

    def decode(self, data, count):
        if not isinstance(data, dict) or not isinstance(choices := data.get("choices"), list) or len(choices) != count:
            raise ValueError("incomplete completions batch")
        result = [None] * count
        for choice in choices:
            index = choice.get("index") if isinstance(choice, dict) else None
            if type(index) is not int or not 0 <= index < count or result[index] is not None:
                raise ValueError("invalid completions response index")
            logprobs = choice.get("logprobs")
            if not isinstance(logprobs, dict):
                raise ValueError("completions response lacks logprobs")
            tokens = logprobs.get("tokens")
            top = logprobs.get("top_logprobs")
            if not isinstance(tokens, list) or len(tokens) != 1 or not isinstance(top, list) or len(top) != 1:
                raise ValueError("expected logprobs for exactly one token")
            labels = ("YES", "NO")
            id_labels = tuple(f"token_id:{token_id}" for token_id in self.labels)
            if tokens[0] in id_labels:
                labels = id_labels
            elif tokens[0] not in labels:
                raise ValueError("completions server selected a non-label token")
            if not isinstance(top[0], dict):
                raise ValueError("invalid top logprobs")
            yes, no = (top[0].get(label) for label in labels)
            if not all(type(score) in (int, float) and -float_info.max <= score <= 0 for score in (yes, no)):
                raise ValueError("expected finite logprobs for YES and NO")
            result[index] = yes - no
        return result

    def warmup(self, startup_timeout):
        deadline = time.monotonic() + startup_timeout
        last_error = None
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                probe = "核对档案登记日期"
                result = self.score(probe, [probe], timeout=min(remaining, 10))
            except (OSError, HTTPException) as exc:
                last_error = exc
                time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))
                continue
            if result["results"][0]["relevance_score"] <= 0:
                raise ValueError("equivalence warmup did not accept the identical pair")
            return
        raise TimeoutError("completions server unavailable for equivalence warmup") from last_error


class EquivalenceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, status, data):
        raw = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"status": "ok"})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path not in ("/rerank", "/v1/rerank"):
            self.send_error(404)
            return
        backend = self.server.backend
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if size > MAX_BODY_BYTES:
                self.send_error(413)
                return
            if size <= 0:
                raise ValueError("request body required")
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict) or data.get("model", backend.model) != backend.model:
                raise ValueError("invalid request object or model")
            query, docs = data.get("query"), data.get("documents", data.get("texts"))
            if not isinstance(query, str) or not isinstance(docs, list) or not 0 < len(docs) <= MAX_DOCUMENTS:
                raise ValueError("invalid equivalence batch")
            if not all(isinstance(doc, str) for doc in docs):
                raise ValueError("documents must be strings")
        except (ValueError, OSError):
            self.reply(400, {"error": "invalid equivalence request"})
            return
        try:
            cross_lingual = cross_lingual_requested(self.headers)
            result = backend.score(query, docs, allow_cross_lingual=cross_lingual)
        except TimeoutError:
            self.reply(504, {"error": "equivalence upstream timed out"})
            return
        except (ValueError, OSError, HTTPException):
            self.reply(502, {"error": "invalid or unavailable equivalence upstream"})
            return
        self.reply(200, result)


class EquivalenceServer(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, host, port, backend, startup_timeout):
        backend.warmup(startup_timeout)
        self.backend = backend
        super().__init__((host, port), EquivalenceHandler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("vllm", "openai"), default="vllm")
    parser.add_argument("--endpoint", required=True, help="full upstream /v1/completions URL")
    parser.add_argument("--model", default=DEFAULT_MODEL, help="model name served by the upstream")
    parser.add_argument("--yes-token-id", type=int, required=True)
    parser.add_argument("--no-token-id", type=int, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8102)
    parser.add_argument("--timeout-ms", type=float, default=500)
    parser.add_argument("--startup-timeout", type=float, default=90, help="seconds")
    args = parser.parse_args()
    try:
        if not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0:
            raise ValueError("startup timeout must be positive")
        backend = CompletionBackend(
            args.endpoint, args.model, args.yes_token_id, args.no_token_id, args.timeout_ms / 1000,
            os.getenv("L3_OPENAI_API_KEY", ""), vllm=args.backend == "vllm",
        )
        with EquivalenceServer(args.host, args.port, backend, args.startup_timeout) as server:
            print(f"Equivalence warmup complete on {args.host}:{args.port}", flush=True)
            server.serve_forever()
    except (ValueError, OSError, HTTPException) as exc:
        parser.exit(1, f"Equivalence service failed: {exc}\n")


if __name__ == "__main__":
    main()
