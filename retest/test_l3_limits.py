from concurrent.futures import ThreadPoolExecutor
from http.client import RemoteDisconnected
import importlib.util
import json
import math
from pathlib import Path
import sys
from threading import Event
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import l3_probe


def deployment_module(name):
    path = Path(__file__).resolve().parent.parent / "deploy" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    with patch.object(sys, "path", [str(path.parent), *sys.path]):
        spec.loader.exec_module(module)
    return module


llama = deployment_module("l3_llama_service")
vllm = deployment_module("l3_vllm_limits")


class StartupGateTests(unittest.TestCase):
    def test_equivalence_readiness_checks_score_kind_and_identical_pair(self):
        result = {"results": [{"index": 0, "relevance_score": 1.5}]}
        with patch.object(l3_probe, "post", return_value=result):
            with self.assertRaisesRegex(ValueError, "YES/NO"):
                l3_probe.raw_logit_probe("http://localhost/rerank", "qwen", equivalence=True)
        result["score_kind"] = "equivalence_log_odds"
        with patch.object(l3_probe, "post", return_value=result):
            self.assertEqual(1.5, l3_probe.raw_logit_probe("http://localhost/rerank", "qwen", equivalence=True))

    def test_identical_rerank_text_must_produce_raw_logit_above_two(self):
        for score in (0.998, 2.0, 2.001):
            with self.subTest(score=score):
                with patch.object(l3_probe, "post", return_value={"results": [{"index": 0, "relevance_score": score}]}) as post:
                    if score <= 2.0:
                        with self.assertRaisesRegex(ValueError, "must exceed 2.0"):
                            l3_probe.raw_logit_probe("http://localhost/rerank", "bge")
                    else:
                        self.assertEqual(l3_probe.raw_logit_probe("http://localhost/rerank", "bge"), score)
                    payload = post.call_args.args[1]
                    self.assertEqual(payload["documents"], [payload["query"]])
                    self.assertTrue(payload["query"])

    def test_long_probe_sends_full_chinese_text_and_validates_outputs(self):
        args = ("http://localhost/v1/embeddings", "embed", "http://localhost/rerank", "rerank")
        responses = [{"data": [{"embedding": [1., 0.]}]}, {"results": [{"index": 0, "relevance_score": 3.}]}]
        with patch.object(l3_probe, "post", side_effect=responses) as post:
            result = l3_probe.long_input_probe(*args)
        sent = post.call_args_list[0].args[1]["input"]
        rerank = post.call_args_list[1].args[1]
        self.assertEqual(len(sent), 4000)
        self.assertTrue(all("\u4e00" <= ch <= "\u9fff" for ch in sent))
        self.assertEqual(rerank["query"], sent)
        self.assertEqual(rerank["documents"], [sent])
        self.assertEqual(result, {"chinese_characters": 4000, "embedding_dimensions": 2, "reranked_documents": 1})

    def test_long_probe_rejects_http_failure_and_malformed_scores(self):
        args = ("http://localhost/v1/embeddings", "embed", "http://localhost/rerank", "rerank")
        with patch.object(l3_probe, "post", side_effect=HTTPError(args[0], 400, "input too long", {}, None)):
            with self.assertRaisesRegex(ValueError, "embedding rejected.*HTTP Error 400"):
                l3_probe.long_input_probe(*args)
        responses = [{"data": [{"embedding": [0.5]}]}, {"results": [{"index": 0, "relevance_score": float("nan")}]}]
        with patch.object(l3_probe, "post", side_effect=responses):
            with self.assertRaisesRegex(ValueError, "reranking rejected.*nonfinite"):
                l3_probe.long_input_probe(*args)


class LlamaInputLimitTests(unittest.TestCase):
    def test_embedding_clips_only_prompts_over_the_token_limit(self):
        short = "档案保留期限"
        long = "中文" * 2000
        request = {"input": [short, long]}
        bounded = llama.limit_payload(request, "embedding", list, "".join)
        self.assertEqual(bounded["input"], [short, long[:llama.TEXT_TOKENS]])
        self.assertEqual(request["input"][1], long)

    def test_rerank_keeps_both_sides_in_the_token_budget(self):
        query, document = "档" * 4000, "案" * 4000
        request = {"query": query, "documents": [document, "短文"], "texts": [document, "短文"]}
        bounded = llama.limit_payload(request, "reranker", list, "".join)
        self.assertTrue(bounded["query"])
        self.assertTrue(bounded["documents"][0])
        self.assertLessEqual(len(bounded["query"]) + len(bounded["documents"][0]), llama.TEXT_TOKENS)
        self.assertEqual(bounded["documents"], bounded["texts"])
        self.assertEqual(bounded["documents"][1], "短文")
        safe = {"query": "问" * 300, "documents": ["答" * 180]}
        self.assertEqual(llama.limit_payload(safe, "reranker", list, "".join), safe)


class EquivalenceMicrobatchTests(unittest.TestCase):
    def test_coalesces_documents_and_preserves_request_indices_and_auth(self):
        entered, release = Event(), Event()
        calls = []

        def complete(_conn, payload, auth, _deadline):
            prompts = payload["prompt"]
            calls.append((auth, prompts))
            if prompts == ["hold"]:
                entered.set()
                self.assertTrue(release.wait(1))
            return [{"index": i, "completion_probabilities": [{"top_probs": [
                {"token": "YES", "prob": p}, {"token": "NO", "prob": 1-p},
            ]}]} for i, prompt in reversed(list(enumerate(prompts)))
                for p in [.2 if prompt == "different" else .8]]

        with patch.object(llama, "completion_rows", side_effect=complete):
            batcher = llama.EquivalenceBatcher(0, .002, 3, 1)
            with ThreadPoolExecutor(max_workers=4) as callers:
                try:
                    def request(prompts, indices, count, key=("model", "auth")):
                        return callers.submit(batcher.score, key, prompts, indices, count, time.monotonic()+1)

                    def queued(n):
                        deadline = time.monotonic() + .5
                        while time.monotonic() < deadline:
                            with batcher.condition:
                                if batcher.pending_docs == n:
                                    return
                            time.sleep(.001)
                        self.fail(f"did not queue {n} documents")

                    held = request(["hold"], [0], 1)
                    self.assertTrue(entered.wait(.5))
                    first = request(["same", "different"], [0, 2], 3)
                    queued(2)
                    second = request(["same"], [0], 1)
                    queued(3)
                    third = request(["same"], [0], 1, ("model", "other-auth"))
                    queued(4)
                    release.set()
                    held.result(1)
                    scores = first.result(1)["results"]
                    self.assertEqual([r["index"] for r in scores], [0, 1, 2])
                    self.assertAlmostEqual(scores[0]["relevance_score"], math.log(4))
                    self.assertEqual(scores[1]["relevance_score"], llama.REJECT_LOG_ODDS)
                    self.assertAlmostEqual(scores[2]["relevance_score"], -math.log(4))
                    for result in (second, third):
                        self.assertAlmostEqual(result.result(1)["results"][0]["relevance_score"], math.log(4))
                    self.assertEqual(calls, [("auth", ["hold"]), ("auth", ["same", "different", "same"]),
                                             ("other-auth", ["same"])])
                finally:
                    release.set()
                    batcher.close()

    def test_expired_caller_does_not_submit_model_work_or_shorten_other_caller(self):
        entered, release = Event(), Event()
        calls = []

        def complete(_conn, payload, _auth, _deadline):
            prompts = payload["prompt"]
            calls.extend(prompts)
            if prompts == ["hold"]:
                entered.set()
                self.assertTrue(release.wait(1))
            return [{"index": i, "truncated": True} for i in range(len(prompts))]

        with patch.object(llama, "completion_rows", side_effect=complete):
            batcher = llama.EquivalenceBatcher(0, .002, 4, 1)
            with ThreadPoolExecutor(max_workers=3) as callers:
                try:
                    key = ("model", None)
                    held = callers.submit(batcher.score, key, ["hold"], [0], 1, time.monotonic()+1)
                    self.assertTrue(entered.wait(.5))
                    good = callers.submit(batcher.score, key, ["live"], [0], 1, time.monotonic()+1)
                    with self.assertRaises(TimeoutError):
                        batcher.score(key, ["expired"], [0], 1, time.monotonic()+.02)
                    release.set()
                    held.result(1)
                    good.result(1)
                    self.assertEqual(calls, ["hold", "live"])
                finally:
                    release.set()
                    batcher.close()

    def test_reconnects_after_stale_upstream_socket(self):
        conn, reply = Mock(), Mock()
        reply.status = 200
        reply.read.return_value = b"{}"
        reply.getheader.return_value = "application/json"
        reply.__enter__ = lambda _: reply
        reply.__exit__ = lambda *_: None
        conn.getresponse.side_effect = (RemoteDisconnected(), reply)
        self.assertEqual(llama.forward(conn, "POST", "/completion", {}, reconnect=True),
                         (200, "application/json", b"{}"))
        self.assertEqual(conn.request.call_count, 2)
        conn.close.assert_called_once()



class VLLMInputLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_truncation_is_applied_to_long_requests(self):
        text = "中文" * 2000
        for route, body in (
            ("/v1/embeddings", {"input": text}),
            ("/rerank", {"query": text, "documents": [text], "use_activation": True}),
        ):
            with self.subTest(path=route):
                data = json.dumps(body, ensure_ascii=False).encode()
                requests = iter((
                    {"type": "http.request", "body": data[:137], "more_body": True},
                    {"type": "http.request", "body": data[137:], "more_body": False},
                ))
                sent = []

                async def receive():
                    return next(requests)

                async def send(result):
                    sent.append(result)

                async def engine(scope, receive, send):
                    request = await receive()
                    forwarded = json.loads(request["body"])
                    self.assertFalse(request["more_body"])
                    self.assertEqual(dict(scope["headers"])[b"content-length"], str(len(request["body"])).encode())
                    self.assertEqual(forwarded["truncate_prompt_tokens"], 512)
                    self.assertEqual(forwarded["truncation_side"], "right")
                    if route == "/rerank":
                        self.assertEqual(forwarded["query"], text)
                        self.assertEqual(forwarded["documents"], [text])
                        self.assertFalse(forwarded["use_activation"])
                    else:
                        self.assertEqual(forwarded["input"], text)
                    await send({"type": "http.response.start", "status": 200, "headers": []})

                app = vllm.PoolingRequestLimits(engine)
                await app({"type": "http", "method": "POST", "path": route, "headers": []}, receive, send)
                self.assertEqual(sent[0]["status"], 200)
