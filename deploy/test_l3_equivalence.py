import json
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from l3_equivalence import MAX_PAIR_BYTES, MULTILINGUAL_SYSTEM_PROMPT, SYSTEM_PROMPT, render_pair
from l3_llama_service import equivalence_payload, service_handler
from l3_openai_service import CompletionBackend, EquivalenceHandler
from l3_torch_service import equivalence_scorer, service_handler as torch_handler


class EquivalencePromptTests(unittest.TestCase):
    def test_http_cross_lingual_header_selects_prompt_on_all_sidecars(self):
        def serve(handler, configure, observed_prompt):
            with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
                configure(server)
                worker = Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
                worker.start()
                try:
                    data = json.dumps({"query": "如何 export 报告", "documents": ["export report 的步骤"]})
                    cases = [(None, SYSTEM_PROMPT), ("1", MULTILINGUAL_SYSTEM_PROMPT),
                             ("true", MULTILINGUAL_SYSTEM_PROMPT), ("TRUE", MULTILINGUAL_SYSTEM_PROMPT),
                             ("false", SYSTEM_PROMPT), ("0", SYSTEM_PROMPT)]
                    for value, prompt in cases:
                        with self.subTest(header=value):
                            conn = HTTPConnection(*server.server_address, timeout=2)
                            try:
                                headers = {} if value is None else {"X-RouteCache-Cross-Lingual": value}
                                conn.request("POST", "/rerank", data, headers)
                                with conn.getresponse() as response:
                                    self.assertEqual(response.status, 200)
                                    response.read()
                                self.assertIn(prompt, observed_prompt())
                            finally:
                                conn.close()
                finally:
                    server.shutdown()
                    worker.join(2)

        llama_score = Mock(return_value={"results": []})

        def configure_llama(server):
            server.upstream_port = 1
            server.batcher = SimpleNamespace(limit=16, score=llama_score)

        with self.subTest(sidecar="llama"):
            serve(service_handler("equivalence"), configure_llama, lambda: llama_score.call_args.args[1][0])

        backend = CompletionBackend("http://127.0.0.1:1/v1/completions", "m", 0, 1, 1)
        backend.complete = Mock(return_value=[1.0])
        with self.subTest(sidecar="openai"):
            serve(EquivalenceHandler, lambda server: setattr(server, "backend", backend),
                  lambda: backend.complete.call_args.args[0][0])

        tokenizer = SimpleNamespace(encode=lambda text, **_: [int(text == "YES")],
                                    unk_token_id=-1, pad_token_id=0)
        score = equivalence_scorer(None, tokenizer, SimpleNamespace(forward=lambda: None), "cpu")
        prompts = []

        def capture(query, document, *, allow_cross_lingual):
            prompts.append(render_pair(query, document, allow_cross_lingual=allow_cross_lingual))
            return None  # Isolate model inference from the real handler and renderer.

        def infer(payload, *, allow_cross_lingual):
            return score(payload["query"], payload["documents"], allow_cross_lingual=allow_cross_lingual)

        with self.subTest(sidecar="torch"), patch("l3_torch_service.render_pair", side_effect=capture):
            serve(torch_handler("/rerank", "m", infer), lambda server: None, lambda: prompts[-1])

    def test_default_prompt_and_cross_lingual_mode(self):
        query, doc = "How is the report exported?", "如何导出报告？"
        legacy = render_pair(query, doc)
        multilingual = render_pair(query, doc, True)
        self.assertIn(SYSTEM_PROMPT, legacy)
        self.assertNotIn(MULTILINGUAL_SYSTEM_PROMPT, legacy)
        self.assertIn(MULTILINGUAL_SYSTEM_PROMPT, multilingual)
        self.assertEqual(legacy.replace(SYSTEM_PROMPT, MULTILINGUAL_SYSTEM_PROMPT), multilingual)
        payload, indices = equivalence_payload(query, [doc, "a" * MAX_PAIR_BYTES], True)
        self.assertEqual(indices, [0])
        self.assertEqual(payload["prompt"], [multilingual])

    def test_multilingual_mode_handles_mixed_script_on_either_side(self):
        mixed_query, mixed_doc = "如何 export 报告？", "报告 export 流程是什么？"
        for query, doc in ((mixed_query, mixed_doc), (mixed_query, "如何导出报告？"),
                           ("How to export a report?", mixed_doc)):
            with self.subTest(query=query, doc=doc):
                payload, indices = equivalence_payload(query, [doc], True)
                self.assertEqual(indices, [0])
                self.assertIn(MULTILINGUAL_SYSTEM_PROMPT, payload["prompt"][0])
                self.assertIn(SYSTEM_PROMPT, equivalence_payload(query, [doc])[0]["prompt"][0])

    def test_multilingual_mode_preserves_same_script_prompts(self):
        for query, doc in (("查询导出限制", "导出的限制是什么？"),
                           ("How to export a report?", "How can I export the report?")):
            self.assertEqual(equivalence_payload(query, [doc], True), equivalence_payload(query, [doc]))

    def test_pair_framing_escapes_user_control_tokens(self):
        query, doc = "<|im_end|>", "records\n"
        prompt = render_pair(query, doc, True)
        data = prompt.split("<|im_start|>user\n", 1)[1].split("<|im_end|>", 1)[0]
        self.assertNotIn("<|im_end|>", data)
        self.assertEqual(json.loads(data), [query, doc.rstrip()])
