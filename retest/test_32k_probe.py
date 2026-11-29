import argparse
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import httpx

import probe_32k_context as probe


class ProbeTests(unittest.IsolatedAsyncioTestCase):
    async def test_two_real_stream_paths_and_required_block_evidence(self):
        for reveal_usage in (True, False):
            with self.subTest(reveal_usage=reveal_usage), tempfile.TemporaryDirectory() as directory:
                calls = []

                def reply(request):
                    path = request.url.path
                    if path == "/debug/cache":
                        return httpx.Response(200, json={"enabled": True, "semantic_l3": {
                            "enabled": True, "shadow": False, "lookups": 10, "hits": 5}})
                    body = json.loads(request.content)
                    chat = body["messages"]
                    token_count = len(chat[0]["content"].split()) + 12
                    hot = chat[1]["content"].endswith("B")
                    if path == "/tokenize":
                        return httpx.Response(200, json={"tokens": [2] * (token_count - 1) + [int(hot)]})
                    self.assertEqual("/v1/chat/completions", path)
                    calls.append(chat)
                    usage = {"prompt_tokens": token_count}
                    if reveal_usage:
                        usage["prompt_tokens_details"] = {"cached_tokens": 30720 if hot else 0}
                    data = [{"choices": [{"delta": {"content": "B" if hot else "A"}, "finish_reason": "stop"}]},
                            {"choices": [], "usage": usage}]
                    stream = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in data) + "data: [DONE]\n\n"
                    return httpx.Response(200, text=stream, headers={"x-cache-status": "MISS", "x-backend-id": "origin-0"})

                site = Path(directory) / "site.json"
                probe.write_json(site, {"platform": "Alibaba PPU", "nodes": 1, "device": "fixture",
                                        "max_model_len": 32768, "model": "qwen27b",
                                        "direct_urls": ["http://direct"], "gateway_url": "http://gateway"})
                args = argparse.Namespace(site=site, block_size=16, tokenizer_dir=None)
                client = httpx.AsyncClient(transport=httpx.MockTransport(reply))
                receipt = {}
                with patch.object(probe.httpx, "AsyncClient", return_value=client):
                    await probe.run(args, receipt)
                self.assertEqual(2, len(calls))
                self.assertEqual(calls[0][0], calls[1][0])
                self.assertGreaterEqual(receipt["shared_prefix_tokens"], 28672)
                self.assertTrue(receipt["context_passed"])
                self.assertTrue(receipt["cold"]["l3_bypassed"])
                self.assertEqual(1920 if reveal_usage else None, receipt["hot"]["prefix_blocks_hit"])
                self.assertEqual(reveal_usage, receipt["passed"])


if __name__ == "__main__":
    unittest.main()
