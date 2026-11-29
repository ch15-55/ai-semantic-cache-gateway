from contextlib import closing, nullcontext
from http.client import HTTPConnection
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
SPEC = importlib.util.spec_from_file_location("l3_torch_service", DEPLOY / "l3_torch_service.py")
SERVICE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SERVICE)


class FakeBatch(dict):
    def to(self, device):
        return self


class FakeTokenizer:
    unk_token_id = 3
    pad_token_id = 2
    model_max_length = 4096
    padding_side = "right"

    def encode(self, text, *, add_special_tokens):
        assert not add_special_tokens
        return {"YES": [1], "NO": [0]}[text]

    def __call__(self, prompts, **kwargs):
        assert self.padding_side == "left"
        assert kwargs == {"padding": True, "truncation": False, "return_attention_mask": True,
                          "add_special_tokens": False, "return_tensors": "pt"}
        return FakeBatch(input_ids=prompts)


class FakeVector(list):
    def float(self):
        return self

    def __sub__(self, other):
        return FakeVector(left - right for left, right in zip(self, other, strict=True))

    def tolist(self):
        return list(self)


class FakeLogits:
    ndim = 3

    def __init__(self, scores):
        self.scores = scores
        self.shape = (len(scores), 1, 4)

    def __getitem__(self, key):
        rows, position, label = key
        assert rows == slice(None) and position == -1
        return FakeVector(self.scores if label == 1 else [0.5] * len(self.scores))


class FakeModel:
    def __init__(self):
        self.calls = []
        self.scores = [2.5, -2.5]

    def forward(self, input_ids, *, return_dict, use_cache, logits_to_keep=0):
        assert not use_cache and return_dict and logits_to_keep == 1
        self.calls.append(input_ids)
        return SimpleNamespace(logits=FakeLogits(self.scores[:len(input_ids)]))

    __call__ = forward

    def eval(self):
        return self

    def to(self, device):
        self.device = device
        return self

    def parameters(self):
        return [SimpleNamespace(device=self.device)]


class TorchEquivalenceTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(sys, "path", [str(DEPLOY), *sys.path]))
        self.model = FakeModel()
        self.tokenizer = FakeTokenizer()
        self.torch = SimpleNamespace(no_grad=Mock(side_effect=nullcontext),
                                     cuda=SimpleNamespace(is_available=lambda: True),
                                     device=lambda name: SimpleNamespace(type=name),
                                     empty=Mock())

    def test_scores_one_batch_without_truncating_or_reordering(self):
        scorer = SERVICE.equivalence_scorer(self.torch, self.tokenizer, self.model, "cuda")
        result = scorer("What is the date?", ["The date?", "文" * 4000, "How many desks?"])
        self.assertEqual(result, {"score_kind": "equivalence_log_odds", "results": [
            {"index": 0, "relevance_score": 2.0},
            {"index": 1, "relevance_score": -80.0},
            {"index": 2, "relevance_score": -3.0},
        ]})
        self.assertEqual([len(batch) for batch in self.model.calls], [2])
        self.torch.no_grad.assert_called_once_with()
        result = scorer("What is the date?", ["文" * 4000])
        self.assertEqual(result["results"][0]["relevance_score"], -80.0)
        self.assertEqual(len(self.model.calls), 1)

    def test_wrong_label_tokens_and_nonfinite_output_fail_closed(self):
        with patch.object(self.tokenizer, "encode", return_value=[3]):
            with self.assertRaisesRegex(RuntimeError, "one-token YES and NO"):
                SERVICE.equivalence_scorer(self.torch, self.tokenizer, self.model, "cpu")
        scorer = SERVICE.equivalence_scorer(self.torch, self.tokenizer, self.model, "cpu")
        self.model.scores[0] = float("nan")
        with self.assertRaisesRegex(RuntimeError, "invalid equivalence log odds"):
            scorer("date", ["date"])

    def test_health_and_rerank_are_available_after_warmup(self):
        causal_loader = Mock()
        causal_loader.from_pretrained.return_value = self.model
        tokenizer_loader = Mock()
        tokenizer_loader.from_pretrained.return_value = self.tokenizer
        transformers = SimpleNamespace(AutoModel=None, AutoModelForSequenceClassification=None,
                                       AutoModelForCausalLM=causal_loader, AutoTokenizer=tokenizer_loader)
        test = self

        class ProbeServer(SERVICE.Service):
            def __init__(self, address, handler):
                test.assertEqual([len(batch) for batch in test.model.calls], [1])
                super().__init__(address, handler)

            def serve_forever(self):
                thread = Thread(target=super().serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
                thread.start()
                try:
                    with closing(HTTPConnection(*self.server_address, timeout=3)) as client:
                        client.request("GET", "/health")
                        response = client.getresponse()
                        test.assertEqual(response.status, 200)
                        test.assertEqual(json.loads(response.read()), {"status": "ok"})
                        from l3_equivalence import MULTILINGUAL_SYSTEM_PROMPT, SYSTEM_PROMPT
                        body = json.dumps({"query": "如何 export 报告", "documents": ["export report 的步骤", "time"],
                                           "model": "qwen"})
                        headers = {"Content-Type": "application/json"}
                        for extra, system in (({}, SYSTEM_PROMPT),
                                              ({"X-RouteCache-Cross-Lingual": "1"}, MULTILINGUAL_SYSTEM_PROMPT)):
                            client.request("POST", "/rerank", body, headers | extra)
                            response = client.getresponse()
                            test.assertEqual(response.status, 200)
                            payload = json.loads(response.read())
                            test.assertEqual(payload["model"], "qwen")
                            test.assertEqual(payload["score_kind"], "equivalence_log_odds")
                            test.assertEqual(payload["results"], [
                                {"index": 0, "relevance_score": 2.0}, {"index": 1, "relevance_score": -3.0},
                            ])
                            test.assertIn(system, test.model.calls[-1][0])
                finally:
                    self.shutdown()
                    thread.join(timeout=3)

        with TemporaryDirectory() as folder:
            args = ["l3_torch_service.py", "equivalence", folder, "--model", "qwen", "--port", "0", "--device", "auto"]
            with patch.object(sys, "argv", args), patch.dict(sys.modules, torch=self.torch, transformers=transformers):
                with patch.object(SERVICE, "Service", ProbeServer), patch.dict(SERVICE.os.environ, L3_TORCH_DEVICE_MODULE=""):
                    SERVICE.main()
            causal_loader.from_pretrained.assert_called_once_with(Path(folder), local_files_only=True, use_safetensors=True)
        self.assertEqual(self.model.device.type, "cuda")
        self.assertEqual([len(batch) for batch in self.model.calls], [1, 2, 2])


if __name__ == "__main__":
    unittest.main()
