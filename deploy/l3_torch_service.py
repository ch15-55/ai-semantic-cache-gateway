"""Serve local embedding, cross-encoder, or causal-LM equivalence weights."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import inspect
import json
import math
import os
from pathlib import Path
import time


from l3_equivalence import REJECT_LOG_ODDS, SCORE_KIND, cross_lingual_requested, render_pair


MAX_EQUIVALENCE_DOCUMENTS = 8


class Service(ThreadingHTTPServer):
    request_queue_size = 128


def equivalence_scorer(torch, tokenizer, model, device):
    yes, no = (tokenizer.encode(label, add_special_tokens=False) for label in ("YES", "NO"))
    if len(yes) != 1 or len(no) != 1 or yes == no or tokenizer.unk_token_id in (yes[0], no[0]):
        raise RuntimeError("equivalence requires distinct one-token YES and NO labels")
    if tokenizer.pad_token_id is None:
        if tokenizer.eos_token_id is None:
            raise RuntimeError("equivalence requires a pad or EOS token")
        tokenizer.pad_token = tokenizer.eos_token
    tokenizer.padding_side = "left"

    parameters = inspect.signature(model.forward).parameters
    options = {"return_dict": True, "use_cache": False}
    for name in ("logits_to_keep", "num_logits_to_keep"):
        if name in parameters:
            options[name] = 1
            break

    def score(query, documents, *, allow_cross_lingual=False):
        if len(documents) > MAX_EQUIVALENCE_DOCUMENTS:
            raise ValueError("too many equivalence documents")
        prompts, indices = [], []
        scores = [REJECT_LOG_ODDS] * len(documents)
        for index, document in enumerate(documents):
            if (prompt := render_pair(query, document, allow_cross_lingual=allow_cross_lingual)) is not None:
                prompts.append(prompt)
                indices.append(index)
        if prompts:
            inputs = tokenizer(prompts, padding=True, truncation=False, return_attention_mask=True,
                               add_special_tokens=False, return_tensors="pt").to(device)
            with torch.no_grad():
                logits = model(**inputs, **options).logits
                if (logits.ndim != 3 or logits.shape[0] != len(prompts) or logits.shape[1] == 0
                        or logits.shape[-1] <= max(yes[0], no[0])):
                    raise RuntimeError("invalid equivalence model output shape")
                # Left padding leaves the last position at the response boundary in every row.
                # The shared softmax normalizer cancels in log P(YES) - log P(NO).
                odds = (logits[:, -1, yes[0]].float() - logits[:, -1, no[0]].float()).tolist()
            if not all(math.isfinite(odds_value) for odds_value in odds):
                raise RuntimeError("invalid equivalence log odds")
            for index, value in zip(indices, odds, strict=True):
                scores[index] = value
        return {"score_kind": SCORE_KIND,
                "results": [{"index": i, "relevance_score": value} for i, value in enumerate(scores)]}

    return score


def service_handler(path, model, infer):
    class Handler(BaseHTTPRequestHandler):
        def send_json(self, body):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                self.send_json(b'{"status":"ok"}')
            else:
                self.send_error(404)

        def do_POST(self):
            if self.path != path:
                self.send_error(404)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 1 << 20:
                    raise ValueError("invalid request size")
                payload = json.loads(self.rfile.read(length))
                if not isinstance(payload, dict) or payload.get("model", model) != model:
                    raise ValueError("invalid model request")
                cross_lingual = cross_lingual_requested(self.headers)
                body = json.dumps(infer(payload, allow_cross_lingual=cross_lingual), allow_nan=False).encode()
            except (ValueError, KeyError, TypeError):
                self.send_error(400, "Invalid model input")
                return
            except RuntimeError as exc:
                self.log_error("L3 inference failed: %s", exc)
                self.send_error(500, "L3 inference failed")
                return
            self.send_json(body)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("embedding", "reranker", "equivalence"))
    parser.add_argument("path", type=Path)
    parser.add_argument("--model", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--device", required=True)
    parser.add_argument("--allow-cpu-fallback", action="store_true")
    args = parser.parse_args()
    if not args.path.is_dir():
        parser.error("python-torch requires a local Transformers model directory")
    from transformers import AutoModel, AutoModelForCausalLM, AutoModelForSequenceClassification, AutoTokenizer
    import torch

    if module := os.environ.get("L3_TORCH_DEVICE_MODULE"):
        importlib.import_module(module)
    device_name = args.device
    if device_name == "auto":
        device_name = "cuda" if torch.cuda.is_available() else "cpu"
    device = torch.device(device_name)
    if device.type == "cpu" and not args.allow_cpu_fallback:
        parser.error("CPU inference requires explicit --allow-cpu-fallback")
    torch.empty(1, device=device)
    tokenizer = AutoTokenizer.from_pretrained(args.path, local_files_only=True)
    loaders = {"embedding": AutoModel, "reranker": AutoModelForSequenceClassification, "equivalence": AutoModelForCausalLM}
    options = {"use_safetensors": True} if args.role == "equivalence" else {}
    model = loaders[args.role].from_pretrained(args.path, local_files_only=True, **options).eval().to(device)
    if any(parameter.device.type != device.type for parameter in model.parameters()):
        raise RuntimeError(f"model parameters are not all on {device}")
    path = "/v1/embeddings" if args.role == "embedding" else "/rerank"
    max_tokens = min(512, tokenizer.model_max_length)
    equivalence = None
    if args.role == "equivalence":
        equivalence = equivalence_scorer(torch, tokenizer, model, device)
        text = "核对档案登记日期"
        started = time.monotonic()
        if equivalence(text, [text])["results"][0]["relevance_score"] <= 0:
            raise RuntimeError("equivalence warmup failed the short identical pair")
        print(f"equivalence warmup complete in {(time.monotonic() - started) * 1000:.1f} ms", flush=True)

    def tokenize(texts, pairs=None):
        return tokenizer(texts, text_pair=pairs, return_tensors="pt", max_length=max_tokens,
                         padding=True, truncation=True).to(device)

    def infer(payload, *, allow_cross_lingual=False):
        if args.role == "embedding":
            with torch.inference_mode():
                texts = payload["input"]
                if isinstance(texts, str):
                    texts = [texts]
                if not isinstance(texts, list) or not texts or not all(isinstance(x, str) for x in texts):
                    raise ValueError("input must be a string or an array of strings")
                vectors = model(**tokenize(texts)).last_hidden_state[:, 0].float()
                vectors = torch.nn.functional.normalize(vectors, dim=1).tolist()
                return {"model": args.model, "data": [{"embedding": v, "index": i} for i, v in enumerate(vectors)]}
        query = payload["query"]
        documents = payload.get("documents", payload.get("texts"))
        if not isinstance(query, str) or not isinstance(documents, list) or not documents or not all(isinstance(x, str) for x in documents):
            raise ValueError("query and documents must contain strings")
        if equivalence is not None:
            return {"model": args.model, **equivalence(query, documents, allow_cross_lingual=allow_cross_lingual)}
        with torch.inference_mode():
            logits = model(**tokenize([query] * len(documents), documents)).logits
            if logits.shape != (len(documents), 1):
                raise RuntimeError("reranker model must produce one raw logit per document")
            results = [{"index": i, "relevance_score": score} for i, score in enumerate(logits[:, 0].float().tolist())]
            return {"model": args.model, "results": sorted(results, key=lambda item: -item["relevance_score"])}

    with Service((args.host, args.port), service_handler(path, args.model, infer)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
