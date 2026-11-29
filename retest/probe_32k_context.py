#!/usr/bin/env python3
"""Measure a cold and a shared-prefix 32K request through the PPU gateway."""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import time
from uuid import uuid4

import httpx

from retest import auth, await_store, counter_delta, endpoint, gateway_cache, site_config, write_json

MIN_INPUT = 30 * 1024
MAX_CONTEXT = 32 * 1024
MIN_SHARED = 28 * 1024
OUTPUT = 48
PARAGRAPH = " Archive record reviewed. Checkpoint value confirmed. Reference entry retained."
RECORD = " Record A7: slot 18; id B9; state OK.\n"


def messages(nonce, copies, suffix):
    return [{"role": "system", "content": nonce + PARAGRAPH * copies},
            {"role": "user", "content": "Reply with only this letter: " + suffix}]


async def fit_pair(tokenize, nonce):
    copies = 2048
    for _ in range(6):
        cold = messages(nonce, copies, "A")
        cold_tokens = await tokenize(cold)
        if MIN_INPUT <= len(cold_tokens) <= MAX_CONTEXT - OUTPUT:
            break
        copies = max(1, round(copies * (31 * 1024) / max(len(cold_tokens), 1)))
    else:
        raise ValueError("无法用现场分词器构造 30K–32K 请求")
    hot = messages(nonce, copies, "B")
    hot_tokens = await tokenize(hot)
    shared = next((i for i, (a, b) in enumerate(zip(cold_tokens, hot_tokens)) if a != b),
                  min(len(cold_tokens), len(hot_tokens)))
    if not MIN_INPUT <= len(hot_tokens) <= MAX_CONTEXT - OUTPUT or shared < MIN_SHARED:
        raise ValueError("热请求未通过服务上下文或共享前缀 token 校验")
    return (cold, hot), (len(cold_tokens), len(hot_tokens)), shared


def token_reader(client, direct, model, tokenizer_dir):
    if tokenizer_dir is not None:
        from transformers import AutoTokenizer

        tokenizer = AutoTokenizer.from_pretrained(str(tokenizer_dir), local_files_only=True)

        async def tokenize(chat):
            tokens = tokenizer.apply_chat_template(chat, tokenize=True, add_generation_prompt=True,
                                                   enable_thinking=False, return_dict=False)
            return list(tokens)
    else:
        async def tokenize(chat):
            response = await client.post(direct + "/tokenize", headers=auth("direct"),
                                         json={"model": model, "messages": chat, "add_generation_prompt": True,
                                               "chat_template_kwargs": {"enable_thinking": False}})
            response.raise_for_status()
            tokens = response.json()["tokens"]
            if not isinstance(tokens, list) or any(type(token) is not int for token in tokens):
                raise ValueError("/tokenize 未返回有效 token IDs")
            return tokens
    return tokenize


async def measure(client, gateway, model, chat, predicted_tokens, block_size, before):
    usage = {}
    text = []
    first = None
    finished = done = False
    started = time.monotonic()
    payload = {"model": model, "messages": chat, "stream": True, "max_tokens": OUTPUT, "temperature": 0,
               "stream_options": {"include_usage": True}, "chat_template_kwargs": {"enable_thinking": False}}
    async with client.stream("POST", gateway + "/v1/chat/completions", headers=auth("gateway"), json=payload) as resp:
        resp.raise_for_status()
        backend = resp.headers.get("x-backend-id")
        layer = resp.headers.get("x-cache-layer")
        cache_status = resp.headers.get("x-cache-status")
        request_id = resp.headers.get("x-request-id")
        async for line in resp.aiter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                done = True
                break
            event = json.loads(data)
            if event.get("error"):
                raise ValueError("长文 SSE 返回错误")
            usage = event.get("usage") or usage
            for choice in event.get("choices", []):
                visible = choice.get("delta", {}).get("content")
                if visible:
                    text.append(visible)
                    if first is None:
                        first = time.monotonic()
                finished |= choice.get("finish_reason") in {"stop", "length"}
    after = (await gateway_cache(client, gateway))["semantic_l3"]
    lookups = counter_delta(before, after, "lookups")
    hits = counter_delta(before, after, "hits")
    cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens")
    observed = usage.get("prompt_tokens")
    origin = bool(backend) and not layer and cache_status in {"MISS", "BYPASS"}
    result = {"request_id": request_id, "backend_id": backend, "cache_status": cache_status,
              "cache_layer": layer, "done": done and finished,
              "ttft_ms": round((first - started) * 1000, 3) if first is not None else None,
              "tokenizer_prompt_tokens": predicted_tokens, "engine_prompt_tokens": observed,
              "prefix_cached_tokens": cached if type(cached) is int and 0 <= cached <= predicted_tokens else None,
              "l3_bypassed": origin and lookups == 0 and hits == 0,
              "l3_lookup_delta": lookups, "l3_hit_delta": hits, "answer": "".join(text).strip()}
    skip = "guard_question_too_long"
    result["l3_question_guard_delta"] = after.get("skips", {}).get(skip, 0) - before.get("skips", {}).get(skip, 0)
    result["prefix_blocks_hit"] = (result["prefix_cached_tokens"] // block_size
                                   if result["prefix_cached_tokens"] is not None else None)
    return result, after


async def fit_semantic_cases(tokenize):
    nonce = uuid4().hex
    query = "What is the active calibration code?"
    paraphrase = "Which code is active for calibration?"
    fact = "\nThe active calibration code is 7. Reply with only the code digit."
    def shared(copies, question, changed=False):
        system = f"Inventory ledger {nonce}.\n" + RECORD * copies + (
            fact.replace("7.", "8.") if changed else fact)
        return [{"role": "system", "content": system}, {"role": "user", "content": question}]
    copies = 1800
    for _ in range(6):
        anchor = shared(copies, query)
        tokens = await tokenize(anchor)
        if MIN_INPUT <= len(tokens) <= MAX_CONTEXT - OUTPUT:
            break
        copies = max(1, round(copies * (31 * 1024) / max(len(tokens), 1)))
    else:
        raise ValueError("cannot fit the shared long prompt to 30K–32K tokens")
    cases = {"anchor": anchor, "paraphrase": shared(copies, paraphrase),
             "changed_prefix": shared(copies, paraphrase, changed=True)}
    assert sum(a != b for a, b in zip(cases["paraphrase"][0]["content"], cases["changed_prefix"][0]["content"])) == 1
    copies = round(copies * (20 / 31))
    for _ in range(6):
        long_question = [{"role": "user", "content": "Inventory ledger.\n" + RECORD * copies +
                          "\nPlease reply with only the digit 9."}]
        question_tokens = len(await tokenize(long_question))
        if 19 * 1024 <= question_tokens <= 21 * 1024:
            break
        copies = max(1, round(copies * (20 * 1024) / max(question_tokens, 1)))
    else:
        raise ValueError("cannot fit the isolated 20K user question")
    cases["long_question"] = long_question
    return cases


async def run_semantic(client, tokenize, gateway, model, args, receipt):
    cases = await fit_semantic_cases(tokenize)
    before = (await gateway_cache(client, gateway))["semantic_l3"]
    for label, chat in cases.items():
        count = len(await tokenize(chat))
        if label != "long_question" and not MIN_INPUT <= count <= MAX_CONTEXT - OUTPUT:
            raise ValueError("shared-prefix case does not fit the engine context")
        receipt[label], after = await measure(client, gateway, model, chat, count, args.block_size, before)
        if label == "anchor":
            await await_store(client, gateway, ("semantic_l3", "stores"), before["stores"])
            after = (await gateway_cache(client, gateway))["semantic_l3"]
        before = after
    a, p, c, u = (receipt[k] for k in cases)
    receipt["context_passed"] = all(row["done"] and row["ttft_ms"] is not None and
                                    row["engine_prompt_tokens"] == row["tokenizer_prompt_tokens"] for row in (a, c, u))
    receipt["l3_hit_passed"] = (p["cache_status"], p["cache_layer"], p["l3_hit_delta"], p["answer"]) == ("HIT", "L3", 1, "7") and p["done"]
    receipt["fence_passed"] = bool(c["backend_id"]) and not c["cache_layer"] and c["answer"] == "8" and c["l3_hit_delta"] == 0
    receipt["question_guard_passed"] = u["l3_bypassed"] and u["l3_question_guard_delta"] == 1
    receipt["passed"] = (receipt["context_passed"] and a["answer"] == "7" and receipt["l3_hit_passed"] and
                         receipt["fence_passed"] and receipt["question_guard_passed"])


async def run(args, receipt):
    if getattr(args, "local_rtx4060", False):
        site = json.loads(args.site.read_text(encoding="utf-8"))
        direct = [endpoint(url) for url in site["direct_urls"]]
        gateway = endpoint(site["gateway_url"])
        if site["max_model_len"] != MAX_CONTEXT or not direct or gateway in direct or any(
            not url.startswith("http://127.0.0.1:") for url in [gateway, *direct]
        ):
            raise ValueError("a 32K loopback engine and an independent loopback gateway are required")
        receipt["platform"] = "local RTX 4060"
    else:
        site, direct, gateway = site_config(args.site)
        receipt["platform"] = site["platform"]
    model = site["model"]
    async with asyncio.timeout(120), httpx.AsyncClient(timeout=httpx.Timeout(60, connect=5), trust_env=False) as client:
        tokenize = token_reader(client, direct[0], model, args.tokenizer_dir)
        receipt.update(model=model, engine_block_size_tokens=args.block_size,
                       tokenizer_source="local_chat_template" if args.tokenizer_dir else "engine_tokenize",
                       prefix_evidence="SSE usage.prompt_tokens_details.cached_tokens",
                       l3_evidence="gateway semantic_l3 counter deltas in an isolated probe window")
        if getattr(args, "semantic", False):
            await run_semantic(client, tokenize, gateway, model, args, receipt)
            return
        chats, lengths, shared = await fit_pair(tokenize, uuid4().hex)
        receipt["shared_prefix_tokens"] = shared
        before = (await gateway_cache(client, gateway))["semantic_l3"]
        for label, chat, length in zip(("cold", "hot"), chats, lengths):
            receipt[label], before = await measure(client, gateway, model, chat, length, args.block_size, before)
    cold, hot = receipt["cold"], receipt["hot"]
    receipt["context_passed"] = all(row["done"] and row["ttft_ms"] is not None and
                                    row["engine_prompt_tokens"] == row["tokenizer_prompt_tokens"] for row in (cold, hot))
    receipt["prefix_passed"] = (cold["prefix_blocks_hit"] is not None and hot["prefix_blocks_hit"] is not None and
                                   hot["prefix_blocks_hit"] > cold["prefix_blocks_hit"])
    receipt["passed"] = receipt["context_passed"] and receipt["prefix_passed"] and all(
        row["l3_hit_delta"] == 0 and not row["cache_layer"] for row in (cold, hot))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--block-size", type=int, required=True, help="现场推理引擎每个 KV 块的 token 数")
    parser.add_argument("--tokenizer-dir", type=Path, help="/tokenize 不可见时，使用匹配现场模板的本地分词器")
    parser.add_argument("--semantic", action="store_true", help="验证长前缀 L3 命中、围栏和超长问句旁路")
    parser.add_argument("--local-rtx4060", action="store_true", help="使用独立本机复验，记录 RTX 4060 口径")
    args = parser.parse_args()
    if args.block_size <= 0:
        parser.error("--block-size 必须是正数")
    receipt = {"passed": False}
    started = time.monotonic()
    try:
        asyncio.run(run(args, receipt))
    except (OSError, ValueError, TypeError, KeyError, ImportError, TimeoutError, httpx.HTTPError) as exc:
        receipt["error"] = str(exc) or type(exc).__name__
    receipt["wall_seconds"] = round(time.monotonic() - started, 3)
    write_json(args.out, receipt)
    print(json.dumps(receipt, ensure_ascii=False, indent=2))
    return int(not receipt["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
