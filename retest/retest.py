#!/usr/bin/env python3
"""Replay the frozen Qwen 2A input on the assigned PPU deployment."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import sys
import time
from urllib.parse import urlsplit
from uuid import uuid4

import httpx

from l3_probe import (REDIS_STACK_MIN_BYTES, audit_reranker, benchmark_reranker,
                      percentile, redis_stack_config, rerank_probe, write_receipt)

HERE = Path(__file__).resolve().parent
TRACE = HERE / "qwen-2a-trace.jsonl.gz"
VERBATIM_TRACE = HERE / "qwen-2a-verbatim-trace.jsonl.gz"
DURATION, DRAIN = 600, 120
METRIC_LINE = re.compile(r'^([\w:]+)(?:\{((?:[^{}"]|"(?:[^"\\]|\\.)*")*)\})?\s+(\S+)')
MODEL_LABEL = re.compile(r'(?:^|,)\s*model_name\s*=\s*("(?:[^"\\]|\\.)*")')

VLLM_METRICS = {
    "running": ("num_requests_running",),
    "waiting": ("num_requests_waiting",),
    "kv_usage": ("kv_cache_usage_perc", "gpu_cache_usage_perc", "gpu_cache_usage_perc_avg"),
    "prefix_queries": ("prefix_cache_queries_total", "prefix_cache_queries", "gpu_prefix_cache_queries"),
    "prefix_hits": ("prefix_cache_hits_total", "prefix_cache_hits", "gpu_prefix_cache_hits"),
    "queue_seconds": ("request_queue_time_seconds_sum",),
    "queue_samples": ("request_queue_time_seconds_count",),
}


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def sha_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def payload_sha(payload):
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def workload(trace=None, repeat_mode=None):
    registry = read_json(HERE / "trace-manifest.json")
    entries = {"semantic": {k: v for k, v in registry.items() if k != "verbatim"},
               "verbatim": registry["verbatim"]}
    if trace is None:
        trace = VERBATIM_TRACE if repeat_mode == "verbatim" else TRACE
    digest = sha_file(trace)
    if repeat_mode is None:
        repeat_mode = next((mode for mode, entry in entries.items() if entry["trace_sha256"] == digest), None)
    manifest = entries.get(repeat_mode)
    if manifest is None or digest != manifest["trace_sha256"]:
        raise ValueError("轨迹 SHA256 与登记的重复模式不一致")
    with gzip.open(trace, "rt", encoding="utf-8") as f:
        records = [json.loads(line) for line in f]
    warm = [r for r in records if r["warmup"]]
    timed = [r for r in records if not r["warmup"]]
    counts = Counter(r["kind"] for r in timed)
    schedule = [r["scheduled_ms"] for r in timed]
    if counts != manifest["counts"] or len(warm) != manifest["warmup"] or not counts[repeat_mode]:
        raise ValueError("请求分母与归档不一致")
    if not (schedule and schedule == sorted(schedule) and 0 <= schedule[0] <= schedule[-1] < DURATION * 1000):
        raise ValueError("派发计划超出 600 秒窗口")
    if len({r["id"] for r in records}) != len(records):
        raise ValueError("轨迹请求 ID 重复")
    if any(payload_sha(r["payload"]) != r["payload_sha256"] for r in records):
        raise ValueError("有请求体未通过归档指纹对账")
    if repeat_mode == "verbatim":
        fresh = {}
        seen_payloads = {r["payload_sha256"] for r in warm}
        for row in timed:
            value = row["payload_sha256"]
            if row["kind"] == "new" and value not in seen_payloads:
                fresh[row["id"]] = row
                seen_payloads.add(value)
                continue
            origin = fresh.pop(row.get("repeat_of"), None)
            if (row["kind"] != "verbatim" or origin is None or value != origin["payload_sha256"] or
                    row["scheduled_ms"] <= origin["scheduled_ms"] or row["expected"] != origin["expected"] or
                    row["validation_kind"] != origin["validation_kind"]):
                raise ValueError("逐字重复必须对应一条已派发且完全相同的新请求")
        if fresh:
            raise ValueError("逐字重复轨迹的新请求缺少配对")
    return {**manifest, "repeat_mode": repeat_mode}, warm, timed


def endpoint(url):
    p = urlsplit(url)
    if p.scheme not in {"http", "https"} or not p.hostname or p.username or p.password or p.query or p.fragment:
        raise ValueError("端点应为受控 HTTP(S) 地址，凭据通过环境变量注入")
    return url.rstrip("/").removesuffix("/v1")


def site_config(path, *, allow_custom_topology=False):
    data = read_json(path)
    nodes, context = data["nodes"], data["max_model_len"]
    if data["platform"] != "Alibaba PPU" or not data["device"].strip() or type(nodes) is not int or nodes < 1:
        raise ValueError("填写现场阿里 PPU 设备和正整数节点数")
    if not data["model"].strip() or not data["direct_urls"] or type(context) is not int or context < 1:
        raise ValueError("填写经评委确认的模型 ID、直连地址和正整数上下文长度")
    if not allow_custom_topology and (nodes != 1 or context != 32768):
        raise ValueError("默认要求单节点与 32768 上下文。自定义现场拓扑须显式使用 --allow-custom-topology")
    direct = [endpoint(url) for url in data["direct_urls"]]
    gateway = endpoint(data["gateway_url"])
    if len(set(direct)) != len(direct) or gateway in direct:
        raise ValueError("需要独立的网关入口和互不重复的直连副本")
    return data, direct, gateway


def auth(name):
    secret = os.environ.get("ROUTECACHE_" + name.upper() + "_KEY", "")
    return {"Authorization": "Bearer " + secret} if secret else {}


def parse_backend_metrics(body, model):
    samples = {}
    labels_seen = set()
    for line in body.splitlines():
        match = METRIC_LINE.match(line.strip())
        if not match or not match[1].startswith("vllm:"):
            continue
        label = MODEL_LABEL.search(match[2] or "")
        if label:
            model_label = json.loads(label[1])
            labels_seen.add(model_label)
            if model_label != model:
                continue
        try:
            value = float(match[3])
        except ValueError:
            continue
        if math.isfinite(value) and value >= 0:
            samples.setdefault(match[1][5:], []).append(value)

    result = {}
    for name, aliases in VLLM_METRICS.items():
        for alias in aliases:
            if values := samples.get(alias):
                if name not in ("kv_usage", "queue_seconds") and any(not value.is_integer() for value in values):
                    continue
                result[name] = max(values) if name == "kv_usage" else sum(values)
                break
    return result, sorted(labels_seen)


async def backend_metrics(client, site, direct):
    async def read(replica, url):
        response = await client.get(url + "/metrics", headers=auth("direct"))
        response.raise_for_status()
        metrics, labels = parse_backend_metrics(response.text, site.get("metrics_model_name") or site["model"])
        missing = {"running", "kv_usage", "prefix_queries"} - metrics.keys()
        if missing:
            raise ValueError(f"direct 副本 {replica} /metrics 缺有效指标 {sorted(missing)}。"
                             f"实际 model_name 为 {labels}，核对指标标签和 --enable-prefix-caching")
        return {"replica": replica, **metrics}

    return await asyncio.gather(*(read(replica, url) for replica, url in enumerate(direct)))


async def debug_json(client, gateway, path):
    business, admin = auth("gateway"), auth("admin")
    response = await client.get(gateway + path, headers=business or admin)
    if response.status_code in (401, 403) and business and admin and business != admin:
        response = await client.get(gateway + path, headers=admin)
    response.raise_for_status()
    return response.json()


async def gateway_instances(client, gateway, model):
    doc = await debug_json(client, gateway, "/debug/instances")
    if doc.get("enabled") is not True:
        raise ValueError("网关未启用动态实例观测")
    instances = [row for row in doc["instances"] if row["model"] == model]
    by_id = {row["id"]: row for row in instances}
    if len(by_id) != len(instances):
        raise ValueError("网关实例 ID 重复")
    return by_id


def validate_instances(instances, replicas, allow_missing_backend_metrics=False):
    if len(instances) != replicas:
        raise ValueError(f"网关登记副本数 {len(instances)} 与直连副本数 {replicas} 不一致")
    for name, instance in instances.items():
        if instance["healthy"] is not True or instance["breaker"] != "closed":
            raise ValueError(f"网关副本 {name} 不健康，breaker={instance['breaker']}")
        if allow_missing_backend_metrics:
            continue
        signals = instance["signals"]
        if not (signals.get("metrics_scrape_success") is True and signals.get("backend_running_valid") is True and
                (signals.get("gpu_valid") is True or signals.get("backend_kv_cache_usage_valid") is True)):
            raise ValueError(f"网关副本 {name} 的后端运行数或 GPU/KV 指标为空或陈旧")


async def preflight(client, site, direct, gateway, allow_missing_backend_metrics=False):
    receipts = []
    context = site.get("max_model_len", 32768)
    for arm, urls in [("direct", direct), ("gateway", [gateway])]:
        for replica, url in enumerate(urls):
            result = await client.get(url + "/v1/models", headers=auth(arm))
            result.raise_for_status()
            models = result.json()["data"]
            model = next((m for m in models if m["id"] == site["model"]), None)
            if model is None:
                raise ValueError(f"{arm} 副本 {replica} 未服务模型 {site['model']!r}，实际 ID 为 {[m['id'] for m in models]}")
            limits = [model[k] for k in ("max_model_len", "max_context") if model.get(k) is not None]
            if arm == "direct" and not limits:
                raise ValueError(f"现场引擎模型列表需公开 max_model_len，核对 {context} 后再发压")
            if any(type(limit) is not int or limit != context for limit in limits):
                raise ValueError(f"{arm} 副本 {replica} 的上下文为 {limits}，要求 {context}")
            receipts.append({"arm": arm, "replica": replica, "model": model["id"],
                             "max_model_len": limits[0] if limits else None})
    ready = await client.get(gateway + "/readyz", headers=auth("gateway"))
    ready.raise_for_status()
    if ready.json()["endpoints_by_model"].get(site["model"]) != len(direct):
        raise ValueError("/readyz 的模型端点数与直连副本数不一致")
    instances = await gateway_instances(client, gateway, site["model"])
    validate_instances(instances, len(direct), allow_missing_backend_metrics)
    return {"engine_model_receipts": receipts,
            "backend_metrics": [] if allow_missing_backend_metrics else await backend_metrics(client, site, direct),
            "backend_metrics_skipped": allow_missing_backend_metrics,
            "gateway_instance_ids": sorted(instances)}


def compatible(kind, answer, expected):
    if kind == "hot":
        return len(answer) >= 10 and any(c.isalnum() for c in answer) and "秒" in answer
    if kind == "structured":
        try:
            return json.loads(answer) == json.loads(expected)
        except ValueError:
            return False
    return answer == expected


async def request(client, lock, arm, url, idx, model, row, due):
    r = {"id":row["id"],"kind":row["kind"],"warmup":row["warmup"],
         "archive_payload_sha256":row["payload_sha256"],"replica":idx}
    async with lock:
        started = time.monotonic()
        payload = dict(row["payload"], model=model)
        r.update(dispatch_lag_ms=round((started - due) * 1000,3),http_status=0,done=False,
                 correct=False,ttft_ms=None,tpot_ms=None,wire_payload_sha256=payload_sha(payload))
        first = last = None
        chunks, finishes = [], []
        usage = {}
        reasoning = False
        try:
            async with asyncio.timeout(45):
                async with client.stream("POST",url+"/v1/chat/completions",headers=auth(arm),json=payload) as response:
                    r.update(http_status=response.status_code,cache_status=response.headers.get("x-cache-status",""),
                             cache_layer=response.headers.get("x-cache-layer",""),
                             backend_observed=bool(response.headers.get("x-backend-id")))
                    if response.status_code != 200:
                        return r
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        raw = line[5:].lstrip(" ")
                        if raw == "[DONE]":
                            r["done"] = True
                            break
                        data = json.loads(raw)
                        if data.get("error") not in (None, "", []):
                            raise ValueError("upstream returned an SSE error")
                        usage = data.get("usage") or usage
                        for c in data.get("choices", []):
                            delta = c.get("delta", {})
                            reasoning |= any(delta.get(field) not in (None, "", []) for field in
                                             ("reasoning_content", "reasoning", "tool_calls", "function_call", "refusal", "audio"))
                            if delta.get("content"):
                                last = time.monotonic()
                                if first is None:
                                    first = last
                                chunks.append(delta["content"])
                            if c.get("finish_reason") is not None:
                                finishes.append(c["finish_reason"])
        except (TimeoutError, httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError) as exc:
            r["error"] = type(exc).__name__
        answer = "".join(chunks).strip()
        r["finish_reason"] = finishes
        r["completion_tokens"] = usage.get("completion_tokens")
        r["prompt_tokens"] = usage.get("prompt_tokens")
        r["reasoning_or_tools"] = reasoning
        r["answer_sha256"] = hashlib.sha256(answer.encode()).hexdigest()
        terminal = r["done"] and first is not None and len(finishes)==1 and finishes[0] in ("stop","length")
        r["correct"] = bool(terminal and compatible(row.get("validation_kind", row["kind"]), answer, row["expected"]))
        r["pure_origin"] = arm == "direct" or bool(r.get("backend_observed") and not r.get("cache_layer")
                                                  and r.get("cache_status") in ("MISS","BYPASS","DISABLED"))
        if first is not None:
            r["ttft_ms"] = round((first-started)*1000,6)
        n = r["completion_tokens"]
        if terminal and not reasoning and type(n) is int and n > 1 and first is not None and last is not None and last >= first:
            r["tpot_ms"] = round((last-first)*1000/(n-1),6)
    return r


def stream_valid(row):
    tokens = row.get("completion_tokens")
    return (row["http_status"] == 200 and row["done"] and row["correct"] and not row.get("error") and
            not row["reasoning_or_tools"] and type(tokens) is int and tokens > 0)


def isolated_row(row, marker, omit_temperature=False):
    payload = dict(row["payload"])
    messages = list(payload["messages"])
    messages[0] = dict(messages[0], content=f"【现场独立复验 {marker}】\n" + messages[0]["content"])
    payload["messages"] = messages
    if omit_temperature:
        payload.pop("temperature", None)
    return dict(row, payload=payload)


async def gateway_cache(client, gateway):
    stats = await debug_json(client, gateway, "/debug/cache")
    l3 = stats.get("semantic_l3", {})
    if stats.get("enabled") is not True or l3.get("enabled") is not True or l3.get("shadow") is not False:
        raise ValueError("网关需要启用精确缓存和 enforce 模式的 L3")
    return stats


async def await_store(client, gateway, counter_path, previous):
    deadline = time.monotonic() + 10
    while True:
        stats = await gateway_cache(client, gateway)
        for part in counter_path:
            stats = stats[part]
        if stats > previous:
            return
        if time.monotonic() >= deadline:
            raise ValueError(f"探针写入未发布 {'/'.join(counter_path)}")
        await asyncio.sleep(.05)


async def functional_probes(client, gateway, model, warm, rows):
    by_id = {row["id"]: row for row in [*warm, *rows]}
    anchor, rewrite, hard = (by_id[key] for key in ("warm-1", "n015-000001", "n015-000023"))
    marker = uuid4().hex
    gate = asyncio.Semaphore(1)

    async def send(name, row, expected_status, layers=None):
        result = await request(client, gate, "gateway", gateway, 0, model, row, time.monotonic())
        status, layer = result.get("cache_status"), (result.get("cache_layer") or "").upper()
        if not stream_valid(result) or status != expected_status or layers and layer not in layers:
            raise ValueError(f"探针 {name} 未通过，HTTP={result['http_status']} DONE={result['done']} "
                             f"correct={result['correct']} usage={result.get('completion_tokens')} "
                             f"reasoning={result.get('reasoning_or_tools')} cache={status}/{layer}")
        return {"name": name, "http_status": result["http_status"], "done": result["done"],
                "completion_tokens": result["completion_tokens"], "cache_status": status, "cache_layer": layer}

    exact = isolated_row(anchor, "exact-" + marker, omit_temperature=True)
    before = await gateway_cache(client, gateway)
    normal = await send("stream_without_temperature", exact, "MISS")
    await await_store(client, gateway, ("stores",), before["stores"])
    cached = await send("exact_replay", exact, "HIT", {"L1", "L2"})

    # L3 has its own temperature guard. Seed it with the trace's explicit 0.
    semantic_marker = "semantic-" + marker
    before = (await gateway_cache(client, gateway))["semantic_l3"]
    await send("semantic_seed", isolated_row(anchor, semantic_marker), "MISS")
    await await_store(client, gateway, ("semantic_l3", "stores"), before["stores"])
    before = (await gateway_cache(client, gateway))["semantic_l3"]
    reused = await send("semantic_rewrite", isolated_row(rewrite, semantic_marker), "HIT", {"L3"})
    after = (await gateway_cache(client, gateway))["semantic_l3"]
    if counter_delta(before, after, "hits") < 1 or counter_delta(before, after, "timeouts"):
        raise ValueError("语义改写未产生健康的 L3 命中")
    negative = await send("hard_negative", isolated_row(hard, semantic_marker), "MISS")
    return [normal, cached, reused, negative]


def check_hardware(site, site_path, options):
    source = Path(os.getenv("L3_GPU_PROCESS_FILE") or HERE.parent / "gpu-process.json")
    pid_value = options.reranker_pid or os.getenv("L3_RERANK_PID")
    pid = int(pid_value) if pid_value else None
    prior = read_json(source) if pid is None and source.is_file() else {}
    reranker_url = endpoint(site["reranker_url"]) if site.get("reranker_url") else None
    if reranker_url and not urlsplit(reranker_url).path:
        reranker_url += "/rerank"
    observed_url = reranker_url or prior.get("reranker_url")
    expected_start = None
    if pid is None and prior.get("reranker_url") == observed_url:
        pid, expected_start = prior.get("reranker_pid"), prior.get("process_start_ticks")
    receipt_path = options.gpu_process_out or site_path.with_name("gpu-process.json")
    receipt = audit_reranker(pid, observed_url, os.getenv("L3_GPU_DEVICE") or None, expected_start,
                             options.allow_cpu_fallback)
    write_receipt(receipt_path, receipt)
    if not receipt["gpu_verified"] and not options.allow_cpu_fallback:
        raise ValueError(f"{receipt['error']}。请在同一主机指定 --reranker-pid 或使用启动回执 {source}。"
                         f"本次证据 {receipt_path}")
    if reranker_url:
        equivalence = site.get("reranker_equivalence", True)
        if type(equivalence) is not bool:
            raise ValueError("reranker_equivalence must be a JSON boolean")
        default_model = "Qwen/Qwen2.5-1.5B-Instruct" if equivalence else "BAAI/bge-reranker-base"
        model = site.get("reranker_model") or os.getenv("L3_RERANKER_MODEL_NAME") or default_model
        key = os.getenv("ROUTECACHE_RERANKER_KEY")
        rerank_probe(reranker_url, model, key, -1, equivalence=equivalence)
        bench = benchmark_reranker(reranker_url, model, 8, key, equivalence=equivalence)
        receipt["microbenchmark"] = bench
        write_receipt(receipt_path, receipt)
        if bench["errors"] or bench["p99_ms"] is None or bench["p99_ms"] > 80:
            raise ValueError(f"Reranker check 未通过 8 并发 / P99 ≤ 80 ms 门禁 {bench}")
    return {"gpu_process": str(receipt_path), "gpu_verified": receipt["gpu_verified"],
            "allow_cpu_fallback": options.allow_cpu_fallback, "reranker": receipt.get("microbenchmark")}


async def warmup(client, arm, model, targets, rows, log=None):
    gate = asyncio.Semaphore(1)
    for index, row in enumerate(rows):
        index %= len(targets)
        result = await request(client, gate, arm, targets[index], index, model, row, time.monotonic())
        if log is not None:
            log.write(json.dumps(result, ensure_ascii=False) + "\n")
        if not stream_valid(result):
            raise ValueError(f"预热未通过 {row['id']}，请核对模型模板、流式 usage 与输出")


async def replay(client, arm, model, targets, rows, seconds, log=None):
    gate = asyncio.Semaphore(128)
    begin = time.monotonic() + .15

    async def emit(index, row):
        due = begin + row["scheduled_ms"] / 1000
        await asyncio.sleep(max(0, due - time.monotonic()))
        index %= len(targets)
        result = await request(client, gate, arm, targets[index], index, model, row, due)
        if log is not None:
            log.write(json.dumps(result, ensure_ascii=False) + "\n")
            log.flush()
        return result

    async with asyncio.timeout_at(begin + seconds + DRAIN):
        results = await asyncio.gather(*(emit(index, row) for index, row in enumerate(rows)))
        await asyncio.sleep(max(0, begin + seconds - time.monotonic()))
        return results


def counter_delta(before, after, key):
    old, new = before[key], after[key]
    if type(old) is not int or type(new) is not int or not 0 <= old <= new:
        raise ValueError(f"计数器 {key} 无效或发生复位，不能核对测量窗口")
    return new - old


def cache_hit(row):
    return row.get("cache_status") in {"HIT", "MERGED", "COALESCED"} or bool(row.get("cache_layer"))


def unexpected_cache_hits(rows):
    return sum(cache_hit(row) for row in rows if row["kind"] == "new" or row["kind"].startswith("hard_"))


def bypass_observation(before, after):
    lookups = counter_delta(before, after, "lookups")
    count = counter_delta(before, after, "bypassed")
    old, new = before.get("bypass_reasons", {}), after.get("bypass_reasons", {})
    reasons = {}
    for reason in sorted(old.keys() | new.keys()):
        changed = counter_delta({reason: old.get(reason, 0)}, {reason: new.get(reason, 0)}, reason)
        if changed:
            reasons[reason] = changed
    rate = count / max(lookups, 1)
    return {"lookups": lookups, "bypassed": count, "rate": rate, "reason_counts": reasons, "warning": rate > .05}


def warn_bypass(stats):
    if stats["warning"]:
        print(f"WARNING BYPASS 占比 {stats['rate']:.1%}，超过 5%。"
              f"原因计数 {json.dumps(stats['reason_counts'], ensure_ascii=False)}", file=sys.stderr)


def check_redis(site):
    address = site.get("redis_addr") or os.getenv("ROUTECACHE_PPU_REDIS_ADDR") or "127.0.0.1:6379"
    settings = redis_stack_config(address)
    if not settings["reachable"]:
        return settings
    size, policy = settings["maxmemory_bytes"], settings["maxmemory_policy"]
    if 0 < size < 1 << 30:
        raise ValueError(f"Redis Stack maxmemory={size} bytes，小于 1 GiB。PPU 配置要求至少 8 GiB")
    if size < REDIS_STACK_MIN_BYTES or policy.startswith("allkeys-"):
        print(f"WARNING Redis Stack maxmemory={size} bytes，policy={policy}。"
              "PPU 场景需要至少 8 GiB 并保护 HNSW 索引", file=sys.stderr)
    return settings


async def snapshot(client, gateway, model):
    cache, instances = await asyncio.gather(gateway_cache(client, gateway), gateway_instances(client, gateway, model))
    return {"l3": cache["semantic_l3"], "instances": instances, "cache": cache}


def gate_metrics(rows, before, after):
    old, new = before["l3"], after["l3"]
    old_instances, new_instances = before["instances"], after["instances"]
    if old_instances.keys() != new_instances.keys():
        raise ValueError("测量窗口内网关副本列表改变")
    if not rows:
        raise ValueError("测量窗口没有冻结轨迹请求")
    return {
        "http_non_200": sum(row["http_status"] != 200 for row in rows),
        "validation_failures": sum(not stream_valid(row) for row in rows),
        "new_cache_hits": unexpected_cache_hits(rows),
        "l3_lookups": counter_delta(old, new, "lookups"),
        "l3_hits": counter_delta(old, new, "hits"),
        "l3_timeouts": counter_delta(old, new, "timeouts"),
        "rerank_rpc_timeouts": counter_delta(old, new, "rerank_rpc_timeouts"),
        "skips": {name: counter_delta(old["skips"], new["skips"], name)
                  for name in ("rerank_pre_rpc_budget", "rerank_breaker_open", "busy")},
        "stage": new["stage"],
        "stage_before": old["stage"],
        "l3_query_p95_ms": new["query_p95_ms"],
        "healthy_ejections": sum(counter_delta(old_instances[key], instance, "healthy_ejections_total")
                                 for key, instance in new_instances.items()),
        "unhealthy_instances": [key for key, instance in new_instances.items()
                                if not instance["healthy"] or instance["breaker"] != "closed"],
        "dispatch_lag_p99_ms": percentile([row["dispatch_lag_ms"] for row in rows], .99),
    }


def redline_violations(metrics, max_rerank_p95_ms):
    for key in ("rerank_p95_ms", "embed_p95_ms"):
        value = metrics["stage"][key]
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"stage.{key} 无有效观测")
    denominator = max(metrics["l3_lookups"], 1)
    metrics["l3_timeout_rate"] = metrics["l3_timeouts"] / denominator
    metrics["rerank_pre_rpc_budget_rate"] = metrics["skips"]["rerank_pre_rpc_budget"] / denominator
    checks = {
        "http_non_200": metrics["http_non_200"] > 0,
        "validation_failures": metrics["validation_failures"] > 0,
        "l3_timeout_rate": metrics["l3_timeout_rate"] > .005,
        "rerank_pre_rpc_budget_rate": metrics["rerank_pre_rpc_budget_rate"] > .005,
        "rerank_rpc_timeouts": metrics["rerank_rpc_timeouts"] > 0,
        "rerank_breaker_open": metrics["skips"]["rerank_breaker_open"] > 0,
        "rerank_p95_ms": metrics["stage"]["rerank_p95_ms"] > max_rerank_p95_ms,
        "embed_p95_ms": metrics["stage"]["embed_p95_ms"] > 50,
        "new_cache_hits": metrics["new_cache_hits"] > 0,
        "healthy_ejections": metrics["healthy_ejections"] > 0 or bool(metrics["unhealthy_instances"]),
        "dispatch_lag_p99_ms": metrics["dispatch_lag_p99_ms"] > 50,
    }
    return [name for name, violated in checks.items() if violated]


def http_client():
    return httpx.AsyncClient(timeout=httpx.Timeout(45, connect=5), trust_env=False,
                             limits=httpx.Limits(max_connections=144, max_keepalive_connections=128))


async def run_check(options):
    trace, warm, rows = workload(options.trace, options.repeat_mode)
    if trace["repeat_mode"] == "verbatim":
        # Exercise L3 correctness with its own known positive and hard-negative pair.
        _, warm, rows = workload(repeat_mode="semantic")
    site, direct, gateway = site_config(options.site, allow_custom_topology=options.allow_custom_topology)
    async with http_client() as client:
        report = await preflight(client, site, direct, gateway, options.allow_missing_backend_metrics)
        report.update(trace_sha256=trace["trace_sha256"], repeat_mode=trace["repeat_mode"],
                      allow_custom_topology=options.allow_custom_topology)
        report["redis_stack"] = await asyncio.to_thread(check_redis, site)
        report["hardware"] = await asyncio.to_thread(check_hardware, site, options.site, options)
        before = await gateway_cache(client, gateway)
        try:
            report["probes"] = await functional_probes(client, gateway, site["model"], warm, rows)
        finally:
            report["cache_bypass"] = bypass_observation(before, await gateway_cache(client, gateway))
            warn_bypass(report["cache_bypass"])
        print(json.dumps(report, ensure_ascii=False, indent=2))


async def run_canary(site_path, seconds, max_rerank_p95_ms, *, trace=None, repeat_mode=None,
                     allow_missing_backend_metrics=False, allow_custom_topology=False):
    manifest, warm, timed = workload(trace, repeat_mode)
    site, direct, gateway = site_config(site_path, allow_custom_topology=allow_custom_topology)
    marker = "canary-" + uuid4().hex
    rows = [isolated_row(row, marker) for row in timed if row["scheduled_ms"] < seconds * 1000]
    if not rows:
        raise ValueError("canary 窗口短于第一条冻结轨迹请求")
    model = site["model"]
    async with http_client() as client:
        await preflight(client, site, direct, gateway, allow_missing_backend_metrics)
        await warmup(client, "gateway", model, [gateway], [isolated_row(row, marker) for row in warm])
        before = await snapshot(client, gateway, model)
        validate_instances(before["instances"], len(direct), allow_missing_backend_metrics)
        results = await replay(client, "gateway", model, [gateway], rows, seconds)
        after = await snapshot(client, gateway, model)
    metrics = gate_metrics(results, before, after)
    metrics["cache_bypass"] = bypass_observation(before["cache"], after["cache"])
    warn_bypass(metrics["cache_bypass"])
    violations = redline_violations(metrics, max_rerank_p95_ms)
    return {"passed": not violations, "issue_seconds": seconds, "planned": len(rows),
            "trace_sha256": manifest["trace_sha256"], "site_sha256": sha_file(site_path),
            "repeat_mode": manifest["repeat_mode"], "backend_metrics_skipped": allow_missing_backend_metrics,
            "allow_custom_topology": allow_custom_topology,
            "max_rerank_p95_ms": max_rerank_p95_ms, "metrics": metrics, "violations": violations}


async def execute(site_path, arm, out, *, trace=None, repeat_mode=None, allow_missing_backend_metrics=False,
                  allow_custom_topology=False):
    manifest, warm, rows = workload(trace, repeat_mode)
    site, direct, gateway = site_config(site_path, allow_custom_topology=allow_custom_topology)
    model = site["model"]
    targets = direct if arm == "direct" else [gateway]
    async with http_client() as client:
        ready = await preflight(client, site, direct, gateway, allow_missing_backend_metrics)
        out.mkdir(parents=True, exist_ok=False)
        write_json(out / "start.json", {"arm": arm, "model": model, "device": site["device"],
                   "site_sha256": sha_file(site_path), "trace_sha256": manifest["trace_sha256"],
                   "engine_model_receipts": ready["engine_model_receipts"], "issue_s": DURATION, "drain_s": DRAIN,
                   "allow_custom_topology": allow_custom_topology,
                   "repeat_mode": manifest["repeat_mode"], "backend_metrics_skipped": allow_missing_backend_metrics})
        with (out / "warmup.jsonl").open("w", encoding="utf-8") as log:
            await warmup(client, arm, model, targets, warm, log)
        backend_before = [] if allow_missing_backend_metrics else await backend_metrics(client, site, direct)
        before = await snapshot(client, gateway, model) if arm == "gateway" else None
        if before is not None:
            validate_instances(before["instances"], len(direct), allow_missing_backend_metrics)
        with (out / "requests.jsonl").open("w", encoding="utf-8") as log:
            results = await replay(client, arm, model, targets, rows, DURATION, log)
        after = await snapshot(client, gateway, model) if before is not None else None
        backend_after = [] if allow_missing_backend_metrics else await backend_metrics(client, site, direct)
        metrics = gate_metrics(results, before, after) if after is not None else None
        write_json(out / "completion.json", {"planned": len(rows), "trace_sha256": manifest["trace_sha256"],
                   "issue_window_s": DURATION, "backend_before": backend_before, "backend_after": backend_after,
                   "gateway_gates": metrics, "repeat_mode": manifest["repeat_mode"],
                   "backend_metrics_skipped": allow_missing_backend_metrics})


def p99(values):
    return percentile(values, .99)


def diagnostic_tier(ttft, tpot, valid):
    if not valid or ttft is None or tpot is None:
        return "INSUFFICIENT_OR_INVALID"
    for limit_ttft, limit_tpot, tier in (
        (30, 20, "REFERENCE_30_20_MET"), (15, 10, "REFERENCE_15_10_MET"), (0, 0, "NON_REGRESSION"),
    ):
        if ttft >= limit_ttft and tpot >= limit_tpot:
            return tier
    return "REGRESSION"


def backend_counter_pair(completion, numerator, denominator):
    before = {row["replica"]: row for row in completion.get("backend_before", [])}
    after = {row["replica"]: row for row in completion.get("backend_after", [])}
    if not before or before.keys() != after.keys():
        return None
    values = []
    for key in (numerator, denominator):
        if any(key not in before[i] or key not in after[i] or after[i][key] < before[i][key] for i in before):
            return None
        values.append(sum(after[i][key] - before[i][key] for i in before))
    return values if values[1] > 0 else None


def compare_diagnostics(d, g, dc, gc, ttft, tpot, tier, redlines, repeat_mode="semantic"):
    repeated = [r for r in g.values() if r["kind"] == repeat_mode]
    repeat_rate = sum(r["correct"] and cache_hit(r) for r in repeated) / len(repeated) if repeated else None
    new_ids = [key for key in d if d[key]["kind"] == "new" and d[key]["correct"] and g[key]["correct"] and
               g[key].get("pure_origin") and d[key]["ttft_ms"] is not None and g[key]["ttft_ms"] is not None]
    direct_p98 = percentile([d[key]["ttft_ms"] for key in new_ids], .98)
    gateway_p98 = percentile([g[key]["ttft_ms"] for key in new_ids], .98)
    extra = percentile([g[key]["ttft_ms"] - d[key]["ttft_ms"] for key in new_ids], .95)
    l3_p95 = (gc.get("gateway_gates") or {}).get("l3_query_p95_ms")
    queue = backend_counter_pair(dc, "queue_seconds", "queue_samples")
    queue_mean = queue[0] * 1000 / queue[1] if queue else None
    prefix = backend_counter_pair(gc, "prefix_hits", "prefix_queries")
    prefix_rate = prefix[0] / prefix[1] if prefix and prefix[0] <= prefix[1] else None
    signals = {"repeat_cache_hit_rate": repeat_rate, "paired_new_origin_count": len(new_ids),
               "direct_new_ttft_p98_ms": direct_p98, "gateway_new_ttft_p98_ms": gateway_p98,
               "paired_new_extra_ttft_p95_ms": extra, "gateway_l3_query_p95_ms": l3_p95,
               "direct_backend_queue_mean_ms": queue_mean, "gateway_backend_prefix_hit_rate": prefix_rate}
    findings = []
    if tier == "REFERENCE_30_20_MET":
        return signals, findings
    if redlines:
        findings.append({"code": "redline_failure", "message": f"网关测量窗口触发红线 {', '.join(redlines)}"})
    if repeat_rate is not None and repeat_rate < .85:
        findings.append({"code": "low_repeat_hit_rate", "message": f"重复组有效缓存命中率 {repeat_rate:.1%}，低于 85%"})
    if extra is not None and extra > 50 and l3_p95 is not None and l3_p95 > 50:
        findings.append({"code": "l3_miss_latency", "message": f"新请求同回源配对额外 TTFT P95 为 {extra:.1f} ms，"
                         f"L3 查询 P95 为 {l3_p95:.1f} ms，需核对 L3 Miss 路径耗时"})
    if queue_mean is not None and queue_mean <= 1 and direct_p98 is not None:
        findings.append({"code": "light_direct_baseline", "message": f"直连平均后端排队仅 {queue_mean:.2f} ms，"
                         f"同回源新请求 TTFT P98 为 {direct_p98:.1f} ms，可消除的平均队列开销有限"})
    if prefix_rate is not None and prefix_rate < .5:
        findings.append({"code": "low_backend_prefix_hit_rate", "message": f"网关臂后端前缀 token 命中率 {prefix_rate:.1%}，"
                         "低于诊断参考线 50%"})
    if ttft is None or tpot is None:
        findings.append({"code": "missing_samples", "message": "TTFT 或同回源配对 TPOT 样本不足"})
    else:
        if ttft < 30:
            findings.append({"code": "ttft_target_gap", "message": f"TTFT P99 距 30% 参考线还有 {30 - ttft:.2f} 个百分点"})
        if tpot < 20:
            findings.append({"code": "tpot_target_gap", "message": f"同回源 TPOT 距 20% 参考线还有 {20 - tpot:.2f} 个百分点"})
    return signals, findings


def compare(direct_dir, gateway_dir, out, max_rerank_p95_ms=280, *, trace=None, repeat_mode=None):
    if trace is None and repeat_mode is None:
        repeat_mode = read_json(direct_dir / "start.json").get("repeat_mode", "semantic")
    manifest, _, schedule = workload(trace, repeat_mode)
    repeat_mode = manifest["repeat_mode"]
    scheduled={r["id"]:r for r in schedule}
    def arm(folder,mode):
        meta=read_json(folder/"start.json")
        completion=read_json(folder/"completion.json")
        if (meta["arm"] != mode or meta["trace_sha256"] != manifest["trace_sha256"] or
                completion["trace_sha256"] != manifest["trace_sha256"] or completion["planned"] != len(schedule) or
                any(doc.get("repeat_mode", "semantic") != repeat_mode for doc in (meta, completion)) or
                meta.get("backend_metrics_skipped", False) != completion.get("backend_metrics_skipped", False)):
            raise ValueError("两臂未使用同一冻结轨迹")
        rows={}
        for l in (folder/"requests.jsonl").read_text(encoding="utf-8").splitlines():
            r=json.loads(l)
            key=r["id"]
            if (key in rows or key not in scheduled or r["archive_payload_sha256"] != scheduled[key]["payload_sha256"] or
                    r["kind"] != scheduled[key]["kind"]):
                raise ValueError(f"{mode} 存在重复、未知或改动过的请求")
            rows[key]=r
        if rows.keys()!=scheduled.keys():
            raise ValueError(f"{mode} 审计分母不完整")
        return meta, completion, rows
    dm, dc, d = arm(direct_dir, "direct")
    gm, gc, g = arm(gateway_dir, "gateway")
    if dm["site_sha256"]!=gm["site_sha256"] or dm["model"]!=gm["model"]:
        raise ValueError("两臂站点配置或模型 ID 不一致")
    metrics_skipped = dm.get("backend_metrics_skipped", False)
    if metrics_skipped != gm.get("backend_metrics_skipped", False):
        raise ValueError("两臂后端指标检查模式不一致")
    if any(d[i]["wire_payload_sha256"]!=g[i]["wire_payload_sha256"] for i in scheduled):
        raise ValueError("两臂实际发出的请求不一致")
    def summary(rows):
        valid=[r for r in rows.values() if r["correct"] and r["ttft_ms"] is not None]
        late=[r["dispatch_lag_ms"] for r in rows.values()]
        tpot=[r["tpot_ms"] for r in valid if r["tpot_ms"] is not None]
        def window(a,b):
            return p99([r["ttft_ms"] for r in valid if a<=scheduled[r["id"]]["scheduled_ms"]/1000<b])
        return {"correct":len(valid),"planned":len(rows),"transport_failed":sum(r["http_status"]!=200 or not r["done"] for r in rows.values()),
                "ttft_p99_ms":p99([r["ttft_ms"] for r in valid]),"ttft_p99_0_120_ms":window(0,120),
                "ttft_p99_120_600_ms":window(120,600),"dispatch_lag_p99_ms":p99(late),
                "all_visible_tpot_mean_ms_per_token":statistics.fmean(tpot) if tpot else None,
                "all_visible_tpot_samples":len(tpot),"cache_layers":Counter(r.get("cache_layer") or "none" for r in valid)}
    sd,sg=summary(d),summary(g)
    pairs=[(d[i]["tpot_ms"],g[i]["tpot_ms"]) for i in d
           if d[i]["correct"] and g[i]["correct"] and g[i].get("pure_origin")
           and d[i]["tpot_ms"] is not None and g[i]["tpot_ms"] is not None]
    mean=lambda index: statistics.fmean(p[index] for p in pairs) if pairs else None
    base,opt=mean(0),mean(1)
    gain = lambda old, new: None if not old or new is None else round((old - new) / old * 100, 9)
    dt,dp=gain(sd["ttft_p99_ms"],sg["ttft_p99_ms"]),gain(base,opt)
    new_hits = unexpected_cache_hits(g.values())
    invalid_streams = sum("reasoning_or_tools" in row and not stream_valid(row) for rows in (d, g) for row in rows.values())
    right = (sd["correct"] == sg["correct"] == len(schedule) and not sd["transport_failed"] and
             not sg["transport_failed"] and not new_hits and not invalid_streams)
    gates = gc.get("gateway_gates")
    redlines = redline_violations(gates, max_rerank_p95_ms) if gates is not None else None
    tier = diagnostic_tier(dt, dp, right and not redlines)
    signals, findings = compare_diagnostics(d, g, dc, gc, dt, dp, tier, redlines, repeat_mode)
    if not right:
        findings.insert(0, {"code": "correctness_failure",
                            "message": f"正确性门禁未通过，新请求或硬负例命中 {new_hits}，无效 SSE {invalid_streams}，详见两臂分母"})
    scope = "仅作本地工程诊断，正式成绩以现场评委签认回执为准"
    report = {
        "trace_sha256": manifest["trace_sha256"], "repeat_mode": repeat_mode,
        "backend_metrics_skipped": metrics_skipped,
        "direct": sd, "gateway": sg, "correctness_gate": right, "new_cache_hits": new_hits,
        "gateway_gates": gates, "operational_redlines": redlines,
        "paired_origin": {"n": len(pairs), "direct_visible_tpot_ms": base, "gateway_visible_tpot_ms": opt,
                          "improvement_pct": dp},
        "all_visible_tpot": {
            "direct_samples": sd["all_visible_tpot_samples"], "gateway_samples": sg["all_visible_tpot_samples"],
            "direct_ms_per_token": sd["all_visible_tpot_mean_ms_per_token"],
            "gateway_ms_per_token": sg["all_visible_tpot_mean_ms_per_token"],
            "improvement_pct": gain(sd["all_visible_tpot_mean_ms_per_token"], sg["all_visible_tpot_mean_ms_per_token"]),
        },
        "ttft_p99_improvement_pct": dt, "tpot_improvement_pct": dp, "internal_diagnostic_tier": tier,
        "internal_diagnostic_scope": scope, "reference_30_20_met": tier == "REFERENCE_30_20_MET",
        "diagnostic_signals": signals, "diagnostics": findings,
        "qualification": "Same frozen workload and client-visible TTFT. TPOT uses paired pure-origin streams.",
    }
    write_json(out, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    def fmt_pct(value):
        return f"{value:.2f}%" if value is not None else "缺样本"

    print(f"本地诊断 {tier} | TTFT P99 {fmt_pct(dt)}（参考 30%） | "
          f"TPOT 同回源 {fmt_pct(dp)}（目标 20%） | "
          f"TPOT 全量 {fmt_pct(report['all_visible_tpot']['improvement_pct'])}\n{scope}", file=sys.stderr)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="cmd",required=True)
    plan = sub.add_parser("plan")
    run_parsers = []
    for name in ("check","direct","gateway"):
        s=sub.add_parser(name)
        run_parsers.append(s)
        s.add_argument("--site",type=Path,required=True)
        if name == "check":
            s.add_argument("--allow-cpu-fallback", action="store_true")
            s.add_argument("--reranker-pid", type=int)
            s.add_argument("--gpu-process-out", type=Path)
        else:
            s.add_argument("--out",type=Path,required=True)
    canary = sub.add_parser("canary")
    canary.add_argument("--site", type=Path, required=True)
    canary.add_argument("--out", type=Path, required=True)
    canary.add_argument("--seconds", type=float, default=60)
    c=sub.add_parser("compare")
    for k in ("direct","gateway","out"):
        c.add_argument("--"+k,type=Path,required=True)
    for parser in (canary, c):
        parser.add_argument("--max-rerank-p95-ms", type=float, default=os.getenv("CANARY_RERANK_P95_MS", "280"))
    run_parsers.append(canary)
    for parser in (plan, c, *run_parsers):
        parser.add_argument("--trace", type=Path, help="登记过 SHA-256 的轨迹文件")
        parser.add_argument("--repeat-mode", choices=("semantic", "verbatim"))
    for parser in run_parsers:
        parser.add_argument("--allow-custom-topology", action="store_true",
                            help="接受现场声明的节点数与上下文长度，仍按声明核对引擎和网关")
        parser.add_argument("--allow-missing-backend-metrics", action="store_true",
                            help="站点代理隐藏后端指标时跳过后端指标硬门禁")
    a=p.parse_args()
    if a.cmd in ("canary", "compare") and not (math.isfinite(a.max_rerank_p95_ms) and a.max_rerank_p95_ms > 0):
        p.error("--max-rerank-p95-ms 必须为正数")
    try:
        selection = {"trace": a.trace, "repeat_mode": a.repeat_mode}
        if a.cmd == "plan":
            info, warm, rows = workload(**selection)
            repeated = info["counts"][info["repeat_mode"]]
            print(json.dumps(info | {"warmup": len(warm), "issue_seconds": DURATION, "scheduled": len(rows),
                                     "repeated": repeated, "other": len(rows) - repeated}, ensure_ascii=False, indent=2))
        elif a.cmd == "check":
            asyncio.run(run_check(a))
        elif a.cmd == "canary":
            if not 0 < a.seconds <= DURATION:
                p.error(f"--seconds 必须在 (0, {DURATION}]")
            try:
                report = asyncio.run(run_canary(a.site, a.seconds, a.max_rerank_p95_ms, **selection,
                                                allow_missing_backend_metrics=a.allow_missing_backend_metrics,
                                                allow_custom_topology=a.allow_custom_topology))
            except (OSError, ValueError, TypeError, KeyError, httpx.HTTPError) as exc:
                report = {"passed": False, "issue_seconds": a.seconds, "error": str(exc),
                          "backend_metrics_skipped": a.allow_missing_backend_metrics}
            write_json(a.out, report)
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return int(not report["passed"])
        elif a.cmd == "compare":
            report = compare(a.direct, a.gateway, a.out, a.max_rerank_p95_ms, **selection)
            return int(not report["correctness_gate"] or bool(report["operational_redlines"]))
        else:
            asyncio.run(execute(a.site, a.cmd, a.out, **selection,
                                allow_missing_backend_metrics=a.allow_missing_backend_metrics,
                                allow_custom_topology=a.allow_custom_topology))
    except (OSError, ValueError, TypeError, KeyError, httpx.HTTPError) as exc:
        print(f"{a.cmd} 失败。{exc}", file=sys.stderr)
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
