import argparse
import contextlib
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import socketserver
import sys
import tempfile
import threading
import unittest
from unittest.mock import AsyncMock, patch

import httpx

import l3_probe
import retest


VLLM_METRICS = '''vllm:num_requests_running{model_name="qwen27b"} 0
vllm:kv_cache_usage_perc{model_name="qwen27b"} 0
vllm:prefix_cache_queries_total{model_name="qwen27b"} 0
'''
DIRECT = "http://direct"
GATEWAY = "http://gateway"
MODEL = "qwen27b"


def instance(ejections=0):
    return {"id": "origin-0", "model": MODEL, "healthy": True, "breaker": "closed",
            "healthy_ejections_total": ejections,
            "signals": {"metrics_scrape_success": True, "backend_running_valid": True, "gpu_valid": True}}


def l3_stats():
    return {"enabled": True, "shadow": False, "stores": 0, "lookups": 0, "hits": 0,
            "timeouts": 0, "rerank_rpc_timeouts": 0, "query_p95_ms": 75,
            "skips": {"rerank_pre_rpc_budget": 0, "rerank_breaker_open": 0, "busy": 0},
            "stage": {"rerank_p95_ms": 257, "embed_p95_ms": 30}}


def result(kind, hit=False):
    return {"kind": kind, "http_status": 200, "done": True, "correct": True,
            "completion_tokens": 16, "reasoning_or_tools": False, "dispatch_lag_ms": 12,
            "cache_status": "HIT" if hit else "MISS", "cache_layer": "L3" if hit else "",
            "pure_origin": not hit, "ttft_ms": 70, "tpot_ms": 10}


class PreflightTests(unittest.IsolatedAsyncioTestCase):
    def test_custom_topology_is_explicit_and_checks_the_declared_context(self):
        site = {"platform": "Alibaba PPU", "nodes": 2, "device": "fixture", "model": MODEL, "max_model_len": 24576,
                "direct_urls": [DIRECT], "gateway_url": GATEWAY}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "site.json"
            path.write_text(json.dumps(site), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "--allow-custom-topology"):
                retest.site_config(path)
            self.assertEqual(retest.site_config(path, allow_custom_topology=True), (site, [DIRECT], GATEWAY))
            site["direct_urls"] = [DIRECT, DIRECT]
            path.write_text(json.dumps(site), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "互不重复"):
                retest.site_config(path, allow_custom_topology=True)

    async def test_custom_topology_preflight_with_declared_context(self):
        def reply(request):
            if request.url.path == "/v1/models":
                return httpx.Response(200, json={"data":[{"id":MODEL,"max_model_len":24576}]})
            if request.url.path == "/readyz":
                return httpx.Response(200, json={"endpoints_by_model":{MODEL:1}})
            return httpx.Response(200, json={"enabled": True, "instances": [instance()]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            result = await retest.preflight(client,{"model":MODEL,"max_model_len":24576},[DIRECT],GATEWAY,True)
            self.assertEqual(result["engine_model_receipts"][0]["max_model_len"],24576)
            with self.assertRaisesRegex(ValueError,"要求 28672"):
                await retest.preflight(client,{"model":MODEL,"max_model_len":28672},[DIRECT],GATEWAY,True)

    async def test_one_chunk_visible_replay_has_zero_tpot(self):
        stream = (
            'data: {"choices":[{"delta":{"content":"complete"},"finish_reason":"length"}],'
            '"usage":{"completion_tokens":7}}\n\ndata: [DONE]\n\n'
        )
        row = {"id": "replay", "kind": "new", "warmup": False, "payload": {},
               "payload_sha256": "fixture", "expected": "complete"}
        async with httpx.AsyncClient(transport=httpx.MockTransport(
                lambda req: httpx.Response(200, text=stream, headers={"x-cache-status": "HIT", "x-cache-layer": "L1"})
        )) as client:
            sample = await retest.request(client, retest.asyncio.Semaphore(1), "gateway", GATEWAY, 0, MODEL, row, retest.time.monotonic())
        self.assertTrue(retest.stream_valid(sample))
        self.assertEqual(0.0, sample["tpot_ms"])
        self.assertFalse(sample["pure_origin"])

    async def test_preflight_rejects_bad_context_labels_prefix_and_health(self):
        for mutation in (None, "context", "label", "prefix", "unhealthy", "missing_load"):
            with self.subTest(mutation=mutation):
                def reply(request):
                    if request.url.path == "/v1/models":
                        limit = 8192 if mutation == "context" else 32768
                        return httpx.Response(200, json={"data": [{"id": MODEL, "max_model_len": limit}]})
                    if request.url.path == "/readyz":
                        return httpx.Response(200, json={"endpoints_by_model": {MODEL: 1}})
                    if request.url.path == "/metrics":
                        body = VLLM_METRICS
                        if mutation == "label":
                            body = body.replace(MODEL, "actual-alias")
                        if mutation == "prefix":
                            body = "\n".join(body.splitlines()[:2])
                        return httpx.Response(200, text=body)
                    doc = instance()
                    if mutation == "unhealthy":
                        doc["healthy"] = False
                    if mutation == "missing_load":
                        doc["signals"].pop("backend_running_valid")
                    return httpx.Response(200, json={"enabled": True, "instances": [doc]})

                async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
                    if mutation:
                        error = "actual-alias" if mutation == "label" else ".+"
                        with self.assertRaisesRegex(ValueError, error):
                            await retest.preflight(client, {"model": MODEL}, [DIRECT], GATEWAY)
                    else:
                        report = await retest.preflight(client, {"model": MODEL}, [DIRECT], GATEWAY)
                        self.assertEqual(["origin-0"], report["gateway_instance_ids"])
                        self.assertEqual(0, report["backend_metrics"][0]["prefix_queries"])

    async def test_debug_admin_fallback(self):
        headers = []

        def reply(request):
            headers.append(request.headers.get("Authorization"))
            if headers[-1] != "Bearer example-admin":
                return httpx.Response(403)
            return httpx.Response(200, json={"enabled": True})

        with patch.dict("os.environ", {"ROUTECACHE_GATEWAY_KEY": "example-user", "ROUTECACHE_ADMIN_KEY": "example-admin"}):
            async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
                self.assertTrue((await retest.debug_json(client, GATEWAY, "/debug/instances"))["enabled"])
        self.assertEqual(["Bearer example-user", "Bearer example-admin"], headers)

    async def test_hidden_metrics_opt_in_keeps_health_gate(self):
        paths = []
        doc = dict(instance(), signals={})

        def reply(request):
            paths.append(request.url.path)
            if request.url.path == "/v1/models":
                return httpx.Response(200, json={"data": [{"id": MODEL, "max_model_len": 32768}]})
            if request.url.path == "/readyz":
                return httpx.Response(200, json={"endpoints_by_model": {MODEL: 1}})
            if request.url.path == "/metrics":
                return httpx.Response(404)
            return httpx.Response(200, json={"enabled": True, "instances": [doc]})

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            with self.assertRaises(ValueError):
                await retest.preflight(client, {"model": MODEL}, [DIRECT], GATEWAY)
            receipt = await retest.preflight(client, {"model": MODEL}, [DIRECT], GATEWAY, True)
            self.assertTrue(receipt["backend_metrics_skipped"])
            self.assertEqual([], receipt["backend_metrics"])
            self.assertNotIn("/metrics", paths)
            doc["healthy"] = False
            with self.assertRaises(ValueError):
                await retest.preflight(client, {"model": MODEL}, [DIRECT], GATEWAY, True)

    async def test_functional_probes_keep_scope_and_fail_on_hard_negative_hit(self):
        _, warm, rows = retest.workload()
        selected = {row["payload"]["messages"][-1]["content"]: row for row in [*warm, *rows]
                    if row["id"] in {"warm-1", "n015-000001", "n015-000023"}}
        for false_hit in (False, True):
            with self.subTest(false_hit=false_hit):
                stats = {"enabled": True, "stores": 0, "semantic_l3": l3_stats()}
                payloads = []

                def reply(request):
                    if request.url.path == "/debug/cache":
                        return httpx.Response(200, json=stats)
                    payload = json.loads(request.content)
                    payloads.append(payload)
                    row = selected[payload["messages"][-1]["content"]]
                    status, layer = "MISS", ""
                    if len(payloads) == 2:
                        status, layer = "HIT", "L1"
                    elif row["kind"] == "warm":
                        stats["stores"] += 1
                        if "temperature" in payload:
                            stats["semantic_l3"]["stores"] += 1
                    elif row["kind"] == "semantic" or false_hit:
                        status, layer = "HIT", "L3"
                        stats["semantic_l3"]["hits"] += 1
                    chunks = [
                        {"choices": [{"delta": {"content": row["expected"]}, "finish_reason": None}]},
                        {"choices": [{"delta": {}, "finish_reason": "stop"}]},
                        {"choices": [], "usage": {"completion_tokens": 20}},
                    ]
                    body = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks) + "data: [DONE]\n\n"
                    return httpx.Response(200, text=body, headers={"X-Cache-Status": status, "X-Cache-Layer": layer})

                async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
                    if false_hit:
                        with self.assertRaisesRegex(ValueError, "hard_negative"):
                            await retest.functional_probes(client, GATEWAY, MODEL, warm, rows)
                    else:
                        report = await retest.functional_probes(client, GATEWAY, MODEL, warm, rows)
                        self.assertEqual(["MISS", "HIT", "HIT", "MISS"], [row["cache_status"] for row in report])
                self.assertEqual(payloads[0], payloads[1])
                self.assertNotIn("temperature", payloads[0])
                self.assertEqual(0, payloads[2]["temperature"])
                self.assertEqual(payloads[2]["messages"][0], payloads[3]["messages"][0])
                self.assertNotEqual(warm[0]["payload"]["messages"][0], payloads[0]["messages"][0])


class CanaryTests(unittest.TestCase):
    def test_bypass_warning_exposes_reason_deltas(self):
        before = {"lookups": 100, "bypassed": 3, "bypass_reasons": {"sensitive": 3}}
        after = {"lookups": 120, "bypassed": 5, "bypass_reasons": {"sensitive": 4, "temperature": 1}}
        stats = retest.bypass_observation(before, after)
        self.assertTrue(stats["warning"])
        self.assertEqual({"sensitive": 1, "temperature": 1}, stats["reason_counts"])
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            retest.warn_bypass(stats)
        self.assertIn("10.0%", stderr.getvalue())
        self.assertIn("temperature", stderr.getvalue())

    def test_gpu_p95_and_rare_budget_skip_pass(self):
        before = {"l3": l3_stats(), "instances": {"origin-0": instance(5)}}
        after = copy.deepcopy(before)
        after["l3"]["lookups"] = 200
        after["l3"]["skips"]["rerank_pre_rpc_budget"] = 1
        stats = retest.gate_metrics([result("semantic", True), result("new")], before, after)
        self.assertEqual([], retest.redline_violations(stats, 280))
        self.assertEqual(.005, stats["rerank_pre_rpc_budget_rate"])
        self.assertEqual(["rerank_p95_ms"], retest.redline_violations(stats, 250))

    def test_every_redline(self):
        before = {"l3": l3_stats(), "instances": {"origin-0": instance(5)}}
        after = copy.deepcopy(before)
        after["l3"]["lookups"] = 199
        after["l3"]["timeouts"] = 1
        after["l3"]["rerank_rpc_timeouts"] = 1
        after["l3"]["skips"].update(rerank_pre_rpc_budget=1, rerank_breaker_open=1)
        after["l3"]["stage"].update(rerank_p95_ms=281, embed_p95_ms=51)
        after["instances"]["origin-0"]["healthy_ejections_total"] = 6
        rows = [result("hard_entity", True), dict(result("new"), http_status=503, dispatch_lag_ms=51)]
        stats = retest.gate_metrics(rows, before, after)
        self.assertEqual(
            {"http_non_200", "validation_failures", "new_cache_hits", "l3_timeout_rate", "rerank_rpc_timeouts",
             "rerank_pre_rpc_budget_rate", "rerank_breaker_open", "rerank_p95_ms", "embed_p95_ms",
             "healthy_ejections", "dispatch_lag_p99_ms"}, set(retest.redline_violations(stats, 280)),
        )
        self.assertEqual(1, stats["healthy_ejections"])
        self.assertTrue(after["instances"]["origin-0"]["healthy"])
        self.assertEqual(1, stats["new_cache_hits"])

    def test_counter_reset_is_invalid(self):
        with self.assertRaisesRegex(ValueError, "复位"):
            retest.counter_delta({"timeouts": 10}, {"timeouts": 9}, "timeouts")

    def test_cli_exits_nonzero_and_writes_failure_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "canary.json"
            args = ["retest.py", "canary", "--site", "site.json", "--out", str(output),
                    "--seconds", "60", "--max-rerank-p95-ms", "300"]
            fixture = {"passed": False, "violations": ["rerank_rpc_timeouts"]}
            with patch.object(sys, "argv", args), patch.object(retest, "run_canary", AsyncMock(return_value=fixture)) as run:
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(1, retest.main())
            run.assert_awaited_once_with(Path("site.json"), 60, 300, trace=None, repeat_mode=None,
                                         allow_missing_backend_metrics=False, allow_custom_topology=False)
            self.assertEqual(fixture, retest.read_json(output))


class WorkloadTests(unittest.TestCase):
    def test_verbatim_trace_matches_registered_payloads(self):
        meta, warm, rows = retest.workload(trace=retest.VERBATIM_TRACE)
        self.assertEqual("verbatim", meta["repeat_mode"])
        self.assertEqual({"new": 1160, "verbatim": 1160}, meta["counts"])
        self.assertEqual(72, len(warm))
        fresh = {row["id"]: row for row in rows if row["kind"] == "new"}
        for row in rows:
            if row["kind"] == "verbatim":
                original = fresh.pop(row["repeat_of"])
                self.assertEqual(row["payload"], original["payload"])
                self.assertGreater(row["scheduled_ms"], original["scheduled_ms"])
        self.assertFalse(fresh)
        with self.assertRaisesRegex(ValueError, "SHA256"):
            retest.workload(trace=retest.VERBATIM_TRACE, repeat_mode="semantic")


class CompareTests(unittest.TestCase):
    def test_compare_outputs_both_tpot_gains(self):
        trace_hash = "frozen"
        rows = [{"id": name, "kind": name, "scheduled_ms": i + 1, "payload_sha256": name}
                for i, name in enumerate(("verbatim", "new"))]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for arm in ("direct", "gateway"):
                folder = root / arm
                folder.mkdir()
                metadata = {"trace_sha256": trace_hash, "repeat_mode": "verbatim", "backend_metrics_skipped": True}
                retest.write_json(folder / "start.json", metadata | {"arm": arm, "site_sha256": "site", "model": MODEL})
                retest.write_json(folder / "completion.json", metadata | {"planned": 2})
                results = []
                for index, row in enumerate(rows):
                    kind = row["id"]
                    hit = index == 0 and arm == "gateway"
                    item = result(kind, hit)
                    item.update(id=kind, archive_payload_sha256=kind, wire_payload_sha256=kind,
                                ttft_ms=(1 if hit else 70) if arm == "gateway" else 100,
                                tpot_ms=(0 if hit else 8) if arm == "gateway" else 10)
                    results.append(item)
                (folder / "requests.jsonl").write_text("\n".join(json.dumps(row) for row in results), encoding="utf-8")
            with (patch.object(retest, "workload", return_value=({"trace_sha256": trace_hash, "repeat_mode": "verbatim"}, [], rows)),
                  contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO())):
                report = retest.compare(root / "direct", root / "gateway", root / "report.json")
            self.assertEqual("REFERENCE_30_20_MET", report["internal_diagnostic_tier"])
            self.assertNotIn("grade", report)
            self.assertIn("现场评委签认", report["internal_diagnostic_scope"])
            self.assertTrue(report["backend_metrics_skipped"])
            self.assertEqual("verbatim", report["repeat_mode"])
            self.assertEqual(1, report["diagnostic_signals"]["repeat_cache_hit_rate"])
            self.assertEqual(60, report["all_visible_tpot"]["improvement_pct"])
            self.assertEqual(20, report["paired_origin"]["improvement_pct"])
            self.assertEqual(1, report["paired_origin"]["n"])

    def test_diagnostic_tier_cutoffs_and_correctness(self):
        cases = ((30, 20, True, "REFERENCE_30_20_MET"), (29.9, 20, True, "REFERENCE_15_10_MET"),
                 (15, 10, True, "REFERENCE_15_10_MET"), (1, 1, True, "NON_REGRESSION"),
                 (30, -1, True, "REGRESSION"), (None, 20, True, "INSUFFICIENT_OR_INVALID"),
                 (70, 60, False, "INSUFFICIENT_OR_INVALID"))
        for ttft, tpot, right, expected in cases:
            self.assertEqual(expected, retest.diagnostic_tier(ttft, tpot, right))

    def test_report_keeps_paired_tpot_and_measured_diagnostics(self):
        direct = {"r": result("semantic"), "n": result("new")}
        gateway = {"r": result("semantic"), "n": dict(result("new"), ttft_ms=135, tpot_ms=9)}
        d = {"backend_before": [{"replica": 0, "queue_seconds": 0, "queue_samples": 0}],
             "backend_after": [{"replica": 0, "queue_seconds": .001, "queue_samples": 5}]}
        g = {"backend_before": [{"replica": 0, "prefix_hits": 0, "prefix_queries": 0}],
             "backend_after": [{"replica": 0, "prefix_hits": 50, "prefix_queries": 200}],
             "gateway_gates": {"l3_query_p95_ms": 75}}
        signals, diagnoses = retest.compare_diagnostics(direct, gateway, d, g, -90, 10, "BELOW_TARGET", [])
        self.assertEqual(65, signals["paired_new_extra_ttft_p95_ms"])
        self.assertEqual(.25, signals["gateway_backend_prefix_hit_rate"])
        self.assertEqual({"low_repeat_hit_rate", "l3_miss_latency", "light_direct_baseline",
                          "low_backend_prefix_hit_rate", "ttft_target_gap", "tpot_target_gap"},
                         {finding["code"] for finding in diagnoses})


class AcceleratorTests(unittest.TestCase):
    def test_ppu_evidence_accepts_compute_worker_of_server(self):
        def smi(binary, query):
            self.assertEqual("ppu-smi", binary)
            if query.startswith("--query-ppu"):
                return [["0", "PPU-0", "PPU 96GB", "2000", "98304"]]
            self.assertEqual("--query-compute-apps=uuid,pid,process_name,used_ppu_memory", query)
            return [["PPU-0", "142", "worker", "1765"], ["PPU-0", "52", "unrelated", "100"]]

        with (patch.object(l3_probe.shutil, "which", side_effect=lambda name: name),
              patch.object(l3_probe, "smi_rows", side_effect=smi),
              patch.object(l3_probe, "process_stat", side_effect={140: (1, 1000), 142: (140, 1001), 52: (1, 700)}.get),
              patch.object(l3_probe, "listening_process", return_value=140),
              patch.object(l3_probe, "process_command", return_value=["local-reranker"])):
            report = l3_probe.audit_reranker(140, "http://localhost:8102/rerank", "0", 1000)
            self.assertTrue(report["gpu_verified"])
            self.assertEqual(1765, report["matching_compute_process"][0]["used_memory_mib"])
            self.assertFalse(l3_probe.audit_reranker(140, None, "0", 1001)["gpu_verified"])

    def test_compute_process_without_listening_port_is_rejected(self):
        with (patch.object(l3_probe, "process_stat", return_value=(1, 1000)),
              patch.object(l3_probe, "listening_process", return_value=None),
              patch.object(l3_probe, "process_command", return_value=["different-service"])):
            evidence = l3_probe.audit_reranker(140, "http://localhost:8102/rerank")
        self.assertFalse(evidence["gpu_verified"])
        self.assertIn("do not own", evidence["error"])

    def test_check_requires_evidence_or_explicit_cpu_permission(self):
        with tempfile.TemporaryDirectory() as temporary:
            receipt = Path(temporary) / "gpu-process.json"
            args = argparse.Namespace(reranker_pid=40000000, gpu_process_out=receipt, allow_cpu_fallback=False)
            with self.assertRaisesRegex(ValueError, "missing, stale"):
                retest.check_hardware({}, receipt, args)
            args.allow_cpu_fallback = True
            report = retest.check_hardware({}, receipt, args)
            self.assertFalse(report["gpu_verified"])
            self.assertTrue(retest.read_json(receipt)["allow_cpu_fallback"])

    def test_http_rerank_probe_checks_all_three_scores(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                docs = body["documents"]
                count = len(docs) - int(body["model"] == "broken")
                response = json.dumps({"results": [{"index": i, "relevance_score": -float(i)} for i in range(count)]}).encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(response)

            def log_message(self, *args):
                pass

        class Server(ThreadingHTTPServer):
            request_queue_size = 16

        with Server(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                url = f"http://127.0.0.1:{server.server_port}/rerank"
                accepted = l3_probe.benchmark_reranker(url, "fixture", 8)
                self.assertEqual(0, accepted["errors"])
                self.assertGreater(accepted["p99_ms"], 0)
                self.assertEqual(3, accepted["documents_per_request"])
                self.assertEqual(8, l3_probe.benchmark_reranker(url, "broken", 8)["errors"])
            finally:
                server.shutdown()
                thread.join()


class RedisStackTests(unittest.TestCase):
    def test_config_get_reads_live_memory_policy(self):
        def bulk(value):
            raw = str(value).encode()
            return f"${len(raw)}\r\n".encode() + raw + b"\r\n"

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                for value in (l3_probe.REDIS_STACK_MIN_BYTES, "noeviction"):
                    self.rfile.readline()  # RESP array length
                    words = []
                    for _ in range(3):
                        self.rfile.readline()  # RESP bulk length
                        words.append(self.rfile.readline().strip().decode())
                    if words[:2] != ["CONFIG", "GET"]:
                        return
                    self.wfile.write(b"*2\r\n" + bulk(words[2]) + bulk(value))

        with socketserver.TCPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                with patch.dict("os.environ", {"REDISCLI_AUTH": ""}):
                    settings = l3_probe.redis_stack_config(f"127.0.0.1:{server.server_address[1]}")
                l3_probe.validate_redis_stack(settings)
                self.assertEqual(l3_probe.REDIS_STACK_MIN_BYTES, settings["maxmemory_bytes"])
                self.assertEqual("noeviction", settings["maxmemory_policy"])
            finally:
                server.shutdown()
                thread.join()

    def test_low_memory_and_allkeys_policy_are_detected(self):
        reviewer = {"reachable": True, "maxmemory_bytes": 256 << 20, "maxmemory_policy": "allkeys-lru"}
        with patch.object(retest, "redis_stack_config", return_value=reviewer):
            with self.assertRaisesRegex(ValueError, "小于 1 GiB"):
                retest.check_redis({})
        with self.assertRaisesRegex(ValueError, "8gb"):
            l3_probe.validate_redis_stack(reviewer)
        reviewer["maxmemory_bytes"] = l3_probe.REDIS_STACK_MIN_BYTES
        with self.assertRaisesRegex(ValueError, "HNSW"):
            l3_probe.validate_redis_stack(reviewer)


if __name__ == "__main__":
    unittest.main()
