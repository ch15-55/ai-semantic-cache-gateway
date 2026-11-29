"""Headless validation of embedded Cockpit v2 against four real Mock processes."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import websocket

from browser_check import CDP
from e2e import ADMIN, BIZ, CLIENT, DIRECT, GW_ADMIN, MODEL, free_ports, http, pid_alive, sockets, start_process, stop_process, unpack, wait_until


CASES = (
    ("答辩演示工单 RC-C17：归档区的配额是 128 GiB。只回答配额的整数数值，单位用 GiB。", "128 GiB"),
    ("演示工单 RC-C17 写明归档区可用额度为 128 GiB。请仅用数字和 GiB 给出该配额。", "128 GiB"),
    ("答辩演示工单 RC-C17：归档区的配额是 256 GiB。只回答配额的整数数值，单位用 GiB。", "256 GiB"),
)
LABEL = "routecache.v25.cockpit=browser"


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def url(port):
    return f"http://127.0.0.1:{port}"


def sha256(data):
    return hashlib.sha256(data).hexdigest()


class Judge(BaseHTTPRequestHandler):
    log_lock = threading.Lock()

    def send_json(self, data):
        raw = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            self.send_json({"status": "ok"})
        else:
            self.send_error(404)

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/v1/embeddings":
            items = payload["input"]
            if isinstance(items, str):
                items = [items]
            vectors = []
            for i, value in enumerate(items):
                is_demo_case = "RC-C17" in value
                vectors.append({"embedding": [1.0, 0.0, 0.0] if is_demo_case else [0.0, 1.0, 0.0], "index": i})
            response = {"data": vectors}
        elif self.path == "/rerank":
            query = str(payload["query"])
            response = {"score_kind": "equivalence_log_odds", "results": [
                {"index": i, "relevance_score": 7.0 if "RC-C17" in query and "RC-C17" in str(d) else -7.0}
                for i, d in enumerate(payload["documents"])
            ]}
        else:
            self.send_error(404)
            return
        with self.log_lock, self.server.evidence.open("a", encoding="utf-8") as log:
            log.write(json.dumps({"path": self.path, "fixture_reply": response}, ensure_ascii=False) + "\n")
        self.send_json(response)

    def log_message(self, *_):
        pass


def gateway_config(gateway_port, origin_urls, redis, judge_port):
    return {
        "server": {"listen": f"127.0.0.1:{gateway_port}"},
        "auth": {
            "allow_anonymous": False,
            "api_keys": ["${ROUTECACHE_GATEWAY_KEY:?set test key}"],
            "admin_api_keys": ["${ROUTECACHE_GATEWAY_ADMIN_KEY:?set test admin key}"],
        },
        "gateway": {"mode": "full", "max_concurrency": 64},
        "models": [{"name": MODEL, "backend_model": MODEL, "max_context": 32768, "cache_revision": "cockpit-v25-32k",
                    "endpoints": [{"id": f"origin-{i}", "url": u, "api_key": "${ROUTECACHE_DIRECT_KEY}",
                                   "weight": 1, "metrics_adapter": "vllm"} for i, u in enumerate(origin_urls)]}],
        "logging": {"level": "info", "access_log": True},
        "metrics": {"enabled": True},
        "collector": {"health_interval_ms": 260, "metrics_interval_ms": 120},
        "breaker": {"failure_threshold": 2, "success_threshold": 2, "cooldown_ms": 800},
        "routing": {
            "strategy": "weighted_cost", "max_concurrency_per_instance": 32, "kv_capacity_tokens": 262144,
            "kv_soft_limit": .75, "kv_hard_limit": .92,
            "weights": {"concurrency": .35, "queue": .2, "ewma_ttft": .15, "prefix_affinity": 4.25},
            "soft_pd": {"enabled": True, "long_prompt_tokens": 1400, "prefill_heavy_tokens": 850,
                        "decode_heavy_active": 1, "isolate_penalty": .7, "prefix_hit_exempt_ratio": .50},
            "queue": {"enabled": True, "slo": {"enabled": True, "default_tier": "silver", "shed_expired": True}},
        },
        "prefix": {"enabled": True, "block_runes": 512, "observe_assistant_turn": True,
                   "kv_events": {"enabled": True, "mode": "sse", "stale_after_ms": 15000, "reconnect_ms": 120}},
        "cache": {
            "enabled": True, "epoch": 5, "strict_completion": True, "allow_length_finish_reason": True,
            "policy": {"deny_tools": True, "read_only_tools": ["lookup"]},
            "l1": {"shards": 16, "max_entries": 1024, "max_bytes": 16777216, "max_entry_bytes": 262144, "ttl_seconds": 600},
            "l2": {"driver": "redis", "redis_addr": redis, "ttl_seconds": 600},
            "l3": {
                "enabled": True, "mode": "enforce", "knowledge_revision": "cockpit-v2-controlled",
                "execution_core": "staged", "single_turn_only": True, "skip_temporal": True,
                "context_window_tokens": 32768, "max_prompt_tokens": 8192, "chunk_tokens": 256, "chunk_overlap_tokens": 32,
                "dense_candidates": 8, "sparse_candidates": 8, "fused_candidates": 8, "rerank_candidates": 4,
                "query_budget_ms": 650, "sync_budget_ms": 720, "profile_queue_capacity": 128, "max_entries": 512,
                "min_cosine": .70, "ttl_seconds": 600, "stage1": {"enabled": True, "fence_only": True},
                "score": {"question": .35, "evidence": .35, "session": .15, "slots": .15, "threshold": .70, "margin": .05},
                "embedding": {"endpoint": url(judge_port) + "/v1/embeddings", "model": "controlled-embedding", "timeout_ms": 250},
                "reranker": {"endpoint": url(judge_port) + "/rerank", "model": "controlled-equivalence",
                             "equivalence": True, "timeout_ms": 300},
                "vector_store": {"driver": "redis_stack", "address": redis, "collection": "cockpit-v25-browser"},
            },
        },
    }


def make_fixture(path):
    entries = []
    for prompt, answer in CASES:
        request = {"model": MODEL, "messages": [{"role": "user", "content": prompt}],
                   "temperature": 0, "max_tokens": 32, "chat_template_kwargs": {"enable_thinking": False}}
        entries.append({"request": request, "answer": answer, "finish_reason": "stop"})
    write_json(path, {"schema": "routecache-mock-answers-v1", "entries": entries})


def check_config(args, path, fixture_env, evidence, name):
    result = subprocess.run([str(args.gateway), "-config", str(path), "-check-config"], capture_output=True,
                            env=fixture_env, timeout=10, cwd=path.parent)
    (evidence / (name + ".log")).write_bytes(result.stdout + result.stderr)
    (evidence / (name + ".exit")).write_text(str(result.returncode) + "\n", encoding="ascii")
    assert result.returncode == 0, (result.stdout + result.stderr).decode("utf-8", errors="replace")


def close_browser(cdp, browser):
    if cdp:
        try:
            cdp.call("Browser.close")
        except (OSError, AssertionError, websocket.WebSocketException):
            pass
        cdp.ws.close()
    try:
        return browser.wait(timeout=8)
    except subprocess.TimeoutExpired:
        browser.terminate()
        return browser.wait(timeout=5)


def browser_flow(args, tmp, evidence, base, runs, receipt, fixture_env):
    profile = tmp / "chromium"
    browser = subprocess.Popen([str(args.chromium), "--headless", "--disable-gpu", "--disable-background-networking",
                                "--disable-component-update", "--disable-sync", "--disable-extensions", "--no-first-run",
                                "--disable-default-apps", "--no-proxy-server", "--disable-features=OptimizationHints,MediaRouter",
                                "--remote-debugging-port=0", f"--user-data-dir={profile}", "about:blank"],
                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                               creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
    receipt["pids"]["chromium"] = browser.pid
    shots = evidence.parent / "screenshots"
    shots.mkdir(exist_ok=True)
    cdp = None
    try:
        portfile = profile / "DevToolsActivePort"
        port = int(wait_until(lambda: next(iter(portfile.read_text().splitlines()), None) if portfile.exists() else None))
        receipt["ports"].append(port)
        with CLIENT.open(url(port) + "/json/list", timeout=4) as response:
            targets = json.load(response)
        cdp = CDP(next(tab["webSocketDebuggerUrl"] for tab in targets if tab["type"] == "page"))
        for name in ("Page", "Runtime", "Network", "Log"):
            cdp.call(name + ".enable")
        cdp.call("Emulation.setDeviceMetricsOverride", width=1920, height=1300, deviceScaleFactor=1, mobile=False)
        cdp.call("Page.navigate", url=base + "/")
        ev = cdp.evaluate

        def click(selector, gesture=False):
            expr = "document.querySelector(" + json.dumps(selector) + ").click(); true"
            result = cdp.call("Runtime.evaluate", expression=expr, returnByValue=True, userGesture=gesture)
            assert not result.get("exceptionDetails"), result

        def shot(name, height, last=None):
            ev("window.scrollTo(0, 0); true")
            if last:
                bottom = ev("Math.max(...Array.from(document.querySelectorAll(" + json.dumps(last) +
                            "), node => node.getBoundingClientRect().bottom))")
                height = max(height, int(bottom) + 30)
            cdp.call("Emulation.setDeviceMetricsOverride", width=1920, height=height, deviceScaleFactor=1, mobile=False)
            time.sleep(.22)
            result = cdp.call("Page.captureScreenshot", format="png", fromSurface=True)
            (shots / name).write_bytes(base64.b64decode(result["data"]))

        wait_until(lambda: ev("document.querySelectorAll('.replica .pd-role').length === 4"))
        click("#auth-open")
        ev("document.querySelector('#auth-input').value = " + json.dumps(ADMIN) + "; true")
        click('#auth-form button[value="save"]')
        click('[data-tab="preflight"]')
        wait_until(lambda: ev("!document.querySelector('#page-preflight').hidden"))
        click("#autotune-start")

        def end(kind):
            value = unpack(base + "/api/" + kind)
            return value if value.get("state") in ("done", "failed", "canceled") else None

        tuned = wait_until(lambda: end("autotune"), timeout=125)
        write_json(evidence / "autotune-api.json", tuned)
        assert tuned["state"] == "done", (tuned.get("error"), tuned.get("steps", [])[-1:])
        assert tuned["elapsed_ms"] <= 120000 and len(tuned["steps"]) == 4
        assert all(r["max_context"] == 32768 and r["healthy"] for r in tuned["steps"][0]["evidence"]["origins"])
        assert len([r for r in tuned["steps"][0]["evidence"]["rows"] if r["id"].endswith("-32k") and r["status"] == "ok"]) == 4
        assert all(s["state"] == "verified" for s in tuned["steps"])
        plan = tuned["recommendation"]
        smoke = tuned["steps"][3]["evidence"]
        assert plan["origins"] == 4 and plan["kv_capacity_tokens"] == 262144 and plan["max_context"] == 32768
        assert plan["l3"] == "enforce" and plan["check_config_exit_code"] == 0
        assert smoke["http_200_rate"] == 1 and smoke["anomalies"] == 0 and smoke["latency_ms"]["p95"] > 0
        assert tuned["steps"][3]["elapsed_ms"] >= 19900
        tuned_dir = runs / tuned["id"]
        shutil.copyfile(tuned_dir / plan["config"], evidence / plan["config"])
        shutil.copyfile(tuned_dir / "knee-requests.jsonl", evidence / "knee-requests.jsonl")
        assert sha256((evidence / plan["config"]).read_bytes()) == plan["config_sha256"]
        check_config(args, tuned_dir / plan["config"], fixture_env, evidence, "tuned-check-config")
        wait_until(lambda: ev("!document.querySelector('#autotune-apply').disabled"))
        shot("autotune.png", 1050)
        click("#autotune-apply")
        wait_until(lambda: unpack(base + "/api/autotune").get("applied"), timeout=45)
        state = unpack(base + "/api/config")
        assert Path(state["running_config"]).resolve() == (tuned_dir / plan["config"]).resolve()
        applied_process = wait_until(lambda: next((entry for event, entry in read_sse(base, "/api/events", "state")
                                                   if entry["process"]["running"]), None))
        receipt["pids"]["gateway_applied"] = applied_process["process"]["pid"]
        assert receipt["pids"]["gateway_applied"] != receipt["pids"]["gateway_initial"]
        accepted = (tuned_dir / "autotune-receipt.json").read_bytes()
        (evidence / "autotune-receipt.json").write_bytes(accepted)
        assert unpack(base + "/api/autotune/history/" + tuned["id"])["applied"]

        # Prime the indexed baseline with a real request after restart. This
        # isolates the semantic acceptance case from asynchronous writes by
        # other acts. The rewrite and negative control remain cold.
        gateway = unpack(base + "/api/settings")["site"]["gateway"]
        anchor = {"model": MODEL, "messages": [{"role":"user", "content":CASES[0][0]}],
                  "temperature":0, "max_tokens":32, "stream":True, "stream_options":{"include_usage":True},
                  "chat_template_kwargs":{"enable_thinking":False}}
        anchor_body, anchor_headers = http(gateway + "/v1/chat/completions", "POST", anchor,
                                           headers={"Authorization":"Bearer " + BIZ})
        def indexed_anchor():
            l3 = unpack(gateway + "/debug/cache", headers={"Authorization":"Bearer " + BIZ})["semantic_l3"]
            return l3 if l3.get("stores", 0) > 0 else None
        anchor_stats = wait_until(indexed_anchor, timeout=12)
        write_json(evidence / "l3-anchor-seed.json", {
            "response_sha256": sha256(anchor_body), "cache_status": anchor_headers.get("X-Cache-Status"),
            "stores": anchor_stats["stores"], "mode": "shadow" if anchor_stats["shadow"] else "enforce"})

        click('[data-tab="theater"]')
        wait_until(lambda: ev("!document.querySelector('#page-theater').hidden"))
        click("#theater-start")
        show = wait_until(lambda: end("theater"), timeout=185)
        write_json(evidence / "theater-api.json", show)
        assert show["state"] == "done" and [a["number"] for a in show["steps"]] == list(range(1, 6)), show
        assert all(step["evidence"]["requests"] for step in show["steps"])
        exact, semantic, prefix, pd, slo = [a["evidence"] for a in show["steps"]]
        assert exact["exact_hit"] and exact["requests"][0]["cache_status"] == "MISS", exact
        assert semantic.get("semantic_hit") and semantic["safe_negative"] and semantic["negative_answer_correct"], semantic
        assert semantic["requests"][1]["cache_layer"] == "L3" and semantic["requests"][2]["answer"] == "256 GiB"
        assert all(req["http_status"] == 200 and req["ttft_ms"] is not None for req in prefix["requests"])
        assert (prefix["kv_rounds"][-1]["events"] or {}).get("stored", 0) > (prefix["kv_before"]["events"] or {}).get("stored", 0), prefix
        assert pd["read_only_hit"] and pd["write_bypass"] and pd["tool_policy_delta"]["denied_write"] >= 1, pd
        assert pd["soft_pd_delta"]["prefill_isolated"] >= 1, pd
        assert any(n.get("soft_pd", {}).get("prefill_inflight_tokens", 0) > 0 for n in pd.get("soft_pd_replicas", [])), pd
        fault = slo["failover"]
        assert fault["mode"] == "local_mock" and fault["switched"] and fault["restored"] and fault["recovery_routed"], fault
        assert fault["down"]["breaker"] == "open" and fault["recovered"]["breaker"] == "closed" and fault["recovered"]["healthy"], fault
        assert all(slo["slo_requests_delta"][tier] >= 1 for tier in ("gold", "best-effort"))
        assert all(step["state"] == "verified" for step in show["steps"]), [step["state"] for step in show["steps"]]
        theater_file = runs / show["id"] / "theater-run.json"
        shutil.copyfile(theater_file, evidence / "theater-run.json")
        assert unpack(base + "/api/theater/history/" + show["id"]) == json.loads(theater_file.read_bytes())
        wait_until(lambda: ev("document.querySelectorAll('.theater-card .act-conclusion').length === 5"))
        click("#fullscreen", gesture=True)
        wait_until(lambda: ev("document.fullscreenElement !== null"))
        shot("theater.png", 1320, ".theater-card")
        click("#fullscreen", gesture=True)
        wait_until(lambda: ev("document.fullscreenElement === null"))

        click('[data-tab="monitor"]')
        wait_until(lambda: ev("!document.querySelector('#page-monitor').hidden && document.querySelectorAll('.replica .pd-role').length === 4"))
        gateway = unpack(base + "/api/settings")["site"]["gateway"]
        for i in range(10):
            payload = {"model": MODEL, "messages":[{"role":"user","content":f"监控实测采样 {i}，请回答 OK。"}],
                       "temperature":0,"max_tokens":24,"stream":True,"stream_options":{"include_usage":True}}
            http(gateway + "/v1/chat/completions", "POST", payload, headers={"Authorization":"Bearer " + BIZ})
            time.sleep(.20)
            ev("document.visibilityState")
        wait_until(lambda: ev("document.querySelector('#kpi-ttft').textContent !== '—'"))
        snapshot = unpack(base + "/api/monitor")
        assert snapshot["v2"]["kv_events"]["connected"] == 4 and snapshot["v2"]["l3"]["enabled"], snapshot["v2"]
        assert snapshot["v2"]["tool_policy"]["allowed_readonly"] >= 2
        assert all(snapshot["v2"]["slo"][tier]["goodput_ratio"] is not None for tier in ("gold", "silver", "best-effort"))
        write_json(evidence / "monitor-api.json", snapshot)
        raw_metrics, _ = http(gateway + "/metrics", headers={"Accept": "text/plain;version=0.0.4"})
        (evidence / "gateway-metrics.txt").write_bytes(raw_metrics)
        stream = read_sse(base, "/api/events?monitor=1", "monitor")
        assert stream[0][1]["v2"]["kv_events"]["connected"] == 4
        write_json(evidence / "monitor-sse.json", stream[0][1])
        shot("dashboard-v2.png", 1380, ".v2-replica")

        click('[data-tab="theater"]')
        wait_until(lambda: ev("!document.querySelector('#page-theater').hidden"))
        click('[data-theater-act="1"]')
        def single_complete():
            run = end("theater")
            return run if run and run["id"] != show["id"] else None
        single = wait_until(single_complete, timeout=20)
        wait_until(lambda: ev("document.querySelectorAll('.theater-card .act-conclusion').length === 1"))
        assert [a["number"] for a in single["steps"]] == [1] and single["state"] == "done"
        click('[data-tab="preflight"]')
        wait_until(lambda: ev("!document.querySelector('#page-preflight').hidden"))
        click("#autotune-start")
        wait_until(lambda: ev("!document.querySelector('#autotune-cancel').disabled"))
        click("#autotune-cancel")
        canceled = wait_until(lambda: end("autotune"), timeout=20)
        assert canceled["state"] == "canceled", canceled["state"]
        write_json(evidence / "autotune-canceled.json", canceled)
        # A mismatched live topology must use the safe read-only path even
        # when the four actual nodes happen to be local Mock processes.
        fixture_site = unpack(base + "/api/settings")["site"]
        fixture_site["origins"][0]["url"] = "http://127.0.0.1:1"
        unpack(base + "/api/settings", "PUT", fixture_site, token=ADMIN)
        single5 = unpack(base + "/api/theater", "POST", {"act": 5}, token=ADMIN, want=202)
        def read_only_complete():
            run = end("theater")
            return run if run and run["id"] == single5["id"] else None
        read_only = wait_until(read_only_complete, timeout=20)
        fault_free = read_only["steps"][0]["evidence"]["failover"]
        assert fault_free["mode"] == "read_only" and not fault_free.get("down_http_status")
        write_json(evidence / "theater-safe-read-only.json", read_only)
        cdp.call("Emulation.setDeviceMetricsOverride", width=430, height=880, deviceScaleFactor=1, mobile=True)
        click('[data-tab="theater"]')
        wait_until(lambda: ev("!document.querySelector('#page-theater').hidden && document.documentElement.scrollWidth <= innerWidth"))
        assert ev("fetch('/favicon.svg', {cache:'no-store'}).then(r => r.status)") == 200

        external = sorted(u for u in cdp.urls if urlsplit(u).scheme in ("http", "https") and urlsplit(u).netloc != urlsplit(base).netloc)
        assets = ["/", "/app.js", "/app.css", "/v2.js", "/v2.css", "/favicon.svg"]
        assert external == [] and cdp.console_errors == [] and cdp.errors == [], (external, cdp.console_errors, cdp.errors)
        assert all(cdp.statuses.get(base + asset) == 200 for asset in assets), cdp.statuses
        for path in evidence.glob("*.json"):
            if path.name == "receipt.json":
                continue
            body = path.read_bytes()
            assert all(k.encode() not in body for k in (ADMIN, BIZ, DIRECT, GW_ADMIN)), path.name
        receipt.update({
            "autotune": {"elapsed_ms": tuned["elapsed_ms"], "verified_steps": 4, "applied": True,
                         "smoke_http_200": smoke["http_200"], "smoke_anomalies": smoke["anomalies"], "plan": plan},
            "theater": {"verified_acts": 5, "local_mock_failover": True, "write_bypass": True,
                        "actual_semantic_hit": True, "exact_ms": [r["elapsed_ms"] for r in exact["requests"]]},
            "browser": {"external_requests": external, "console_errors": cdp.console_errors, "page_errors": cdp.errors,
                        "assets_http_200": assets, "theater_fullscreen": True, "mobile_430px_no_overflow": True,
                        "single_act": True, "cancel": True, "fault_injection_guard": True, "request_urls": sorted(cdp.urls)},
        })
    finally:
        receipt["browser_exit"] = close_browser(cdp, browser)
        if cdp:
            write_json(evidence / "browser-network.json", {"urls": sorted(cdp.urls), "responses": cdp.statuses,
                                                          "console_errors": cdp.console_errors, "page_errors": cdp.errors})


def read_sse(base, path, event):
    with CLIENT.open(base + path, timeout=4) as response:
        for _ in range(28):
            name = response.readline().decode().strip()
            if name == "event: " + event:
                return [(event, json.loads(response.readline().split(b":", 1)[1]))]
    raise AssertionError(f"{event} missing from SSE")


def exercise(args, tmp, evidence, receipt):
    ports = free_ports(8)
    receipt["ports"] = ports.copy()
    m_ports, gateway_port, cockpit_port, redis_port, judge_port = ports[:4], *ports[4:]
    m_urls = [url(p) for p in m_ports]
    gateway, base, redis = url(gateway_port), url(cockpit_port), f"127.0.0.1:{redis_port}"
    source = tmp / "gateway.json"
    fixture = tmp / "mock-answers.json"
    runs = tmp / "cockpit-runs"
    make_fixture(fixture)
    shutil.copyfile(fixture, evidence / "mock-answers.json")
    fixture_env = os.environ | {"ROUTECACHE_GATEWAY_KEY": BIZ, "ROUTECACHE_GATEWAY_ADMIN_KEY": GW_ADMIN,
                                "ROUTECACHE_DIRECT_KEY": DIRECT, "ROUTECACHE_PPU_REDIS_ADDR": redis, "COCKPIT_REDIS_KEY": "",
                                "ROUTECACHE_PPU_EMBEDDING": url(judge_port)+"/v1/embeddings",
                                "ROUTECACHE_PPU_RERANKER": url(judge_port)+"/rerank"}
    for i, addr in enumerate(m_urls):
        var = "ROUTECACHE_PPU_ORIGIN" if i == 0 else f"ROUTECACHE_PPU_ORIGIN_{i}"
        fixture_env[var] = addr
    write_json(source, gateway_config(gateway_port, m_urls, redis, judge_port))
    shutil.copyfile(source, evidence / "gateway-fixture.json")
    check_config(args, source, fixture_env, evidence, "source-check-config")
    receipt["owned_dir"] = str(tmp)
    receipt["pids"] = {}
    owned = {}
    container = ""
    sidecar = ThreadingHTTPServer(("127.0.0.1", judge_port), Judge)
    sidecar.evidence = evidence / "mock-sidecars.jsonl"
    thread = threading.Thread(target=sidecar.serve_forever, daemon=True)
    thread.start()
    try:
        container = subprocess.check_output(["docker", "run", "--pull", "never", "--rm", "-d", "--label", LABEL,
                                             "--name", "routecache-v25-browser-redis", "-p", f"{redis}:6379",
                                             "redis/redis-stack-server:7.4.0-v8"], text=True, timeout=30).strip()
        receipt["redis_container"] = container
        wait_until(lambda: subprocess.run(["docker", "exec", container, "redis-cli", "PING"], capture_output=True,
                                          text=True, timeout=5).stdout.strip() == "PONG")
        subprocess.run(["docker", "exec", container, "redis-cli", "FT.CONFIG", "SET", "ON_TIMEOUT", "FAIL"],
                       capture_output=True, check=True, timeout=8)
        for i, port in enumerate(m_ports):
            key = f"origin-{i}"
            flags = [args.mock, "-addr", f"127.0.0.1:{port}", "-node-id", key, "-model-name", MODEL,
                     "-base-latency-ms", "45", "-tpot-ms", "3", "-tokens-min", "15", "-tokens-max", "15",
                     "-max-inflight", "96", "-queue-threshold", "4", "-queue-slope-ms", "75",
                     "-kv-pool-tokens", str(262144 + 32768*i), "-kv-events", "-prefix-cache-block-runes", "512",
                     "-prefix-cache-capacity", "32", "-prefix-store-assistant-turn", "-pd-interference-slope", "0.55",
                     "-tpot-batch-profile", "none", "-answer-fixture", fixture, "-answer-fixture-miss", "legacy"]
            owned[key] = start_process(flags, tmp, key)
            receipt["pids"][key] = owned[key].pid
        for addr in m_urls:
            wait_until(lambda: unpack(addr + "/health")["status"] == "ok")
        owned["cockpit"] = start_process([args.cockpit, "--listen", f"127.0.0.1:{cockpit_port}",
                                          "--project-root", tmp, "--gateway", args.gateway, "--config", source,
                                          "--admin-token", ADMIN], tmp, "cockpit")
        receipt["pids"]["cockpit"] = owned["cockpit"].pid
        site = wait_until(lambda: unpack(base + "/api/settings"))["site"]
        for path in ("/api/autotune", "/api/theater", "/api/autotune/cancel",
                     "/api/theater/cancel", "/api/autotune/invalid/apply"):
            http(base + path, "POST", want=401)
            http(base + path, "POST", token=ADMIN, headers={"Origin": "http://cross-origin.invalid"}, want=403)
        receipt["auth"] = {"without_token": 401, "cross_origin_with_token": 403, "write_routes_checked": 5}
        site.update(gateway=gateway, model=MODEL, redis=redis, embedding=fixture_env["ROUTECACHE_PPU_EMBEDDING"],
                    reranker=fixture_env["ROUTECACHE_PPU_RERANKER"],
                    origins=[{"id": f"origin-{i}", "url": u} for i, u in enumerate(m_urls)],
                    gateway_key=BIZ, gateway_admin_key=GW_ADMIN, direct_key=DIRECT)
        unpack(base + "/api/settings", "PUT", site, token=ADMIN)
        started = unpack(base + "/api/gateway/start", "POST", token=ADMIN, timeout=24)
        receipt["pids"]["gateway_initial"] = started["process"]["pid"]
        wait_until(lambda: unpack(base + "/api/monitor")["v2"]["kv_events"]["connected"] == 4)
        browser_flow(args, tmp, evidence, base, runs, receipt, fixture_env)
        assert all(unpack(u + "/admin/status")["down"] is False for u in m_urls)
        receipt["all_mocks_healthy_after_theater"] = True
    finally:
        if "cockpit" in owned and owned["cockpit"].poll() is None:
            try:
                write_json(evidence / "gateway-masked-logs.json", read_gateway_logs(base))
            except (OSError, AssertionError):
                pass
            try:
                unpack(base + "/api/gateway/stop", "POST", token=ADMIN, timeout=18)
            except (OSError, AssertionError):
                pass
        receipt["process_exits"] = {}
        for name, proc in reversed(list(owned.items())):
            receipt["process_exits"][name] = stop_process(proc, args.cockpit)
        sidecar.shutdown()
        thread.join(timeout=4)
        sidecar.server_close()
        if container:
            subprocess.run(["docker", "stop", "-t", "2", container], capture_output=True, check=True, timeout=15)
        for name in owned:
            shutil.copyfile(tmp / (name + ".log"), evidence / (name + ".log"))
        receipt["tcp_after"] = [r for r in sockets([str(p) for p in receipt["ports"]]) if r["state"] != "TIME_WAIT"]
        receipt["alive_after"] = [pid for pid in receipt["pids"].values() if pid_alive(pid)]


def read_gateway_logs(base):
    return read_sse(base, "/api/events", "logs")[0][1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("gateway", "cockpit", "mock", "chromium", "evidence"):
        parser.add_argument("--" + flag, type=Path, required=True)
    args = parser.parse_args()
    evidence = args.evidence.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    receipt = {"state": "failed"}
    try:
        with TemporaryDirectory(prefix="routecache-v25-ui-", dir=evidence.parent) as tmp:
            exercise(args, Path(tmp), evidence, receipt)
        assert not receipt.get("tcp_after") and not receipt.get("alive_after"), receipt
        receipt["state"] = "pass"
    finally:
        receipt["temporary_directory_removed"] = not Path(receipt["owned_dir"]).exists() if receipt.get("owned_dir") else None
        write_json(evidence / "receipt.json", receipt)
    print("Cockpit v2 Chromium, 4/4 calibration steps, 5/5 theater acts, zero browser errors and external requests")


if __name__ == "__main__":
    main()

