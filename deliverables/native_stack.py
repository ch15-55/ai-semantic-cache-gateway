"""Owned, isolated Mock/real-L3 diagnostic stack; importing starts nothing.

Only the caller owns admission/resource accounting and measured traffic. Process
exit, including a zero exit code, is never represented as semantic drain proof.
"""
from __future__ import annotations

import copy
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import psutil
from ruamel.yaml import YAML
from log_capture import LogCapture


CL10 = Path(r"E:\竞赛\cl10-20261102-7e42")
SEALED = Path(r"E:\routecache-mock-demo-20261102-01a19b2e\delivery-136f31b\portable\routecache-desktop-0.3.0-win-x64\local-demo")
ASSETS = {
    "qdrant": (Path(r"E:\竞赛\tools\l3\qdrant\qdrant.exe"), "2a19ab4fa3d127a320f5231e86228174c793d193e0d2ff1507079e3b50a65979"),
    "llama": (Path(r"E:\竞赛\tools\l3\llamacpp-cuda\llama-server.exe"), "997a4cd6e70d517f51e3200ee39ece05a66b6c3b4e5aee10516ee6c5bf4ea425"),
    "embedding_model": (Path(r"E:\竞赛\tools\l3\models\bge-small-zh-v1.5-f16.gguf"), "ab9b81d9cd329c712eee379cf0068eabe6a5e2a01d0def61535eba9384085e2c"),
    "reranker_model": (Path(r"E:\竞赛\tools\l3\models\bge-reranker-base-q4_k_m.gguf"), "81d6607342e05c28f2f80019bd889d90e2145918b9766f1146f4785c961b401a"),
    "gateway": (SEALED / "gateway.exe", "094c3676580a3a2ee54f7fcfc2bf19b0e0ba5be03589e9921d793ae0f4697381"),
    "mock": (SEALED / "mock-backend.exe", "9ae942ffad5c35d32fde7824b6c379d620fa81cbf55a8da7135c5845134ce1b7"),
    "business_template": (CL10 / "batches/c020-o/run/native-stack/business.yaml", "709887e61bf248202cf981c6d49b420c8f5cc88b6459f654985edd34a7688a04"),
    "prepared": (CL10 / "batches/c020-o/run/native-stack/prepared.json", "7d825bdf0efb13257fa3e8b0c504da1ec2e4cc167c490f8bc03c7caf9634d5a3"),
    "source_trace": (CL10 / "main/inputs/c020/source-trace.jsonl", "fbf15681c383b570bc90cce55a67d09cd624265112d55ee7be4ed1e311c70df5"),
}
MODEL = "DeepSeek33BV3"
USER_STEERING = {
    "schema": "routecache_aiperf_capacity_user_steering_v1",
    "authorization": "2026-11-03: user explicitly authorized AIPerf1024-concurrency strict labelled50/50 single-pass retest after rejecting fixed-pool contamination",
    "capacity_selection": "Mock max-inflight and Gateway instance/queue capacities fixed1024; formal AIPerf closed-loop concurrency1024,65536 single-pass requests, no timed resampling",
    "source_module_path": r"E:\竞赛\aiperf-baseline-l3-c2-4096-20261103-100101\native_stack.py",
    "changes": {
        "mock.-max-inflight": {"value": "capacity tier"},
        "routing.max_concurrency_per_instance": {"value": "capacity tier"},
        "routing.queue.short_capacity": {"value": "capacity tier"},
        "routing.queue.long_capacity": {"value": "capacity tier"},
    },
    "unchanged": {"gateway_queue_max_wait_ms": 120000, "mock_rng_seed": 2026110101,
                  "mock_queue_slope_ms": 30, "mock_max_queue_delay_ms": 800,
                  "mock_base_latency_ms": 120, "mock_tpot_ms": 8,
                  "l3_max_concurrent_queries": 4, "l3_query_budget_ms": 1000,
                  "l3_score_threshold": 0.55, "l3_score_margin": 0.05},
    "prior_results": "retained under the original and v2 diagnostic roots; this module does not alter them",
}


def _sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _hidden_console():
    if os.name != "nt":
        return {"start_new_session": True}
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = subprocess.SW_HIDE
    return {"startupinfo": startup, "creationflags": subprocess.CREATE_NEW_CONSOLE | subprocess.CREATE_NEW_PROCESS_GROUP}


class NativeStack:
    def __init__(self, root: Path, capacity=2, base_name="native-stack"):
        self.capacity = capacity
        self.root = Path(root).resolve(strict=True)
        if not re.fullmatch(r"native-stack(?:-[a-z0-9]+)?", base_name):
            raise ValueError("unsafe native stack base name")
        self.base = self.root / base_name
        self.base.mkdir(exist_ok=False)
        self.yaml = YAML(typ="safe")
        self.yaml.default_flow_style = False
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.processes = []
        self._ports = {}
        self._reservations = {}
        self._secrets = []
        self._seen = set()
        self._lock = threading.RLock()
        self._arm = None
        self._dependencies_ready = False
        self._closed = False
        self._write(self.base / "user-steering.json", USER_STEERING)
        self._verify_assets()
        self.prepared = json.loads(ASSETS["prepared"][0].read_text(encoding="utf-8"))
        with ASSETS["business_template"][0].open(encoding="utf-8") as handle:
            self.template = self.yaml.load(handle)
        self.sources = [json.loads(line) for line in ASSETS["source_trace"][0].read_text(encoding="utf-8").splitlines()]
        if len(self.sources) != 4 or any(row.get("system") for row in self.sources):
            raise ValueError("frozen four-source trace contract changed")
        (self.base / "source-trace.jsonl").write_bytes(ASSETS["source_trace"][0].read_bytes())

    @property
    def capacity(self):
        return self._capacity

    @capacity.setter
    def capacity(self, value):
        if isinstance(value, bool) or not isinstance(value, int) or not 2 <= value <= 4096 or value & (value - 1):
            raise ValueError("capacity must be a power of two from 2 through 4096")
        if getattr(self, "_arm", None) is not None:
            raise RuntimeError("capacity cannot change while an arm is active")
        self._capacity = value

    def _inside(self, path):
        path = Path(path)
        if not path.is_absolute():
            path = self.root / path
        path = path.resolve()
        path.relative_to(self.root)
        return path

    def _redact(self, value):
        if isinstance(value, str):
            for secret in self._secrets:
                value = value.replace(secret, "[REDACTED]")
            return value
        if isinstance(value, dict):
            return {self._redact(str(k)): self._redact(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._redact(v) for v in value]
        return value

    def _write(self, path, value):
        path = self._inside(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x", encoding="utf-8") as handle:
            json.dump(self._redact(value), handle, ensure_ascii=False, indent=2)
            handle.write("\n")

    def _event(self, event, **fields):
        with self._lock, (self.base / "lifecycle.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(self._redact({"event": event, "unix_ns": time.time_ns(), **fields}), ensure_ascii=False) + "\n")
            handle.flush()

    def _verify_assets(self):
        rows = {}
        for role, (path, expected) in ASSETS.items():
            actual = _sha(path)
            rows[role] = {"path": str(path), "bytes": path.stat().st_size, "expected_sha256": expected, "sha256": actual, "match": actual == expected}
        self._write(self.base / "asset-verification.json", {"assets": rows, "llama_dll_hash_coverage": "not_verified", "unix_ns": time.time_ns()})
        if not all(row["match"] for row in rows.values()):
            raise ValueError("sealed asset SHA256 mismatch; see asset-verification.json")

    def _reserve(self, name):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            if os.name == "nt":
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            sock.bind(("127.0.0.1", 0))
            sock.listen(1)
        except BaseException:
            sock.close()
            raise
        self._ports[name] = sock.getsockname()[1]
        self._reservations[name] = sock
        return self._ports[name]

    def _release(self, names):
        for name in names:
            sock = self._reservations.pop(name, None)
            if sock is not None:
                sock.close()

    @staticmethod
    def _state(record):
        try:
            proc = psutil.Process(record["pid"])
            if abs(proc.create_time() - record["create_time"]) >= 0.001:
                return "identity_changed"
            return "alive" if proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE else "exited"
        except psutil.NoSuchProcess:
            return "exited"
        except psutil.AccessDenied:
            return "unknown"

    @staticmethod
    def _alive(record):
        return NativeStack._state(record) == "alive"

    def live_pids(self):
        result = set()
        for record in self.processes:
            if self._state(record) == "unknown":
                raise RuntimeError("owned process identity unreadable: " + str(record["pid"]))
            if self._alive(record):
                result.add(record["pid"])
                try:
                    record["children"] = [{"pid": p.pid, "create_time": p.create_time()}
                                          for p in psutil.Process(record["pid"]).children(recursive=True)]
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            result.update(child["pid"] for child in record.get("children", []) if self._alive(child))
            if any(self._state(child) == "unknown" for child in record.get("children", [])):
                raise RuntimeError("owned descendant identity unreadable")
        return sorted(result)

    def _spawn(self, name, argv, directory, ports=(), scope="dependency"):
        directory = self._inside(directory)
        directory.mkdir(parents=True, exist_ok=True)
        if _sha(argv[0]) != ASSETS[{"embedding": "llama", "reranker": "llama", "qdrant": "qdrant", "mock": "mock", "gateway": "gateway"}[name]][1]:
            raise ValueError("binary changed before launch: " + name)
        env = os.environ.copy()
        removed = [key for key in env if key.startswith("QDRANT__") or key.startswith("LLAMA_ARG_")]
        for key in removed:
            env.pop(key)
        temp = directory / "process-temp" / name
        temp.mkdir(parents=True, exist_ok=True)
        env.update(GOMAXPROCS="4", RUN_MODE="development", MAAS_GATEWAY_ENABLE_TEST_CACHE_FIXTURE="0",
                   L3_ACCEPT_LLAMA_DEVICE="cpu", L3_ACCEPT_LLAMA_THREADS="4", TEMP=str(temp), TMP=str(temp), TMPDIR=str(temp))
        self._event("PROCESS_PREPARED", name=name, argv=argv, cwd=str(directory), scope=scope,
                    removed_environment_keys=removed, ports={p: self._ports[p] for p in ports})
        self._release(ports)
        popen = subprocess.Popen([str(arg) for arg in argv], cwd=str(directory), env=env, stdin=subprocess.DEVNULL,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, **_hidden_console())
        captures = [LogCapture(popen.stdout, directory / (name + ".stdout.log.gz")),
                    LogCapture(popen.stderr, directory / (name + ".stderr.log.gz"))]
        try:
            created = psutil.Process(popen.pid).create_time()
        except psutil.Error:
            # Popen owns this exact process handle even if PID inspection fails.
            if popen.poll() is None:
                popen.terminate()
                popen.wait(timeout=5)
            for capture in captures:
                capture.finish()
            self._event("PROCESS_IDENTITY_FAILED", name=name, pid=popen.pid, exit_code=popen.poll())
            raise
        record = {"name": name, "pid": popen.pid, "create_time": created,
                  "popen": popen, "scope": scope, "directory": str(directory), "ports": list(ports), "stopped": False,
                  "captures": captures}
        self.processes.append(record)
        self._event("PROCESS_STARTED", name=name, pid=record["pid"], create_time=record["create_time"], scope=scope)
        return record

    def _request(self, url, body=None, api_key=None, timeout=15, method=None):
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = "Bearer " + api_key
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.http.open(request, timeout=timeout) as response:
                return response.status, dict(response.headers), response.read()
        except urllib.error.HTTPError as error:
            raw = error.read()
            raise RuntimeError(self._redact(f"HTTP {error.code} {url}: {raw[:1200].decode('utf-8', 'replace')}")) from None

    def _json(self, url, body=None, **kwargs):
        return json.loads(self._request(url, body, **kwargs)[2])

    def _wait(self, record, url, timeout=120):
        deadline = time.monotonic() + timeout
        last = "not ready"
        while time.monotonic() < deadline:
            if record["popen"].poll() is not None:
                raise RuntimeError(record["name"] + " exited before readiness")
            try:
                self._request(url, timeout=2)
                owned = {record["pid"]}
                owned.update(p.pid for p in psutil.Process(record["pid"]).children(recursive=True))
                listeners = [c for c in psutil.net_connections(kind="tcp") if c.status == psutil.CONN_LISTEN and c.laddr.port == int(url.split(":")[2].split("/")[0])]
                if not listeners or any(c.pid not in owned for c in listeners):
                    raise RuntimeError("listener ownership not proved")
                self._event("PROCESS_READY", name=record["name"], pid=record["pid"], url=url)
                return
            except (OSError, ValueError, RuntimeError, psutil.Error) as error:
                last = str(error)
                time.sleep(0.25)
        raise TimeoutError(self._redact(f"{record['name']} readiness timeout: {last}"))

    def start_dependencies(self):
        if self._closed or self._dependencies_ready:
            raise RuntimeError("dependencies already started or stack closed")
        directory = self.base / "dependencies"
        directory.mkdir()
        for name in ("qdrant_http", "qdrant_grpc", "embedding", "reranker"):
            self._reserve(name)
        config = {"log_level": "WARN", "service": {"enable_cors": False, "host": "127.0.0.1",
                  "http_port": self._ports["qdrant_http"], "grpc_port": self._ports["qdrant_grpc"]},
                  "storage": {"performance": {"max_optimization_threads": 2, "max_search_threads": 8},
                  "wal": {"wal_capacity_mb": 1, "wal_segments_ahead": 0}}, "telemetry_disabled": True}
        for key in ("storage_path", "snapshots_path", "temp_path"):
            path = directory / ("qdrant-" + key.removesuffix("_path"))
            path.mkdir()
            config["storage"][key] = str(path)
        path = directory / "qdrant.yaml"
        with path.open("x", encoding="utf-8") as handle:
            self.yaml.dump(config, handle)
        try:
            qdrant = self._spawn("qdrant", [str(ASSETS["qdrant"][0]), "--config-path", str(path)], directory,
                                  ("qdrant_http", "qdrant_grpc"))
            self._wait(qdrant, f"http://127.0.0.1:{self._ports['qdrant_http']}/healthz")
            for role in ("embedding", "reranker"):
                argv = list(self.prepared["commands"][role])
                argv[0] = str(ASSETS["llama"][0])
                argv[argv.index("-m") + 1] = str(ASSETS[role + "_model"][0])
                argv[argv.index("--port") + 1] = str(self._ports[role])
                proc = self._spawn(role, argv, directory, (role,))
                self._wait(proc, f"http://127.0.0.1:{self._ports[role]}/health")
            probe = self._json(f"http://127.0.0.1:{self._ports['embedding']}/v1/embeddings",
                               {"model": "BAAI/bge-small-zh-v1.5", "input": ["RouteCache startup dependency probe"]}, timeout=30)
            vector = probe["data"][0]["embedding"]
            valid = isinstance(vector, list) and len(vector) == 512 and all(isinstance(v, (int, float)) and math.isfinite(v) for v in vector)
            self._write(directory / "embedding-probe.json", {"valid": valid, "dimensions": len(vector),
                        "response_sha256": hashlib.sha256(json.dumps(probe, sort_keys=True).encode()).hexdigest(), "not_measured_traffic": True})
            if not valid:
                raise RuntimeError("embedding probe must return 512 finite vector elements")
            self._dependencies_ready = True
            self._write(directory / "ready.json", {"ports": self._ports, "cpu_threads_per_model": 4,
                        "gpu_layers": 0, "embedding_dimensions": 512, "unix_ns": time.time_ns()})
        except BaseException:
            self.close()
            raise

    def start_arm(self, arm, outdir: Path, case_id: str):
        arm = {"D": "baseline", "O": "l3"}.get(arm, arm)
        if self._closed or self._arm is not None or arm not in ("baseline", "l3"):
            raise RuntimeError("invalid arm, existing arm, or closed stack")
        if any(r["scope"] == "arm" and not r["stopped"] for r in self.processes):
            raise RuntimeError("previous owned arm processes still alive; refuse overlap")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", case_id):
            raise ValueError("unsafe case_id")
        if (case_id, arm) in self._seen:
            raise RuntimeError("case arm already consumed")
        if arm == "l3" and not self._dependencies_ready:
            raise RuntimeError("real L3 dependencies have not passed readiness")
        self._seen.add((case_id, arm))
        directory = self._inside(outdir) / "native"
        directory.mkdir(parents=True, exist_ok=False)
        api_key = "sk-jdiag-" + secrets.token_urlsafe(30)
        self._secrets.append(api_key)
        self._arm = {"arm": arm, "directory": directory, "case_id": case_id, "api_key": api_key, "primed": False}
        self._reserve("mock")
        try:
            argv = list(self.prepared["commands"]["mock"])
            argv[0] = str(ASSETS["mock"][0])
            argv[argv.index("-addr") + 1] = f"127.0.0.1:{self._ports['mock']}"
            argv[argv.index("-max-inflight") + 1] = str(self.capacity)
            if argv[argv.index("-rng-seed") + 1] != "2026110101":
                raise ValueError("frozen Mock seed changed")
            proc = self._spawn("mock", argv, directory, ("mock",), "arm")
            self._wait(proc, f"http://127.0.0.1:{self._ports['mock']}/health")
            endpoint = f"http://127.0.0.1:{self._ports['mock']}/v1/chat/completions"
            if arm == "l3":
                self._reserve("gateway")
                collection = "jm_" + re.sub(r"[^a-z0-9_]", "_", case_id.lower()) + "_" + secrets.token_hex(6)
                self._arm["collection"] = collection
                self._json(self._collection_url(), {"vectors": {"size": 512, "distance": "Cosine"},
                           "optimizers_config": {"default_segment_number": 1}, "wal_config": {"wal_capacity_mb": 1}}, method="PUT")
                config = copy.deepcopy(self.template)
                config["routing"]["max_concurrency_per_instance"] = self.capacity
                config["routing"]["queue"]["short_capacity"] = self.capacity
                config["routing"]["queue"]["long_capacity"] = self.capacity
                config["routing"]["queue"]["max_wait_ms"] = 120000
                config["server"]["listen"] = f"127.0.0.1:{self._ports['gateway']}"
                for model in config["models"]:
                    for endpoint_config in model["endpoints"]:
                        endpoint_config["url"] = f"http://127.0.0.1:{self._ports['mock']}"
                config["models"][0]["name"] = MODEL
                auth = config["auth"]
                old_keys = auth["api_keys"]
                new_keys = [api_key] + ["sk-jdiag-" + secrets.token_urlsafe(30) for _ in old_keys[1:]]
                admin_keys = ["sk-jdiag-admin-" + secrets.token_urlsafe(30) for _ in auth.get("admin_api_keys", [])]
                self._secrets.extend(new_keys[1:] + admin_keys)
                auth["key_tenants"] = {new: auth.get("key_tenants", {}).get(old, "test-tenant-a") for old, new in zip(old_keys, new_keys)}
                auth["api_keys"], auth["admin_api_keys"] = new_keys, admin_keys
                l3 = config["cache"]["l3"]
                l3["embedding"]["endpoint"] = f"http://127.0.0.1:{self._ports['embedding']}/v1/embeddings"
                l3["reranker"]["endpoint"] = f"http://127.0.0.1:{self._ports['reranker']}/rerank"
                l3["vector_store"]["address"] = f"http://127.0.0.1:{self._ports['qdrant_http']}"
                l3["vector_store"]["collection"] = collection
                private = directory / "private"
                private.mkdir()
                config_path = private / "gateway.yaml"
                with config_path.open("x", encoding="utf-8") as handle:
                    self.yaml.dump(config, handle)
                os.chmod(config_path, 0o600)
                self._write(directory / "gateway-config-redacted.json", config)
                self._write(directory / "gateway-config-binding.json", {"path": str(config_path), "sha256": _sha(config_path),
                            "source_template_sha256": ASSETS["business_template"][1], "contains_task_credentials": True,
                            "user_steering": USER_STEERING})
                argv = list(self.prepared["commands"]["gateway-business"])
                argv[0] = str(ASSETS["gateway"][0])
                argv[argv.index("-config") + 1] = str(config_path)
                proc = self._spawn("gateway", argv, directory, ("gateway",), "arm")
                self._wait(proc, f"http://127.0.0.1:{self._ports['gateway']}/healthz")
                self._wait(proc, f"http://127.0.0.1:{self._ports['gateway']}/readyz")
                endpoint = f"http://127.0.0.1:{self._ports['gateway']}/v1/chat/completions"
            self._arm["endpoint"] = endpoint
            self._write(directory / "ready.json", {"arm": arm, "case_id": case_id, "endpoint": endpoint, "model": MODEL,
                        "collection": self._arm.get("collection"), "ports": self._ports, "mock_seed": 2026110101,
                        "gateway_instance_cap": self.capacity if arm == "l3" else None, "mock_inflight_cap": self.capacity,
                        "gateway_queue_short_capacity": self.capacity if arm == "l3" else None,
                        "gateway_queue_long_capacity": self.capacity if arm == "l3" else None,
                        "gateway_queue_max_wait_ms": 120000 if arm == "l3" else None})
            return {"endpoint": endpoint, "api_key": api_key, "model": MODEL}
        except BaseException:
            self.stop_arm()
            raise

    def _collection_url(self):
        return f"http://127.0.0.1:{self._ports['qdrant_http']}/collections/{self._arm['collection']}"

    def prime(self, arm):
        arm = {"D": "baseline", "O": "l3"}.get(arm, arm)
        if not self._arm or self._arm["arm"] != arm or self._arm["primed"]:
            raise RuntimeError("wrong or already primed arm")
        self._arm["primed"] = True  # A failed prime is retained, never silently replayed.
        directory = self._arm["directory"] / "prime"
        directory.mkdir()
        rows = []
        try:
            for index, source in enumerate(self.sources, 1):
                body = {"model": MODEL, "messages": [{"role": "user", "content": source["prompt"]}],
                        "temperature": 0, "max_tokens": source["max_tokens"], "stream": source["stream"]}
                started = time.monotonic()
                status, headers, raw = self._request(self._arm["endpoint"], body, self._arm["api_key"], timeout=45)
                with gzip.open(directory / f"source-{index:02d}-response.sse.gz", "xb") as handle:
                    handle.write(raw)
                complete = b"data: [DONE]" in raw
                rows.append({"source_i": source["i"], "intent_id": source["intent_id"], "request": body, "status": status,
                             "elapsed_seconds": time.monotonic() - started, "response_bytes": len(raw),
                             "response_sha256": hashlib.sha256(raw).hexdigest(), "sse_done": complete})
                self._write(directory / f"source-{index:02d}.json", rows[-1])
                if not complete:
                    raise RuntimeError("source prime response missing SSE DONE")
            convergence = {"not_applicable": arm == "baseline"}
            if arm == "l3":
                time.sleep(3)
                deadline, previous, stable = time.monotonic() + 30, None, 0
                observed = []
                while time.monotonic() < deadline:
                    info = self._json(self._collection_url())["result"]
                    count = info.get("points_count")
                    observed.append({"unix_ns": time.time_ns(), "points_count": count})
                    stable = stable + 1 if count is not None and count == previous else 0
                    previous = count
                    if isinstance(count, int) and count >= 4 and stable >= 3:
                        break
                    time.sleep(1)
                convergence = {"observations": observed, "stable": stable >= 3, "points_at_least_four": isinstance(previous, int) and previous >= 4,
                               "per_intent_profile_coverage": "not_proved_by_point_count"}
                self._write(directory / "profile-convergence.json", convergence)
                if not convergence["stable"] or not convergence["points_at_least_four"]:
                    raise RuntimeError("source profile convergence not observed")
            result = {"arm": arm, "source_requests": len(rows), "success": True, "not_measured_traffic": True,
                      "no_64_request_warmup": True, "convergence": convergence}
            self._write(directory / "result.json", result)
            return result
        except BaseException as error:
            self._write(directory / "failure.json", {"success": False, "completed_source_requests": len(rows), "error": str(error), "not_measured_traffic": True})
            raise

    def snapshot(self, outdir: Path, tag):
        if not self._arm or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", tag):
            raise RuntimeError("snapshot requires active arm and safe tag")
        directory = self._inside(outdir) / "native-snapshots" / tag
        directory.mkdir(parents=True, exist_ok=False)
        urls = {"mock-status": f"http://127.0.0.1:{self._ports['mock']}/admin/status",
                "mock-metrics": f"http://127.0.0.1:{self._ports['mock']}/metrics"}
        if self._arm["arm"] == "l3":
            urls.update({"gateway-metrics": f"http://127.0.0.1:{self._ports['gateway']}/metrics",
                         "collection": self._collection_url(),
                         "qdrant-metrics": f"http://127.0.0.1:{self._ports['qdrant_http']}/metrics"})
        result = {"unix_ns": time.time_ns(), "arm": self._arm["arm"], "live_pids": self.live_pids(), "observations": {}}
        for name, url in urls.items():
            try:
                status, headers, raw = self._request(url, timeout=10)
                path = directory / (name + ".txt")
                path.write_text(self._redact(raw.decode("utf-8", "replace")), encoding="utf-8")
                result["observations"][name] = {"status": status, "path": str(path), "sha256": _sha(path)}
            except Exception as error:
                result["observations"][name] = {"error": self._redact(str(error))}
        self._write(directory / "snapshot.json", result)
        return result

    def _ctrl_break(self, pid):
        # Attach a hidden helper to this owned independent console only. The
        # helper catches the event itself; group 0 cannot target other consoles.
        script = """import ctypes,sys,time
k=ctypes.WinDLL('kernel32',use_last_error=True)
Handler=ctypes.WINFUNCTYPE(ctypes.c_bool,ctypes.c_uint)
h=Handler(lambda event: True)
k.FreeConsole()
if not k.AttachConsole(int(sys.argv[1])): sys.exit(2)
k.SetConsoleCtrlHandler(h,True)
ok=k.GenerateConsoleCtrlEvent(1,0)
time.sleep(.15)
k.FreeConsole()
sys.exit(0 if ok else 3)
"""
        if os.name != "nt":
            os.kill(pid, __import__("signal").SIGINT)
            return 0
        return subprocess.run([sys.executable, "-c", script, str(pid)], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              timeout=5, **_hidden_console()).returncode

    def _stop(self, record):
        if record["stopped"]:
            return
        receipt = {"name": record["name"], "pid": record["pid"], "create_time": record["create_time"],
                   "forced": False, "semantic_drained": "unverified", "unix_ns": time.time_ns()}
        descendants = record.get("children", [])
        try:
            if self._alive(record):
                descendants = [{"pid": p.pid, "create_time": p.create_time()} for p in psutil.Process(record["pid"]).children(recursive=True)]
                record["children"] = descendants
                try:
                    receipt["ctrl_break_helper_exit"] = self._ctrl_break(record["pid"])
                except Exception as error:
                    receipt["ctrl_break_error"] = str(error)
                try:
                    record["popen"].wait(timeout=15)
                except subprocess.TimeoutExpired:
                    if self._alive(record):
                        receipt["forced"] = True
                        psutil.Process(record["pid"]).terminate()
            for child in reversed(descendants):
                if self._alive(child):
                    receipt["forced"] = True
                    psutil.Process(child["pid"]).terminate()
            psutil.wait_procs([psutil.Process(child["pid"]) for child in descendants if self._alive(child)], timeout=5)
            try:
                record["popen"].wait(timeout=5)
            except subprocess.TimeoutExpired:
                receipt["still_alive"] = True
            receipt["exit_code"] = record["popen"].poll()
            receipt["surviving_owned_pids"] = [r["pid"] for r in [record, *descendants] if self._alive(r)]
        except (OSError, psutil.Error) as error:
            receipt["stop_error"] = str(error)
        receipt["surviving_owned_pids"] = [r["pid"] for r in [record, *descendants] if self._alive(r)]
        receipt["unknown_owned_pids"] = [r["pid"] for r in [record, *descendants] if self._state(r) == "unknown"]
        record["stopped"] = not receipt["surviving_owned_pids"] and not receipt["unknown_owned_pids"]
        receipt["log_capture"] = []
        for capture in record.get("captures", []):
            try:
                receipt["log_capture"].append(capture.finish())
            except RuntimeError as error:
                receipt["log_capture"].append(capture.status())
                receipt["log_capture_failure"] = str(error)
        self._event("PROCESS_STOPPED", **receipt)
        return receipt

    def stop_arm(self):
        if self._arm is None:
            return
        current = self._arm
        receipts = []
        try:
            for record in reversed(self.processes):
                if record["scope"] == "arm" and not record["stopped"]:
                    receipts.append(self._stop(record))
            self._write(current["directory"] / "closed.json", {"arm": current["arm"], "case_id": current["case_id"],
                        "process_exits": receipts, "semantic_drained": "unverified", "collection_retained": current.get("collection")})
            if any(receipt and (receipt.get("surviving_owned_pids") or receipt.get("unknown_owned_pids") or receipt.get('log_capture_failure')) for receipt in receipts):
                raise RuntimeError("owned arm closure or lossless capture incomplete; no next arm may start")
        finally:
            self._release(("mock", "gateway"))
            self._ports.pop("mock", None)
            self._ports.pop("gateway", None)
            self._arm = None

    def close(self):
        if self._closed:
            return
        try:
            self.stop_arm()
        finally:
            for record in reversed(self.processes):
                if not record["stopped"]:
                    self._stop(record)
            self._release(tuple(self._reservations))
            self._closed = all(record["stopped"] for record in self.processes)
            self._event("STACK_CLOSED" if self._closed else "STACK_CLOSE_INCOMPLETE",
                        process_states=[{"pid": record["pid"], "state": self._state(record), "stopped": record["stopped"]}
                                        for record in self.processes], semantic_drained="unverified")
            if not self._closed:
                raise RuntimeError("owned processes remain alive or UNKNOWN after cleanup")
            if any(capture.status()['alive'] or capture.status()['error']
                   for record in self.processes for capture in record.get('captures', [])):
                raise RuntimeError('Lossless native log capture incomplete after cleanup')

