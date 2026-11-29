"""Isolated four-Mock acceptance. Uses only the Python standard library."""
import argparse
import io
import json
import os
import pathlib
import re
import signal
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ADMIN = "cockpit-e2e-control-fixture-32"
BIZ = "gateway-business-fixture-20261127"
GW_ADMIN = "gateway-admin-fixture-20261127"
DIRECT = "direct-auth-fixture-20261127"
INLINE = "inline-secret-fixture-20261127"
MODEL = "cockpit-mock"
CLIENT = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(url, method="GET", data=None, token=None, headers=None, want=200, timeout=8):
    req = urllib.request.Request(url, method=method, headers=headers or {})
    if token is not None:
        req.add_header("X-Cockpit-Admin-Token", token)
    if data is not None:
        req.add_header("Content-Type", "application/json")
        req.data = json.dumps(data, ensure_ascii=False).encode("utf-8")
    try:
        response = CLIENT.open(req, timeout=timeout)
    except urllib.error.HTTPError as err:
        response = err
    with response:
        body = response.read()
        if response.code != want:
            raise AssertionError(f"{method} {url} expected {want}, got {response.code}: {body[:700]!r}")
        return body, dict(response.headers)


def unpack(*args, **kwargs):
    return json.loads(http(*args, **kwargs)[0])


def wait_until(check, timeout=16):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, AssertionError) as err:
            last = err
        time.sleep(0.08)
    raise AssertionError(f"condition timeout: {last}")


def free_ports(count):
    reserved = [socket.socket(socket.AF_INET, socket.SOCK_STREAM) for _ in range(count)]
    try:
        for item in reserved:
            item.bind(("127.0.0.1", 0))
        return [item.getsockname()[1] for item in reserved]
    finally:
        for item in reserved:
            item.close()


class HealthFixture(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/health":
            self.send_error(404)
            return
        data = b'{"status":"ok","ready":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_):
        pass


class RedisFixture(socketserver.StreamRequestHandler):
    def handle(self):
        while array := self.rfile.readline():
            if not array.startswith(b"*"):
                return
            args = []
            for _ in range(int(array[1:])):
                length = int(self.rfile.readline()[1:])
                args.append(self.rfile.read(length + 2)[:-2])
            command = args[0].upper()
            if command == b"HELLO":
                self.wfile.write(b"-ERR unknown command HELLO\r\n")
            elif command == b"PING":
                self.wfile.write(b"+PONG\r\n")
            elif command == b"MODULE" and args[1].upper() == b"LIST":
                self.wfile.write(b"*1\r\n*2\r\n$4\r\nname\r\n$6\r\nsearch\r\n")
            elif command in {b"CLIENT", b"AUTH", b"SELECT"}:
                self.wfile.write(b"+OK\r\n")
            else:
                self.wfile.write(b"-ERR fixture command unavailable\r\n")


def gateway_yaml(gw, origins):
    endpoints = "\n".join(f"      - id: origin-{i}\n        url: {url}\n        weight: 1\n        metrics_adapter: vllm" for i, url in enumerate(origins))
    return f"""server:
  listen: 127.0.0.1:{gw}
auth:
  api_keys: ["{BIZ}", "{INLINE}"]
  admin_api_keys: ["{GW_ADMIN}"]
models:
  - name: {MODEL}
    backend_model: {MODEL}
    max_context: 32768
    cache_revision: cockpit-e2e
    endpoints:
{endpoints}
logging:
  level: info
  access_log: true
metrics:
  enabled: true
  latency_phases:
    enabled: true
    capacity: 256
collector:
  health_interval_ms: 300
  metrics_interval_ms: 200
routing:
  max_concurrency_per_instance: 32
  kv_capacity_tokens: 65536
  kv_soft_limit: 0.75
  kv_hard_limit: 0.92
cache:
  enabled: true
  strict_completion: true
  allow_length_finish_reason: true
  singleflight:
    delivery_mode: complete_replay
  l1:
    shards: 16
    max_entries: 1024
    max_bytes: 16777216
    max_entry_bytes: 262144
    ttl_seconds: 120
"""


def sse(b):
    events = []
    for record in b.decode("utf-8").split("\n\n"):
        match = re.fullmatch(r"event: ([^\n]+)\ndata: (.*)", record, flags=re.S)
        if match:
            events.append((match[1], json.loads(match[2])))
    return events


def logs_snapshot(base):
    with CLIENT.open(base + "/api/events", timeout=1.5) as response:
        for _ in range(12):
            line = response.readline()
            if line == b"event: logs\n":
                return json.loads(response.readline().split(b":", 1)[1])
    return []


def start_process(args, tmp, key):
    flags, si = 0, None
    if os.name == "nt":
        flags = subprocess.CREATE_NEW_CONSOLE | subprocess.CREATE_NEW_PROCESS_GROUP
        si = subprocess.STARTUPINFO()
        si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        si.wShowWindow = subprocess.SW_HIDE
    log = (tmp / f"{key}.log").open("wb")
    try:
        return subprocess.Popen([str(x) for x in args], cwd=tmp, stdin=subprocess.DEVNULL,
                                stdout=log, stderr=subprocess.STDOUT, creationflags=flags, startupinfo=si)
    finally:
        log.close()


def stop_process(proc, cockpit):
    if proc.poll() is not None:
        return proc.returncode, False
    forced = False
    try:
        if os.name == "nt":
            subprocess.run([str(cockpit), "--internal-console-break", str(proc.pid)],
                           check=True, timeout=4, creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=15)
    except (OSError, subprocess.SubprocessError):
        forced = True
        proc.kill()
        proc.wait(timeout=5)
    return proc.returncode, forced


def sockets(ports):
    if os.name == "nt":
        raw = subprocess.check_output(["netstat", "-ano", "-p", "tcp"], text=True)
        entries = []
        for line in raw.splitlines():
            cols = line.split()
            if len(cols) == 5 and cols[0] == "TCP":
                if any(addr.rsplit(":", 1)[-1] in ports for addr in cols[1:3]):
                    entries.append({"state":cols[3],"local":cols[1],"peer":cols[2],"pid":int(cols[4])})
        return entries
    entries = []
    for path in ("/proc/net/tcp", "/proc/net/tcp6"):
        for line in pathlib.Path(path).read_text(encoding="ascii").splitlines()[1:]:
            _, local, peer, state, *_ = line.split()
            if any(str(int(addr.split(":")[-1], 16)) in ports for addr in (local, peer)):
                entries.append({"state":{"0A":"LISTENING","08":"CLOSE_WAIT","06":"TIME_WAIT"}.get(state,state),
                                "local":local,"peer":peer})
    return entries


def pid_alive(pid):
    if os.name != "nt":
        return pathlib.Path("/proc", str(pid)).is_dir()
    import ctypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.restype = ctypes.c_void_p
    query = kernel.OpenProcess(0x1000, 0, pid)
    if not query:
        return ctypes.get_last_error() == 5
    exit_code = ctypes.c_ulong()
    try:
        return not kernel.GetExitCodeProcess(ctypes.c_void_p(query), ctypes.byref(exit_code)) or exit_code.value == 259
    finally:
        kernel.CloseHandle(ctypes.c_void_p(query))


def exercise(args, tmp, evidence, receipt):
    ports = free_ports(8)
    m_ports, gateway_port, cockpit_port, redis_port, sidecar_port = ports[:4], *ports[4:]
    origin_urls = [f"http://127.0.0.1:{p}" for p in m_ports]
    gw = f"http://127.0.0.1:{gateway_port}"
    base = f"http://127.0.0.1:{cockpit_port}"
    cfg = tmp / "gateway.yaml"
    cfg.write_text(gateway_yaml(gateway_port, origin_urls), encoding="utf-8")
    runs = tmp / "cockpit-runs"
    trace = tmp / "local.jsonl"
    trace.write_text("\n".join(json.dumps({"i":i,"at_ms":20*i,"kind":"new","prompt":f"fixture {i}","max_tokens":12,"stream":True}) for i in range(10)), encoding="utf-8")

    owned = []
    fixtures = [
        socketserver.ThreadingTCPServer(("127.0.0.1", redis_port), RedisFixture),
        ThreadingHTTPServer(("127.0.0.1", sidecar_port), HealthFixture),
    ]
    for fixture in fixtures:
        fixture.daemon_threads = True
        threading.Thread(target=fixture.serve_forever, daemon=True).start()

    def request(path, method="GET", data=None, **more):
        return http(base + path, method, data, **more)

    def get(path):
        return unpack(base + path)

    def change(path, data=None, method="POST", **more):
        return unpack(base + path, method, data, token=ADMIN, **more)

    def job_end():
        j = get("/api/benchmark")
        return j if j["status"] in {"done", "failed", "aborted"} else None

    def demo(preset):
        raw, _ = request("/api/chat", "POST", {"preset":preset}, token=ADMIN)
        events = sse(raw)
        assert any(k == "text" and v for k,v in events)
        rows = [v for k,v in events if k == "result"]
        assert len(rows) == (2 if preset=="prefix" else 1)
        return rows[0]

    paths = ["/", "/app.css", "/app.js", "/favicon.svg"]
    try:
        for i, port in enumerate(m_ports):
            owned.append((f"origin-{i}",start_process([args.mock,"-addr",f"127.0.0.1:{port}","-node-id",f"origin-{i}",
                                                       "-model-name",MODEL,"-base-latency-ms","45","-tpot-ms","4","-tokens-min","24","-tokens-max","24",
                                                       "-kv-pool-tokens",str(65536+i*16384),"-max-inflight","96","-tpot-batch-profile","none"],
                                                      tmp,f"mock-{i}")))
        for url in origin_urls:
            wait_until(lambda: unpack(url+"/health")["status"] == "ok")
        ctl = start_process([args.cockpit,"--listen",f"127.0.0.1:{cockpit_port}","--project-root",tmp,
                             "--gateway",args.gateway,"--config",cfg,"--runs-dir",runs,"--admin-token",ADMIN],tmp,"cockpit")
        owned.append(("cockpit",ctl))
        receipt["pids"] = {name:proc.pid for name,proc in owned}
        receipt["ports"] = ports
        wait_until(lambda: request("/")[0])
        for path in paths:
            data, headers = request(path)
            assert data and "connect-src 'self'" in headers["Content-Security-Policy"]
            assert not re.search(rb"""(?:src|href)\s*=\s*["'](?:https?:)?//""", data)
        assert b'type="password"' in request("/")[0]
        receipt["static_paths"] = paths
        request("/api/gateway/start","POST",want=401)
        request("/api/gateway/start","POST",token=ADMIN,headers={"Origin":"http://example.invalid"},want=403)
        receipt["auth"] = {"anonymous_write":401,"cross_origin_write":403}
        initial=get("/api/settings")["site"]
        config={
            **initial,"gateway":gw,"model":MODEL,
            "origins":[{"id":f"origin-{i}","url":url} for i,url in enumerate(origin_urls)],
            "redis":f"127.0.0.1:{redis_port}","embedding":f"http://127.0.0.1:{sidecar_port}/v1/embeddings",
            "reranker":f"http://127.0.0.1:{sidecar_port}/rerank",
            "gateway_key":BIZ,"gateway_admin_key":GW_ADMIN,"direct_key":DIRECT,"redis_key":"redis-secret-fixture-32",
        }
        change("/api/settings",config,"PUT")
        for key in (BIZ,GW_ADMIN,DIRECT,INLINE,ADMIN):
            assert key.encode() not in request("/api/settings")[0]
        for profile in ("main","compat","cpu"):
            saved=change("/api/config",{"template":profile},"PUT")
            assert saved["template"]==profile and pathlib.Path(saved["managed_config"]).is_file()
        saved=change("/api/config",{"template":"file","fields":{"routing.kv_capacity_tokens":65536}},"PUT")
        assert saved["fields"]["routing.kv_capacity_tokens"]==65536
        change("/api/config",{"fields":{"routing.affinity_queue_spill.sticky_secondary":True}},"PUT",want=422)
        assert get("/api/config")["managed_config"]==saved["managed_config"]
        receipt["configuration"]={"templates":["main","compat","cpu"],"rejected_check_config":422,"source_intact":cfg.read_text(encoding="utf-8")==gateway_yaml(gateway_port,origin_urls)}
        assert receipt["configuration"]["source_intact"]
        started=change("/api/gateway/start")
        first_pid=started["process"]["pid"]
        assert started["process"]["running"]
        receipt["pids"]["gateway_initial"]=first_pid
        ready=get("/api/preflight")
        assert ready["recommended_kv_capacity_tokens"]==65536 and ready["context_target"]==32768
        assert len(ready["origins"])==4 and all(n["kind"]=="mock" and n["healthy"] for n in ready["origins"])
        assert [n["kv_capacity_tokens"] for n in ready["origins"]]==[65536,81920,98304,114688]
        assert all(n["status"]=="warn" and n["http_status"]==404 for n in ready["rows"] if n["id"].startswith("origin-") and n["id"].endswith("-models"))
        assert all(row["status"]=="ok" for row in ready["rows"] if row["id"] in {"redis","bge","qwen","gateway-admin-models","gateway-ready","gateway-health","gateway-models"})
        receipt["preflight"]=ready
        change("/api/origins/origin-1/down")
        http(origin_urls[1]+"/health",want=503)
        change("/api/origins/origin-1/up")
        unpack(origin_urls[1]+"/health")
        change("/api/origins/origin-1/reset")
        change("/api/gateway/reset-cache")
        change("/api/gateway/reset-instances")
        get("/api/monitor")
        anchor=demo("anchor")
        assert anchor["sample"]["ok"] and anchor["sample"]["cache_status"]=="MISS",anchor
        wait_until(lambda:get("/api/gateway/details/cache")["stores"]>=1)
        repeated=demo("repeat")
        assert repeated["sample"]["ok"] and repeated["sample"]["cache_status"]=="HIT",repeated
        assert repeated["sample"]["cache_layer"] in {"L1","L2"},repeated
        receipt["chat"]={"anchor":anchor,"repeat":repeated}
        time.sleep(1.05)
        mon=get("/api/monitor")
        assert all(value=="ok" for value in mon["sources"].values()),mon["sources"]
        assert len(mon["replicas"])==4 and mon["prometheus"]["requests_total"]>=2
        assert mon["debug"]["cache"]["hits"]>=1 and mon["debug"]["pressure"]["in_flight"]==0
        receipt["monitor"]={"sources":mon["sources"],"prometheus":mon["prometheus"],"point":mon["point"],
                            "instances":[n["id"] for n in mon["replicas"]],"pressure_inflight":mon["debug"]["pressure"]["in_flight"]}
        assert mon["point"]["rps"] and mon["point"]["ttft_p99_ms"] and mon["point"]["tpot_ms"],receipt["monitor"]
        assert mon["point"]["hit_rates"][0]>0 or mon["point"]["hit_rates"][1]>0,mon["point"]
        phase=get("/api/gateway/details/latency-phases")
        assert {"enabled","samples","ttft","tpot"}.issubset(phase),phase.keys()
        receipt["latency_phase_keys"]=sorted(phase)
        pair={"kind":"pair","mode":"open","workload":"generated","rps":10,"concurrency":8,
              "duration_seconds":2,"warmup_seconds":1,"drain_seconds":3,"repeat_percent":50,"max_tokens":12}
        j=change("/api/benchmark",pair,want=202)
        run=wait_until(job_end)["result"]
        assert run["id"]==j["id"] and run["status"]=="done",run
        assert [m["name"] for m in run["arms"]]==["Direct","Gateway"]
        assert all(m["offered"]==m["success"]==20 and not m["drain_timed_out"] for m in run["arms"]),run
        assert run["comparison"]["same_inputs"] and run["comparison"]["isolation_confirmed"]
        assert run["comparison"]["paired_origin_samples"]>0
        report="/api/runs/"+run["id"]
        md,_=request(report+"/report.md")
        evidence_zip,_=request(report+"/evidence.zip")
        assert "D12" in md.decode("utf-8") and "30/20" in md.decode("utf-8")
        with zipfile.ZipFile(io.BytesIO(evidence_zip)) as zipf:
            assert zipf.testzip() is None
            assert set(zipf.namelist())=={"summary.json","comparison.csv","report.md","config.yaml","requests.jsonl","run-logs.jsonl"}
            for name in zipf.namelist():
                content=zipf.read(name)
                assert all(key.encode() not in content for key in (BIZ,GW_ADMIN,DIRECT,INLINE,ADMIN,config["redis_key"])),name
            rows=[json.loads(line) for line in zipf.read("requests.jsonl").splitlines()]
            assert len([o for o in rows if not o["warmup"]])==40
        (evidence/"sample-pair.zip").write_bytes(evidence_zip)
        receipt["pair"]=run
        for task,key in [
            ({**pair,"workload":"local","trace_path":str(trace),"mode":"closed","warmup_seconds":0},"closed_frozen"),
            ({**pair,"workload":"embedded","use_trace_timing":True,"warmup_seconds":0},"open_frozen"),
            ({"kind":"knee","origin":"origin-0","levels":[1,2],"duration_seconds":1,"warmup_seconds":0,"drain_seconds":3,"max_tokens":16},"knee"),
        ]:
            change("/api/benchmark",task,want=202)
            finished=wait_until(job_end)["result"]
            assert finished["status"]=="done" and len(finished["arms"])==2,finished
            if key=="knee":
                assert finished["recommended_concurrency"] in {1,2}
            else:
                assert finished["trace_sha256"] and finished["comparison"]["same_inputs"],finished
            receipt[key]=finished
        j=change("/api/benchmark",{**pair,"duration_seconds":20,"warmup_seconds":0},want=202)
        wait_until(lambda:get("/api/benchmark")["phase"].endswith("发压"))
        time.sleep(.27)
        stopping=change("/api/benchmark/stop",want=202)
        assert stopping["status"]=="stopping"
        stop_run=wait_until(job_end)["result"]
        assert stop_run["id"]==j["id"] and stop_run["status"]=="aborted"
        assert len(stop_run["arms"])==1 and not stop_run["arms"][0]["drain_timed_out"],stop_run
        receipt["stopped_run"]=stop_run
        assert len(get("/api/runs")["runs"])==5
        assert change("/api/baseline",{"id":run["id"]},"PUT")["baseline_id"]==run["id"]
        assert get(report)["id"]==run["id"]
        assert get("/api/runs")["baseline_id"]==run["id"]
        if args.browser_test:
            from browser_check import validate_browser
            def browser_traffic():
                for i in range(12):
                    demo("repeat" if i % 3 else "anchor")
                    time.sleep(.10)
            receipt["browser"]=validate_browser(args.browser_test,base,tmp,evidence,browser_traffic)
        restarted=change("/api/gateway/restart")["process"]
        receipt["pids"]["gateway_restarted"]=restarted["pid"]
        assert restarted["running"] and restarted["pid"] != first_pid
        assert not change("/api/gateway/stop")["process"]["running"]
        receipt["gateway_lifecycle"]={"start":True,"restart":True,"graceful_stop":True}
        receipt["status"]="PASS"
    finally:
        try:
            lines = logs_snapshot(base)
            if lines:
                (evidence/"managed-gateway-logs.json").write_text(json.dumps(lines,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
        except (OSError, ValueError):
            pass
        exits={}
        for name, proc in reversed(owned):
            code, forced=stop_process(proc,args.cockpit)
            exits[name]={"pid":proc.pid,"exit_code":code,"forced":forced}
        for fixture in fixtures:
            fixture.shutdown()
            fixture.server_close()
        owned_ports={str(v) for v in ports}
        if "browser" in receipt:
            owned_ports.add(str(receipt["browser"]["debug_port"]))
            receipt["pids"]["chromium"]=receipt["browser"]["pid"]
        busy={"LISTENING","CLOSE_WAIT","ESTABLISHED","05","01","08","0A"}
        wait_until(lambda:not any(row["state"] in busy for row in sockets(owned_ports)),timeout=8)
        final=sockets(owned_ports)
        receipt["cleanup"]={"exits":exits,"listen":sum(row["state"]=="LISTENING" for row in final),
                            "close_wait":sum(row["state"]=="CLOSE_WAIT" for row in final),
                            "time_wait":sum(row["state"]=="TIME_WAIT" for row in final),
                            "remaining_test_pids":[pid for pid in receipt.get("pids",{}).values() if pid_alive(pid)]}
        assert not receipt["cleanup"]["remaining_test_pids"]
        assert all(exit["exit_code"]==0 and not exit["forced"] for exit in exits.values()),exits
        for log in (tmp/"cockpit.log",*(tmp/f"mock-{i}.log" for i in range(4))):
            if log.exists():
                (evidence/log.name).write_bytes(log.read_bytes())


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for k in ("cockpit","gateway","mock","output"):
        parser.add_argument("--" + k, type=pathlib.Path, required=True)
    parser.add_argument("--browser-test",type=pathlib.Path,help="optional Chromium executable")
    args=parser.parse_args()
    for k in ("cockpit","gateway","mock","output"):
        setattr(args,k,getattr(args,k).resolve())
    args.output.mkdir(parents=True,exist_ok=True)
    receipt={"status":"FAIL","platform":os.name,"fixture_sidecars":True,
             "started":datetime.now(timezone(timedelta(hours=8))).isoformat()}
    try:
        with tempfile.TemporaryDirectory(prefix="routecache-cockpit-e2e-") as tmp:
            exercise(args,pathlib.Path(tmp),args.output,receipt)
    except Exception as exc:
        receipt["status"]="FAIL"
        receipt["error"]=str(exc)
        raise
    finally:
        (args.output/"e2e.json").write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    print("PASS | static, auth, preflight, monitor, SSE, pair, frozen, knee, drain, evidence, cleanup")


if __name__=="__main__":
    main()
