"""Offline L3 service and accelerator probes shared by deployment and retest."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import threading
import time
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


TOOLS = (
    ("ppu-smi", "ppu", "uuid", "used_ppu_memory"),
    ("nvidia-smi", "gpu", "gpu_uuid", "used_gpu_memory"),
)
REDIS_STACK_MIN_BYTES = 8 * (1 << 30)


def smi_rows(binary, query):
    result = subprocess.run(
        [binary, query, "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=5, check=True,
    )
    return [[field.strip() for field in row] for row in csv.reader(result.stdout.splitlines()) if row]


def memory_mib(value):
    match = re.fullmatch(r"(\d+)(?:\s+MiB)?", value)
    return int(match[1]) if match else None


def devices_for(device):
    for tool, kind, _, _ in TOOLS:
        binary = shutil.which(tool)
        if not binary:
            continue
        try:
            rows = smi_rows(binary, f"--query-{kind}=index,uuid,name,memory.used,memory.total")
        except (OSError, subprocess.SubprocessError):
            continue
        devices = [
            {"index": int(index), "uuid": uuid, "name": name,
             "used_memory_mib": memory_mib(used), "total_memory_mib": memory_mib(total)}
            for index, uuid, name, used, total in (row for row in rows if len(row) == 5)
            if index.isdecimal() and uuid and (device is None or device in (index, uuid))
        ]
        if devices:
            yield tool, binary, {value["uuid"]: value for value in devices}


def process_stat(pid):
    # The command name in /proc/PID/stat can contain whitespace and parentheses.
    try:
        fields = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
        if fields[0] != "Z":
            return int(fields[1]), int(fields[19])
    except (OSError, IndexError, ValueError):
        pass
    return None


def process_command(pid):
    args = (Path("/proc") / str(pid) / "cmdline").read_bytes().decode(errors="replace").split("\0")
    omit = False
    for index, arg in enumerate(args):
        name, sep, _ = arg.partition("=")
        if omit:
            args[index] = "[redacted]"
            omit = False
        elif name in {"--api-key", "--token", "--hf-token", "--password"}:
            omit = not sep
            if sep:
                args[index] = name + "=[redacted]"
    return [arg for arg in args if arg]


def is_process_or_child(pid, root):
    while pid > 1:
        if pid == root:
            return True
        stat = process_stat(pid)
        if stat is None or stat[0] == pid:
            return False
        pid = stat[0]
    return False


def listening_process(pid, url):
    parsed = urlsplit(url)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    proc = Path("/proc")
    sockets = set()
    for protocol in ("tcp", "tcp6"):
        try:
            lines = (proc / str(pid) / "net" / protocol).read_text().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            if len(fields) > 9 and fields[3] == "0A" and fields[1].endswith(f":{port:04X}"):
                sockets.add(f"socket:[{fields[9]}]")
    visited, pending = set(), [pid] if sockets else []
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        node = proc / str(current)
        for fd in (node / "fd").glob("*"):
            try:
                if str(fd.readlink()) in sockets:
                    return current
            except OSError:
                continue
        for children in (node / "task").glob("*/children"):
            try:
                pending.extend(int(child) for child in children.read_text().split())
            except OSError:
                continue
    return None


def audit_reranker(pid, url, device=None, expected_start=None, allow_cpu_fallback=False):
    evidence = {
        "reranker_pid": pid, "reranker_url": url, "reranker_command_line": [],
        "process_start_ticks": None, "listener_pid": None, "matching_compute_process": [], "device_usage": [],
        "measured_at": datetime.now(timezone.utc).isoformat(), "tool": None, "gpu_verified": False,
        "allow_cpu_fallback": allow_cpu_fallback,
    }
    stat = process_stat(pid) if type(pid) is int and pid > 1 else None
    if stat is None or expected_start is not None and stat[1] != expected_start:
        evidence["error"] = "reranker PID is missing, stale, or outside the local PID namespace"
        return evidence
    evidence["process_start_ticks"] = stat[1]
    try:
        evidence["reranker_command_line"] = process_command(pid)
    except OSError:
        evidence["error"] = "cannot read the reranker command line from /proc"
        return evidence
    if url:
        evidence["listener_pid"] = listening_process(pid, url)
        if evidence["listener_pid"] is None:
            evidence["error"] = "the audited service PID or its workers do not own the listening port"
            return evidence
    for tool, binary, devices in devices_for(device):
        _, _, uuid_field, memory_field = next(item for item in TOOLS if item[0] == tool)
        evidence.update(tool=tool, device_usage=list(devices.values()))
        try:
            rows = smi_rows(binary, f"--query-compute-apps={uuid_field},pid,process_name,{memory_field}")
        except (OSError, subprocess.SubprocessError):
            continue
        matches = []
        for uuid, value, name, used in (row for row in rows if len(row) == 4):
            used_mib = memory_mib(used)
            if uuid in devices and value.isdecimal() and used_mib and is_process_or_child(int(value), pid):
                matches.append({"pid": int(value), "process_name": name, "device_uuid": uuid, "used_memory_mib": used_mib})
        if matches and process_stat(pid) == stat:
            evidence.update(matching_compute_process=matches, gpu_verified=True)
            return evidence
    evidence["error"] = "no GPU/PPU compute process with allocated memory matches the reranker PID or its workers"
    return evidence


def write_receipt(path, evidence):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def redis_reply(reader, depth=0):
    line = reader.readline(8192)
    if not line.endswith(b"\r\n") or depth > 2:
        raise ValueError("invalid Redis CONFIG response")
    kind, value = line[:1], line[1:-2]
    if kind == b"-":
        raise ValueError("Redis rejected the memory check. " + value.decode(errors="replace"))
    if kind == b"+":
        return value.decode()
    if kind == b"$":
        size = int(value)
        if not 0 <= size <= 8192:
            raise ValueError("invalid Redis CONFIG value size")
        body = reader.read(size + 2)
        if len(body) != size + 2 or not body.endswith(b"\r\n"):
            raise ValueError("incomplete Redis CONFIG value")
        return body[:-2].decode()
    if kind == b"*":
        size = int(value)
        if 0 <= size <= 16:
            return [redis_reply(reader, depth + 1) for _ in range(size)]
    raise ValueError("unexpected Redis CONFIG response")


def redis_stack_config(address):
    parsed = urlsplit("//" + address)
    if not parsed.hostname or not parsed.port or parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment:
        raise ValueError("Redis address must be host:port with authentication in REDISCLI_AUTH")
    try:
        conn = socket.create_connection((parsed.hostname, parsed.port), timeout=2)
    except OSError as exc:
        return {"address": address, "reachable": False, "error": str(exc)}
    with conn, conn.makefile("rb") as reader:
        def call(*words):
            parts = [word.encode() for word in words]
            conn.sendall(f"*{len(parts)}\r\n".encode() +
                         b"".join(f"${len(part)}\r\n".encode() + part + b"\r\n" for part in parts))
            return redis_reply(reader)

        if password := os.getenv("REDISCLI_AUTH"):
            if user := os.getenv("REDISCLI_USER"):
                call("AUTH", user, password)
            else:
                call("AUTH", password)
        settings = {}
        for field in ("maxmemory", "maxmemory-policy"):
            reply = call("CONFIG", "GET", field)
            if not isinstance(reply, list) or len(reply) != 2 or reply[0] != field:
                raise ValueError(f"Redis did not disclose {field}")
            settings[field] = reply[1]
    size = int(settings["maxmemory"])
    if size < 0:
        raise ValueError("invalid Redis maxmemory")
    return {"address": address, "reachable": True, "maxmemory_bytes": size,
            "maxmemory_policy": settings["maxmemory-policy"]}


def validate_redis_stack(settings):
    if not settings["reachable"]:
        raise ValueError(f"Redis Stack at {settings['address']} is unavailable. {settings['error']}")
    if settings["maxmemory_bytes"] < REDIS_STACK_MIN_BYTES or settings["maxmemory_policy"].startswith("allkeys-"):
        raise ValueError("PPU Redis Stack needs --maxmemory 8gb or more and a policy that preserves the HNSW index. Use --maxmemory-policy noeviction")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def post(url, payload, key):
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("probe URL must be HTTP(S) with credentials supplied through the environment")
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    request = Request(url, data=json.dumps(payload).encode(), headers=headers, method="POST")
    with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=5) as response:
        if response.status != 200:
            raise ValueError(f"{parsed.path} returned HTTP {response.status}, expected 200")
        return json.loads(response.read(1 << 20))


def embedding_probe(url, model, key, text="RouteCache readiness probe"):
    data = post(url, {"model": model, "input": text}, key)
    vector = data["data"][0]["embedding"]
    if not isinstance(vector, list) or not vector or any(
            type(value) not in (int, float) or not math.isfinite(value) for value in vector):
        raise ValueError("embedding returned an invalid vector")
    return len(vector)


def rerank_scores(url, model, key, query, docs, *, equivalence=False):
    data = post(url, {"model": model, "query": query, "documents": docs, "texts": docs}, key)
    if equivalence and (not isinstance(data, dict) or data.get("score_kind") != "equivalence_log_odds"):
        raise ValueError("equivalence service must return YES/NO log odds")
    score_key = "score"
    if isinstance(data, dict):
        if ("results" in data) == ("data" in data):
            raise ValueError("reranker returned an invalid score envelope")
        score_key = "relevance_score" if "results" in data else "score"
        data = data.get("results", data.get("data"))
    if not isinstance(data, list) or len(data) != len(docs):
        raise ValueError(f"reranker did not score all {len(docs)} candidates")
    ranked = {}
    for row in data:
        index, score = row["index"], row[score_key]
        if type(index) is not int or type(score) not in (int, float) or not math.isfinite(score):
            raise ValueError("reranker returned a nonfinite score or invalid index")
        ranked[index] = score
    if ranked.keys() != set(range(len(docs))):
        raise ValueError("reranker returned missing or duplicate candidate indexes")
    return [ranked[i] for i in range(len(docs))]


def rerank_probe(url, model, key, index, *, equivalence=False):
    query = f"Verify the archive retention limit {index}"
    if equivalence:
        score, = rerank_scores(url, model, key, query, [query], equivalence=True)
        if score <= 0:
            raise ValueError("equivalence startup probe rejected the identical pair")
        return
    docs = [
        "The archive record gives the retention limit in seconds.",
        "The versioned diagram shows where the retention policy is stored.",
        "The incident ledger lists an unrelated service and its owners.",
    ]
    rerank_scores(url, model, key, query, docs)


def raw_logit_probe(url, model, key=None, *, equivalence=False):
    text = "Paris is the capital of France."
    if equivalence:
        text = "核对档案登记日期"
        score, = rerank_scores(url, model, key, text, [text], equivalence=True)
        if score <= 0:
            raise ValueError("equivalence service rejected the short identical pair")
        return score
    score, = rerank_scores(url, model, key, text, [text])
    if score <= 2.0:
        raise ValueError(f"reranker identical-text score {score:.6g} must exceed 2.0. Serve raw logits without sigmoid activation")
    return score


def long_input_probe(embedding_url, embedding_model, reranker_url, reranker_model, *, equivalence=False):
    phrase = "工单归档保留期限为九十天逾期由责任人复核并留存操作记录"
    text = (phrase * (4000 // len(phrase) + 1))[:4000]
    result = {"chinese_characters": len(text)}
    def long_rerank():
        scores = rerank_scores(reranker_url, reranker_model, None, text, [text], equivalence=equivalence)
        if equivalence and scores[0] > -10:
            raise ValueError("overlength equivalence pair must be rejected without scoring")
        return len(scores)

    for name, probe in (
        ("embedding", lambda: embedding_probe(embedding_url, embedding_model, None, text)),
        ("reranking", long_rerank),
    ):
        try:
            value = probe()
        except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            raise ValueError(f"{name} rejected the 4000-character Chinese probe or returned invalid output. {exc}") from exc
        result["embedding_dimensions" if name == "embedding" else "reranked_documents"] = value
    return result


def percentile(values, fraction):
    values = sorted(values)
    return values[math.ceil(len(values) * fraction) - 1] if values else None


def benchmark_reranker(url, model, workers, key=None, *, equivalence=False):
    barrier = threading.Barrier(workers)

    def measure(index):
        barrier.wait(timeout=10)
        started = time.perf_counter()
        try:
            rerank_probe(url, model, key, index, equivalence=equivalence)
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            return None, f"{type(exc).__name__}: {exc}"
        return (time.perf_counter() - started) * 1000, None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(measure, range(workers)))
    elapsed = [value for value, _ in results if value is not None]
    errors = [err for _, err in results if err is not None]
    return {"concurrency": workers, "documents_per_request": 1 if equivalence else 3, "p50_ms": percentile(elapsed, .50),
            "p95_ms": percentile(elapsed, .95), "p99_ms": percentile(elapsed, .99), "errors": len(errors),
            "first_error": errors[0] if errors else None}


def wait_for_l3(args):
    deadline = time.monotonic() + args.seconds
    tests = (
        (args.embedding_pid, lambda: embedding_probe(args.embedding_url, args.embedding_model, None)),
        (args.reranker_pid, lambda: rerank_probe(args.reranker_url, args.reranker_model, None, -1,
                                                 equivalence=args.equivalence)),
    )
    for pid, probe in tests:
        while True:
            if process_stat(pid) is None:
                raise ValueError(f"L3 process {pid} exited before readiness")
            try:
                probe()
                break
            except (OSError, ValueError, TypeError, KeyError, IndexError) as exc:
                if time.monotonic() >= deadline:
                    raise ValueError(f"L3 process {pid} failed readiness. Last probe error: {exc}") from exc
                time.sleep(.25)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    device = subs.add_parser("device")
    device.add_argument("device")
    redis = subs.add_parser("redis-stack")
    redis.add_argument("address")
    launch = subs.add_parser("launch-gates")
    for role in ("embedding", "reranker"):
        launch.add_argument(f"--{role}-pid", required=True, type=int)
        launch.add_argument(f"--{role}-url", required=True)
        launch.add_argument(f"--{role}-model", required=True)
    launch.add_argument("--seconds", type=float, default=90)
    launch.add_argument("--max-p99-ms", type=float, default=50)
    launch.add_argument("--device")
    launch.add_argument("--out", type=Path, required=True)
    launch.add_argument("--allow-cpu-fallback", action="store_true")
    launch.add_argument("--equivalence", action="store_true")
    args = parser.parse_args()
    if args.command == "device":
        match = next(devices_for(args.device), None)
        if not match:
            parser.exit(1, f"GPU/PPU device {args.device!r} is not visible in ppu-smi or nvidia-smi\n")
        print(match[0])
        return
    if args.command == "redis-stack":
        try:
            settings = redis_stack_config(args.address)
            print(json.dumps(settings), flush=True)
            validate_redis_stack(settings)
        except (OSError, ValueError) as exc:
            parser.exit(1, f"{exc}\n")
        return
    if any(not math.isfinite(value) or value <= 0 for value in (args.seconds, args.max_p99_ms)):
        parser.error("readiness and p99 thresholds must be positive and finite")
    try:
        wait_for_l3(args)
        evidence = audit_reranker(args.reranker_pid, args.reranker_url, args.device, allow_cpu_fallback=args.allow_cpu_fallback)
        embedding = audit_reranker(args.embedding_pid, args.embedding_url, args.device, allow_cpu_fallback=args.allow_cpu_fallback)
        evidence["embedding"] = {"pid": embedding["reranker_pid"], "gpu_verified": embedding["gpu_verified"],
                                 "matching_compute_process": embedding["matching_compute_process"],
                                 "device_usage": embedding["device_usage"], "error": embedding.get("error")}
        write_receipt(args.out, evidence)
        if evidence["listener_pid"] is None or embedding["listener_pid"] is None:
            raise ValueError(f"L3 service processes do not own their listening ports. Inspect {args.out}")
        if not args.allow_cpu_fallback and not (evidence["gpu_verified"] and embedding["gpu_verified"]):
            raise ValueError(f"L3 accelerator audit failed. Inspect {args.out}")
        evidence["raw_logit"] = raw_logit_probe(args.reranker_url, args.reranker_model, equivalence=args.equivalence)
        evidence["long_input"] = long_input_probe(args.embedding_url, args.embedding_model,
                                                   args.reranker_url, args.reranker_model, equivalence=args.equivalence)
        write_receipt(args.out, evidence)
        print(json.dumps({"raw_logit": evidence["raw_logit"], "long_input": evidence["long_input"]}), flush=True)
        workers = 8 if args.equivalence else 64
        result = benchmark_reranker(args.reranker_url, args.reranker_model, workers, equivalence=args.equivalence)
        print(json.dumps(result), flush=True)
        if result["errors"] or result["p99_ms"] is None or result["p99_ms"] > args.max_p99_ms:
            raise ValueError(f"reranker failed the {workers}-concurrent gate (p99 <= {args.max_p99_ms:g} ms and zero errors)")
    except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
