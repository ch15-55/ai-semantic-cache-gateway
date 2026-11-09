"""Portable native AIPerf profile entry; profiles alone are not acceptance.

No service launch or traffic unless --execute is supplied. Original input bytes
are verified before the command is resolved. Secrets never enter receipts.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
INPUT_SHA = "51ad3cbd43a694b5a9b3590d947a1e174a6b50d371d4ef8dd915a71eadbff4ef"
LABEL_SHA = "f2354797140e0338c021773a0aaaf5d51d86ee1332caa0da32a24f0e7bce876d"


# This snapshot is loaded by its sibling path so script, module, and external
# importlib entry points all resolve the same profile policy.
profile_spec = importlib.util.spec_from_file_location(
    "routecache_sealed_profiles", Path(__file__).with_name("sealed_profiles.py"))
sealed_profiles = importlib.util.module_from_spec(profile_spec)
profile_spec.loader.exec_module(sealed_profiles)


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def unpack(target):
    target = Path(target)
    target.mkdir(parents=True, exist_ok=False)
    result = {}
    for name, expected in (("requests", INPUT_SHA), ("labels", LABEL_SHA)):
        destination = target / (name + ".jsonl")
        with gzip.open(ROOT / "data/final-c32" / (name + ".jsonl.gz"), "rb") as source:
            with destination.open("xb") as out:
                while block := source.read(1024 * 1024):
                    out.write(block)
        if digest(destination) != expected:
            raise ValueError("Frozen input identity mismatch: " + name)
        result[name] = {"sha256": expected, "bytes": destination.stat().st_size}
    return result


def command(python, role, urls, inputs, out, concurrency=32, protocol="portable"):
    if protocol not in ("portable", "acceptance"):
        raise ValueError("Unknown profile protocol")
    endpoints = []
    for value in urls:
        parsed = urlsplit(value)
        if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or
                not parsed.port or parsed.path not in ("", "/") or
                parsed.query or parsed.fragment or parsed.username is not None or parsed.password is not None):
            raise ValueError("Only distinct local base URLs are supported")
        endpoints.append(f"http://127.0.0.1:{parsed.port}")
    args = sealed_profiles.command(python, role, endpoints, inputs, out / "artifacts", concurrency)
    if protocol == "portable":
        # The original standalone profile uses the same cap and worker layout at C32 and C64.
        args[args.index("--api-key") + 1] = "<KEY_FROM_ENV>"
        for flag, value in (("--request-count", "48000"), ("--workers-max", "4"), ("--record-processors", "2")):
            args[args.index(flag) + 1] = value
    return args


def resolve(argv, protocol="portable"):
    if protocol not in ("portable", "acceptance"):
        raise ValueError("Unknown profile protocol")
    if protocol == "acceptance":
        concurrency = int(argv[argv.index("--concurrency") + 1])
        return sealed_profiles.resolve(argv, concurrency)
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _, bound, unused = app.parse_args(argv[4:], exit_on_error=False, print_error=False)
    cli = bound.arguments["cli_config"]
    benchmark = resolve_config(cli, cli.config_file).benchmark
    phases = benchmark.get_profiling_phases()
    phase = phases[0]
    dataset = benchmark.get_default_dataset()
    if (unused or len(phases) != 1 or phase.requests != 48000 or
            phase.concurrency not in (32, 64) or
            phase.duration != (600 if phase.concurrency == 32 else 60) or
            phase.grace_period != 120 or phase.sessions is not None or
            phase.prefill_concurrency is not None or phase.adaptive_scale or
            str(phase.type) != "concurrency" or benchmark.runtime.workers != 4 or
            benchmark.runtime.record_processors != 2 or not cli.disable_auto_fixed_schedule or
            str(dataset.sampling) != "sequential" or str(dataset.format) != "mooncake_trace" or
            str(dataset.cache_bust.target) != "none" or not cli.streaming or
            not cli.use_server_token_count or str(cli.url_selection_strategy) != "round_robin"):
        raise ValueError("Native resolved configuration drift")
    return {"urls": [str(url) for url in cli.urls], "requests_cap": phase.requests,
            "concurrency": phase.concurrency, "issue_seconds": phase.duration,
            "grace_seconds": phase.grace_period, "workers": 4, "record_processors": 2}


def run_owned(argv, env, stdout, stderr, timeout):
    """Track only descendants of the exact Popen identity; bounded cleanup."""
    import psutil
    process = psutil.Popen(argv, env=env, stdout=stdout, stderr=stderr)
    owned = {(process.pid, process.create_time()): process}
    deadline = time.monotonic() + timeout
    cleanup_failures = []
    code = None
    error = None
    try:
        while True:
            try:
                for child in process.children(recursive=True):
                    owned[(child.pid, child.create_time())] = child
            except psutil.NoSuchProcess:
                pass
            code = process.poll()
            if code is not None:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("Native lifecycle deadline exceeded")
            time.sleep(.1)
    except BaseException as exc:
        error = exc
    finally:
        # This profile entry is separate from the formal stop-latency controller.
        # Child ancestry is sampled; its limitations remain explicit in receipts.
        for (pid, created), item in reversed(list(owned.items())):
            try:
                if item.is_running() and item.create_time() == created:
                    item.terminate()
            except psutil.NoSuchProcess:
                pass
            except Exception as exc:
                cleanup_failures.append({"pid": pid, "error": type(exc).__name__})
        _, alive = psutil.wait_procs(list(owned.values()), timeout=5)
        for item in alive:
            try:
                if item.create_time() == next(created for pid, created in owned if pid == item.pid):
                    item.kill()
            except psutil.NoSuchProcess:
                pass
            except Exception as exc:
                cleanup_failures.append({"pid": item.pid, "error": type(exc).__name__})
        _, alive = psutil.wait_procs(alive, timeout=5)
        cleanup_failures.extend({"pid": item.pid, "error": "still_alive"} for item in alive)
    return {"returncode": code, "error": type(error).__name__ if error else None,
            "cleanup_failures": cleanup_failures, "observed_owned_processes": len(owned),
            "ownership_limit": "Sampled descendant ancestry; no claim of formal process or SSE closure",
            "formal_acceptance": "NOT_EVALUATED"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    inputs = sub.add_parser("unpack")
    inputs.add_argument("destination", type=Path)
    profile = sub.add_parser("profile")
    profile.add_argument("--protocol", choices=("portable", "acceptance"), default="portable")
    profile.add_argument("--role", choices=("D", "G"), required=True)
    profile.add_argument("--url", action="append", required=True)
    profile.add_argument("--input", type=Path, required=True)
    profile.add_argument("--out", type=Path, required=True)
    profile.add_argument("--concurrency", type=int, choices=(32, 64), default=32)
    profile.add_argument("--key-env", default="ROUTECACHE_LOCAL_KEY")
    profile.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if args.action == "unpack":
        print(json.dumps(unpack(args.destination), indent=2))
        return
    if importlib.metadata.version("aiperf") != "0.13.0":
        raise RuntimeError("Install the pinned AIPerf 0.13.0 environment")
    if digest(args.input) != INPUT_SHA:
        raise ValueError("Use the byte-identical frozen C32 input")
    argv = command(sys.executable, args.role, args.url, args.input.resolve(), args.out.resolve(), args.concurrency, args.protocol)
    resolved = resolve(argv, args.protocol)
    args.out.mkdir(parents=True, exist_ok=False)
    receipt = {"scope": "native_profile_reproduction_only", "formal_acceptance": "NOT_EVALUATED",
               "aiperf": "0.13.0", "input_sha256": INPUT_SHA, "entry_sha256": digest(__file__),
               "protocol": args.protocol, "profile_source_sha256": digest(sealed_profiles.__file__),
               "command_redacted": argv, "resolved": resolved, "execute": args.execute,
               "limitations": ["Requires pre-started isolated stack and four separately recorded primes",
                               "Native profile does not prove precise SSE concurrency, cache provenance, resource limits or stability",
                               "Formal execution remains gated by the frozen resource, ownership and budget controller"]}
    with (args.out / "native-command.json").open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream, indent=2, ensure_ascii=False)
    if not args.execute:
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return
    key = os.environ.get(args.key_env)
    if not key:
        raise ValueError("Missing local key environment variable")
    actual_argv = argv.copy()
    actual_argv[actual_argv.index("--api-key") + 1] = key
    env = os.environ.copy()
    env.update(PYTHONUTF8="1", PYTHONIOENCODING="utf-8", PYTHONDONTWRITEBYTECODE="1",
               HF_HUB_OFFLINE="1", TOKENIZERS_PARALLELISM="false",
               NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost",
               AIPERF_DATASET_MMAP_CACHE_ENABLED="false",
               AIPERF_DATASET_MMAP_BASE_PATH=str(args.out.resolve() / "mmap"),
               AIPERF_HTTP_CONNECTION_LIMIT="384", AIPERF_SERVICE_HEARTBEAT_MISSED_THRESHOLD="24",
               AIPERF_ZMQ_PULL_MAX_CONCURRENCY="1024")
    with (args.out / "aiperf.stdout.log").open("xb") as stdout, (args.out / "aiperf.stderr.log").open("xb") as stderr:
        result = run_owned(actual_argv, env, stdout, stderr, 780 if args.concurrency == 32 else 240)
    with (args.out / "process-result.json").open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)
    if result["returncode"] != 0 or result["error"] or result["cleanup_failures"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
