#!/usr/bin/env python3
"""Run the standard suite using owned Mock services; never stop existing listeners."""
import argparse
import datetime
import json
import os
import socket
import subprocess
import urllib.request
from pathlib import Path

import reproduce as base


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    binaries = args.binaries.resolve()
    for port in [9001, 9002, 9003]:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    out = (args.out or base.ROOT.parent / f"tail-standard-regression-{stamp}").resolve()
    out.mkdir(parents=True, exist_ok=False)
    gp = base.free_port()
    while gp in [9001, 9002, 9003]:
        gp = base.free_port()
    cfg = (base.ROOT / "config/config.nogate.yaml").read_text(encoding="utf-8")
    cfg = cfg.replace("  allow_anonymous: false", "  admin_api_keys: [sk-test-admin-local-only]\n  trusted_proxies: [127.0.0.1/32]\n  allow_anonymous: false", 1)
    config = out / "gateway.yaml"
    config.write_text(cfg, encoding="utf-8")
    env = dict(MAAS_GATEWAY_PROJECT_ROOT=str(base.ROOT), MAAS_GATEWAY_ARTIFACTS_ROOT=str(out / "checks"),
        GATEWAY_BASE=f"http://127.0.0.1:{gp}", GATEWAY_KEY="sk-dev-local-only", GATEWAY_ADMIN_KEY="sk-test-admin-local-only",
        GATEWAY_MODEL="qwen2.5-14b-instruct")
    owned = []
    result = dict(state="starting", gateway_port=gp, mock_ports=[9001,9002,9003])
    try:
        for index, latency, tpot in [(1,120,8), (2,260,14), (3,360,12)]:
            proc = base.spawn([str(binaries / "mock.exe"), "-addr", f"127.0.0.1:{9000+index}",
                "-node-id", f"mock-{chr(96+index)}", "-model-name", "mock",
                "-base-latency-ms", str(latency), "-tpot-ms", str(tpot),
                "-queue-threshold", "16", "-max-inflight", "200"], out / f"mock-{index}.log", env)
            owned.append(proc)
            base.wait_http(f"http://127.0.0.1:{9000+index}/health", proc, 20)
        req = urllib.request.Request("http://127.0.0.1:9003/admin/down", method="POST")
        with urllib.request.urlopen(req, timeout=3) as response:
            response.read()
        gateway = base.spawn([str(binaries / "gateway.exe"), "-config", str(config), "-listen", f"127.0.0.1:{gp}"], out / "gateway.log", env)
        owned.append(gateway)
        base.wait_http(env["GATEWAY_BASE"] + "/readyz", gateway, 30)
        result["state"] = "running"
        (out / "status.json").write_text(json.dumps(result), encoding="utf-8")
        merged = os.environ.copy()
        merged.update(env)
        with (out / "run-all.log").open("w", encoding="utf-8") as log:
            completed = subprocess.run(["pwsh", "-NoProfile", "-File", str(base.ROOT / "tests/run-all.ps1")],
                cwd=base.ROOT, env=merged, stdout=log, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        result.update(state="complete" if completed.returncode == 0 else "failed", exit_code=completed.returncode)
    except BaseException as exc:
        result.update(state="failed", error=str(exc))
        raise
    finally:
        for proc in reversed(owned):
            base.stop(proc)
            try:
                proc.wait(timeout=10)
            except Exception:
                proc.kill()
                proc.wait(timeout=5)
        (out / "status.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result), flush=True)
    raise SystemExit(result["exit_code"])


if __name__ == "__main__":
    main()
