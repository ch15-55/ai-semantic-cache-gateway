"""Explicit C32/C64 native commands; constructing/parsing starts nothing."""
from pathlib import Path
from urllib.parse import urlsplit

SPECS = {
    32: dict(concurrency=32, workers=4, record_processors=2, cap=48000, issue=600, grace=120),
    64: dict(concurrency=64, workers=8, record_processors=4, cap=6000, issue=60, grace=120),
}


def command(python, role, urls, inputs, artifact, concurrency):
    if role not in ("D", "G") or concurrency not in SPECS:
        raise ValueError("Unregistered role/profile")
    if len(urls) != (2 if role == "D" else 1) or len(set(urls)) != len(urls):
        raise ValueError("Direct/Gateway topology mismatch")
    for value in urls:
        u = urlsplit(value)
        if u.scheme != "http" or u.hostname != "127.0.0.1" or not u.port or u.path not in ("", "/") or u.query or u.fragment or u.username:
            raise ValueError("Only exact local service base URLs")
    spec = SPECS[concurrency]
    args = [str(python), "-m", "aiperf", "profile", "--model", "DeepSeek33BV3"]
    for url in urls:
        args.extend(("--url", url.rstrip("/")))
    return args + ["--endpoint-type", "chat", "--api-key", "<LOCAL_ENV_KEY>", "--streaming",
                   "--input-file", str(inputs), "--custom-dataset-type", "mooncake_trace",
                   "--no-fixed-schedule", "--dataset-sampling-strategy", "sequential",
                   "--concurrency", str(concurrency), "--request-count", str(spec["cap"]),
                   "--request-timeout-seconds", "120", "--wait-for-model-timeout", "0",
                   "--tokenizer", "builtin", "--use-server-token-count", "--use-legacy-max-tokens",
                   "--random-seed", "2026110303", "--workers-max", str(spec["workers"]),
                   "--record-processors", str(spec["record_processors"]), "--ui", "none",
                   "--no-gpu-telemetry", "--log-level", "NOTICE", "--export-level", "raw",
                   "--export-http-trace", "--artifact-dir", str(artifact), "--url-strategy", "round_robin",
                   "--benchmark-duration", str(spec["issue"]), "--benchmark-grace-period", str(spec["grace"])]


def resolve(args, concurrency):
    from importlib.metadata import version
    if version("aiperf") != "0.13.0":
        raise ValueError("AIPerf version drift")
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _, bound, extra = app.parse_args(args[4:], exit_on_error=False, print_error=False)
    cfg = bound.arguments["cli_config"]
    benchmark = resolve_config(cfg, cfg.config_file).benchmark
    phases = benchmark.get_profiling_phases()
    expected = SPECS[concurrency]
    p = phases[0]
    ds = benchmark.get_default_dataset()
    if (extra or len(phases) != 1 or p.concurrency != concurrency or p.requests != expected["cap"] or
        p.duration != expected["issue"] or p.grace_period != expected["grace"] or
        p.sessions is not None or p.prefill_concurrency is not None or p.adaptive_scale or
        benchmark.runtime.workers != expected["workers"] or
        benchmark.runtime.record_processors != expected["record_processors"] or
        not cfg.disable_auto_fixed_schedule or str(ds.sampling) != "sequential" or
        str(ds.format) != "mooncake_trace" or str(ds.cache_bust.target) != "none" or
        not cfg.streaming or not cfg.use_server_token_count or str(cfg.url_selection_strategy) != "round_robin"):
        raise ValueError("Native profile resolution drift")
    return dict(expected, urls=[str(u) for u in cfg.urls], status="PARSED_OFFLINE_NO_REQUESTS")
