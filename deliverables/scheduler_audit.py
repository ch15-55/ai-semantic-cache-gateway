"""Offline checks for a request-count-bounded sequential C1024 run."""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path


def validate_cli(argv_without_exe_profile: list[str]) -> dict:
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config

    _, bound, unused = app.parse_args(
        argv_without_exe_profile, exit_on_error=False, print_error=False
    )
    assert not unused, unused
    cli = bound.arguments["cli_config"]
    cfg = resolve_config(cli, cli.config_file).benchmark
    phases = cfg.get_profiling_phases()
    assert len(phases) == 1
    phase = phases[0]
    dataset = cfg.get_default_dataset()
    assert str(phase.type) == "concurrency"
    assert phase.concurrency == 1024 and phase.prefill_concurrency is None
    assert phase.requests == 65536 and phase.duration is None and phase.sessions is None
    assert str(dataset.format) == "mooncake_trace"
    assert str(dataset.sampling) == "sequential"
    assert cli.disable_auto_fixed_schedule is True
    assert str(dataset.cache_bust.target) == "none"
    return {
        "phase": phase.model_dump(mode="json", exclude_none=True),
        "input_file": str(dataset.path), "format": str(dataset.format),
        "sampling": str(dataset.sampling), "workers": cfg.runtime.workers,
        "auto_fixed_schedule_disabled": cli.disable_auto_fixed_schedule,
        "prefill_concurrency": phase.prefill_concurrency,
        "scope": "CLI parsing only; no load or services started",
    }


def audit_inputs(path: Path) -> dict:
    from aiperf.dataset.dataset_samplers import SequentialSampler
    from aiperf.dataset.loader._delay_cap import DelayCapTracker
    from aiperf.dataset.loader.mooncake_trace import MooncakeTraceDatasetLoader
    from aiperf.dataset.loader.models import MooncakeTrace

    rows, ids, prompts = [], [], set()
    with path.open(encoding="utf-8-sig") as stream:
        for index, line in enumerate(stream):
            row = MooncakeTrace.model_validate_json(line)
            cohort = "NEW" if index % 2 == 0 else "REPEAT"
            expected = f"{cohort}-{index // 2:05d}"
            assert row.session_id == expected, (index, row.session_id, expected)
            assert row.timestamp is None and row.delay is None
            assert row.payload is not None and row.payload.get("stream") is True
            assert row.payload.get("model") == "DeepSeek33BV3"
            prompt = row.payload["messages"][0]["content"]
            assert prompt not in prompts, (index, "literal prompt duplicate")
            prompts.add(prompt)
            rows.append(row)
            ids.append(row.session_id)
    assert len(rows) == len(set(ids)) == 65536
    # Exercise the installed loader and sampler, including the ID projection.
    loader = object.__new__(MooncakeTraceDatasetLoader)
    loader._delay_cap_tracker = DelayCapTracker(None)
    grouped = loader._group_traces(rows)
    assert list(grouped) == ids and all(len(turns) == 1 for turns in grouped.values())
    conversations = loader.convert_to_conversations(grouped)
    assert [conv.session_id for conv in conversations] == ids
    assert all(len(conv.turns) == 1 for conv in conversations)
    assert all(conv.metadata().conversation_id == sid
               for conv, sid in zip(conversations, ids, strict=True))
    sampler = SequentialSampler(ids)
    assert [sampler.next_conversation_id() for _ in range(65536)] == ids
    counts = Counter(sid.split("-", 1)[0] for sid in ids)
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "path": str(path.resolve()), "sha256": digest, "requests": len(ids),
        "cohorts": dict(counts), "unique_ids": len(set(ids)),
        "unique_literal_prompts": len(prompts),
        "actual_loader_preserves_order_and_ids": True,
        "actual_sequential_sampler_first_65536_match": True,
        "all_single_turn": True, "timestamps_absent": True,
        "scope": "offline loader/sampler only; request-count stop must also be checked against final raw IDs",
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(audit_inputs(args.input), ensure_ascii=False, indent=2))
