"""Independent full raw audit of CLOSED two-Gateway acquire-timeout diagnostic."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from ruamel.yaml import YAML

from independent_verify import Audit, decode_sse, metric, payload_digest, require_closed, sha256, statistics


SCOPE = "nonscore_acquire_timeout_diagnostic"
ROLES = {"control-2ms": 2, "treatment-8ms": 8}
ROLE_STACK_NAMES = {"control-2ms": "nc", "treatment-8ms": "nt"}
OBSERVATION_CONTRACT_READY = True
EVENT_FIELDS = ("upstream_first_visible", "downstream_first_visible_flush_return",
                "response_terminal", "handler_finalize")
ATTEMPT_FIELDS = ("adapter_dispatch", "wrote_request_first", "wrote_request_last",
                  "wrote_request_count", "write_errors")
TERMINAL_KINDS = ("", "nonstream_write_return", "cache_response_write_return",
                  "sse_done_flush_return", "live_sse_done_flush_return")
DEPENDENCIES = ("embedding", "vector", "rerank")
SELECTED_OBJECTS = ("workflow", "workflow_pool", "rerank_pool")
SLOT_CLASSES = ("embedding", "continuation", "speculation", "profile", "vector")
SLOT_COUNTERS = ("acquire_calls", "hold_started", "hold_finished", "active", "hold_ns")
SLOT_CLOCKS = ("first_acquire_call_elapsed_ns", "last_acquire_call_elapsed_ns")
SEMANTIC_REASONS = ("admission_rejected", "stage2_admission_rejected", "missing_slot", "low_margin")
DURATION_FIELDS = ("caller_ns", "gate_wait_ns", "shared_wait_ns", "work_ns", "remaining_ns")
RPC_FIELDS = ("rpc_started", "rpc_done")
MODES = ("", "direct", "memo", "new", "join", "rejected", "refresh_retry", "speculative")
STATUSES = ("", "completed", "canceled", "deadline", "failed")
GATES = ("", "not_required", "acquired", "canceled", "deadline", "error", "busy_unclassified",
         "continuation_waiting", "priority_race", "pool_full", "acquire_timeout", "retired_capacity")
SITES = ("", "entry", "workflow", "query_pool", "embedding", "vector", "rerank")
SUBGATES = tuple(sorted(set(GATES) | {"breaker_open", "min_budget", "unlimited", "capacity", "busy_unobserved"}))
SCALAR_SCHEMA = {
    "v": 1, "switch": "metrics.latency_phases.enabled", "max_attempts": 2,
    "semantic_snapshot_bytes": 504, "max_semantic_compact_json_bytes": 1536,
    "handler_enter_unix_ns": "mandatory actual handler-start UnixNano integer>=0",
    "event": {"unix_ns": "actual event UnixNano integer>=0", "elapsed_ns": "handler-local monotonic ns integer>=0"},
    "event_null": "unobserved; measured zero remains zero; epochs are auxiliary, never projected or subtracted as causal segments",
    "gateway_observation": {"v": 1, "attempts": "null or list of at most2 attempts; preserve null",
        "attempt_fields": list(ATTEMPT_FIELDS), "attempt_events": list(ATTEMPT_FIELDS[:3]),
        "attempt_counts": "wrote_request_count/write_errors integer>=0; count0 does not prove no actual writes",
        "events": list(EVENT_FIELDS), "handler_finalize": "mandatory actual event; not handler return or EOF",
        "response_terminal_kind": list(TERMINAL_KINDS)},
    "semantic_observation": {"v": 1,
        "admission": {"site": list(SITES), "subgate": list(SUBGATES), "wait_ns": "integer>=0|null",
                      "remaining_ns": "signed integer|null"},
        "dependencies": list(DEPENDENCIES), "dependency": {"mode": list(MODES), "status": list(STATUSES),
            "gate": list(GATES), **{key: "signed integer|null" if key == "remaining_ns" else "integer>=0|null"
                                   for key in DURATION_FIELDS},
            "rpc_started": "bool|null", "rpc_done": "bool|null"},
        "null": "allowed before private lookup: exact hits/disabled/gated; no fabricated zero",
        "eligibility": {"known": "L3 HIT or semantic_reason in admission_rejected/stage2_admission_rejected/missing_slot/low_margin requires a snapshot with observed facts; admission rejection also requires site/subgate witnesses, while unobserved durations/RPC remain null",
                        "unknown": "Other paths without a snapshot remain eligible_unknown; whole-arm absence fails activation"}},
    "coverage": "Every scalar reports observed/eligible/total and eligible_unknown; request reports, not unique worker counts",
    "activation": "Whole-arm absent snapshots or v1 snapshots containing only empty/null facts fail; measured0 andFalse are observed",
    "unobserved_shared_worker": "refresh_retry keeps caller/status/gate/remaining, worker durations and RPC stay null; speculative keeps mode/status/caller only, gate empty and other durations/RPC null; missing optional segment endpoints remain eligible_unknown",
    "overlap": "caller/shared_wait/gate_wait/work may nest or overlap; new/join RPC flags describe shared work and are never summed as RPC totals",
    "forbidden": "full SemanticTrace, candidate/body/vector payloads; no opaque-ID timing or logger.ts-duration; no P99 subtraction",
}
SCALAR_SCHEMA["semantic_observation"]["workflow"] = {"nullable": True, "selected_limit": "uint16", "active_keys": "uint16", "memo_hit": "bool|null"}
SCALAR_SCHEMA["semantic_observation"]["workflow_pool"] = {"nullable": True, "used": "0..limit", "limit": "0..32767", "continuations": "int16; negative anomaly preserved"}
SCALAR_SCHEMA["semantic_observation"]["rerank_pool"] = dict(SCALAR_SCHEMA["semantic_observation"]["workflow_pool"])
SLOT_STATS_SCHEMA = {"path": "semantic_l3.slot_observation", "nullable": True, "epoch": "uint64>0; same cache instance only",
    "coverage": "observer_workers_only", "classes": list(SLOT_CLASSES), "counters": list(SLOT_COUNTERS),
    "clocks": list(SLOT_CLOCKS), "unit": "slot acquire/hold facts, never request or RPC totals; independently atomic fields"}
OFFLINE_RULES = {
    "version": 3, "capture_version": 1, "new_requests": False,
    "only_exception": "cache_status=MISS and semantic_reason=missing_slot with present valid v1 snapshot and every admission/worker fact empty/null may pass the per-request any-facts gate; HIT/L3 retains its original any-facts gate",
    "interpretation": "Snapshot proves lookup observation; no separate Stage1 witness exists. Stage2 admission/component eligibility remains unknown, not false or zero.",
    "preserved": "Missing snapshot, HIT, admission rejection site/subgate, low_margin, worker truth constraints and whole-arm facts activation gates unchanged.",
}


def _shape(value, fields, path, issues):
    if not isinstance(value, dict):
        issues.append(path + ":object_required")
        return {}
    if set(value) != set(fields):
        issues.append(path + ":field_set_mismatch")
    return value


def _integer(value, path, issues, *, signed=False, nullable=True):
    if value is None and nullable:
        return None
    if type(value) is not int or (not signed and value < 0):
        issues.append(path + ":integer_required")
        return None
    return value


def _enum(value, allowed, path, issues):
    if not isinstance(value, str) or value not in allowed:
        issues.append(path + ":unknown_enum")
        return None
    return value


def _event(value, path, issues):
    if value is None:
        return None
    obj = _shape(value, ("unix_ns", "elapsed_ns"), path, issues)
    return {key: _integer(obj.get(key), path + "." + key, issues, nullable=False)
            for key in ("unix_ns", "elapsed_ns")}


def _full_trace(value):
    if isinstance(value, dict):
        if any(str(key).lower() in ("semantictrace", "semantic_trace", "l3_trace") for key in value):
            return True
        return any(_full_trace(child) for child in value.values())
    return isinstance(value, list) and any(_full_trace(child) for child in value)


def validate_gateway(access):
    """Return white-listed immutable-shape data and issue codes, never log payloads."""
    issues = []
    _integer(access.get("handler_enter_unix_ns"), "handler_enter_unix_ns", issues, nullable=False)
    if _full_trace(access):
        issues.append("full_semantic_trace_present")
    value = access.get("gateway_observation")
    if value is None:
        return None, issues + ["gateway_observation:missing"]
    obj = _shape(value, ("v", "attempts", *EVENT_FIELDS, "response_terminal_kind"), "gateway_observation", issues)
    if type(obj.get("v")) is not int or obj.get("v") != 1:
        issues.append("gateway_observation:v1_required")
    result = {"v": 1 if type(obj.get("v")) is int and obj.get("v") == 1 else None}
    attempts = obj.get("attempts")
    result["attempts"] = None
    if attempts is not None:
        if not isinstance(attempts, list) or len(attempts) > 2:
            issues.append("gateway_observation.attempts:bounded_list_required")
        else:
            result["attempts"] = []
            for index, attempt in enumerate(attempts):
                path = "gateway_observation.attempts." + str(index)
                item = _shape(attempt, ATTEMPT_FIELDS, path, issues)
                clean = {key: _event(item.get(key), path + "." + key, issues) for key in ATTEMPT_FIELDS[:3]}
                clean.update({key: _integer(item.get(key), path + "." + key, issues, nullable=False)
                              for key in ATTEMPT_FIELDS[3:]})
                if clean["adapter_dispatch"] is None:
                    issues.append(path + ":dispatch_missing")
                count, errors = clean["wrote_request_count"], clean["write_errors"]
                if count is not None and errors is not None and errors > count:
                    issues.append(path + ":errors_exceed_callbacks")
                if count == 0 and any(clean[key] is not None for key in ("wrote_request_first", "wrote_request_last")):
                    issues.append(path + ":zero_count_has_callback_event")
                if count is not None and count > 0 and any(clean[key] is None for key in ("wrote_request_first", "wrote_request_last")):
                    issues.append(path + ":callback_event_missing")
                result["attempts"].append(clean)
    result.update({key: _event(obj.get(key), "gateway_observation." + key, issues) for key in EVENT_FIELDS})
    result["response_terminal_kind"] = _enum(obj.get("response_terminal_kind"), TERMINAL_KINDS,
                                              "gateway_observation.response_terminal_kind", issues)
    if result["handler_finalize"] is None:
        issues.append("gateway_observation.handler_finalize:missing")
    if (result["response_terminal"] is None) != (result["response_terminal_kind"] == ""):
        issues.append("gateway_observation.response_terminal:kind_witness_mismatch")
    return result, issues


def validate_semantic(snapshot):
    """Absent snapshots are allowed here; verify_pair determines path eligibility."""
    if snapshot is None:
        return None, []
    issues = []
    if len(json.dumps(snapshot, ensure_ascii=False, separators=(',', ':')).encode('utf-8')) > 1536:
        issues.append("semantic_observation:approved_1536_byte_envelope_exceeded")
    obj = _shape(snapshot, ("v", "admission", *DEPENDENCIES, *SELECTED_OBJECTS), "semantic_observation", issues)
    if type(obj.get("v")) is not int or obj.get("v") != 1:
        issues.append("semantic_observation:v1_required")
    result = {"v": 1 if type(obj.get("v")) is int and obj.get("v") == 1 else None}
    adm = _shape(obj.get("admission"), ("site", "subgate", "wait_ns", "remaining_ns"), "admission", issues)
    result["admission"] = {"site": _enum(adm.get("site"), SITES, "admission.site", issues),
        "subgate": _enum(adm.get("subgate"), SUBGATES, "admission.subgate", issues),
        "wait_ns": _integer(adm.get("wait_ns"), "admission.wait_ns", issues),
        "remaining_ns": _integer(adm.get("remaining_ns"), "admission.remaining_ns", issues, signed=True)}
    for name in DEPENDENCIES:
        dep = _shape(obj.get(name), ("mode", "status", "gate", *DURATION_FIELDS, *RPC_FIELDS), name, issues)
        clean = {key: _enum(dep.get(key), allowed, name + "." + key, issues)
                 for key, allowed in (("mode", MODES), ("status", STATUSES), ("gate", GATES))}
        clean.update({key: _integer(dep.get(key), name + "." + key, issues, signed=key == "remaining_ns")
                      for key in DURATION_FIELDS})
        for key in RPC_FIELDS:
            value = dep.get(key)
            if value is not None and type(value) is not bool:
                issues.append(name + "." + key + ":bool_or_null_required")
                value = None
            clean[key] = value
        started, done = clean["rpc_started"], clean["rpc_done"]
        if (started is None) != (done is None) or (done is True and started is False):
            issues.append(name + ":rpc_observation_inconsistent")
        if clean["mode"] == "memo" and (started is not False or done is not False):
            issues.append(name + ":memo_rpc_flags_must_be_false")
        if clean["mode"] in ("speculative", "refresh_retry") and (started is not None or done is not None):
            issues.append(name + ":unobserved_shared_worker_rpc_flags_must_be_null")
        if clean["mode"] in ("speculative", "refresh_retry"):
            unknown = ("gate_wait_ns", "shared_wait_ns", "work_ns")
            if clean["mode"] == "speculative":
                unknown += ("remaining_ns",)
                if clean["gate"] != "":
                    issues.append(name + ":speculative_gate_must_be_empty")
            for key in unknown:
                if clean[key] is not None:
                    issues.append(name + ":unobserved_shared_worker_duration_must_be_null:" + key)
        result[name] = clean
    for name in SELECTED_OBJECTS:
        value = obj.get(name)
        result[name] = None
        if value is None:
            continue
        if name == "workflow":
            selected = _shape(value, ("selected_limit", "active_keys", "memo_hit"), name, issues)
            clean = {key: bounded_integer(selected.get(key), name + "." + key, issues, 0, 65535)
                     for key in ("selected_limit", "active_keys")}
            memo = selected.get("memo_hit")
            if memo is not None and type(memo) is not bool:
                issues.append(name + ".memo_hit:bool_or_null_required")
                memo = None
            clean["memo_hit"] = memo
        else:
            selected = _shape(value, ("used", "limit", "continuations"), name, issues)
            clean = {key: bounded_integer(selected.get(key), name + "." + key, issues,
                                          -32768 if key == "continuations" else 0, 32767)
                     for key in ("used", "limit", "continuations")}
            if clean["used"] is not None and clean["limit"] is not None and clean["used"] > clean["limit"]:
                issues.append(name + ":used_exceeds_limit")
        result[name] = clean
    if result["rerank_pool"] is not None:
        rerank = result["rerank"]
        if rerank["mode"] in ("", "memo", "speculative", "refresh_retry"):
            issues.append("rerank_pool:incompatible_unobserved_or_nonpool_mode")
    return result, issues


def bounded_integer(value, path, issues, low, high, nullable=False):
    if value is None and nullable:
        return None
    if type(value) is not int or not low <= value <= high:
        issues.append(path + ":bounded_integer_required")
        return None
    return value


def validate_slot_stats(payload):
    issues = []
    semantic = payload.get("semantic_l3") if isinstance(payload, dict) else None
    if not isinstance(semantic, dict) or "slot_observation" not in semantic:
        return None, ["slot_stats:required_nullable_key_missing"]
    value = semantic["slot_observation"]
    if value is None:
        return None, issues
    obj = _shape(value, ("epoch", "coverage", "classes"), "slot_stats", issues)
    epoch = bounded_integer(obj.get("epoch"), "slot_stats.epoch", issues, 1, 2**64 - 1)
    if obj.get("coverage") != "observer_workers_only":
        issues.append("slot_stats:coverage_mismatch")
    classes, clean = obj.get("classes"), []
    if not isinstance(classes, list) or len(classes) != len(SLOT_CLASSES):
        return None, issues + ["slot_stats:five_classes_required"]
    for item in classes:
        entry = _shape(item, ("class", "pool", *SLOT_COUNTERS, *SLOT_CLOCKS), "slot_stats.class", issues)
        name = entry.get("class")
        if name not in SLOT_CLASSES or entry.get("pool") != ("vector" if name == "vector" else "model"):
            issues.append("slot_stats:class_or_pool_mismatch")
        values = {key: bounded_integer(entry.get(key), "slot_stats." + str(name) + "." + key, issues, 0, 2**63 - 1)
                  for key in SLOT_COUNTERS}
        values.update({key: bounded_integer(entry.get(key), "slot_stats." + str(name) + "." + key, issues, 1, 2**63 - 1, nullable=True)
                       for key in SLOT_CLOCKS})
        clean.append({"class": name, "pool": entry.get("pool"), **values})
    if Counter(item["class"] for item in clean) != Counter(SLOT_CLASSES):
        issues.append("slot_stats:class_set_mismatch")
    return {"epoch": epoch, "coverage": "observer_workers_only", "classes": clean}, issues


def slot_stats_coverage(captures):
    fields = {}
    for name in SLOT_CLASSES:
        for field in (*SLOT_COUNTERS, *SLOT_CLOCKS):
            values = []
            for snapshot in captures.values():
                row = next((row for row in snapshot["classes"] if row["class"] == name), None) if snapshot else None
                values.append(row.get(field) if row else None)
            observed = sum(value is not None for value in values)
            fields[name + "." + field] = {"observed": observed, "eligible": observed,
                "total": len(values), "eligible_unknown": len(values) - observed}
    transient = {}
    for tag, snapshot in captures.items():
        flags = []
        for row in snapshot["classes"] if snapshot else []:
            if type(row["acquire_calls"]) is int and any((row["acquire_calls"] == 0) != (row[key] is None) for key in SLOT_CLOCKS):
                flags.append({"class": row["class"], "state": "independent_atomic_clock_publication_transient_or_unknown"})
            values = [row[key] for key in ("hold_started", "hold_finished", "active")]
            if all(type(value) is int for value in values) and values[0] - values[1] != values[2]:
                flags.append({"class": row["class"], "state": "independent_atomic_hold_counts_transient_or_unknown"})
        transient[tag] = flags if snapshot else [{"state": "worker_sample_unobserved"}]
    return {"fields": fields, "transient_or_unknown": transient,
        "note": "Snapshot-report coverage, not worker/request/RPC totals. Null stays unknown; zero is measured. Transient flags never reject, clip or replace independently atomic facts. Deltas require the same cache-instance epoch; unfinished/cross-window holds must be retained, and finished hold lifetimes are not queue wait or request TTFT."}


def workflow_policy(batch, role, audit):
    directory = batch / "native"
    binding = audit.json_file(directory / "gateway-config-binding.json")
    private = Path(binding["path"]).resolve(strict=True)
    private.relative_to(directory.resolve(strict=True))
    audit.track(private)
    actual_sha = sha256(private)
    audit.inputs[str(private)]["sha256"] = actual_sha
    if actual_sha != binding.get("sha256"):
        audit.bad("private_gateway_config_hash_mismatch", role)
    with private.open(encoding="utf-8") as stream:
        actual = YAML(typ="safe").load(stream)
    l3 = actual.get("cache", {}).get("l3", {})
    cold, profile = l3.get("max_concurrent_queries"), l3.get("profile_queue_capacity")
    vector = l3.get("vector_store", {}).get("search_concurrency")
    if (type(cold) is not int or cold != 4 or type(profile) is not int or profile != 1024
            or type(vector) is not int or vector != 32 or l3.get("acquire_timeout_ms") != ROLES[role]):
        audit.bad("frozen_private_resource_or_role_policy_mismatch", role)
    if actual.get("metrics", {}).get("latency_phases", {}).get("enabled") is not True:
        audit.bad("actual_private_scalar_observation_not_enabled", role)
    return {"private_config_sha256": actual_sha, "cold_limit": cold, "profile_queue_capacity": profile,
            "memo_hit_limit": max(cold, profile) if type(cold) is int and type(profile) is int else None,
            "vector_pool_limit": vector, "null_memo": "not checked; branch unknown, never false"}


def semantic_eligibility(access):
    if access.get("cache_status") == "HIT" and access.get("cache_layer") == "L3":
        return "known_l3_hit"
    if access.get("semantic_reason") in SEMANTIC_REASONS:
        return "known_semantic_reason:" + access["semantic_reason"]
    return "observed_snapshot" if access.get("semantic_observation") is not None else "eligible_unknown"


def semantic_has_facts(snapshot):
    return snapshot is not None and any(value is not None and value != ""
        for name in ("admission", *DEPENDENCIES) for value in snapshot[name].values())


def _elapsed(event):
    return event.get("elapsed_ns") if isinstance(event, dict) else None


def _segments(observation, issues):
    if observation is None:
        return {"attempts": None, "handler_to_finalize_ns": None, "upstream_to_downstream_visible_ns": None,
                "downstream_visible_to_terminal_ns": None, "terminal_to_finalize_ns": None}
    def difference(end, begin, label):
        a, b = _elapsed(end), _elapsed(begin)
        if a is None or b is None:
            return None
        if a < b:
            issues.append("elapsed_order:" + label)
        return a - b
    attempts = observation["attempts"]
    local = None if attempts is None else [{
        "handler_to_dispatch_ns": _elapsed(attempt["adapter_dispatch"]),
        "dispatch_to_first_write_callback_ns": difference(attempt["wrote_request_first"], attempt["adapter_dispatch"], "dispatch_to_write"),
        "first_to_last_write_callback_ns": difference(attempt["wrote_request_last"], attempt["wrote_request_first"], "first_to_last_write")}
        for attempt in attempts]
    return {"attempts": local, "handler_to_finalize_ns": _elapsed(observation["handler_finalize"]),
        "upstream_to_downstream_visible_ns": difference(observation["downstream_first_visible_flush_return"], observation["upstream_first_visible"], "upstream_to_downstream"),
        "downstream_visible_to_terminal_ns": difference(observation["response_terminal"], observation["downstream_first_visible_flush_return"], "visible_to_terminal"),
        "terminal_to_finalize_ns": difference(observation["handler_finalize"], observation["response_terminal"], "terminal_to_finalize")}


def _stats(values):
    values = sorted(value for value in values if type(value) is int)
    return {"observed": len(values), "min": values[0] if values else None,
            "max": values[-1] if values else None, "mean": sum(values) / len(values) if values else None,
            **{label: values[math.ceil(len(values) * q) - 1] if values else None
               for label, q in (("p50", .5), ("p90", .9), ("p99", .99))}}


def _coverage(rows):
    total, table, values = len(rows), {}, defaultdict(list)
    def add(name, value, eligible=True, unknown=False):
        item = table.setdefault(name, {"observed": 0, "eligible": 0, "total": 0, "eligible_unknown": 0})
        item["total"] += 1
        observed = value is not None and value != ""
        item["eligible"] += bool(eligible or observed)
        item["eligible_unknown"] += bool(unknown and not observed)
        item["observed"] += observed
        if type(value) is int:
            values[name].append(value)
    for row in rows:
        add("handler_enter_unix_ns", row["handler_enter_unix_ns"])
        gateway, semantic = row["gateway_observation"], row["semantic_observation"]
        add("gateway_observation.v", gateway.get("v") if gateway else None)
        terminal = gateway.get("response_terminal") if gateway else None
        add("gateway.response_terminal_kind", gateway.get("response_terminal_kind") if gateway else None,
            terminal is not None, terminal is None)
        for name in EVENT_FIELDS:
            for key in ("unix_ns", "elapsed_ns"):
                event = gateway.get(name) if gateway else None
                add("gateway." + name + "." + key, event.get(key) if event else None,
                    name == "handler_finalize" or event is not None,
                    name != "handler_finalize" and event is None)
        attempts = gateway.get("attempts") if gateway else None
        for attempt in attempts or []:
            for key in ATTEMPT_FIELDS:
                value = attempt[key]
                if key in ATTEMPT_FIELDS[:3]:
                    for component in ("unix_ns", "elapsed_ns"):
                        add("attempt." + key + "." + component, value.get(component) if value else None)
                else:
                    add("attempt." + key, value)
        known = row["semantic_eligibility"] != "eligible_unknown"
        add("semantic_observation.v", semantic.get("v") if semantic else None, known, not known)
        for name, fields in (("admission", ("site", "subgate", "wait_ns", "remaining_ns")),
                             *((dep, ("mode", "status", "gate", *DURATION_FIELDS, *RPC_FIELDS)) for dep in DEPENDENCIES)):
            obj = semantic.get(name, {}) if semantic else {}
            entered = bool(obj.get("site") if name == "admission" else obj.get("mode") or obj.get("status") or obj.get("caller_ns") is not None)
            if name == "admission" and row.get("semantic_reason") in SEMANTIC_REASONS[:2]:
                entered = True
            for key in fields:
                worker_unknown = key in RPC_FIELDS and obj.get(key) is None
                add("semantic." + name + "." + key, obj.get(key), entered and not worker_unknown, not entered or worker_unknown)
        segments = row["segments_ns"]
        for name in SELECTED_OBJECTS:
            obj = semantic.get(name) if semantic else None
            for key in (("selected_limit", "active_keys", "memo_hit") if name == "workflow" else ("used", "limit", "continuations")):
                known = obj is not None and not (name == "workflow" and key == "memo_hit" and obj.get(key) is None)
                add("semantic." + name + "." + key, obj.get(key) if obj is not None else None, known, not known)
        for key, value in segments.items():
            if key != "attempts":
                mandatory = key == "handler_to_finalize_ns"
                add("segment." + key, value, mandatory or value is not None, not mandatory and value is None)
    for name, item in table.items():
        item["missing"] = item["total"] - item["observed"]
        item["unit_of_total"] = "actual_attempt_reports" if name.startswith("attempt.") else "request_reports"
        selected_count = name.startswith(tuple("semantic." + selected + "." for selected in SELECTED_OBJECTS))
        if name in values and selected_count:
            item["distribution_counts"] = _stats(values[name])
            item["unit"] = "keys" if name.startswith("semantic.workflow.") else "slots_or_continuation_waiters"
        elif name in values and not name.endswith("unix_ns") and not name.endswith("_count") and not name.endswith("write_errors"):
            item["distribution_ns"] = _stats(values[name])
    for key in ATTEMPT_FIELDS:
        names = ["attempt." + key + "." + component for component in ("unix_ns", "elapsed_ns")] if key in ATTEMPT_FIELDS[:3] else ["attempt." + key]
        for name in names:
            table.setdefault(name, {"observed": 0, "eligible": 0, "total": 0, "eligible_unknown": 0,
                                    "missing": 0, "unit_of_total": "actual_attempt_reports"})
    return {"requests": total, "fields": table,
            "semantic_eligibility": dict(Counter(row["semantic_eligibility"] for row in rows)),
            "note": "Eligible means helper/path entered, not guaranteed observation. Null is never zero. Shared worker reports are duplicated per request and are not additive RPC/work totals."}


def verify_pair(root, expected=8192):
    if not OBSERVATION_CONTRACT_READY:
        raise RuntimeError("Current candidate observation contract/freeze is not bound")
    root = Path(root).resolve(strict=True)
    if type(expected) is not int or expected < 2 or expected % 2:
        raise ValueError("Expected request count must be positive and even")
    batches = {role: root / "batches" / ("acquire-" + role) for role in ROLES}
    closed = {arm: require_closed(batch) for arm, batch in batches.items()}
    audit = Audit()
    protocol = audit.json_file(root / "protocol.json")
    if protocol.get("scope") != SCOPE or protocol.get("requests_per_arm") != expected:
        raise ValueError("MISS diagnostic protocol scope/count mismatch")
    if protocol.get("roles") != ROLES or protocol.get("sequence") != list(ROLES):
        audit.bad("fixed_role_protocol_mismatch")
    if protocol.get("role_stack_names") != ROLE_STACK_NAMES:
        audit.bad("fresh_dependency_stack_mapping_missing")
    if protocol.get("scalar_marker_schema") != SCALAR_SCHEMA:
        audit.bad("frozen_scalar_schema_mismatch")
    if protocol.get("slot_stats_schema") != SLOT_STATS_SCHEMA:
        audit.bad("frozen_slot_stats_schema_mismatch")
    planned, labels = {}, {}
    for number, record in audit.lines(root / "requests.jsonl"):
        identity = record.get("session_id")
        if not identity or identity in planned:
            audit.bad("duplicate_or_missing_planned_id", number)
        planned[identity] = {"ordinal": number - 1, "payload_sha256": payload_digest(record.get("payload") or {})}
    for _, record in audit.lines(root / "labels.jsonl"):
        identity = record.get("session_id")
        if identity in labels:
            audit.bad("duplicate_label_id", identity)
        labels[identity] = record.get("cohort")
    if len(planned) != expected or set(labels) != set(planned) or Counter(labels.values()) != {"NEW": expected // 2, "REPEAT": expected // 2}:
        audit.bad("planned_identity_count_or_ratio_mismatch")
    for name, key in (("requests.jsonl", "workload_sha256"), ("labels.jsonl", "labels_sha256")):
        if protocol.get(key) != audit.inputs[str((root / name).resolve())]["sha256"]:
            audit.bad("frozen_input_hash_mismatch", name)
    result = {"schema": "routecache_acquire_timeout_scalar_analysis_v3", "scope": SCOPE, "expected_requests_per_arm": expected,
              "scalar_schema": SCALAR_SCHEMA, "offline_validation_rules": OFFLINE_RULES,
              "offline_validator_sha256": sha256(Path(__file__).resolve()),
              "score_or_formal_acceptance": False, "arms": {}}
    previous_dependency_identities = set()
    for role, batch in batches.items():
        arm = "l3"
        window, _ = closed[role]
        stack_closure = audit.json_file(root / ROLE_STACK_NAMES[role] / "role-closed.json")
        processes = stack_closure.get("processes", [])
        if (stack_closure.get("role") != role or stack_closure.get("closed") is not True
                or stack_closure.get("surviving_owned_pids") != []
                or Counter(row.get("name") for row in processes) != Counter(("qdrant", "embedding", "reranker", "mock", "gateway"))
                or any(row.get("stopped") is not True for row in processes)):
            audit.bad("fresh_role_dependency_closure_not_complete", role)
        identities = {(row.get("name"), row.get("pid"), row.get("create_time")) for row in processes
                      if row.get("name") in ("qdrant", "embedding", "reranker")}
        if identities & previous_dependency_identities:
            audit.bad("dependency_process_identity_reused_across_roles", role)
        previous_dependency_identities.update(identities)
        policy = workflow_policy(batch, role, audit)
        if window.get("arm") != "l3" or window.get("role") != role or window.get("acquire_timeout_ms") != ROLES[role]:
            audit.bad("fixed_gateway_role_or_policy_mismatch", role)
        audit.json_file(batch / "window.json")
        audit.json_file(batch / "native/closed.json")
        if (window.get("state") != "complete" or type(window.get("exit_code")) is not int or window.get("exit_code") != 0
                or window.get("failure") is not None or window.get("snapshot_failure") is not None
                or window.get("planned_requests") != expected):
            audit.bad("window_incomplete_or_count_mismatch", arm)
        native = audit.json_file(batch / "artifacts/profile_export_aiperf.json")
        if (native.get("is_complete") is not True or native.get("was_cancelled") is not False
                or native.get("error_summary") != [] or metric(native, "request_count") != expected
                or metric(native, "completed_request_count") != expected or metric(native, "request_error_rate") != 0):
            audit.bad("native_complete_count_or_error_mismatch", arm)
        independent = audit.json_file(batch / "independent-verification.json")
        if independent.get("passed") is not True or independent.get("arm") != "l3" or independent.get("expected_count") != expected:
            audit.bad("existing_strict_gateway_window_audit_not_passed", role)
        slot_observations = {}
        for tag in ("before", "after"):
            receipt = audit.json_file(batch / "native" / ("cache-stats-capture-" + tag + ".json"))
            path = batch / "native" / ("cache-stats-" + tag + ".json")
            payload = audit.json_file(path)
            slot_observations[tag], slot_issues = validate_slot_stats(payload)
            for issue in slot_issues:
                audit.bad("selected_slot_stats_schema:" + issue, {"role": role, "tag": tag})
            if (receipt.get("passed") is not True or receipt.get("auth_class") != "owned_private_business_key"
                    or receipt.get("capture_phase") != tag or receipt.get("role") != role
                    or receipt.get("sha256") != audit.inputs[str(path.resolve())]["sha256"]
                    or receipt.get("decoded_bytes") != path.stat().st_size or path.stat().st_size > 8 * 1024**2
                    or type(receipt.get("encoded_bytes")) is not int or not 0 <= receipt["encoded_bytes"] <= 8 * 1024**2):
                audit.bad("bounded_business_cache_stats_capture_invalid", {"role": role, "tag": tag})
        traces, trace_ids, gateway_ids = {}, set(), set()
        for line, record in audit.lines(batch / "artifacts/profile_export.jsonl.gz"):
            meta, trace = record.get("metadata") or {}, record.get("trace_data") or {}
            client, identity = meta.get("x_request_id"), meta.get("conversation_id")
            if not client or client in traces or not identity or identity in trace_ids or identity not in planned:
                audit.bad("trace_identity_missing_duplicate_or_unplanned", {"arm": arm, "line": line})
            trace_ids.add(identity)
            if meta.get("benchmark_phase", "profiling") != "profiling":
                audit.bad("unexpected_trace_phase", arm)
            headers = {str(key).lower(): value for key, value in (trace.get("response_headers") or {}).items()}
            gateway = headers.get("x-request-id")
            if arm == "l3":
                if not gateway or gateway in gateway_ids:
                    audit.bad("gateway_response_id_missing_or_duplicate", line)
                gateway_ids.add(gateway)
            traces[client] = {"id": identity, "line": line, "gateway": gateway, "status": trace.get("response_status_code"),
                              "error": bool(record.get("error")), "cache_status": headers.get("x-cache-status"),
                              "cache_layer": headers.get("x-cache-layer"), "cache_outcome": headers.get("x-cache-outcome")}
        if trace_ids != set(planned) or len(traces) != expected:
            audit.bad("trace_full_identity_set_mismatch", arm)
        access = {}
        if arm == "l3":
            for line, record in audit.lines(batch / "native/gateway.stdout.log.gz", allow_banner=True):
                if not isinstance(record, dict) or record.get("msg") != "request" or record.get("request_id") not in gateway_ids:
                    continue
                identity = record["request_id"]
                if identity in access:
                    audit.bad("duplicate_gateway_access_id", identity)
                gateway, issues = validate_gateway(record)
                semantic, semantic_issues = validate_semantic(record.get("semantic_observation"))
                eligibility = semantic_eligibility(record)
                if semantic is not None:
                    workflow = semantic["workflow"]
                    if workflow is not None:
                        memo = workflow["memo_hit"]
                        expected_limits = (policy["memo_hit_limit"],) if memo is True else (policy["cold_limit"],) if memo is False else (policy["cold_limit"], policy["memo_hit_limit"])
                        if workflow["selected_limit"] not in expected_limits:
                            issues.append("workflow:selected_limit_mismatch_private_config_and_memo_branch")
                    for pool in ("workflow_pool", "rerank_pool"):
                        if semantic[pool] is not None and semantic[pool]["limit"] != 4:
                            issues.append(pool + ":resource_limit_not4")
                empty_missing_slot = (record.get("cache_status") == "MISS" and record.get("semantic_reason") == "missing_slot" and semantic is not None
                                      and not semantic_issues and not semantic_has_facts(semantic)
                                      and all(semantic[name] is None for name in SELECTED_OBJECTS))
                if semantic is None and eligibility.startswith("known_"):
                    issues.append("semantic_observation:missing_on_known_semantic_path")
                elif eligibility.startswith("known_") and not semantic_has_facts(semantic) and not empty_missing_slot:
                    issues.append("semantic_observation:no_observed_facts_on_known_semantic_path")
                if semantic is not None and record.get("semantic_reason") in SEMANTIC_REASONS[:2]:
                    if not semantic["admission"]["site"] or not semantic["admission"]["subgate"]:
                        issues.append("admission_observation:missing_rejection_site_or_subgate")
                segments = _segments(gateway, issues)
                for issue in issues + semantic_issues:
                    audit.bad("scalar_schema:" + issue, identity)
                enter = record.get("handler_enter_unix_ns")
                access[identity] = {"line": line, "handler_enter_unix_ns": enter if type(enter) is int and enter >= 0 else None,
                    "gateway_observation": gateway, "semantic_observation": semantic, "semantic_eligibility": eligibility,
                    "empty_missing_slot_snapshot_allowed": empty_missing_slot,
                    "segments_ns": segments, "schema_valid": not issues and not semantic_issues,
                    **{key: record.get(key) for key in ("status", "cache_status", "cache_layer", "cache_outcome", "semantic_reason")}}
            if set(access) != gateway_ids:
                audit.bad("gateway_access_full_identity_set_mismatch", {"expected": len(gateway_ids), "observed": len(access)})
            if not any(item["semantic_observation"] is not None for item in access.values()):
                audit.bad("semantic_observer_enabled_but_whole_arm_absent")
            elif not any(semantic_has_facts(item["semantic_observation"]) for item in access.values()):
                audit.bad("semantic_observer_snapshots_have_no_observed_facts")
            if not any(item["semantic_observation"] is not None and item["semantic_observation"]["workflow"] is not None for item in access.values()):
                audit.bad("selected_workflow_observation_whole_arm_absent")
        rows, seen_ids, seen_clients = [], set(), set()
        for line, record in audit.lines(batch / "artifacts/profile_export_raw.jsonl.gz"):
            meta = record.get("metadata") or {}
            client, identity = meta.get("x_request_id"), meta.get("conversation_id")
            if not client or client in seen_clients or not identity or identity in seen_ids or identity not in planned:
                audit.bad("raw_identity_missing_duplicate_or_unplanned", {"arm": arm, "line": line})
            seen_ids.add(identity)
            seen_clients.add(client)
            traced, plan = traces.get(client), planned.get(identity, {})
            if traced is None or traced["id"] != identity:
                audit.bad("raw_uuid_trace_identity_join_failed", {"arm": arm, "line": line})
                traced = {}
            if meta.get("benchmark_phase", "profiling") != "profiling":
                audit.bad("unexpected_raw_phase", arm)
            if plan.get("payload_sha256") != payload_digest(record.get("payload") or {}):
                audit.bad("raw_frozen_payload_mismatch", identity)
            decoded = decode_sse(record)
            if decoded["errors"] or traced.get("error") or traced.get("status") != record.get("status"):
                audit.bad("raw_incomplete_or_trace_status_mismatch", {"arm": arm, "line": line, "errors": decoded["errors"]})
            gateway_id = traced.get("gateway")
            logged = access.get(gateway_id) if arm == "l3" else None
            if arm == "l3" and logged is None:
                audit.bad("raw_gateway_access_join_missing", identity)
            if logged:
                for key in ("status", "cache_status", "cache_layer", "cache_outcome"):
                    if (logged.get(key) or "") != (traced.get(key) or ""):
                        audit.bad("header_access_mismatch:" + key, identity)
                if logged["cache_status"] == "HIT" and (logged["cache_layer"] != "L3" or logged["cache_outcome"] != "STORED_HIT"):
                    audit.bad("real_L3_hit_header_contract_invalid", identity)
                if labels.get(identity) == "NEW" and logged["cache_status"] in ("HIT", "MERGED"):
                    audit.bad("NEW_reuse_forbidden", identity)
                if logged["cache_layer"] in ("L1", "L2") or logged["cache_status"] == "MERGED":
                    audit.bad("L1_L2_MERGED_pollution_forbidden", identity)
            if record.get("status") != 200 or decoded["errors"]:
                audit.bad("preregistered_zero_errors_failed", identity)
            row = {"ordinal": plan.get("ordinal"), "session_id": identity, "client_uuid": client,
                "gateway_request_id": gateway_id, "cohort": labels.get(identity), "raw_line": line,
                "trace_line": traced.get("line"), "log_line": logged.get("line") if logged else None,
                "native_http_status": record.get("status"), "raw_complete": not decoded["errors"],
                "client_timing": {key: decoded[key] for key in ("start_ns", "end_ns", "ttft_ms", "tpot_ms", "completion_units")}}
            if logged:
                row.update({key: logged[key] for key in ("handler_enter_unix_ns", "gateway_observation", "semantic_observation",
                    "semantic_eligibility", "empty_missing_slot_snapshot_allowed", "segments_ns", "schema_valid", "cache_status", "cache_layer", "cache_outcome", "semantic_reason")})
            rows.append(row)
        if seen_ids != set(planned) or len(rows) != expected or seen_clients != set(traces):
            audit.bad("raw_trace_full_identity_set_mismatch", arm)
        scalar_rows = [row for row in rows if "gateway_observation" in row]
        result["arms"][role] = {"matched_rows": len(scalar_rows) if arm == "l3" else len(rows), "rows": rows,
                               "coverage": _coverage(scalar_rows) if arm == "l3" else None,
                               "observations": observations(rows), "slot_observations": slot_observations,
                               "slot_stats_coverage": slot_stats_coverage(slot_observations),
                               "workflow_policy": policy,
                               "dependency_closure": stack_closure,
                               "strict_window_audit": independent}
    audit.unchanged()
    for path, binding in audit.inputs.items():
        if sha256(path) != binding.get("sha256"):
            audit.bad("input_changed_during_verification", path)
    result.update(passed=not audit.issues, schema_valid=not any(key.startswith("scalar_schema:") for key in audit.issues),
                  issues=dict(audit.issues), examples=dict(audit.examples), inputs=audit.inputs,
                  unverified=["Cross-process epochs are auxiliary and never form local causal segments.",
                    "Dependency caller/gate/shared/work windows overlap; request reports do not count unique shared workers or RPCs.",
                    "Absent dispatch/visible/terminal events on replay, nonstream or early errors are not invented.",
                    "Flush/write returns do not prove client receipt; finalize is neither EOF nor handler return.",
                    "Unknown semantic eligibility remains unknown; no aggregate P99 subtraction or root-cause assertion."])
    return result


def observations(rows):
    complete = [row for row in rows if row["raw_complete"] and row["native_http_status"] == 200]
    timings = [row["client_timing"] for row in complete]
    starts = [item["start_ns"] for item in timings if item["start_ns"] is not None]
    ends = [item["end_ns"] for item in timings if item["end_ns"] is not None]
    span = (max(ends) - min(starts)) / 1e9 if starts and ends else None
    def measured(group):
        return {"requests": len(group), "ttft_ms": statistics([row["client_timing"]["ttft_ms"] for row in group if row["client_timing"]["ttft_ms"] is not None]),
                "all_request_arithmetic_mean_tpot_ms": statistics([row["client_timing"]["tpot_ms"] for row in group if row["client_timing"]["tpot_ms"] is not None])["mean"]}
    units = sum(item["completion_units"] for item in timings if item["completion_units"] is not None)
    return {**measured(complete), "NEW": measured([row for row in complete if row["cohort"] == "NEW"]),
        "http_observed_span_seconds": span, "valid_output_work_units": units,
        "valid_output_work_units_per_second": units / span if span and span > 0 else None,
        "real_L3_hits": sum(row.get("cache_status") == "HIT" and row.get("cache_layer") == "L3" for row in complete),
        "semantic_reasons": dict(Counter(row.get("semantic_reason") for row in complete)),
        "interpretation": "Mock work units/delivery, not real-model tokens or arrival rate; queue transfer alone does not establish improvement."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = verify_pair(args.root)
    if args.output:
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(json.dumps({"passed": result["passed"], "issues": result["issues"], "output": str(args.output)}))
    else:
        print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(0 if result["passed"] else 1)
