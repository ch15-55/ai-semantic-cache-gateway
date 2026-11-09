"""Independent, offline verification of CLOSED native AIPerf windows.

No imports from the producing runner/reporter. No networking or service starts.
All original exports remain inputs; failed requests are retained in denominators.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
from pathlib import Path
import tempfile
import unittest


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def gzip_encoded(path):
    with Path(path).open("rb") as stream:
        return stream.read(2) == b"\x1f\x8b"


def read_json(path):
    opener = gzip.open if gzip_encoded(path) else open
    with opener(path, "rt", encoding="utf-8-sig") as stream:
        return json.load(stream)


def choose_file(path):
    path = Path(path)
    return path if path.is_file() else Path(str(path) + ".gz")


class Audit:
    def __init__(self):
        self.issues = Counter()
        self.examples = defaultdict(list)
        self.inputs = {}

    def bad(self, name, detail=None, count=1):
        self.issues[name] += count
        if detail is not None and len(self.examples[name]) < 8:
            self.examples[name].append(detail)

    def track(self, path):
        path = Path(path).resolve()
        stat = path.stat()
        self.inputs[str(path)] = {"bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns}
        return path

    def json_file(self, path):
        path = self.track(path)
        self.inputs[str(path)]["sha256"] = sha256(path)
        return read_json(path)

    def lines(self, path, *, allow_banner=False):
        path = self.track(path)
        digest = hashlib.sha256()
        compressed = gzip_encoded(path)
        opener = gzip.open if compressed else open
        with opener(path, "rb") as stream:
            for number, raw in enumerate(stream, 1):
                digest.update(raw)
                if not raw.strip():
                    continue
                try:
                    yield number, json.loads(raw.decode("utf-8-sig"))
                except (UnicodeError, ValueError) as error:
                    if not allow_banner or raw.lstrip().startswith(b"{"):
                        self.bad("invalid_json_line", {"path": str(path), "line": number,
                                                       "error": str(error)})
        binding = self.inputs[str(path)]
        binding["decoded_sha256" if compressed else "sha256"] = digest.hexdigest()
        if compressed:
            binding["sha256"] = sha256(path)

    def unchanged(self):
        for path, before in self.inputs.items():
            current = Path(path).stat()
            if (current.st_size, current.st_mtime_ns) != (before["bytes"], before["mtime_ns"]):
                self.bad("input_changed_during_verification", path)


def metric(record, name):
    item = record.get(name)
    return item.get("avg") if isinstance(item, dict) else None


def native_value(record, name):
    item = record.get("metrics", {}).get(name)
    return item.get("value") if isinstance(item, dict) else None


def near(a, b):
    return (isinstance(a, (float, int)) and not isinstance(a, bool)
            and isinstance(b, (float, int)) and not isinstance(b, bool)
            and math.isfinite(a) and math.isfinite(b)
            and math.isclose(a, b, abs_tol=1e-6, rel_tol=1e-9))


def payload_digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode("utf-8")).hexdigest()


def error_kind(error):
    text = str(error).lower()
    if "timeout" in text or "timed out" in text:
        return "timeout"
    if "cancel" in text:
        return "cancelled"
    if "refused" in text:
        return "connection_refused"
    if "connect" in text or "reset" in text:
        return "connection_error"
    return "client_error"


def statistics(values):
    if not values:
        return {"count": 0, "mean": None, "p50": None, "p90": None,
                "p95": None, "p99": None}
    values = sorted(values)
    size = len(values)
    return {"count": size, "mean": math.fsum(values) / size,
            **{f"p{p}": values[math.ceil(size * p / 100) - 1] for p in (50, 90, 95, 99)},
            "min": values[0], "max": values[-1], "quantiles": "nearest_rank"}


def concurrency(intervals):
    events = Counter()
    for start, end in intervals:
        if end >= start:
            events[start] += 1
            events[end] -= 1
    if not events:
        return {"count": 0, "peak": None, "average": None, "span_seconds": None}
    times = sorted(events)
    span = times[-1] - times[0]
    current = peak = area = 0
    durations = Counter()
    active_runs = {n: 0 for n in (1000, 1024)}
    longest = dict(active_runs)
    for i, when in enumerate(times[:-1]):
        current += events[when]
        elapsed = times[i + 1] - when
        peak = max(peak, current)
        area += current * elapsed
        durations[current] += elapsed
        for threshold in active_runs:
            active_runs[threshold] = active_runs[threshold] + elapsed if current >= threshold else 0
            longest[threshold] = max(longest[threshold], active_runs[threshold])
    return {"count": len(intervals), "peak": peak,
            "average": area / span if span else None, "span_seconds": span / 1e9,
            "thresholds": {str(n): {"duration_seconds": sum(v for c, v in durations.items() if c >= n) / 1e9,
                                    "fraction_of_full_span": sum(v for c, v in durations.items() if c >= n) / span if span else None,
                                    "longest_continuous_seconds": longest[n] / 1e9}
                           for n in active_runs},
            "definition": "Half-open raw start_perf_ns to final received response perf_ns; includes connection establishment. This is observed HTTP-operation lifetime, not socket occupancy or proof of sustained1024."}


def cli_option(argv, name):
    try:
        return argv[argv.index(name) + 1]
    except (ValueError, IndexError):
        return None


def ancestor_file(batch, name):
    for parent in (batch, *batch.parents):
        candidate = parent / name
        if candidate.is_file():
            return candidate
    return None


def require_closed(batch):
    """This gate runs before opening any raw/trace/log export."""
    window_path, closed_path = batch / "window.json", batch / "native/closed.json"
    window, closed = read_json(window_path), read_json(closed_path)
    if window.get("state") not in ("complete", "failed") or not window.get("finished_at_utc"):
        raise ValueError("Refusing raw inspection: window is not terminal and closed")
    if window.get("owned_children_still_alive") or window.get("cleanup_failure"):
        raise ValueError("Refusing raw inspection: client/arm closure is incomplete")
    receipts = closed.get("process_exits")
    if not isinstance(receipts, list) or not receipts:
        raise ValueError("Refusing raw inspection: owned process close receipts missing")
    def capture_incomplete(value):
        if isinstance(value, dict):
            if "alive" in value and (value["alive"] or value.get("error")):
                return True
            return any(capture_incomplete(child) for child in value.values())
        if isinstance(value, list):
            return any(capture_incomplete(child) for child in value)
        return False

    for receipt in receipts:
        if not isinstance(receipt, dict) or any(receipt.get(k) for k in
                ("surviving_owned_pids", "unknown_owned_pids", "log_capture_failure")):
            raise ValueError("Refusing raw inspection: an owned process/capture is not closed")
        if ("exit_code" in receipt and receipt["exit_code"] is None) or capture_incomplete(receipt):
            raise ValueError("Refusing raw inspection: owned process or log capture not finished")
    return window, closed


def decode_sse(record):
    """Independent packet walk; no producer decode helper or classification file."""
    errors = []
    first = last = None
    previous = None
    done = finishes = content_events = output_bytes = output_characters = 0
    usage = None
    content_hash = hashlib.sha256()
    diagnostic = None
    end = None
    for response in record.get("responses") or []:
        when = response.get("perf_ns")
        if not isinstance(when, int) or isinstance(when, bool):
            errors.append("response_timestamp_missing")
            continue
        if previous is not None and when < previous:
            errors.append("response_timestamp_reversed")
        previous, end = when, when
        for packet in response.get("packets") or []:
            if packet.get("name") != "data":
                continue
            value = packet.get("value")
            if isinstance(value, str) and value.strip() == "[DONE]":
                done += 1
                continue
            try:
                item = json.loads(value) if isinstance(value, str) else value
                if not isinstance(item, dict):
                    raise ValueError("SSE data is not an object")
            except (TypeError, ValueError):
                errors.append("invalid_sse_json")
                continue
            if done:
                errors.append("sse_data_after_done")
            if item.get("error"):
                errors.append("sse_error_object")
            if item.get("usage") is not None:
                if usage is not None and usage != item["usage"]:
                    errors.append("usage_changed_within_response")
                usage = item["usage"]
            if isinstance(item.get("mock_diagnostic"), dict):
                diagnostic = item["mock_diagnostic"]
            for choice in item.get("choices") or []:
                finishes += choice.get("finish_reason") is not None
                content = (choice.get("delta") or {}).get("content")
                if content is None:
                    content = (choice.get("message") or {}).get("content")
                if not content:
                    continue
                if not isinstance(content, str):
                    errors.append("unsupported_content_type")
                    continue
                first = when if first is None else first
                last = when
                content_events += 1
                encoded = content.encode("utf-8")
                content_hash.update(encoded)
                output_bytes += len(encoded)
                output_characters += len(content)
    if done != 1:
        errors.append("sse_done_count_not_one")
    if not finishes:
        errors.append("finish_reason_missing")
    if first is None:
        errors.append("first_content_missing")
    units = prompt = total = None
    if not isinstance(usage, dict):
        errors.append("usage_missing")
    else:
        units, prompt, total = (usage.get(k) for k in ("completion_tokens", "prompt_tokens", "total_tokens"))
        if any(not isinstance(x, int) or isinstance(x, bool) or x < 0 for x in (units, prompt, total)):
            errors.append("usage_invalid")
        elif prompt + units != total:
            errors.append("usage_total_mismatch")
    start = record.get("start_perf_ns")
    ttft = (first - start) / 1e6 if isinstance(start, int) and first is not None else None
    if ttft is not None and ttft < 0:
        errors.append("negative_ttft")
    tpot = None
    if isinstance(units, int) and units > 1 and first is not None and last is not None:
        tpot = (last - first) / 1e6 / (units - 1)
    else:
        errors.append("tpot_denominator_or_time_missing")
    if record.get("status") != 200:
        errors.append("http_" + str(record.get("status", "missing")))
    meta = record.get("metadata") or {}
    if meta.get("was_cancelled"):
        errors.append("cancelled")
    if record.get("error"):
        errors.append(error_kind(record["error"]))
    if meta.get("context_overflow_skip"):
        errors.append("context_overflow_skip")
    return {"errors": errors, "ttft_ms": ttft, "tpot_ms": tpot, "completion_units": units,
            "prompt_units": prompt, "total_units": total, "content_events": content_events,
            "output_bytes": output_bytes, "output_characters": output_characters,
            "content_sha256": content_hash.hexdigest(), "start_ns": start, "end_ns": end,
            "diagnostic": diagnostic}


class ResponseSources:
    """Content provenance, independent of cache classification and record identity."""
    def __init__(self, audit):
        self.audit = audit
        self.primes = defaultdict(list)
        self.misses = defaultdict(dict)
        self.hits = []

    def load_primes(self, batch, expected=4):
        files = sorted((batch / "native/prime").glob("source-??.json"))
        if len(files) != expected:
            self.audit.bad("prime_source_count_mismatch", len(files))
        for metadata_path in files:
            metadata = self.audit.json_file(metadata_path)
            path = self.audit.track(choose_file(metadata_path.with_name(metadata_path.stem + "-response.sse")))
            opener = gzip.open if gzip_encoded(path) else open
            with opener(path, "rb") as stream:
                raw = stream.read(8 * 1024**2 + 1)
            if len(raw) > 8 * 1024**2:
                self.audit.bad("prime_response_exceeds_inherited_decoded_cap", path.name)
                continue
            self.audit.inputs[str(path)]["sha256"] = sha256(path)
            decoded_hash = hashlib.sha256(raw).hexdigest()
            self.audit.inputs[str(path)]["decoded_sha256"] = decoded_hash
            if metadata.get("response_sha256") not in (None, decoded_hash):
                self.audit.bad("prime_response_metadata_sha256_mismatch", path.name)
            contents, done, finished = [], 0, False
            for line in raw.decode("utf-8-sig").splitlines():
                if not line.startswith("data:"):
                    continue
                value = line[5:].strip()
                if value == "[DONE]":
                    done += 1
                    continue
                item = json.loads(value)
                if done:
                    self.audit.bad("prime_data_after_done", path.name)
                for choice in item.get("choices") or []:
                    finished |= choice.get("finish_reason") is not None
                    content = (choice.get("delta") or {}).get("content")
                    if isinstance(content, str) and content:
                        contents.append(content)
            if (not contents or done != 1 or not finished or not metadata.get("intent_id")
                    or metadata.get("status") != 200 or metadata.get("sse_done") is not True):
                self.audit.bad("prime_response_incomplete_or_unlabelled", path.name)
                continue
            digest = hashlib.sha256("".join(contents).encode("utf-8")).hexdigest()
            self.primes[digest].append({"kind": "prime", "intent": metadata["intent_id"],
                                        "source_id": metadata_path.stem})

    def observe(self, identity, client, gateway, plan, path, decoded):
        if decoded["errors"] or path not in ("MISS", "L3_HIT"):
            return
        item = {"session_id": identity, "client_uuid": client, "gateway_request_id": gateway,
                "intent": plan.get("intent_id"), "cohort": plan.get("cohort"),
                "content_sha256": decoded["content_sha256"],
                "start_ns": decoded["start_ns"], "end_ns": decoded["end_ns"]}
        if path == "L3_HIT":
            self.hits.append(item)
        else:
            sources = self.misses[item["content_sha256"]]
            key = (item["intent"], item["cohort"])
            if key not in sources or item["end_ns"] < sources[key]["end_ns"]:
                sources[key] = item

    def finish(self):
        counts, records = Counter(), []
        for hit in self.hits:
            digest = hit["content_sha256"]
            primes = self.primes.get(digest, [])
            matches = list(self.misses.get(digest, {}).values())
            prior = [s for s in matches if s["end_ns"] <= hit["start_ns"]]
            eligible = primes + prior
            intents = sorted({s["intent"] for s in eligible if s["intent"] is not None})
            kind = ("prime" if primes else "measured_miss_prior" if prior else
                    "measured_miss_time_order_unverified" if matches else "missing")
            passed = bool(eligible) and hit["intent"] is not None and set(intents) == {hit["intent"]}
            verdict = ("verified_same_intent" if passed else "source_time_unverified" if
                       kind == "measured_miss_time_order_unverified" else "source_missing" if
                       kind == "missing" else "source_intent_mismatch_or_ambiguous")
            counts[kind] += 1
            counts["intent_verified_same" if passed else "intent_mismatch_or_unverified"] += 1
            record = {**hit, "source_kind": kind, "source_intents": intents,
                      "matched_same_intent": passed, "verdict": verdict,
                      "source_sample": (primes or prior or matches)[:2]}
            records.append(record)
            if not passed:
                self.audit.bad("l3_hit_response_source_intent_unverified", record)
        return {"passed": not counts["intent_mismatch_or_unverified"], "counts": dict(counts),
                "hit_count": len(self.hits), "per_hit_records": records,
                "definition": "L3 HIT is selected only by joined native HTTP headers. Concatenated content SHA must match a labelled same-arm prime or a complete measured MISS delivered before HIT request start; all eligible source intents must agree.",
                "scope": "Content-source and intent agreement, not an exact semantic-record ID or factual truth of Mock output. Distinct matching writers are not merged or relabelled."}


def verify(batch, arm, expected_count, *, labels=None, inputs=None, protocol=None):
    batch = Path(batch).resolve()
    window, closed = require_closed(batch)
    audit = Audit()
    audit.json_file(batch / "window.json")
    audit.json_file(batch / "native/closed.json")
    launch = audit.json_file(batch / "launch.json")
    argv = launch.get("argv", [])
    inputs = Path(inputs or cli_option(argv, "--input-file") or "")
    labels = Path(labels or ancestor_file(batch, "labels.jsonl") or "")
    protocol_path = Path(protocol or ancestor_file(batch, "protocol.json") or "")
    frozen = audit.json_file(protocol_path)
    if window.get("state") != "complete" or window.get("exit_code") != 0:
        audit.bad("window_failed_or_nonzero_exit", {"state": window.get("state"), "exit": window.get("exit_code"), "failure": window.get("failure")})
    if window.get("arm") != arm or window.get("planned_requests") != expected_count:
        audit.bad("window_arm_or_planned_count_mismatch")
    if expected_count < 2 or expected_count % 2:
        audit.bad("expected_count_must_be_positive_even")
    for flag, value in (("--request-count", str(expected_count)), ("--dataset-sampling-strategy", "sequential"),
                        ("--custom-dataset-type", "mooncake_trace"), ("--concurrency", str(window.get("concurrency")))):
        if cli_option(argv, flag) != value:
            audit.bad("launch_configuration_mismatch", flag)
    for flag in ("--export-http-trace", "--no-fixed-schedule"):
        if flag not in argv:
            audit.bad("launch_flag_missing", flag)
    planned, text_hashes = {}, set()
    for line, record in audit.lines(inputs):
        identity, payload = record.get("session_id"), record.get("payload") or {}
        if not identity or identity in planned:
            audit.bad("duplicate_or_missing_planned_id", {"id": identity, "line": line})
        messages = payload.get("messages") or []
        users = [m.get("content") for m in messages if m.get("role") == "user"]
        text = users[-1] if users and isinstance(users[-1], str) else None
        prompt_hash = hashlib.sha256(text.encode("utf-8")).hexdigest() if text is not None else None
        if not prompt_hash or prompt_hash in text_hashes:
            audit.bad("duplicate_or_missing_planned_prompt_hash", identity)
        text_hashes.add(prompt_hash)
        planned[identity] = {"prompt_sha256": prompt_hash, "payload_sha256": payload_digest(payload)}
    if len(planned) != expected_count:
        audit.bad("planned_id_count_mismatch", len(planned))
    if audit.inputs[str(inputs.resolve())]["sha256"] != launch.get("inputs_sha256"):
        audit.bad("launch_input_sha256_mismatch")
    label_ids = set()
    for line, record in audit.lines(labels):
        identity = record.get("session_id")
        if identity in label_ids:
            audit.bad("duplicate_label_id", identity)
        label_ids.add(identity)
        if identity in planned:
            planned[identity].update(cohort=record.get("cohort"), intent_id=record.get("intent_id"))
            if not record.get("intent_id"):
                audit.bad("label_semantic_intent_missing", identity)
            if record.get("prompt_sha256") != planned[identity]["prompt_sha256"]:
                audit.bad("planned_label_prompt_sha256_mismatch", identity)
    if frozen.get("labels_sha256") != audit.inputs[str(labels.resolve())]["sha256"]:
        audit.bad("frozen_labels_sha256_mismatch")
    if not window.get("pilot") and frozen.get("workload_sha256") != audit.inputs[str(inputs.resolve())]["sha256"]:
        audit.bad("frozen_workload_sha256_mismatch")
    planned_cohorts = Counter(v.get("cohort") for v in planned.values())
    if planned_cohorts != {"NEW": expected_count // 2, "REPEAT": expected_count // 2}:
        audit.bad("planned_cohorts_not_exact_5050", dict(planned_cohorts))
    native_path = batch / "artifacts/profile_export_aiperf.json"
    native = audit.json_file(native_path)
    if native.get("is_complete") is not True or native.get("was_cancelled") or native.get("error_summary"):
        audit.bad("native_incomplete_cancelled_or_errors", native.get("error_summary"))
    if metric(native, "request_count") != expected_count or metric(native, "completed_request_count") != expected_count:
        audit.bad("native_request_count_mismatch")
    if metric(native, "request_error_rate") != 0:
        audit.bad("native_request_error_rate_not_zero", native.get("request_error_rate"))
    traces, trace_sessions, gateways = {}, set(), set()
    for line, record in audit.lines(choose_file(batch / "artifacts/profile_export.jsonl")):
        meta = record.get("metadata") or {}
        if meta.get("benchmark_phase", "profiling") != "profiling":
            audit.bad("unexpected_nonprofiling_trace", line)
        client, identity = meta.get("x_request_id"), meta.get("conversation_id")
        if not client or client in traces:
            audit.bad("duplicate_or_missing_trace_client_uuid", {"line": line, "uuid": client})
        if not identity or identity in trace_sessions:
            audit.bad("duplicate_or_missing_trace_plan_id", {"line": line, "id": identity})
        trace_sessions.add(identity)
        trace = record.get("trace_data") or {}
        headers = {k.lower(): str(v) for k, v in (trace.get("response_headers") or {}).items()}
        gateway = headers.get("x-request-id")
        if arm == "l3":
            if not gateway or gateway in gateways:
                audit.bad("duplicate_or_missing_gateway_response_id", {"line": line, "id": gateway})
            gateways.add(gateway)
        traces[client] = {"id": identity, "headers": headers, "status": trace.get("response_status_code"),
                          "error": record.get("error"), "ttft_ms": native_value(record, "time_to_first_token"),
                          "tpot_ms": native_value(record, "inter_token_latency"),
                          "units": native_value(record, "usage_completion_tokens"),
                          "prompt_units": native_value(record, "usage_prompt_tokens"),
                          "total_units": native_value(record, "usage_total_tokens"), "line": line}
    if trace_sessions != set(planned):
        audit.bad("trace_plan_id_set_mismatch", {"missing": sorted(set(planned) - trace_sessions)[:8],
                                                "unexpected": sorted(x for x in trace_sessions - set(planned) if x is not None)[:8]})
    access = {}
    unselected_access = 0
    if arm == "l3":
        for line, record in audit.lines(choose_file(batch / "native/gateway.stdout.log"), allow_banner=True):
            if not isinstance(record, dict) or record.get("msg") != "request":
                continue
            gateway = record.get("request_id")
            if gateway not in gateways:
                unselected_access += 1
                continue
            if gateway in access:
                audit.bad("duplicate_gateway_access_id", gateway)
            access[gateway] = {k: record.get(k) for k in ("status", "cache_status", "cache_layer", "cache_outcome", "semantic_reason", "completion_tokens")}
            access[gateway]["line"] = line
        if set(access) != gateways:
            audit.bad("gateway_access_id_set_mismatch", {"missing": sorted(x for x in gateways - set(access) if x)[:8]})
    response_sources = ResponseSources(audit) if arm == "l3" else None
    if response_sources is not None:
        response_sources.load_primes(batch, frozen.get("prime_requests_each", 4))
    seen_ids, seen_clients = set(), set()
    counts, errors, cohorts, paths, reasons, http_statuses = (Counter() for _ in range(6))
    groups = defaultdict(lambda: {"requests": 0, "successful": 0, "ttft": [], "tpot": [], "completion_units": 0})
    intervals, success_intervals = [], []
    all_tpot, all_ttft = [], []
    chain = hashlib.sha256()
    for line, record in audit.lines(choose_file(batch / "artifacts/profile_export_raw.jsonl")):
        counts["raw_records"] += 1
        meta = record.get("metadata") or {}
        identity, client = meta.get("conversation_id"), meta.get("x_request_id")
        if meta.get("benchmark_phase", "profiling") != "profiling":
            audit.bad("unexpected_nonprofiling_raw", line)
        if not identity or identity in seen_ids:
            audit.bad("duplicate_or_missing_raw_plan_id", {"line": line, "id": identity})
        if not client or client in seen_clients:
            audit.bad("duplicate_or_missing_raw_client_uuid", {"line": line, "uuid": client})
        seen_ids.add(identity)
        seen_clients.add(client)
        plan, traced = planned.get(identity), traces.get(client)
        if plan is None:
            audit.bad("unexpected_raw_plan_id", identity)
            plan = {}
        if traced is None:
            audit.bad("raw_uuid_trace_missing", {"line": line, "uuid": client})
            traced = {"headers": {}}
        elif traced["id"] != identity:
            audit.bad("raw_uuid_trace_plan_id_mismatch", identity)
        headers = traced["headers"]
        gateway = headers.get("x-request-id")
        cache_status, layer, outcome = (headers.get(k, "") for k in ("x-cache-status", "x-cache-layer", "x-cache-outcome"))
        if arm == "l3":
            if cache_status not in ("HIT", "MISS", "MERGED") or not outcome:
                audit.bad("cache_header_missing_or_unknown", identity)
            if cache_status == "HIT" and (layer not in ("L1", "L2", "L3") or outcome != "STORED_HIT"):
                audit.bad("stored_hit_header_combination_invalid", identity)
            if cache_status == "MISS" and (layer or outcome != "MISS"):
                audit.bad("miss_header_combination_invalid", identity)
            logged = access.get(gateway)
            if logged is None:
                audit.bad("request_access_join_missing", identity)
            else:
                for field, actual in (("status", traced.get("status")), ("cache_status", cache_status),
                                      ("cache_layer", layer), ("cache_outcome", outcome)):
                    if (logged.get(field) if field == "status" else logged.get(field) or "") != actual:
                        audit.bad("header_access_" + field + "_mismatch", {"id": identity, "access_line": logged["line"]})
                reasons[logged.get("semantic_reason") or "unmeasured"] += 1
        elif cache_status or layer or outcome:
            audit.bad("baseline_has_cache_headers", identity)
        path = "DIRECT_MOCK" if arm == "baseline" else ("L3_HIT" if cache_status == "HIT" and layer == "L3" and outcome == "STORED_HIT" else cache_status or "UNKNOWN")
        cohort = plan.get("cohort", "UNKNOWN")
        cohorts[cohort] += 1
        paths[path] += 1
        if arm == "l3" and cohort == "NEW" and cache_status in ("HIT", "MERGED"):
            audit.bad("new_unexpected_reuse", identity)
        if arm == "l3" and (layer in ("L1", "L2") or cache_status == "MERGED"):
            audit.bad("l1_l2_or_merged_pollution", identity)
        result = decode_sse(record)
        http_statuses[str(record.get("status", "missing"))] += 1
        if traced.get("error"):
            result["errors"].append(error_kind(traced["error"]))
        if traced.get("status") != record.get("status"):
            audit.bad("raw_trace_http_status_mismatch", identity)
        messages = (record.get("payload") or {}).get("messages") or []
        users = [m.get("content") for m in messages if m.get("role") == "user"]
        prompt_hash = hashlib.sha256(users[-1].encode("utf-8")).hexdigest() if users and isinstance(users[-1], str) else None
        if prompt_hash != plan.get("prompt_sha256"):
            audit.bad("raw_prompt_label_sha256_mismatch", identity)
        if payload_digest(record.get("payload") or {}) != plan.get("payload_sha256"):
            audit.bad("raw_payload_frozen_parameters_mismatch", identity)
        for key, exported in (("completion_units", "units"), ("prompt_units", "prompt_units"), ("total_units", "total_units")):
            if result[key] != traced.get(exported):
                audit.bad("raw_native_" + key + "_mismatch", identity)
        for key in ("ttft_ms", "tpot_ms"):
            if not near(result[key], traced.get(key)):
                audit.bad("raw_native_" + key + "_mismatch", identity)
        for kind in set(result["errors"]):
            errors[kind] += 1
        good = not result["errors"]
        if response_sources is not None:
            response_sources.observe(identity, client, gateway, plan, path, result)
        counts["successful_complete" if good else "failed_or_incomplete"] += 1
        if result["tpot_ms"] is None:
            counts["missing_tpot"] += 1
        if isinstance(result["start_ns"], int) and isinstance(result["end_ns"], int) and result["end_ns"] >= result["start_ns"]:
            intervals.append((result["start_ns"], result["end_ns"]))
            if good:
                success_intervals.append(intervals[-1])
        else:
            audit.bad("http_observed_interval_missing_or_invalid", identity)
        counts["output_bytes"] += result["output_bytes"]
        counts["output_characters"] += result["output_characters"]
        counts["content_events"] += result["content_events"]
        if isinstance(result["completion_units"], int):
            counts["completion_units"] += result["completion_units"]
            counts["cache_delivery_units" if path == "L3_HIT" else "direct_or_miss_delivery_units"] += result["completion_units"]
        diagnostic = result["diagnostic"]
        if diagnostic and path in ("MISS", "DIRECT_MOCK") and diagnostic.get("generation_complete"):
            work = diagnostic.get("output_work_units")
            if work != result["completion_units"]:
                audit.bad("mock_generation_delivery_units_mismatch", identity)
            if isinstance(work, int):
                counts["backend_new_mock_work_units_observed"] += work
                counts["backend_generation_diagnostic_requests"] += 1
        for key in (("ALL", "ALL"), (cohort, "ALL"), (cohort, path)):
            group = groups[key]
            group["requests"] += 1
            group["successful"] += good
            if isinstance(result["completion_units"], int):
                group["completion_units"] += result["completion_units"]
            if good:
                group["ttft"].append(result["ttft_ms"])
                group["tpot"].append(result["tpot_ms"])
        if good:
            all_ttft.append(result["ttft_ms"])
            all_tpot.append(result["tpot_ms"])
        chain.update((json.dumps({"id": identity, "uuid": client, "gateway_id": gateway,
                                  "status": record.get("status"), "cache_status": cache_status,
                                  "layer": layer, "outcome": outcome, "output_sha256": result["content_sha256"],
                                  "ttft_ms": result["ttft_ms"], "tpot_ms": result["tpot_ms"]},
                                 sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"))
    if seen_ids != set(planned):
        audit.bad("raw_plan_id_set_mismatch", {"missing": sorted(set(planned) - seen_ids)[:8],
                                              "unexpected": sorted(x for x in seen_ids - set(planned) if x is not None)[:8]})
    if seen_clients != set(traces):
        audit.bad("raw_trace_uuid_set_mismatch")
    if counts["raw_records"] != expected_count or counts["successful_complete"] != expected_count:
        audit.bad("raw_count_or_complete_success_count_mismatch", dict(counts))
    if cohorts != {"NEW": expected_count // 2, "REPEAT": expected_count // 2}:
        audit.bad("observed_cohorts_not_exact_5050", dict(cohorts))
    if errors:
        audit.bad("request_errors_present", dict(errors))
    ttft, tpot = statistics(all_ttft), statistics(all_tpot)
    for name, value in (("time_to_first_token", ttft["mean"]), ("inter_token_latency", tpot["mean"])):
        if not near(value, metric(native, name)):
            audit.bad("independent_mean_native_" + name + "_mismatch", {"raw": value, "native": metric(native, name)})
    for name in ("total_usage_completion_tokens", "total_output_tokens"):
        if not near(counts["completion_units"], metric(native, name)):
            audit.bad("aggregate_" + name + "_mismatch")
    observed, successful = concurrency(intervals), concurrency(success_intervals)
    if successful["peak"] != window.get("concurrency"):
        audit.bad("successful_http_peak_differs_from_configured_concurrency", successful["peak"])
    source_intent = response_sources.finish() if response_sources is not None else None
    audit.unchanged()
    repeat_hits = sum(g["successful"] for (cohort, path), g in groups.items() if cohort == "REPEAT" and path == "L3_HIT")
    return {"schema": "independent_full_raw_http_access_verification_v1", "at_utc": datetime.now(timezone.utc).isoformat(),
            "passed": not audit.issues, "batch": str(batch), "arm": arm, "expected_count": expected_count,
            "scope": "Independently streamed complete raw SSE, native HTTP trace and selected Gateway access logs. No producer parsing functions or classified CSVs used.",
            "window": window, "closure_receipt": closed, "inputs": audit.inputs,
            "integrity_issues": dict(audit.issues), "issue_examples": dict(audit.examples),
            "counts": dict(counts), "request_error_classification": dict(errors),
            "http_status_counts": dict(http_statuses),
            "cohort_counts": dict(cohorts), "path_counts": dict(paths), "semantic_reasons": dict(reasons),
            "unselected_access_records": unselected_access,
            "request_chain_sha256": chain.hexdigest(),
            "l3_hit_response_source_intent": source_intent,
            "native_export_original": native,
            "independent_ttft_ms": ttft, "independent_request_arithmetic_mean_tpot_ms": tpot["mean"],
            "valid_tpot_requests": len(all_tpot), "tpot_formula": "(last_nonempty_content_perf_ns-first_nonempty_content_perf_ns)/1e6/(usage.completion_tokens-1), arithmetic mean across complete requests; one-content replay has measured zero interval; missing time remains missing",
            "groups": [{"cohort": k[0], "path": k[1], "requests": g["requests"], "successful": g["successful"],
                        "failed": g["requests"]-g["successful"], "ttft_ms": statistics(g["ttft"]),
                        "request_mean_tpot_ms": statistics(g["tpot"])["mean"], "completion_units": g["completion_units"]}
                       for k, g in sorted(groups.items())],
            "repeat_real_l3_hit_rate": {"hits": repeat_hits, "denominator": expected_count//2,
                                        "percent": repeat_hits/(expected_count//2)*100 if expected_count >= 2 else None},
            "http_observed_concurrency_all_responses": observed, "http_observed_concurrency_successful_complete": successful,
            "unit": "Mock output work unit and cached delivery, not real-model token generation",
            "limitations": ["Parser/trace evidence does not prove Mock arithmetic or factual answer correctness.",
                            "Process exit receipts do not establish semantic drain.",
                            "No attribution of missing embedding/reranker/vector stage timings is invented.",
                            "This per-window audit does not grant resource admission or replace paired performance,3 independent repeats or formal long stability.",
                            "Pilot subset verification does not establish that full workload request hash matches the protocol."]}


def self_test():
    class Fixture(unittest.TestCase):
        def setUp(self):
            self.temp = tempfile.TemporaryDirectory(prefix="routecache-independent-verify-")
            self.root = Path(self.temp.name)
            self.batch = self.root / "batches/test-l3"
            (self.batch / "artifacts").mkdir(parents=True)
            (self.batch / "native").mkdir()
            def save(path, value):
                path.write_text(json.dumps(value), encoding="utf-8")
            self.save = save
            self.raw, self.traces, logs, labels, inputs = [], [], [], [], []
            prime = self.batch / "native/prime"
            prime.mkdir()
            for i, intent in enumerate(("intent-1", "intent-3", "unused-a", "unused-b"), 1):
                content = "cached-1" if intent == "intent-1" else "cached-3" if intent == "intent-3" else intent
                save(prime / f"source-{i:02}.json", {"intent_id": intent, "status": 200, "sse_done": True})
                body = "data: " + json.dumps({"choices": [{"delta": {"content": content}, "finish_reason": "stop"}]}) + "\n\ndata: [DONE]\n\n"
                (prime / f"source-{i:02}-response.sse.gz").write_bytes(gzip.compress(body.encode(), mtime=0))
            for i in range(4):
                cohort = "NEW" if i % 2 == 0 else "REPEAT"
                identity, client, gateway, text = f"{cohort}-{i}", f"uuid-{i}", f"req-{i}", f"different task {i}"
                payload = {"messages": [{"role": "user", "content": text}]}
                labels.append({"session_id": identity, "cohort": cohort, "intent_id": f"intent-{i}", "prompt_sha256": hashlib.sha256(text.encode()).hexdigest()})
                inputs.append({"session_id": identity, "payload": payload})
                start = (i+1)*100000000
                hit = cohort == "REPEAT"
                times = [(start+2000000, f"cached-{i}")] if hit else [(start+10000000, f"new-{i}"), (start+20000000, "-done")]
                responses = [{"perf_ns": t, "packets": [{"name": "data", "value": json.dumps({"choices": [{"delta": {"content": content}, "finish_reason": None}]})}]} for t, content in times]
                usage = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5}
                responses.extend([{"perf_ns": times[-1][0], "packets": [{"name": "data", "value": json.dumps({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": usage})}]},
                                  {"perf_ns": times[-1][0], "packets": [{"name": "data", "value": "[DONE]"}]}])
                meta = {"conversation_id": identity, "x_request_id": client, "was_cancelled": False}
                self.raw.append({"metadata": meta, "start_perf_ns": start, "status": 200, "responses": responses, "payload": payload})
                headers = {"X-Request-Id": gateway, "X-Cache-Status": "HIT" if hit else "MISS", "X-Cache-Layer": "L3" if hit else "", "X-Cache-Outcome": "STORED_HIT" if hit else "MISS"}
                metrics = {k: {"value": v} for k, v in {"time_to_first_token": 2 if hit else 10, "inter_token_latency": 0 if hit else 5, "usage_completion_tokens": 3, "usage_prompt_tokens": 2, "usage_total_tokens": 5}.items()}
                self.traces.append({"metadata": meta, "metrics": metrics, "trace_data": {"response_status_code": 200, "response_headers": headers}})
                logs.append({"msg": "request", "request_id": gateway, "status": 200, "cache_status": "HIT" if hit else "MISS", "cache_layer": "L3" if hit else None, "cache_outcome": "STORED_HIT" if hit else "MISS"})
            self.jsonl(self.root / "labels.jsonl", labels)
            self.jsonl(self.root / "requests.jsonl", inputs)
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw)
            self.jsonl(self.batch / "artifacts/profile_export.jsonl", self.traces)
            with gzip.open(self.batch / "native/gateway.stdout.log.gz", "wt", encoding="utf-8") as stream:
                for item in logs:
                    stream.write(json.dumps(item)+"\n")
            save(self.root / "protocol.json", {"workload_sha256": sha256(self.root / "requests.jsonl"), "labels_sha256": sha256(self.root / "labels.jsonl")})
            save(self.batch / "window.json", {"state": "complete", "finished_at_utc": "fixture", "exit_code": 0, "arm": "l3", "planned_requests": 4, "concurrency": 1, "owned_children_still_alive": []})
            save(self.batch / "native/closed.json", {"process_exits": [{"surviving_owned_pids": [], "unknown_owned_pids": []}]})
            save(self.batch / "launch.json", {"argv": ["--input-file", str(self.root / "requests.jsonl"), "--request-count", "4", "--concurrency", "1", "--custom-dataset-type", "mooncake_trace", "--dataset-sampling-strategy", "sequential", "--no-fixed-schedule", "--export-http-trace"], "inputs_sha256": sha256(self.root / "requests.jsonl")})
            save(self.batch / "artifacts/profile_export_aiperf.json", {"is_complete": True, "was_cancelled": False, "error_summary": [], "request_count": {"avg": 4}, "completed_request_count": {"avg": 4}, "request_error_rate": {"avg": 0}, "time_to_first_token": {"avg": 6}, "inter_token_latency": {"avg": 2.5}, "total_output_tokens": {"avg": 12}, "total_usage_completion_tokens": {"avg": 12}})

        def tearDown(self):
            self.temp.cleanup()

        def jsonl(self, path, rows):
            path.write_text("".join(json.dumps(r)+"\n" for r in rows), encoding="utf-8")

        def test_complete_replay_and_mean(self):
            result = verify(self.batch, "l3", 4)
            self.assertTrue(result["passed"], result["integrity_issues"])
            self.assertEqual(result["independent_request_arithmetic_mean_tpot_ms"], 2.5)
            self.assertEqual(result["repeat_real_l3_hit_rate"]["hits"], 2)

        def test_missing_timestamp_is_not_zero(self):
            del self.raw[1]["responses"][0]["perf_ns"]
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw)
            result = verify(self.batch, "l3", 4)
            self.assertFalse(result["passed"])
            self.assertEqual(result["counts"]["missing_tpot"], 1)

        def test_duplicate_raw_is_not_deleted(self):
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw + self.raw[:1])
            result = verify(self.batch, "l3", 4)
            self.assertFalse(result["passed"])
            self.assertEqual(result["counts"]["raw_records"], 5)

        def test_header_access_outcome_conflict(self):
            self.traces[0]["trace_data"]["response_headers"]["X-Cache-Outcome"] = "STORED_HIT"
            self.jsonl(self.batch / "artifacts/profile_export.jsonl", self.traces)
            result = verify(self.batch, "l3", 4)
            self.assertIn("header_access_cache_outcome_mismatch", result["integrity_issues"])

        def test_frozen_parameters_changed(self):
            self.raw[0]["payload"]["temperature"] = 0.9
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw)
            result = verify(self.batch, "l3", 4)
            self.assertIn("raw_payload_frozen_parameters_mismatch", result["integrity_issues"])

        def test_gzip_magic_with_original_jsonl_names(self):
            for name in ("profile_export_raw.jsonl", "profile_export.jsonl"):
                path = self.batch / "artifacts" / name
                content = path.read_bytes()
                path.write_bytes(gzip.compress(content, mtime=0))
            result = verify(self.batch, "l3", 4)
            self.assertTrue(result["passed"], result["integrity_issues"])

        def test_final_jsonl_gz_extension_fallback(self):
            for name in ("profile_export_raw.jsonl", "profile_export.jsonl"):
                path = self.batch / "artifacts" / name
                destination = path.with_name(path.name + ".gz")
                destination.write_bytes(gzip.compress(path.read_bytes(), mtime=0))
                path.unlink()
            result = verify(self.batch, "l3", 4)
            self.assertTrue(result["passed"], result["integrity_issues"])
            self.assertTrue(any(p.endswith("profile_export_raw.jsonl.gz") for p in result["inputs"]))

        def test_unmatched_hit_body_rejected(self):
            item = json.loads(self.raw[1]["responses"][0]["packets"][0]["value"])
            item["choices"][0]["delta"]["content"] = "unknown cache source"
            self.raw[1]["responses"][0]["packets"][0]["value"] = json.dumps(item)
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw)
            result = verify(self.batch, "l3", 4)
            self.assertIn("l3_hit_response_source_intent_unverified", result["integrity_issues"])

        def test_wrong_prime_intent_rejected(self):
            self.save(self.batch / "native/prime/source-01.json", {"intent_id": "wrong-intent", "status": 200, "sse_done": True})
            result = verify(self.batch, "l3", 4)
            self.assertFalse(result["l3_hit_response_source_intent"]["passed"])

        def test_measured_miss_same_intent_source_permitted(self):
            audit = Audit()
            sources = ResponseSources(audit)
            decoded = {"errors": [], "content_sha256": "same-body", "start_ns": 10, "end_ns": 20}
            sources.observe("repeat-source", "uuid-source", "gateway-source", {"intent_id": "S1", "cohort": "REPEAT"}, "MISS", decoded)
            sources.observe("repeat-hit", "uuid-hit", "gateway-hit", {"intent_id": "S1", "cohort": "REPEAT"}, "L3_HIT", {**decoded, "start_ns": 30, "end_ns": 40})
            result = sources.finish()
            self.assertTrue(result["passed"])
            self.assertEqual(result["counts"]["measured_miss_prior"], 1)

        def test_later_or_ambiguous_miss_source_not_verified(self):
            for wrong_intent, late in ((True, False), (False, True)):
                sources = ResponseSources(Audit())
                decoded = {"errors": [], "content_sha256": "same-body", "start_ns": 10, "end_ns": 50 if late else 20}
                sources.observe("source", "uuid-source", "gateway-source", {"intent_id": "S2" if wrong_intent else "S1", "cohort": "REPEAT"}, "MISS", decoded)
                sources.observe("hit", "uuid-hit", "gateway-hit", {"intent_id": "S1", "cohort": "REPEAT"}, "L3_HIT", {**decoded, "start_ns": 30, "end_ns": 40})
                self.assertFalse(sources.finish()["passed"])

        def test_hit_record_before_earlier_miss_shard_is_valid(self):
            sources = ResponseSources(Audit())
            decoded = {"errors": [], "content_sha256": "shared", "start_ns": 30, "end_ns": 40}
            plan = {"intent_id": "S1", "cohort": "REPEAT"}
            sources.observe("hit-first-in-file", "hit", "gateway-hit", plan, "L3_HIT", decoded)
            sources.observe("miss-in-later-shard", "miss", "gateway-miss", plan, "MISS",
                            {**decoded, "start_ns": 10, "end_ns": 20})
            result = sources.finish()
            self.assertTrue(result["passed"])
            self.assertEqual(result["counts"]["measured_miss_prior"], 1)

        def test_new_reuse_is_reported(self):
            headers = self.traces[0]["trace_data"]["response_headers"]
            headers.update({"X-Cache-Status": "HIT", "X-Cache-Layer": "L3", "X-Cache-Outcome": "STORED_HIT"})
            self.jsonl(self.batch / "artifacts/profile_export.jsonl", self.traces)
            result = verify(self.batch, "l3", 4)
            self.assertIn("new_unexpected_reuse", result["integrity_issues"])

        def test_capture_in_list_still_alive_refused(self):
            self.save(self.batch / "native/closed.json", {"process_exits": [{"log_capture": [{"alive": True, "error": None}]}]})
            with self.assertRaisesRegex(ValueError, "Refusing raw"):
                verify(self.batch, "l3", 4)

        def test_missing_usage_cannot_pass(self):
            del self.raw[0]["responses"][-2]["packets"][0]["value"]
            self.jsonl(self.batch / "artifacts/profile_export_raw.jsonl", self.raw)
            result = verify(self.batch, "l3", 4)
            self.assertFalse(result["passed"])
            self.assertEqual(result["request_error_classification"]["usage_missing"], 1)

        def test_running_refused_before_invalid_raw_read(self):
            self.save(self.batch / "window.json", {"state": "running"})
            (self.batch / "artifacts/profile_export_raw.jsonl").write_text("INVALID", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Refusing raw"):
                verify(self.batch, "l3", 4)

        def test_concurrency_time_integration(self):
            result = concurrency([(0, 20), (10, 30)])
            self.assertEqual(result["peak"], 2)
            self.assertAlmostEqual(result["average"], 4/3)

        def test_peak_is_not_sustained_concurrency(self):
            result = concurrency([(0, 10)] * 1000 + [(0, 20)])
            self.assertEqual(result["peak"], 1001)
            self.assertEqual(result["thresholds"]["1000"]["fraction_of_full_span"], 0.5)
            self.assertEqual(result["thresholds"]["1024"]["fraction_of_full_span"], 0)

    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Fixture))
    return 0 if result.wasSuccessful() else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path)
    parser.add_argument("--arm", choices=("baseline", "l3"))
    parser.add_argument("--expected-count", type=int)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--labels", type=Path)
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--protocol", type=Path)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    if any(value is None for value in (args.batch, args.arm, args.expected_count, args.output)):
        parser.error("--batch, --arm, --expected-count and --output are required")
    if args.output.exists():
        parser.error("output already exists; preserve prior verification receipts")
    try:
        result = verify(args.batch, args.arm, args.expected_count, labels=args.labels, inputs=args.inputs, protocol=args.protocol)
    except (OSError, EOFError, ValueError, TypeError, KeyError) as error:
        result = {"schema": "independent_full_raw_http_access_verification_v1", "passed": False,
                  "at_utc": datetime.now(timezone.utc).isoformat(), "batch": str(args.batch),
                  "arm": args.arm, "expected_count": args.expected_count,
                  "verification_error": type(error).__name__ + ": " + str(error)}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"passed": result["passed"], "output": str(args.output),
                      "issues": result.get("integrity_issues"), "error": result.get("verification_error")}))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
