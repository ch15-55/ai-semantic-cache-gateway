"""Read-only reconstruction of historical C30 missing_slot opportunities.

No server is started and no online matcher, workload or historical file is changed.
The final Qdrant payload is content evidence, never by itself availability evidence.
Only the four completed, profiled pre-run sources establish available candidates.
"""
from __future__ import annotations

import ast
import base64
import csv
import gzip
import hashlib
import json
import math
import struct
from collections import Counter, defaultdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
ROOT = OUT.parents[1]
SCOPE_FIELDS = (
    "tenant_scope", "model_scope", "revision_scope", "knowledge_scope",
    "prompt_scope", "constraint_scope", "extra_scope",
)
FACTS = {
    "S1": {"entity": "cross-replica L2 shared cache entries", "action": "default retention lifetime", "unit": "time", "scope": "current service configuration", "version": "unchanged frozen configuration", "fact": "cache/l2/lifetime"},
    "S2": {"entity": "stored embedding vectors in the configured collection", "action": "configured vector dimension", "unit": "coordinate count", "scope": "current service configuration", "version": "unchanged frozen configuration", "fact": "embedding_vector//dimension"},
    "S3": {"entity": "reranker input candidate list", "action": "maximum candidates in a single invocation/batch", "unit": "candidate entries", "scope": "current service configuration", "version": "unchanged frozen configuration", "fact": "reranker//input_candidate_limit"},
    "S4": {"entity": "process-local L1 memory cache", "action": "maximum entry capacity", "unit": "cache entries", "scope": "current service configuration", "version": "unchanged frozen configuration", "fact": "cache/l1/entry_capacity"},
}
PRIME_TEXT = {
    "S1": "跨副本共享缓存层里的条目，默认会保留多长时间？",
    "S2": "存放嵌入向量的集合，每条记录的向量长度配置成了多少？",
    "S3": "调用重排接口时，一次最多会带上多少条候选？",
    "S4": "进程内那一级缓存最多允许保留多少个条目？",
}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def text_sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def dump(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def csv_write(path, rows):
    with Path(path).open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        for row in rows:
            w.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v for k, v in row.items()})


def raw_lz4_payload(data, start):
    """Decode an independent size-prefixed raw LZ4 payload; reject invalid blocks."""
    size = struct.unpack_from("<I", data, start)[0]
    if not 100 <= size <= 1_000_000:
        raise ValueError("invalid uncompressed length")
    out = bytearray()
    pos = start + 4
    while len(out) < size:
        token = data[pos]
        pos += 1
        literals = token >> 4
        if literals == 15:
            while True:
                extra = data[pos]
                pos += 1
                literals += extra
                if extra != 255:
                    break
        out += data[pos:pos + literals]
        pos += literals
        if len(out) >= size:
            break
        offset = int.from_bytes(data[pos:pos + 2], "little")
        pos += 2
        if not 0 < offset <= len(out):
            raise ValueError("invalid LZ4 offset")
        length = (token & 15) + 4
        if (token & 15) == 15:
            while True:
                extra = data[pos]
                pos += 1
                length += extra
                if extra != 255:
                    break
        if len(out) + length > size:
            raise ValueError("LZ4 output exceeds size")
        for _ in range(length):
            out.append(out[-offset])
    if len(out) != size:
        raise ValueError("LZ4 size mismatch")
    return json.loads(out), pos


def recover_payloads(storage_root):
    """Read retained payload pages only; returned locator is not a Qdrant point ID."""
    records = []
    for path in sorted(Path(storage_root).rglob("page_*.dat.gz")):
        data = gzip.open(path, "rb").read()
        pos = 0
        while pos + 8 <= len(data):
            size = struct.unpack_from("<I", data, pos)[0]
            # All retained semantic objects have sorted JSON beginning constraint_scope.
            if 100 <= size <= 1_000_000 and data[pos + 4] >> 4 == 15 and data[pos + 6:pos + 8] == b'{"':
                obj, end = raw_lz4_payload(data, pos)
                if obj.get("entry_kind") == "routecache_semantic":
                    records.append({"payload": obj, "page": str(path), "offset": pos,
                                    "payload_sha256": text_sha(json.dumps(obj, sort_keys=True, separators=(",", ":")))})
                pos = math.ceil(end / 128) * 128
            else:
                pos += 128
    return records


def response_content(path):
    result = ""
    done = False
    for line in gzip.open(path, "rt", encoding="utf-8"):
        if line.strip() == "data: [DONE]":
            done = True
        if line.startswith("data: {"):
            obj = json.loads(line[6:])
            result += "".join(c.get("delta", {}).get("content") or "" for c in obj.get("choices", []))
    assert done
    return result


def content_value(payload):
    body = json.loads(base64.b64decode(payload["value"], validate=True))
    return "".join(c.get("message", {}).get("content") or "" for c in body.get("choices", []))


def logs_read(path):
    result = {}
    for line_no, line in enumerate(gzip.open(path, "rt", encoding="utf-8"), 1):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("request_id"):
            assert obj["request_id"] not in result
            result[obj["request_id"]] = (line_no, obj)
    return result


def grammar_read():
    values = {}
    for node in ast.parse((ROOT / "workload.py").read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            key = node.targets[0].id
            if key in {"PREFIXES", "CONTEXTS", "SUFFIXES", "MAINS"}:
                values[key] = ast.literal_eval(node.value)
    assert set(values) == {"PREFIXES", "CONTEXTS", "SUFFIXES", "MAINS"}
    return values


def decompose(question, grammar):
    # This is an offline finite-text review inventory, never an online matching rule.
    matches = []
    for prefix in grammar["PREFIXES"]:
        for context in grammar["CONTEXTS"]:
            opening = prefix + context
            if not question.startswith(opening):
                continue
            tail = question[len(opening):]
            for family, stems in grammar["MAINS"].items():
                for index, stem in enumerate(stems):
                    if tail.startswith(stem) and tail[len(stem):] in grammar["SUFFIXES"]:
                        matches.append({"family": family, "stem_index": index,
                                        "stem": stem, "prefix": prefix,
                                        "current_configuration_context": context,
                                        "output_only_suffix": tail[len(stem):]})
    assert len(matches) <= 1
    return matches[0] if matches else None


def main():
    labels_path = ROOT / "h30/data/labels.jsonl"
    input_path = ROOT / "h30/data/requests.jsonl"
    labels = {r["session_id"]: r for r in map(json.loads, labels_path.open(encoding="utf-8"))}
    inputs = {r["session_id"]: r["payload"] for r in map(json.loads, input_path.open(encoding="utf-8"))}
    grammar = grammar_read()
    manifest = {str(p): sha(p) for p in [labels_path, input_path, ROOT / "workload.py", Path(__file__)]}
    all_rows = []
    summaries = []
    prime_proofs = []
    for arm, expected_total, expected_missing in [(2, 1918, 282), (3, 1698, 262)]:
        native = ROOT / f"h30/a{arm:02}/batches/c030-gateway/native"
        logs_path = native / "gateway.stdout.log.gz"
        requests_path = ROOT / f"heterogeneous-c30-20261105/arm-{arm:02}/requests.csv"
        before = read_json(native / "cache-stats-before.json")
        after = read_json(native / "cache-stats-after.json")
        convergence = read_json(native / "prime/profile-convergence.json")
        logs = logs_read(logs_path)
        requests = list(csv.DictReader(requests_path.open(encoding="utf-8-sig")))
        assert len(requests) == expected_total
        payloads = recover_payloads(ROOT / f"h30/a{arm:02}/c030/nt/dependencies/qdrant-storage")
        assert len(payloads) == after["semantic_l3"]["stores"]
        assert len({tuple(x["payload"][f] for f in SCOPE_FIELDS) for x in payloads}) == 1
        by_question = defaultdict(list)
        for rec in payloads:
            by_question[rec["payload"]["question"]].append(rec)
        assert all(len(v) == 1 for v in by_question.values())
        profile = next(x for x in before["semantic_l3"]["slot_observation"]["classes"] if x["class"] == "profile")
        assert before["stores"] == before["semantic_l3"]["stores"] == before["semantic_l3"]["stage1_index"]["entries"] == 4
        assert profile["hold_started"] == profile["hold_finished"] == 4 and profile["active"] == 0
        assert convergence["stable"] and convergence["points_at_least_four"]
        available_ns = max(x["unix_ns"] for x in convergence["observations"])
        primes = {}
        for index, family in enumerate(FACTS, 1):
            path = native / f"prime/source-{index:02}.json"
            source = read_json(path)
            source_sse = native / f"prime/source-{index:02}-response.sse.gz"
            q = source["request"]["messages"][0]["content"]
            assert q == PRIME_TEXT[family]
            rec = by_question[q][0]
            payload = rec["payload"]
            line_no, event = logs[source["response_request_id"]]
            assert source["status"] == 200 and source["sse_done"] and event["cache_stored"]
            assert payload["slots"]["question_fact"] == FACTS[family]["fact"]
            assert content_value(payload) == response_content(source_sse)
            assert sha(source_sse)  # encoded archive SHA; source records hash raw SSE below.
            assert hashlib.sha256(gzip.open(source_sse, "rb").read()).hexdigest() == source["response_sha256"]
            assert event["cache_leader_complete_unix_ns"] <= available_ns
            assert payload["stored_at"] <= available_ns // 1_000_000_000 < payload["expires_at"]
            proof = {"arm": arm, "family_offline_review_only": family,
                     "source_json": str(path), "source_request_id": source["response_request_id"],
                     "source_sse": str(source_sse), "source_log": str(logs_path), "source_log_line": line_no,
                     "source_question": q, "payload_page": rec["page"], "payload_page_offset": rec["offset"],
                     "payload_sha256": rec["payload_sha256"], "payload_stored_at_seconds": payload["stored_at"],
                     "payload_expires_at_seconds": payload["expires_at"], "source_content_sha256": text_sha(content_value(payload)),
                     "profile_available_before_unix_ns": available_ns, "prime_source_content_matches_payload": True,
                     "pre_native_profile_holds_finished": 4, "pre_native_stage1_entries": 4,
                     "seven_scopes": {f: payload[f] for f in SCOPE_FIELDS}, "source_backend": event["backend_id"]}
            prime_proofs.append(proof)
            primes[family] = (source, rec, proof, event)
            for p in [path, source_sse]: manifest[str(p)] = sha(p)
        rows = []
        for csv_row, req in enumerate(requests, 2):
            line_no, event = logs[req["response_request_id"]]
            if not (req["cohort"] == "REPEAT" and req["cache_status"] == "MISS" and event.get("semantic_reason") == "missing_slot"):
                continue
            label = labels[req["label_id"]]
            q = inputs[req["label_id"]]["messages"][0]["content"]
            assert q == label["prompt"] and text_sha(q) == req["text_sha256"] == label["prompt_sha256"]
            shape = decompose(q, grammar)
            family = shape["family"] if shape else None
            classification = "UNKNOWN"
            reason = "No independently reviewed finite wording decomposition"
            evidence = {}
            if shape:
                source, rec, proof, prime_event = primes[family]
                source_params = {k: v for k, v in source["request"].items() if k != "messages"}
                request_params = {k: v for k, v in inputs[req["label_id"]].items() if k != "messages"}
                evidence = {
                    "query_entity_action_unit_scope_version": FACTS[family],
                    "query_literal_stem": shape["stem"], "source_question": proof["source_question"],
                    "explicit_numeric_value_or_changed_version": False,
                    "output_suffix_is_response_presentation_only": True,
                    "same_non_message_request_parameters": source_params == request_params,
                    "same_single_user_role_without_system_history_or_tools": len(source["request"]["messages"]) == len(inputs[req["label_id"]]["messages"]) == 1 and source["request"]["messages"][0]["role"] == inputs[req["label_id"]]["messages"][0]["role"] == "user",
                    "same_log_tenant_and_model": (event["tenant"], event["model"]) == (prime_event["tenant"], prime_event["model"]),
                    "same_seven_scope_bucket": len({tuple(p["payload"][f] for f in SCOPE_FIELDS) for p in payloads}) == 1,
                    "source_already_profiled_before_handler": available_ns < event["handler_enter_unix_ns"],
                    "source_not_expired_at_handler": rec["payload"]["expires_at"] * 1_000_000_000 > event["handler_enter_unix_ns"],
                    "source_bytes_match": proof["prime_source_content_matches_payload"],
                }
                checks = [v for v in evidence.values() if isinstance(v, bool)][1:]
                # explicit_numeric... is intentionally false; all remaining checks must be true.
                if all(checks):
                    classification = "SAFE_RECOVERABLE"
                    reason = "Same explicit configuration question; completed pre-run prime exists under unchanged seven scopes and valid TTL; exact source Mock content recovered"
                else:
                    reason = "Incomplete or conflicting source availability/applicability evidence"
            stored_query = by_question.get(q, [])
            query_slots = stored_query[0]["payload"]["slots"] if stored_query else None
            row = {
                "arm": arm, "full_request_denominator": len(requests), "requests_csv": str(requests_path),
                "requests_csv_row": csv_row, "fixed_input_id": req["label_id"], "response_request_id": req["response_request_id"],
                "gateway_log": str(logs_path), "gateway_log_line": line_no, "handler_enter_unix_ns": event["handler_enter_unix_ns"],
                "cohort": req["cohort"], "cache_status": req["cache_status"], "semantic_reason": event["semantic_reason"],
                "query": q, "query_sha256": text_sha(q), "offline_semantic_review": shape,
                "classification": classification, "reason": reason, "applicability_evidence": evidence,
                "available_prime_source": primes[family][2] if family else None,
                "actual_retrieval_candidate_id": None,
                "candidate_role": "counterfactual already-available source; actual failed lookup did not expose a selected candidate",
                "future_own_profile_slots_diagnostic_only": query_slots,
                "future_own_profile_not_used_for_availability": True,
                "observed_request_tpot_ms_per_mock_unit": float(req["tpot_ms_per_Mock_unit"]),
                "complete_replay_historical_tpot_ms_per_mock_unit": 0.0,
                "opportunity_tpot_saved_over_all_requests_ms": float(req["tpot_ms_per_Mock_unit"]) / len(requests) if classification == "SAFE_RECOVERABLE" else 0.0,
                "no_inflight_or_future_source_reuse_counted": True,
                "fact_answer_correctness": "UNKNOWN: synthetic Mock output contains no actual configuration value",
            }
            rows.append(row)
        assert len(rows) == expected_missing
        assert len({r["fixed_input_id"] for r in rows}) == expected_missing
        counts = Counter(r["classification"] for r in rows)
        assert all(float(r["tpot_ms_per_Mock_unit"]) == 0 and int(r["content_events"]) == 1 for r in requests if r["cache_status"] == "HIT")
        category = {key: {"requests": counts[key], "fraction_of_all_requests": counts[key] / len(requests),
                          "fraction_of_missing_slot_subset": counts[key] / len(rows)} for key in ["SAFE_RECOVERABLE", "MUST_ORIGIN", "UNKNOWN"]}
        all_mean = sum(float(r["tpot_ms_per_Mock_unit"]) for r in requests) / len(requests)
        opportunity = sum(r["opportunity_tpot_saved_over_all_requests_ms"] for r in rows)
        summary = {"arm": arm, "all_requests": len(requests),
                   "actual_hits": sum(r["cache_status"] == "HIT" for r in requests),
                   "repeat_miss": sum(r["cache_status"] == "MISS" and r["cohort"] == "REPEAT" for r in requests),
                   "repeat_missing_slot": len(rows), "classification": category,
                   "unique_fixed_input_ids": len({r["fixed_input_id"] for r in rows}),
                   "offline_stem_families": dict(Counter(r["offline_semantic_review"]["family"] for r in rows)),
                   "same_text_final_profile_diagnostic_available": sum(r["future_own_profile_slots_diagnostic_only"] is not None for r in rows),
                   "same_text_final_profile_question_fact_unknown": sum((r["future_own_profile_slots_diagnostic_only"] or {}).get("question_fact") == "?" for r in rows),
                   "same_text_final_profile_quantifiers": dict(Counter((r["future_own_profile_slots_diagnostic_only"] or {}).get("quantifier", "absent_or_profile_unavailable") for r in rows)),
                   "all_request_equal_weight_tpot_ms": all_mean,
                   "counterfactual_equal_weight_tpot_saving_ms": opportunity,
                   "counterfactual_equal_weight_tpot_saving_fraction": opportunity / all_mean,
                   "counterfactual_mean_tpot_ms": all_mean - opportunity,
                   "opportunity_assumptions": "Only these observed misses become complete replay (TPOT=0); every other historical request unchanged. Closed-loop issuance/backend scheduling/cache evolution are not replayed.",
                   "payload_records_recovered": len(payloads)}
        summaries.append(summary)
        dump(OUT / f"arm-{arm:02}-summary.json", summary)
        csv_write(OUT / f"arm-{arm:02}-missing-slot.csv", rows)
        with (OUT / f"arm-{arm:02}-payloads.jsonl").open("w", encoding="utf-8") as f:
            for obj in payloads: f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        all_rows.extend(rows)
        for p in [logs_path, requests_path, native / "cache-stats-before.json", native / "cache-stats-after.json", native / "prime/profile-convergence.json"]:
            manifest[str(p)] = sha(p)
        for p in (ROOT / f"h30/a{arm:02}/c030/nt/dependencies/qdrant-storage").rglob("page_*.dat.gz"):
            manifest[str(p)] = sha(p)
    grouped = defaultdict(list)
    for row in all_rows: grouped[row["fixed_input_id"]].append(row)
    dedup = [{"fixed_input_id": key, "arms": [x["arm"] for x in rows], "query": rows[0]["query"],
              "classifications": [x["classification"] for x in rows],
              "classification": rows[0]["classification"] if len({x["classification"] for x in rows}) == 1 else "UNKNOWN",
              "note": "Input-ID dedup is a separate descriptive denominator; per-arm request-weighted opportunities retain their own full denominators."}
             for key, rows in sorted(grouped.items())]
    csv_write(OUT / "missing-slot-all.csv", all_rows)
    csv_write(OUT / "missing-slot-fixed-input-deduplicated.csv", dedup)
    dump(OUT / "prime-source-proof.json", prime_proofs)
    dump(OUT / "audit-summary.json", {"arms": summaries, "combined_request_occurrences": len(all_rows),
                                     "unique_fixed_input_ids": len(dedup),
                                     "dedup_classification_counts": dict(Counter(x["classification"] for x in dedup)),
                                     "scope": "Historical question-equivalent synthetic-response replay opportunity; not factual answer accuracy or measured patch gain"})
    # Hard negatives are real retained prompts from outside the target REPEAT subset.
    hard = []
    for label in list(labels.values())[:2]:
        if label["cohort"] == "NEW":
            hard.append({"query_id": label["session_id"], "query": label["prompt"], "candidate": PRIME_TEXT["S1"],
                         "classification": "MUST_ORIGIN", "reason": "Distinct arithmetic operands/operation and requested numeric answer; L2 lifetime source is inapplicable", "in_target_subset": False})
    for left, right, reason in [("S1", "S4", "L2 lifetime versus L1 entry capacity: both layer and requested quantity differ"), ("S2", "S3", "Embedding dimensionality versus reranker candidate count: entity/action differ")]:
        hard.append({"query_id": f"retained-prime-{left}", "query": PRIME_TEXT[left], "candidate": PRIME_TEXT[right],
                     "classification": "MUST_ORIGIN", "reason": reason, "in_target_subset": False})
    dump(OUT / "hard-negatives.json", hard)
    dump(OUT / "evidence-sha256.json", manifest)
    paragraphs = ["# Historical C30 missing_slot audit", "",
        "This offline audit starts no services or load. Labels/IDs and finite wording families are used only to verify the historical trace. No matcher or thresholds were changed.", "",
        "A SAFE_RECOVERABLE row is a counterfactual correct replay of an already-profiled source answering the same question within the Mock protocol. It is not evidence that the failed lookup actually returned a candidate or that Mock knows the configuration fact. Actual selected candidate IDs were not logged and stay null.", "",
        "The retained final payload establishes exact source content; availability is separately proved by all four pre-run source completions, profile hold completion, ready index with four entries, and stable four-point convergence before the request. Only these four pre-run sources are used. Future native entries are never used as availability evidence. A shared already-written prime can serve many later requests; no uncommitted competing write is counted.", "",
        "|Arm|All requests|REPEAT/MISS|missing_slot|SAFE_RECOVERABLE|MUST_ORIGIN|UNKNOWN|Safe/all|Equal-weight TPOT opportunity (ms/unit)|", "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for s in summaries:
        c = s["classification"]
        paragraphs.append(f"|{s['arm']}|{s['all_requests']}|{s['repeat_miss']}|{s['repeat_missing_slot']}|{c['SAFE_RECOVERABLE']['requests']}|{c['MUST_ORIGIN']['requests']}|{c['UNKNOWN']['requests']}|{c['SAFE_RECOVERABLE']['fraction_of_all_requests']:.6%}|{s['counterfactual_equal_weight_tpot_saving_ms']:.9f}|")
    paragraphs += ["", f"Occurrence denominator: {len(all_rows)}; fixed-input-ID union: {len(dedup)}. Each arm retains its original full-request denominator; IDs are not deduplicated across arms when computing per-arm opportunity.", "",
        "TPOT opportunity = sum(observed TPOT_i - hypothetical complete-replay TPOT_i=0 for safe rows) / all requests in that arm. It freezes every other historical event. This cannot predict closed-loop load, MISS timing, or a real parser patch's resulting HIT rate.", "",
        "All reviewed stems ask one of four unchanged configuration facts. Prefixes are courtesy, context clauses explicitly refer to current configuration, and suffixes only request presentation. They introduce no new numeric value, unit, entity, version or applicability condition. The stem inventory is offline review evidence, not a matching allowlist.", "",
        "The rows' own final profiles are diagnostic only: question_fact='?' despite an explicit requested fact demonstrates incomplete extraction. An 'only' quantifier can originate from the closing '我只需要了解这一配置' clause. These later profiles do not establish availability for an earlier request and do not justify lowering similarity/score/margin gates. SAFE_RECOVERABLE establishes content/time/isolation applicability, not that a parser patch would pass unchanged dense/rerank/margin gates or actually turn all such rows into HITs.", "",
        "Representative positives:"]
    for family in FACTS:
        row = next(r for r in all_rows if r["offline_semantic_review"]["family"] == family)
        paragraphs += [f"- {row['fixed_input_id']}: {row['query']} → {row['available_prime_source']['source_question']}; {row['classification']}."]
    paragraphs += ["", "Hard negatives are retained actual inputs/prime pairs outside the target subset, listed in hard-negatives.json. They do not inflate MUST_ORIGIN counts in the audited 282/262 rows. L2 lifetime cannot reuse L1 capacity; embedding dimension cannot reuse reranker count; new arithmetic cannot reuse any configuration answer.", "",
        "Artifacts: per-arm missing-slot CSVs plus combined CSV and fixed-input dedup CSV; recovered payload JSONL; prime-source-proof.json; audit-summary.json; SHA manifest. Re-run: python -X utf8 audit_missing.py. No load was charged."]
    (OUT / "AUDIT.md").write_text("\n".join(paragraphs) + "\n", encoding="utf-8")
    print(json.dumps({"arms": summaries, "unique_input_ids": len(dedup)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
