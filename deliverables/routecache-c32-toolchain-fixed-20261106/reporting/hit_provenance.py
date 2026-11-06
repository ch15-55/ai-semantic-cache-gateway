"""Offline per-HIT replay/source audit. Never alters input, cache or routing.

Finite wording decomposition is an offline review aid only. For an ACTUAL HIT,
the successful read proves existence at use; an independent completed writer
must precede its visible replay. This must not be used for counterfactual MISS
opportunities, which separately require source availability before arrival.
"""
from collections import Counter, defaultdict
import argparse
import base64
import csv
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]
sys.path.insert(0, str(BASE))
import independent_verify as native

spec = importlib.util.spec_from_file_location('_retained_offline_wording_review', BASE/'dg22-cache-c30-20261105/audit/audit_missing.py')
wording = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wording)
SCOPE_FIELDS = wording.SCOPE_FIELDS


def choose(path):
    base=Path(str(path).removesuffix('.gz'))
    found=[p for p in (base,Path(str(base)+'.gz')) if p.is_file()]
    if len(found)!=1:raise ValueError(f'Expected exactly one plain/archive artifact: {path}; found {len(found)}')
    return found[0]


def opened(path, binary=False):
    path=choose(path)
    with path.open('rb') as f:compressed=f.read(2)==b'\x1f\x8b'
    return gzip.open(path,'rb' if binary else 'rt',**({} if binary else {'encoding':'utf-8-sig'})) if compressed else path.open('rb' if binary else 'r',**({} if binary else {'encoding':'utf-8-sig'}))

def read_bytes(path):
    with opened(path,binary=True) as f:return f.read()


def sha(path):
    with choose(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def read(path):
    path = choose(path)
    with (opened(path)) as stream:
        return json.load(stream)


def lines(path):
    path = choose(path)
    with (opened(path)) as stream:
        for line in stream:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                yield value


def text_sha(text):
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def recover_payloads(storage):
    """Preserve both closed plain and losslessly archived native payload pages."""
    import math
    import struct
    records = []
    pages = sorted(set(Path(storage).rglob('page_*.dat')) | set(Path(storage).rglob('page_*.dat.gz')))
    for path in pages:
        data = read_bytes(path)
        pos = 0
        while pos+8 <= len(data):
            size = struct.unpack_from('<I', data, pos)[0]
            if 100 <= size <= 1_000_000 and data[pos+4] >> 4 == 15 and data[pos+6:pos+8] == b'{"':
                obj, end = wording.raw_lz4_payload(data, pos)
                if obj.get('entry_kind') == 'routecache_semantic':
                    records.append({'payload':obj, 'page':str(path), 'offset':pos,
                                    'payload_sha256':text_sha(json.dumps(obj,sort_keys=True,separators=(',',':')))})
                pos = math.ceil(end/128)*128
            else:
                pos += 128
    return records


def question(request):
    messages = request.get('messages') or []
    return messages[0].get('content') if len(messages) == 1 and messages[0].get('role') == 'user' and isinstance(messages[0].get('content'), str) else None


def params(request):
    return {k: v for k, v in request.items() if k != 'messages'}


def semantic_relation(query, source, grammar):
    """Only exact reviewed finite wording and canonical primes are decidable."""
    a, b = wording.decompose(query, grammar), wording.decompose(source, grammar)
    prime_family = {text: family for family, text in wording.PRIME_TEXT.items()}
    qa = a['family'] if a else prime_family.get(query)
    sb = b['family'] if b else prime_family.get(source)
    if qa is None or sb is None:
        return {'equivalent': None, 'query_decomposition': a, 'source_decomposition': b,
                'reason': 'unreviewed_wording_or_non_single_user_request'}
    return {'equivalent': qa == sb, 'query_decomposition': a, 'source_decomposition': b,
            'query_entity_action_unit_scope_version': wording.FACTS[qa],
            'source_entity_action_unit_scope_version': wording.FACTS[sb],
            'reason': 'same_reviewed_explicit_configuration_fact' if qa == sb else 'conflicting_entity_layer_or_requested_property',
            'scope': 'full finite wording matched; reviewed prefixes/context/output suffixes do not alter fact; offline only'}


def prove_prime_availability(batch, payloads, logs, manifest):
    before_path = batch/'native/cache-stats-before.json'
    convergence_path = batch/'native/prime/profile-convergence.json'
    before, convergence = read(before_path), read(convergence_path)
    for p in (before_path, convergence_path):
        manifest[str(choose(p))] = sha(p)
    sem = before.get('semantic_l3') or {}
    index = sem.get('stage1_index') or {}
    profile = next((p for p in (sem.get('slot_observation') or {}).get('classes', []) if p.get('class') == 'profile'), {})
    population_proved = (before.get('stores') == sem.get('stores') == index.get('entries') == 4
                         and index.get('ready') is True and profile.get('hold_started') == profile.get('hold_finished') == 4
                         and profile.get('active') == 0 and convergence.get('stable') is True
                         and convergence.get('points_at_least_four') is True
                         and len(convergence.get('observations', [])) >= 2
                         and all(v.get('points_count') == 4 for v in convergence.get('observations', [])))
    available = max((v.get('unix_ns', 0) for v in convergence.get('observations', [])), default=0)
    sources = []
    for p in sorted((batch/'native/prime').glob('source-??.json')):
        meta = read(p)
        sse = choose(p.with_name(p.stem+'-response.sse'))
        manifest[str(p)] = sha(p)
        manifest[str(sse)] = sha(sse)
        content = None
        if content is None:
            raw = read_bytes(sse)
            text = ''
            for line in raw.decode('utf-8-sig').splitlines():
                if line.startswith('data: {'):
                    value = json.loads(line[6:])
                    text += ''.join((c.get('delta') or {}).get('content') or '' for c in value.get('choices', []))
            content = text
        event = logs.get(meta.get('response_request_id')) or {}
        digest = text_sha(content)
        q = question(meta.get('request') or {})
        matches = [r for r in payloads if r['content_sha256'] == digest and r['payload'].get('question') == q]
        raw = read_bytes(sse)
        proved = (population_proved and len(matches) == 1 and meta.get('status') == 200 and meta.get('sse_done') is True
                  and meta.get('response_sha256') == hashlib.sha256(raw).hexdigest()
                  and event.get('status') == 200 and event.get('cache_stored') is True
                  and type(event.get('cache_leader_complete_unix_ns')) is int
                  and event['cache_leader_complete_unix_ns'] <= available
                  and matches[0]['payload']['stored_at'] <= available//1_000_000_000 < matches[0]['payload']['expires_at'])
        sources.append({'source_kind': 'initialization', 'request_id': meta.get('response_request_id'),
                        'request': meta.get('request'), 'question': q, 'content_sha256': digest,
                        'source_log': event, 'available_before_unix_ns': available if proved else None,
                        'availability_proved': proved,
                        'availability_basis': 'four_completed_prime_profiles_and_ready_four_entry_index_and_four_point_convergence' if proved else 'UNKNOWN',
                        'payload_sha256': matches[0]['payload_sha256'] if len(matches) == 1 else None,
                        'source_json': str(p), 'source_sse': str(sse)})
    return sources


def check_hit(hit, query, log, decoded, payloads, sources, cost, scope_count, grammar):
    rid = hit['response_request_id']
    digest = decoded['content_sha256']
    arrival = log.get('handler_enter_unix_ns')
    replay_visible = log.get('cache_first_write_unix_ns')
    matched = [r for r in payloads if r['content_sha256'] == digest]
    source_records = []
    for payload in matched:
        p = payload['payload']
        possible = [s for s in sources if s['content_sha256'] == digest and s['question'] == p.get('question')]
        # A writer starting after the actual replay is a future origin and
        # cannot establish its content source, even if a final payload matches.
        possible = [s for s in possible if not (type(s.get('source_log', {}).get('handler_enter_unix_ns')) is int
                                                and type(replay_visible) is int and s['source_log']['handler_enter_unix_ns'] > replay_visible)]
        if not possible:
            source_records.append({'payload_sha256': payload['payload_sha256'], 'question': p.get('question'),
                                   'source_request_id': None, 'safe': None, 'reason': 'no_proved_nonfuture_actual_writer'})
        for s in possible:
            relation = semantic_relation(question(query) or '', s['question'] or '', grammar)
            same_params = params(query) == params(s['request'] or {})
            same_actor = (log.get('tenant'), log.get('model')) == (s['source_log'].get('tenant'), s['source_log'].get('model'))
            # All sources and queries use the same isolated arm, immutable model
            # config, equal request parameters, and one user message/no history.
            # Final payload scope is content/scope evidence only, not availability.
            fence = (scope_count == 1 and all(isinstance(p.get(k), str) and p[k] for k in SCOPE_FIELDS)
                     and same_params and same_actor and question(query) is not None and question(s['request'] or {}) is not None)
            available = s.get('available_before_unix_ns')
            if s['source_kind'] == 'measured_MISS':
                completed = s['source_log'].get('cache_leader_complete_unix_ns')
                before_replay = (s.get('complete_successful_origin') is True
                                 and s['source_log'].get('cache_stored') is True
                                 and type(completed) is int and type(replay_visible) is int
                                 and completed < replay_visible)
                source_basis = 'actual_HIT_read_plus_independent_complete_successful_origin_and_synchronous_cache_store_before_visible_replay'
            else:
                completed = available
                before_replay = type(completed) is int and type(replay_visible) is int and completed < replay_visible
                source_basis = s['availability_basis']
            before = type(arrival) is int and type(available) is int and available < arrival
            ttl = type(replay_visible) is int and p.get('expires_at', 0)*1_000_000_000 > replay_visible
            usage = payload['body'].get('usage') or {}
            units = usage.get('completion_tokens') == decoded.get('completion_units')
            explicit_bad = relation['equivalent'] is False or not same_params or not same_actor or not ttl or not units
            safe = False if explicit_bad else True if relation['equivalent'] is True and fence and before_replay and ttl and units else None
            source_records.append({'payload_sha256': payload['payload_sha256'], 'payload_page': payload['page'],
                                   'payload_offset': payload['offset'], 'source_request_id': s['request_id'],
                                   'source_kind': s['source_kind'], 'source_question': s['question'], 'semantic_review': relation,
                                   'same_nonmessage_request_parameters': same_params, 'same_actor': same_actor,
                                   'same_seven_scopes': fence, 'seven_scopes': {k: p.get(k) for k in SCOPE_FIELDS},
                                   'available_before_unix_ns': available, 'available_before_arrival': before,
                                   'availability_basis': source_basis, 'source_complete_before_visible_replay': before_replay,
                                   'source_complete_or_prime_available_unix_ns': completed,
                                   'unexpired_at_visible_replay': ttl,
                                   'delivered_output_units_match_entry': units, 'safe': safe,
                                   'async_profile_commit_time': None,
                                   'actual_HIT_proves_entry_existed_when_used_not_before_handler': True,
                                   'formal_origin_completion_does_not_prove_async_profile_commit': s['source_kind'] == 'measured_MISS' and available is None})
    do_zero = cost.get('Do_calls') == 0 and not cost.get('raw_stage_records')
    native_complete = not decoded.get('errors') and hit.get('cache_status') == 'HIT' and log.get('cache_status') == 'HIT'
    if (type(cost.get('Do_calls')) is int and cost['Do_calls'] > 0) or cost.get('raw_stage_records') or decoded.get('errors'):
        verdict = 'INCORRECT_OR_PROTOCOL_FAILURE'
    elif source_records and all(s['safe'] is False for s in source_records):
        verdict = 'INCORRECT_OR_PROTOCOL_FAILURE'
    elif do_zero and native_complete and source_records and all(s['safe'] is True for s in source_records):
        verdict = 'SAFE_REPLAY'
    else:
        verdict = 'UNKNOWN'
    return {'request_id': rid, 'fixed_input_id': hit['label_id'], 'query': question(query),
            'query_sha256': text_sha(question(query) or ''), 'arrival_unix_ns': arrival, 'visible_replay_unix_ns': replay_visible,
            'content_sha256': digest, 'cache_layer': hit.get('layer'), 'Do_calls': cost.get('Do_calls'),
            'Do_zero': do_zero, 'native_complete': native_complete, 'verdict': verdict,
            'possible_source_records': source_records, 'actual_selected_point_id': None,
            'selected_id_scope': 'not observed; unique source content or all compatible sources safely proved instead',
            'fact_answer_truth': 'UNKNOWN: synthetic Mock output, not a factual configuration answer',
            'online_rules_or_labels_changed': False, 'future_payload_used_for_availability': False,
            'counterfactual_MISS_opportunity_proved': False}


def verify_arm(campaign, report_root, input_file, index, output):
    root = campaign/f'a{index:02d}'
    batch = root/'batches/c030-gateway'
    request_file = report_root/f'arm-{index:02d}/requests.csv'
    log_path = choose(batch/'native/gateway.stdout.log')
    raw_path = choose(batch/'artifacts/profile_export_raw.jsonl')
    cost_path = choose(batch/'backend-cost-verification.json')
    manifest = {str(choose(p)): sha(p) for p in (input_file, request_file, log_path, raw_path, cost_path, Path(__file__), BASE/'workload.py', Path(wording.__file__))}
    inputs = {r['session_id']: r['payload'] for r in lines(input_file)}
    with opened(request_file) as stream:
        requests = list(csv.DictReader(stream))
    logs = {}
    for event in lines(log_path):
        if event.get('msg') == 'request':
            rid = event['request_id']
            if rid in logs:
                raise ValueError('duplicate request access log')
            logs[rid] = event
    decoded = {r['metadata']['x_request_id']: native.decode_sse(r) for r in lines(raw_path)}
    cost = {r['request_id']: r for r in read(cost_path)['requests']}
    storage = root/'c030/nt/dependencies/qdrant-storage'
    payloads = recover_payloads(storage)
    for p in sorted(set(storage.rglob('page_*.dat')) | set(storage.rglob('page_*.dat.gz'))):
        manifest[str(p)] = sha(p)
    for rec in payloads:
        rec['body'] = json.loads(base64.b64decode(rec['payload']['value'], validate=True))
        rec['content_sha256'] = text_sha(wording.content_value(rec['payload']))
    scope_count = len({tuple(r['payload'].get(k) for k in SCOPE_FIELDS) for r in payloads})
    sources = prove_prime_availability(batch, payloads, logs, manifest)
    for r in requests:
        if r['cache_status'] != 'MISS':
            continue
        event = logs[r['response_request_id']]
        sources.append({'source_kind': 'measured_MISS', 'request_id': r['response_request_id'],
                        'request': inputs[r['label_id']], 'question': question(inputs[r['label_id']]),
                        'content_sha256': decoded[r['client_uuid']]['content_sha256'], 'source_log': event,
                        'complete_successful_origin': (not decoded[r['client_uuid']]['errors'] and int(r['status']) == 200
                                                       and event.get('backend_generation_complete') is True
                                                       and cost.get(r['response_request_id'], {}).get('Do_calls', 0) > 0),
                        'available_before_unix_ns': None, 'availability_proved': False,
                        'availability_basis': 'UNKNOWN: source completion/cache_leader_complete/queue acceptance do not prove async semantic profile commit'})
    grammar = wording.grammar_read()
    records = [check_hit(r, inputs[r['label_id']], logs[r['response_request_id']], decoded[r['client_uuid']],
                         payloads, sources, cost.get(r['response_request_id'], {}), scope_count, grammar)
               for r in requests if r['cache_status'] == 'HIT']
    counts = Counter(r['verdict'] for r in records)
    summary = {'arm': index, 'all_requests': len(requests), 'HIT_denominator': len(records),
               'counts': dict(counts), 'all_HIT_replay_provenance_correct': all(r['verdict'] == 'SAFE_REPLAY' for r in records),
               'factual_configuration_answer_accuracy': 'UNKNOWN', 'payload_records': len(payloads),
               'unique_payload_scope_buckets': scope_count,
               'prime_sources_with_proved_pre_native_availability': sum(s['source_kind'] == 'initialization' and s['availability_proved'] for s in sources),
               'formal_MISS_sources_retained': sum(s['source_kind'] == 'measured_MISS' for s in sources),
               'formal_MISS_sources_without_async_profile_commit_proof': sum(s['source_kind'] == 'measured_MISS' and not s['availability_proved'] for s in sources),
               'source_kind_used_in_safe_HITs': dict(Counter(s['source_kind'] for r in records if r['verdict'] == 'SAFE_REPLAY' for s in r['possible_source_records'])),
               'new_business_requests': 0, 'rule_changes': 0, 'scope': 'actual synthetic HIT replay/source correctness at use, no counterfactual arrival-time availability, performance or factual-model claim'}
    output.mkdir(parents=True, exist_ok=True)
    (output/'verifier-source.py').write_bytes(Path(__file__).read_bytes())
    with gzip.open(output/f'arm-{index:02d}-HIT-provenance.jsonl.gz', 'wt', encoding='utf-8') as stream:
        for r in records:
            stream.write(json.dumps(r, ensure_ascii=False)+'\n')
    (output/f'arm-{index:02d}-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2)+'\n', 'utf-8')
    (output/f'arm-{index:02d}-evidence-sha256.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2)+'\n', 'utf-8')
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--campaign-root', type=Path, required=True)
    parser.add_argument('--request-report-root', type=Path, required=True)
    parser.add_argument('--input-file', type=Path, required=True)
    parser.add_argument('--arms', type=int, nargs='+', required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    if args.output_dir.exists():
        raise FileExistsError('Preserve prior evidence; use a new output directory')
    if not args.output_dir.resolve().is_relative_to(HERE):
        raise ValueError('Output must remain under this review directory')
    summaries = [verify_arm(args.campaign_root, args.request_report_root, args.input_file, i, args.output_dir) for i in args.arms]
    value = {'schema': 'per_HIT_offline_safe_replay_provenance_v2_actual_use', 'arms': summaries,
             'HIT_denominator': sum(s['HIT_denominator'] for s in summaries),
             'all_HIT_replay_provenance_correct': all(s['all_HIT_replay_provenance_correct'] for s in summaries),
             'new_business_requests': 0}
    (args.output_dir/'SUMMARY.json').write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n', 'utf-8')
    print(json.dumps(value, ensure_ascii=False))


if __name__ == '__main__':
    main()
