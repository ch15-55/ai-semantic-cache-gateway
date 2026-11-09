"""Original whole-population gates generalized to C30 and two owned emitters."""
from collections import Counter, defaultdict
import gzip
import importlib.util
import json
from pathlib import Path
import re
import sys
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
sys.path[:0] = [str(BASE), str(BASE/'takeover-20261104-01a1a514/overlap-v19')]
import matrix_timed_verify_v5 as whole
import overlap_cost_gate_v2 as prior

source = whole.adapted_source()
assert source.count('or concurrency not in (64,) or arm') == 1
source = source.replace('or concurrency not in (64,) or arm', 'or concurrency not in (30,) or arm')
anchor = "source.replace(anchor, 'concurrency not in (1,2,4,8,16,32,64)')"
assert source.count(anchor) == 1
source = source.replace(anchor, "source.replace(anchor, 'concurrency not in (30,)')")
gate = types.ModuleType('_whole_C30_w8');gate.__file__ = __file__;gate._WORKER_SOURCE = whole.worker_source
exec(compile(source, __file__+'::same-native-gates-C30', 'exec'), gate.__dict__)


def verify(batch, labels_path, *, cap=6000, concurrency=30, arm='l3', protocol=None):
    if (cap, concurrency, arm) != (6000, 30, 'l3'):
        raise ValueError('Only the C30 full-cache comparison is authorized')
    result = gate.verify(batch, labels_path, cap=cap, concurrency=concurrency, arm=arm, protocol=protocol)
    result['schema'] = 'whole_native_C30_heterogeneous_w8'
    return result


def read_dual(batch, bind):
    stages = defaultdict(list)
    for stem in ('mock', 'mock-slow'):
        path = bind(prior.strict.choose_file(batch/f'native/{stem}.stderr.log'))
        opener = gzip.open if prior.strict.gzip_encoded(path) else open
        with opener(path, 'rt', encoding='utf-8') as f:
            for line in f:
                text = re.sub(r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ', '', line, count=1)
                if not text.lstrip().startswith('{'):
                    continue
                row = json.loads(text)
                if isinstance(row, dict) and row.get('event') == 'mock_request_stages':
                    expected = 'mock-a' if stem == 'mock' else 'mock-b'
                    if row.get('backend_id') != expected:
                        raise ValueError('Mock emitter/node identity mismatch')
                    stages[row.get('request_id')].append(row)
    return stages


source = Path(prior.__file__).read_text('utf-8')
old = "record.get('backend_id')=='mock-a'"
assert source.count(old) == 1
source = source.replace(old, "record.get('backend_id') in ('mock-a','mock-b')")
begin = "    path=bind(strict.choose_file(batch/'native/mock.stderr.log'))\n"
end = "    qpath=bind(batch/'backend-quiescence.json');q=json.loads(qpath.read_text('utf-8'))"
assert source.count(begin) == source.count(end) == 1
start, stop = source.index(begin), source.index(end)
source = source[:start] + '    stages=_READ_DUAL(batch,bind)\n' + source[stop:]
cost = types.ModuleType('_dual_emitter_cost');cost.__file__=prior.__file__;cost._READ_DUAL=read_dual
exec(compile(source, __file__+'::original-cost-two-emitters', 'exec'), cost.__dict__)


def cost_verify(batch, result, role):
    if role != 'gateway':
        raise ValueError('Both routing arms use the same Gateway')
    value = cost.verify(batch, result, 'treatment')
    batch = Path(batch)
    quiet = json.loads((batch/'dual-backend-quiescence.json').read_text('utf-8'))
    if not quiet['passed'] or not quiet['before_stop']:
        raise ValueError('Two backend quiescence not proven')
    node_counts = Counter()
    prime_counts = Counter()
    for row in value['requests']:
        for stage in row['raw_stage_records']:
            node_counts[stage['backend_id']] += 1
            if row['is_prime']:
                prime_counts[stage['backend_id']] += 1
    for stem, node in (('mock','mock-a'), ('mock-slow','mock-b')):
        for tag, counts in (('before',prime_counts), ('after',node_counts)):
            name = 'mock-status.txt' if stem == 'mock' else 'mock-slow-status.txt'
            path = batch/'native-snapshots'/tag/name
            actual = json.loads(path.read_text('utf-8'))
            if actual.get('completed') != counts[node] or any(actual.get(k) != 0 for k in ('failed','rejected','inflight','waiting','decoding_tokens')):
                raise ValueError('Per-node exact stage/counter closure failed: '+node+'/'+tag)
            value['source_sha256'][str(path)] = prior.sha(path)
    value['per_node_all_stage_counts'] = dict(node_counts)
    value['per_node_prime_counts'] = dict(prime_counts)
    value['dual_backend_quiescence'] = quiet
    value['source_sha256'][str(batch/'dual-backend-quiescence.json')] = prior.sha(batch/'dual-backend-quiescence.json')
    return value


def selftest(node_args, two_endpoints):
    argv = ['mock','-addr','127.0.0.1:1','-node-id','mock-a','-model-name','mock','-base-latency-ms','120','-tpot-ms','8']
    fast = node_args(argv, 'mock-a', 1);slow=node_args(argv,'mock-b',2)
    assert fast[fast.index('-tpot-ms')+1]=='8' and slow[slow.index('-tpot-ms')+1]=='16'
    assert slow[slow.index('-base-latency-ms')+1]=='240'
    config={'models':[{'name':'test-model-a','backend_model':'test-model-a','endpoints':[{'id':'mock-a','url':'unused','weight':1}]}]}
    actual=two_endpoints(config,{'mock':1,'mock-slow':2})
    assert [(e['id'],e['url'],e['weight']) for e in actual['models'][0]['endpoints']]==[('mock-a','http://127.0.0.1:1',1),('mock-b','http://127.0.0.1:2',1)]
    assert 'record.get(\'backend_id\') in (\'mock-a\',\'mock-b\')' in source
