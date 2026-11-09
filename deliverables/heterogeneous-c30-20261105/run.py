"""Native C30 dynamic/RR ABBA on the same frozen fast/slow Mock topology."""
import ast
import copy
import gzip
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import shutil
import sys
import textwrap
import time
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
sys.path[:0] = [str(HERE), str(BASE), str(BASE / 'queue-c64-20261105')]
spec = importlib.util.spec_from_file_location('_hetero_parent', BASE / 'queue-c64-20261105/run-reverse-v2.py')
parent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(parent)
run = parent.run
old_verify = run.verify_frozen
old_graph = run.graph
run.HERE = HERE
run.CAMPAIGN = BASE / 'h30'
run.PLAN = HERE / 'plan.json'
run.ORDER = ('RR', 'DYN', 'DYN', 'RR')
run.SCOPE = 'native_C30_heterogeneous_routing_ABBA_v1'
run.c.LEVELS = (30,)


def tier(c):
    if type(c) is not int or c != 30:
        raise ValueError('Only native C30 is authorized')
    return {'C': 30, 'workers': 8, 'record_processors': 4, 'cap': 6000, 'duration': 60, 'grace': 120}
run.c.tier = tier
run.c.tag = lambda c: 'c030-heterogeneous-v1' if tier(c) else None


def once(source, old, new):
    if source.count(old) != 1:
        raise RuntimeError('Frozen adaptation anchor drift: ' + old[:90])
    return source.replace(old, new)


def node_args(argv, node, port):
    result = list(argv)
    for flag, value in {'-addr': f'127.0.0.1:{port}', '-node-id': node,
                        '-model-name': 'test-model-a', '-base-latency-ms': 120 if node == 'mock-a' else 240,
                        '-tpot-ms': 8 if node == 'mock-a' else 16}.items():
        if node not in ('mock-a', 'mock-b') or result.count(flag) != 1:
            raise ValueError('Invalid node or ambiguous Mock parameter')
        result[result.index(flag) + 1] = str(value)
    return result


def two_endpoints(config, ports):
    for model in config['models']:
        if len(model['endpoints']) != 1:
            raise ValueError('Only frozen single-endpoint template may be expanded')
        fast = copy.deepcopy(model['endpoints'][0])
        slow = copy.deepcopy(fast)
        assert fast['id'].endswith('mock-a') and model['backend_model'] == 'test-model-a'
        slow['id'] = fast['id'][:-1] + 'b'
        fast['url'] = f'http://127.0.0.1:{ports["mock"]}'
        slow['url'] = f'http://127.0.0.1:{ports["mock-slow"]}'
        model['endpoints'] = [fast, slow]
    return config


def native_method(name):
    source = (BASE / 'native_stack.py').read_text('utf-8')
    tree = ast.parse(source)
    owner = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'NativeStack')
    lines = ast.get_source_segment(source, next(n for n in owner.body if isinstance(n, ast.FunctionDef) and n.name == name)).splitlines()
    return lines[0] + '\n' + textwrap.indent(textwrap.dedent('\n'.join(lines[1:])), '    ')


def graph(kind):
    g = old_graph('B24')
    # Extend the owned process supervisor, retaining exact binary checks/handles.
    spawn = once(native_method('_spawn'), '"mock": "mock", "gateway": "gateway"',
                 '"mock": "mock", "mock-slow": "mock", "gateway": "gateway"')
    namespace = dict(g.native.__dict__)
    exec(compile(spawn, __file__ + '::same-supervisor-two-Mocks', 'exec'), namespace)
    g.native.NativeStack._spawn = namespace['_spawn']
    source = once(native_method('start_arm'), 'self._reserve("mock")',
                  'self._reserve("mock")\n    self._reserve("mock-slow")')
    source = once(source, 'proc = self._spawn("mock", argv, directory, ("mock",), "arm")',
        'argv = _NODE_ARGS(argv, "mock-a", self._ports["mock"])\n'
        '        proc = self._spawn("mock", argv, directory, ("mock",), "arm")\n'
        '        slow = _NODE_ARGS(argv, "mock-b", self._ports["mock-slow"])\n'
        '        slow_proc = self._spawn("mock-slow", slow, directory, ("mock-slow",), "arm")\n'
        '        self._wait(slow_proc, f"http://127.0.0.1:{self._ports[\'mock-slow\']}/health")')
    source = once(source, '''            for model in config["models"]:
                for endpoint_config in model["endpoints"]:
                    endpoint_config["url"] = f"http://127.0.0.1:{self._ports['mock']}"''',
                  '            _TWO_ENDPOINTS(config, self._ports)')
    source = once(source, 'proc = self._spawn("gateway", argv, directory, ("gateway",), "arm")',
        'if "-routing" in argv:\n'
        '                argv[argv.index("-routing") + 1] = _ROUTING\n'
        '            else:\n'
        '                argv += ["-routing", _ROUTING]\n'
        '            proc = self._spawn("gateway", argv, directory, ("gateway",), "arm")')
    namespace.update(_NODE_ARGS=node_args, _TWO_ENDPOINTS=two_endpoints,
                     _ROUTING='round_robin' if kind == 'RR' else 'dynamic')
    exec(compile(source, __file__ + '::same-launcher-fast-slow', 'exec'), namespace)
    g.native.NativeStack.start_arm = namespace['start_arm']
    normalize = g.acquire.normalized_config
    def normalized(config, ports):
        actual = copy.deepcopy(config)
        for model in actual['models']:
            assert len(model['endpoints']) == 2
            for index, endpoint in enumerate(model['endpoints']):
                expected = ports['mock' if index == 0 else 'mock-slow']
                g.acquire.normalized_authority(endpoint['url'], expected, 'mock-a' if index == 0 else 'mock-b')
                endpoint['url'] = f'http://127.0.0.1:{ports["mock"]}'
        result = normalize(actual, ports)
        for model in result['models']:
            for index, endpoint in enumerate(model['endpoints']):
                endpoint['url'] = '<fresh-mock-a-authority>' if index == 0 else '<fresh-mock-b-authority>'
        return result
    g.acquire.normalized_config = normalized
    original = g.Stack
    class Stack(original):
        def start_arm(self, *args, **kwargs):
            self.hetero_started = time.monotonic()
            return super().start_arm(*args, **kwargs)

        def snapshot(self, outdir, tag):
            result = super().snapshot(outdir, tag)
            directory = Path(outdir) / 'native-snapshots' / tag
            for suffix, endpoint in (('status', '/admin/status'), ('metrics', '/metrics')):
                status, headers, raw = self._request(f'http://127.0.0.1:{self._ports["mock-slow"]}{endpoint}', timeout=10)
                if status != 200:
                    raise RuntimeError('Slow node snapshot failed')
                (directory / f'mock-slow-{suffix}.txt').write_bytes(raw)
            return result

        def stop_arm(self):
            problem = None
            if self._arm is not None:
                out = self._arm['directory'].parent
                started = time.monotonic()
                polls = []
                try:
                    while True:
                        states = {key: self._json(f'http://127.0.0.1:{self._ports[key]}/admin/status') for key in ('mock', 'mock-slow')}
                        elapsed = time.monotonic() - started
                        arm_elapsed = time.monotonic() - self.hetero_started
                        quiet = all(all(type(s.get(k)) is int and s[k] == 0 for k in ('inflight', 'waiting', 'decoding_tokens')) for s in states.values())
                        polls.append({'elapsed_seconds': elapsed, 'arm_elapsed_seconds': arm_elapsed, 'nodes': states})
                        if elapsed >= 10 or arm_elapsed >= 240:
                            raise RuntimeError('Original quiescence/outer bound exceeded')
                        if quiet:
                            break
                        time.sleep(.1)
                    run.save(out / 'dual-backend-quiescence.json', {'passed': True, 'before_stop': True, 'polls': polls})
                except Exception as error:
                    problem = error
                    run.save(out / 'dual-backend-quiescence.json', {'passed': False, 'before_stop': True, 'polls': polls, 'error': repr(error)})
            try:
                super().stop_arm()
            finally:
                self._release(('mock-slow',))
                self._ports.pop('mock-slow', None)
            if problem is not None:
                raise problem
    g.Stack = Stack
    return g
run.graph = graph


local = run.c.local_runner
def local_runner(root, concurrency=30):
    module = local(root, concurrency)
    original = module.poll_mock_metrics
    def metrics(stack):
        result = original(stack)
        status, headers, raw = stack._request(f'http://127.0.0.1:{stack._ports["mock-slow"]}/metrics', timeout=2)
        if status != 200:
            raise RuntimeError('Slow node live metrics unavailable')
        result['slow_node_metrics'] = module.parse_mock_metrics(raw)
        return result
    module.poll_mock_metrics = metrics
    return module
run.c.local_runner = local_runner


def verify_frozen():
    # Parent queue plan remains immutable; it also binds all native/client assets.
    old_plan = run.PLAN
    try:
        run.PLAN = BASE / 'queue-c64-20261105/plan.json'
        old_verify()
    finally:
        run.PLAN = old_plan
    plan = run.read(run.PLAN)
    for path, digest in plan['files'].items():
        if run.sha(Path(path)) != digest:
            raise RuntimeError('Frozen heterogeneity experiment changed: ' + path)
    return plan, graph('DYN')
run.verify_frozen = verify_frozen


# Reuse the whole native runner; only declared C64 literals become C30.
source = inspect.getsource(run.execute_one)
for old, new in (('tier=64', 'tier=30'), ("root / 'c064'", "root / 'c030'"),
                 ('c.local_runner(root, 64)', 'c.local_runner(root, 30)'),
                 ("f'batches/c064-{role}'", "f'batches/c030-{role}'"),
                 ('concurrency=64', 'concurrency=30'),
                 ('from matrix_timed_verify_v5 import verify', 'from verify import verify')):
    source = once(source, old, new)
exec(compile(source, __file__ + '::unchanged-run-C30', 'exec'), run.__dict__)
import verify as gates
run.engine.cost.verify = gates.cost_verify


def prepare():
    if run.PLAN.exists() or run.CAMPAIGN.exists():
        raise FileExistsError('Never overwrite an experiment')
    import subprocess
    g = graph('DYN')
    config = g.acquire.YAML(typ='safe').load(g.native.ASSETS['business_template'][0].read_text('utf-8'))
    two_endpoints(config, {'mock': 1, 'mock-slow': 2})
    config['cache']['l3'].update(execution_core='staged', overlap_upstream=False, acquire_timeout_ms=2)
    private = HERE/'private'
    private.mkdir()
    config_path = private/'check-config.yaml'
    with config_path.open('x', encoding='utf-8') as f:
        g.acquire.YAML().dump(config,f)
    for routing in ('dynamic','round_robin'):
        checked = subprocess.run([str(g.native.ASSETS['gateway'][0]),'-config',str(config_path),'-routing',routing,'-check-config'],
                                 stdout=subprocess.PIPE,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW)
        (HERE/f'check-{routing}.log').write_bytes(checked.stdout)
        if checked.returncode:
            raise RuntimeError('Exact B24 two-endpoint configuration rejected: '+routing)
    # Lossless closed-only archival, no thresholds or original native exports change.
    from archive_replace import LockedFile
    import psutil
    archives = []
    for i in (1, 4, 6, 7, 10, 11, 12):
        root = BASE / f'{"ov05m3" if i in (6,7) else "ov05"}/a{i:02d}'
        closure = run.read(root / 'c064/nt/role-closed.json') if (root / 'c064/nt/role-closed.json').exists() else run.read(root / 'c064/nc/role-closed.json')
        assert closure['closed'] and not closure.get('surviving_owned_pids') and not closure.get('error')
        for identity in closure['processes']:
            try:
                proc = psutil.Process(identity['pid'])
                assert abs(proc.create_time() - identity['create_time']) >= .001 or not proc.is_running()
            except psutil.NoSuchProcess:
                pass
        for path in (root / 'batches').glob('*/*verification.json'):
            if path.name not in ('matrix-integrity-verification.json', 'backend-cost-verification.json'):
                continue
            target = path.with_suffix('.json.gz')
            assert not target.exists()
            with LockedFile(path, delete=True) as locked:
                digest = hashlib.file_digest(locked.stream, 'sha256').hexdigest()
                locked.stream.seek(0)
                with target.open('xb') as f, gzip.GzipFile(fileobj=f, mode='wb', mtime=0, compresslevel=6) as z:
                    shutil.copyfileobj(locked.stream, z)
                with gzip.open(target, 'rb') as f:
                    assert hashlib.file_digest(f, 'sha256').hexdigest() == digest
                archives.append({'source': str(path), 'source_sha256': digest, 'archive': str(target), 'archive_sha256': run.sha(target)})
                run.save(HERE / 'closed-JSON-restore-map.json', {'entries': archives, 'roundtrip_verified': True})
                locked.mark_delete()
    run.CAMPAIGN.mkdir()
    shutil.copytree(BASE / 'q25/data', run.CAMPAIGN / 'data')
    plan = copy.deepcopy(run.read(BASE / 'queue-c64-20261105/plan.json'))
    for key in ('only_variable','acceptance','metadata_observation','candidate_binary_sha256'):
        plan.pop(key, None)
    plan.update(schema=run.SCOPE, at_utc=run.utc(), concurrency=30, order=run.ORDER,
                initial_charge_seconds=46262, total_precharge_seconds=1000,
                active_prediction_bytes=450*run.MIB, closed_arm_bound_bytes=14*run.MIB,
                single_variable='Gateway -routing round_robin versus dynamic; cache identical and enabled',
                topology={'mock-a': {'prefill_base_ms': 120, 'tpot_ms': 8}, 'mock-b': {'prefill_base_ms': 240, 'tpot_ms': 16},
                          'shared': {'rng_seed': 2026110101, 'queue_threshold': 16, 'queue_slope_ms': 30, 'max_queue_delay_ms': 800,
                                     'max_inflight_per_node': 1024, 'model_name': 'test-model-a', 'batch_profile': 'legacy'}},
                comparison_type='routing dependency-group ablation; neither direct backend nor B25 retry',
                retention='No code optimization. C30 heterogeneous results do not replace C64 evidence or establish overall targets.')
    plan['files'].update({str(p): run.sha(p) for p in (Path(__file__), HERE/'verify.py', HERE/'report.py')})
    run.save(run.PLAN, plan)
    for i, kind in enumerate(run.ORDER, 1):
        root = run.CAMPAIGN / f'a{i:02d}'
        root.mkdir()
        p = copy.deepcopy(run.read(BASE / 'q25/a01/protocol.json'))
        p.update(scope=run.SCOPE, tier=tier(30), arm_kind=kind, experiment_number=i,
                 input_file=str(run.CAMPAIGN/'data/requests.jsonl'), labels_file=str(run.CAMPAIGN/'data/labels.jsonl'),
                 plan_sha256=run.sha(run.PLAN), concurrency=30,
                 topology=plan['topology'], routing='round_robin' if kind=='RR' else 'dynamic')
        p['candidate'] = copy.deepcopy(p['B24_lineage'])
        p['runtime_variant'] = kind
        p['script_sha256'].update({str(p): run.sha(p) for p in (Path(__file__), HERE/'verify.py', HERE/'report.py')})
        run.save(root/'protocol.json', p)
    print(json.dumps({'frozen': True, 'C': 30, 'order': run.ORDER, 'charge': 1000, 'topology': plan['topology']}))


if __name__ == '__main__':
    if sys.argv[1] == 'prepare':
        prepare()
    elif sys.argv[1] == 'selftest':
        g = graph('DYN')
        argv = run.c.timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'local-fixture','model':g.native.MODEL}, HERE/'fixture', BASE/'q25/data/requests.jsonl', 6000, 30, 8)
        result = run.c.validate_cli(argv, 30)
        assert result['passed'] and result['workers'] == 8
        gates.selftest(node_args, two_endpoints)
        print(json.dumps({'CLI_C30_w8_RP4_60s': True, 'cost_and_node_fixtures': True}))
    else:
        i = int(sys.argv[1])
        assert i in (1, 2, 3, 4)
        run.execute_one(i)
