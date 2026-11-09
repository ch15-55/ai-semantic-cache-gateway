"""Single-candidate native ABBA; the shared supervisor and resource gates remain intact."""
import copy
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import random
import sys
import time

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
sys.path[:0]=[str(HERE),str(BASE)]
# Existing heterogeneity setup imports `verify`; install its pinned historical
# module first, then explicitly install the new diagnostic validator.
spec=importlib.util.spec_from_file_location('verify',BASE/'heterogeneous-c64-20261105/verify.py')
historical=importlib.util.module_from_spec(spec);sys.modules['verify']=historical;spec.loader.exec_module(historical)
spec=importlib.util.spec_from_file_location('_scheduler_h64_parent',BASE/'heterogeneous-c64-20261105/run.py')
parent=importlib.util.module_from_spec(spec);spec.loader.exec_module(parent)
run=parent.run
ns=parent.namespace
_graph=run.graph
spec=importlib.util.spec_from_file_location('verify',HERE/'verify.py')
gates=importlib.util.module_from_spec(spec);sys.modules['verify']=gates;spec.loader.exec_module(gates)
run.HERE=HERE;run.CAMPAIGN=BASE/'sc64';run.PLAN=HERE/'plan.json'
run.ORDER=('B24','S1','S1','B24');run.SCOPE='native_C64_scheduler_disabled_ABBA_v1'
RUNTIME=HERE/'candidate-runtime.json'
SOURCE_SEAL=HERE/'source-candidate.json'


def once(source,old,new):
    if source.count(old)!=1: raise RuntimeError('Pinned adaptation anchor drift: '+old[:100])
    return source.replace(old,new)


def runtime():
    value=run.read(RUNTIME)
    for key in ('control','candidate','mock'):
        item=value[key]
        if run.sha(Path(item['path']))!=item['sha256']:raise RuntimeError('Runtime binary changed: '+key)
    return value


def node_args(argv,node,port):
    out=ns['node_args'](argv,node,port)
    if any(x.startswith('-deterministic-request-seed') for x in out):raise RuntimeError('Ambiguous deterministic flag')
    return out+['-deterministic-request-seed=true']


def normalized(config,ports):
    result=copy.deepcopy(config)
    assert result['cache']['enabled'] is False and result['cache']['l3']['enabled'] is False
    assert result['server']['listen']=='127.0.0.1:'+str(ports['gateway'])
    result['server']['listen']='<fresh-listen>'
    auth=result['auth'];keys=auth.get('key_tenants',{})
    auth['key_tenants']={str(i):keys.get(k) for i,k in enumerate(auth.get('api_keys',[]))}
    for key in ('api_keys','admin_api_keys'):auth[key]=['<fresh-'+key+'-'+str(i)+'>' for i in range(len(auth.get(key,[])))]
    for model in result['models']:
        assert len(model['endpoints'])==2
        for i,ep in enumerate(model['endpoints']):
            assert ep['url']=='http://127.0.0.1:'+str(ports['mock' if i==0 else 'mock-slow'])
            ep['url']='<fresh-node-'+str(i)+'>'
    return result


def graph(kind):
    identity=runtime()
    g=_graph('DYN')
    chosen=identity['control' if kind=='B24' else 'candidate']
    g.native.ASSETS['gateway']=(Path(chosen['path']),chosen['sha256'])
    g.native.ASSETS['mock']=(Path(identity['mock']['path']),identity['mock']['sha256'])
    # No disabled dependency or model file is opened or hashed by the stack.
    for key in ('qdrant','llama','embedding_model','reranker_model'):g.native.ASSETS.pop(key,None)
    previous_identity=g.acquire.verify_identity
    def verify_identity(*args,**kwargs):
        value=previous_identity(*args,**kwargs)
        g.native.ASSETS['gateway']=(Path(chosen['path']),chosen['sha256'])
        return value
    g.acquire.verify_identity=verify_identity
    source=ns['native_method']('start_arm')
    source=once(source,'if arm == "l3" and not self._dependencies_ready:',
                'if arm == "l3" and self.template["cache"]["enabled"] and not self._dependencies_ready:')
    source=once(source,'self._reserve("mock")','self._reserve("mock")\n    self._reserve("mock-slow")')
    source=once(source,'proc = self._spawn("mock", argv, directory, ("mock",), "arm")',
        'argv = _NODE_ARGS(argv, "mock-a", self._ports["mock"])\n'
        '        proc = self._spawn("mock", argv, directory, ("mock",), "arm")\n'
        '        slow = _NODE_ARGS(list(self.prepared["commands"]["mock"]), "mock-b", self._ports["mock-slow"])\n'
        '        slow[0] = str(ASSETS["mock"][0])\n'
        '        slow[slow.index("-max-inflight")+1] = str(self.capacity)\n'
        '        slow_proc = self._spawn("mock-slow", slow, directory, ("mock-slow",), "arm")\n'
        '        self._wait(slow_proc, f"http://127.0.0.1:{self._ports[\'mock-slow\']}/health")')
    start=source.index('            collection = ');end=source.index('            config = copy.deepcopy(self.template)',start)
    source=source[:start]+'            collection = None  # cache and its dependencies are disabled\n'+source[end:]
    source=once(source,'''            for model in config["models"]:
                for endpoint_config in model["endpoints"]:
                    endpoint_config["url"] = f"http://127.0.0.1:{self._ports['mock']}"''',
                '            _TWO_ENDPOINTS(config, self._ports)')
    start=source.index('            l3 = config["cache"]["l3"]');end=source.index('            private = directory / "private"',start)
    source=source[:start]+source[end:]
    source=once(source,'proc = self._spawn("gateway", argv, directory, ("gateway",), "arm")',
                'argv += ["-routing", "dynamic"]\n            proc = self._spawn("gateway", argv, directory, ("gateway",), "arm")')
    context=dict(g.native.__dict__);context.update(_NODE_ARGS=node_args,_TWO_ENDPOINTS=ns['two_endpoints'])
    exec(compile(source,__file__+'::cache-disabled-two-node-start','exec'),context)
    g.native.NativeStack.start_arm=context['start_arm']
    snapshot=ns['native_method']('snapshot')
    begin=snapshot.index('        urls.update(');end=snapshot.index('    result = ',begin)
    snapshot=snapshot[:begin]+'''        urls.update({"gateway-metrics": f"http://127.0.0.1:{self._ports['gateway']}/metrics"})
'''+snapshot[end:]
    exec(compile(snapshot,__file__+'::disabled-dependency-snapshot','exec'),context)
    native_snapshot=context['snapshot']
    original=g.Stack
    class Stack(original):
        def start_dependencies(self):
            directory=self.base/'dependencies';directory.mkdir()
            # The unchanged storage collector requires an existing path. It stays
            # empty, is never a dependency-ready assertion and has no retry work.
            (directory/'qdrant-storage').mkdir()
            self._write(directory/'disabled.json',{'cache_enabled':False,'l3_enabled':False,
                'processes_started':[],'model_files_opened':False,'collection_created':False})

        def set_role(self,role):
            super().set_role(role)
            self.template['cache']['enabled']=False
            self.template['cache']['l3']['enabled']=False
            self.template['routing']['log_decisions']=True

        def start_arm(self,arm,outdir,case_id):
            self.hetero_started=time.monotonic()
            result=g.native.NativeStack.start_arm(self,arm,outdir,case_id)
            binding=run.read(Path(outdir)/'native/gateway-config-binding.json')
            assert run.sha(Path(binding['path']))==binding['sha256']
            actual=self.yaml.load(Path(binding['path']).read_text('utf-8'))
            norm=normalized(actual,self._ports)
            norm_sha=hashlib.sha256(json.dumps(norm,sort_keys=True).encode()).hexdigest()
            if run.PLAN.exists() and norm_sha!=run.read(run.PLAN)['normalized_config_sha256']:
                raise RuntimeError('Configuration differs from the pre-load common configuration')
            run.save(Path(outdir)/'configuration-verification.json',{'passed':True,'variable':kind,
                'actual_config_sha256':binding['sha256'],'normalized_config':norm,
                'normalized_sha256':norm_sha,
                'cache_dependencies_disabled':True})
            return result

        def snapshot(self,outdir,tag):
            result=native_snapshot(self,outdir,tag)
            directory=Path(outdir)/'native-snapshots'/tag
            for suffix,endpoint in (('status','/admin/status'),('metrics','/metrics')):
                status,headers,raw=self._request(f'http://127.0.0.1:{self._ports["mock-slow"]}{endpoint}',timeout=10)
                if status!=200:raise RuntimeError('Second-node snapshot failed')
                (directory/f'mock-slow-{suffix}.txt').write_bytes(raw)
            self.capture_cache(outdir,tag)
            return result

        def capture_cache(self,outdir,tag):
            directory=self._inside(outdir)/'native'
            receipt=self._capture_json(directory,'cache',tag,cache_schema=False)
            self._write(directory/f'cache-stats-capture-{tag}.json',receipt)
            if not receipt['passed']:raise RuntimeError('Disabled cache actual debug capture failed')
            disabled=run.read(directory/f'cache-stats-{tag}.json')
            if disabled.get('enabled') is not False or set(disabled)!={'enabled','note'}:raise RuntimeError('Cache active')
    g.Stack=Stack
    return g


run.graph=graph
run.engine.cost.verify=gates.cost_verify


def source_root():
    return Path(run.read(SOURCE_SEAL)['source_root'])


_inventory=run.inventory
def inventory(roots):
    return _inventory([*roots,source_root()])
run.inventory=inventory
_local_runner=run.c.local_runner
def local_runner(*args,**kwargs):
    module=_local_runner(*args,**kwargs)
    old=module.frozen_roots
    module.frozen_roots=lambda path:[*old(path),source_root()]
    return module
run.c.local_runner=local_runner


def verify_frozen():
    plan=run.read(run.PLAN)
    for name,digest in plan['files'].items():
        if run.sha(Path(name))!=digest:raise RuntimeError('Frozen scheduler artifact changed: '+name)
    runtime()
    seal=run.read(SOURCE_SEAL)
    for name,digest in seal['candidate_source_files'].items():
        if run.sha(source_root()/name)!=digest:raise RuntimeError('Candidate source changed after build: '+name)
    return plan,graph('B24')


run.verify_frozen=verify_frozen


def prepare_data():
    data=run.CAMPAIGN/'data'
    data.mkdir(parents=True,exist_ok=False)
    old=BASE/'h64/data'
    requests=[json.loads(x) for x in (old/'requests.jsonl').read_text('utf-8').splitlines()]
    labels=[json.loads(x) for x in (old/'labels.jsonl').read_text('utf-8').splitlines()]
    rng=random.Random(2026110501)
    new_requests=[];new_labels=[]
    for i in range(0,len(requests),2):
        assert labels[i]['cohort']=='NEW' and labels[i+1]['cohort']=='REPEAT'
        indices=[i,i+1]
        if rng.getrandbits(1):indices.reverse()
        for j in indices:
            label=copy.deepcopy(labels[j]);label['original_sequence_index']=label['sequence_index'];label['sequence_index']=len(new_labels)
            new_requests.append(requests[j]);new_labels.append(label)
    for name,rows in (('requests.jsonl',new_requests),('labels.jsonl',new_labels)):
        with (data/name).open('x',encoding='utf-8') as f:
            for row in rows:f.write(json.dumps(row,ensure_ascii=False,separators=(',',':'))+'\n')
    from collections import Counter
    parity={str(k):dict(Counter(x['cohort'] for x in new_labels[k::2])) for k in (0,1)}
    intents={str(k):dict(Counter(x.get('operation',x['intent_id']) for x in new_labels[k::2])) for k in (0,1)}
    lengths={str(k):{'count':len(new_labels[k::2]),'mean_characters':sum(len(x['prompt']) for x in new_labels[k::2])/len(new_labels[k::2])} for k in (0,1)}
    assert all(abs(parity[str(k)].get('NEW',0)-1500)<100 for k in (0,1))
    run.save(data/'workload-audit.json',{'schema':'finite_pair_direction_shuffle_v1','passed':True,'requests':6000,
        'planned_cohorts':{'NEW':3000,'REPEAT':3000},'seed':2026110501,'payloads_unchanged':True,
        'parent_input_sha256':run.sha(old/'requests.jsonl'),'input_sha256':run.sha(data/'requests.jsonl'),
        'labels_sha256':run.sha(data/'labels.jsonl'),'parity_cohorts':parity,'parity_families':intents,'parity_prompt_lengths':lengths,
        'ordering':'one-time fixed per-pair direction; no request repeats, loops, tail trimming, or result-based selection',
        'client_dataset_sampling':'sequential','gateway_receives_labels':False})
    print(json.dumps({'data':str(data),'parity_cohorts':parity}))


def prepare():
    if run.PLAN.exists():raise FileExistsError('Never replace frozen plan')
    identity=runtime()
    if not (run.CAMPAIGN/'data').exists():prepare_data()
    data=run.CAMPAIGN/'data'
    registration=run.read(HERE/'preregistration.json')
    test=run.read(HERE/'selftest-latest.json')
    assert test['passed'] and test['config_checks']['candidate']['binary_sha256']==identity['candidate']['sha256']
    fixture=Path(test['fixture'])
    assert run.sha(fixture/'receipt.json')==test['receipt_sha256']
    configuration=run.read(fixture/'batches/c064-gateway/configuration-verification.json')
    assert configuration['passed']
    seal=run.read(SOURCE_SEAL)
    plan=copy.deepcopy(run.read(BASE/'heterogeneous-c64-20261105/plan.json'))
    # Historical protocols remain lineage, not identities of the new input/source.
    for key in ('only_variable','boundary_variable_group','retention'):plan.pop(key,None)
    old_files=plan['files']
    plan.update(schema=run.SCOPE,at_utc=run.utc(),order=list(run.ORDER),initial_charge_seconds=run.graph('B24').bench.charged(),
        total_precharge_seconds=1000,closed_arm_bound_bytes=24*run.MIB,active_prediction_bytes=450*run.MIB,
        input_sha256=run.sha(data/'requests.jsonl'),labels_sha256=run.sha(data/'labels.jsonl'),
        single_variable='B24 dynamic selector versus S1 dynamic selector; cache and its L3 dependencies disabled identically',
        runtime=identity,acceptance=registration,deterministic_request_seed=True,
        topology={'mock-a':{'prefill_base_ms':120,'tpot_ms':8},'mock-b':{'prefill_base_ms':240,'tpot_ms':16}},
        normalized_config_sha256=configuration['normalized_sha256'],
        initialization='Four identical HTTP requests for connection/initial signal state; cache is disabled, no cache warmup or L3 calls',
        parent_h64_plan_sha256=run.sha(BASE/'heterogeneous-c64-20261105/plan.json'))
    # Bind all inherited harness code/inputs, but historical B25 source trees are
    # irrelevant and never mixed into this candidate. Exact B24 seal stays bound.
    plan['files']={name:digest for name,digest in old_files.items() if 'routecache-queue-b25' not in name and not name.endswith('gateway-b25.exe')}
    paths=[HERE/n for n in ('run.py','verify.py','selftest.py','selftest-latest.json','candidate-runtime.json','preregistration.json','PLAN.md','source-candidate.json')]
    paths += [data/n for n in ('requests.jsonl','labels.jsonl','workload-audit.json')]
    paths += [Path(identity[k]['path']) for k in ('control','candidate','mock')]
    paths += [source_root()/name for name in seal['candidate_source_files']]
    paths += [Path(seal['patch']['path'])]
    plan['files'].update({str(p):run.sha(p) for p in paths})
    run.save(run.PLAN,plan)
    for i,kind in enumerate(run.ORDER,1):
        root=run.CAMPAIGN/f'a{i:02d}';root.mkdir(exist_ok=False)
        protocol=copy.deepcopy(run.read(BASE/'h64/a02/protocol.json'))
        protocol.update(scope=run.SCOPE,arm_kind=kind,experiment_number=i,routing='dynamic',
            input_file=str(data/'requests.jsonl'),labels_file=str(data/'labels.jsonl'),
            input_sha256=plan['input_sha256'],workload_sha256=plan['input_sha256'],labels_sha256=plan['labels_sha256'],
            plan_sha256=run.sha(run.PLAN),runtime_variant=kind,cache_enabled=False,deterministic_request_seed=True)
        protocol['candidate']=identity['control' if kind=='B24' else 'candidate']
        protocol['runtime_binary_sha256']=protocol['candidate']['sha256']
        protocol['script_sha256'].update({str(p):run.sha(p) for p in (HERE/'run.py',HERE/'verify.py')})
        run.save(root/'protocol.json',protocol)
    print(json.dumps({'prepared':True,'order':run.ORDER,'charged_before_activation':1000,'initial':plan['initial_charge_seconds']}))


def selftest():
    gates.selftest()
    g=graph('B24')
    argv=run.c.timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'fixture','model':g.native.MODEL},HERE/'fixture',BASE/'h64/data/requests.jsonl',6000,64,8)
    assert run.c.validate_cli(argv,64)['passed']
    assert not set(('qdrant','llama','embedding_model','reranker_model'))&set(g.native.ASSETS)
    print('Native C64/w8/RP4/60s; dependencies excluded; no service or measured traffic started.')


if __name__=='__main__':
    if sys.argv[1]=='data':prepare_data()
    elif sys.argv[1]=='prepare':prepare()
    elif sys.argv[1]=='selftest':selftest()
    else:
        i=int(sys.argv[1]);assert i in (1,2,3,4)
        run.execute_one(i)
