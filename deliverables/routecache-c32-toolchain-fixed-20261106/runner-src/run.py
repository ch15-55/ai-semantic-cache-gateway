"""Native C32/600s, direct two-URL RR vs the frozen full DG22/parser P gateway.

Import and verify are offline. Only activate acquires the exclusive dispatch
guard and can start the processes of one admitted, fresh arm.
"""
from pathlib import Path
from datetime import datetime, timezone
import collections
import csv
import gzip
import hashlib
import importlib.util
import json
import math
import os
import shutil
import sys
import time
import traceback
import inspect
from io_magic import magic_open, magic_read
import lifecycle
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/"observer"))
import fixed_service_identity as observer_identity

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
SUITE = HERE.parent
BASE = SUITE.parent
CAMPAIGN = BASE/'l32fx'
DATA = BASE/'c32-long-20261106/data-plan/data'
PLAN = HERE/'plan.json'
# One complete native D/G comparison is the primary request. A future reverse
# pair is separately registered, never inferred or charged by this controller.
SCOPE = 'native_C32_DG22P_FULL_vs_native_dual_direct_600s_fixedtools_pair1_v1'
ORDER = ('D','G')
C, WORKERS, RP, CAP, DURATION, GRACE, OUTER, CHARGE = 32,4,2,48000,600,120,1290,1300
GIB=1024**3
OLD=BASE/'dg22-parser-pair-20261105/runner-v3'
def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path);mod=importlib.util.module_from_spec(spec)
    sys.modules[name]=mod;spec.loader.exec_module(mod);return mod

def sha(p):
    with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def read(p):return json.loads(magic_read(p))
def save(p,v):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True)
    temp=p.with_name(p.name+'.writing');temp.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8');os.replace(temp,p)
def utc():return datetime.now(timezone.utc).isoformat()
def retained():
    if os.environ.get('PYTHONUTF8')!='1':raise RuntimeError('Use retained AIPerf venv and PYTHONUTF8=1')
    m=load('_long32_sealed_parent',OLD/'run.py')
    if m.run.sha(OLD/'run.py')!=read(OLD/'plan.json')['files'][str(OLD/'run.py')]:raise RuntimeError('Parent binary/configuration controller changed')
    return m

def arm_stacks(m,root,kind):
    g=m.graph('P')
    native=g.native
    for cls in g.Stack.__mro__:
        snap=cls.__dict__.get('snapshot')
        if hasattr(snap,'__code__') and 'quiescence' in snap.__code__.co_names:
            snap.__globals__['quiescence']=lifecycle.quiescence
    class ArmStop:
        def stop_arm(self):
            if self._arm is None:return
            out=self._arm['directory'].parent;error=None
            try:lifecycle.quiescence(self,out,stage='stop')
            except BaseException as exc:error=exc
            try:native.NativeStack.stop_arm(self)
            finally:self._release(('mock-slow',));self._ports.pop('mock-slow',None)
            if error:raise error
    class Gateway(ArmStop,g.Stack):
        pass
    for cls in g.Stack.__mro__:
        init=cls.__dict__.get('__init__')
        if hasattr(init,'__code__') and 'LEVELS' in init.__code__.co_names:
            init.__globals__['LEVELS']=(C,)
    class Direct(ArmStop,native.NativeStack):
        def _inside(self,path):
            target=Path(path)
            if not target.is_absolute():target=self.root/target
            target=target.resolve()
            if not target.is_relative_to(root.resolve()):raise ValueError('Outside the exact owned direct arm: '+str(target))
            return target
        def set_role(self,role):
            if role!='direct':raise ValueError(role)
        def start_dependencies(self):
            # No inference gateway, embedding, reranker or vector store is launched.
            (self.base/'dependencies/qdrant-storage').mkdir(parents=True,exist_ok=False)
            self._dependencies_ready=True
        def start_arm(self,arm,outdir,case_id):
            if arm!='baseline' or self._arm is not None:raise ValueError('Direct arm identity')
            directory=self._inside(outdir)/'native';directory.mkdir(exist_ok=False)
            self._arm={'arm':'baseline','directory':directory,'case_id':case_id,'api_key':'direct-local','primed':False}
            urls=[]
            for key,name in [('mock','mock-a'),('mock-slow','mock-b')]:
                port=self._reserve(key)
                port=self._ports[key]
                args=list(self.prepared['commands']['mock']);args[0]=str(native.ASSETS['mock'][0]);args[args.index('-max-inflight')+1]=str(self.capacity)
                if args[args.index('-rng-seed')+1]!='2026110101':raise ValueError('Frozen backend seed changed')
                args=m.parent.retained.prior.node_args(args,name,port)
                proc=self._spawn(key,args,directory,(key,),'arm')
                url='http://127.0.0.1:'+str(port);self._wait(proc,url+'/health');urls.append(url)
            info={'endpoint':urls[0]+'/v1/chat/completions','urls':urls,'api_key':'direct-local','model':native.MODEL}
            self._arm['endpoint']=info['endpoint'];self._arm['urls']=urls
            save(directory/'ready.json',{'arm':'baseline','case_id':case_id,'urls':urls,'ports':self._ports,'model':native.MODEL,'auth':'mock-local only','actual_owned_processes':[rec['name'] for rec in self.processes]})
            if set(rec['name'] for rec in self.processes)!={'mock','mock-slow'}:raise RuntimeError('Direct topology leaked gateway/services')
            return info
        def prime(self,arm):
            if self._arm['primed']:raise RuntimeError('No duplicate primes')
            directory=self._arm['directory']/'prime';directory.mkdir();rows=[]
            for index,src in enumerate(self.sources,1):
                url=self._arm['urls'][(index-1)%2]+'/v1/chat/completions';body={'model':native.MODEL,'messages':[{'role':'user','content':src['prompt']}],'temperature':0,'max_tokens':src['max_tokens'],'stream':src['stream']}
                begin=time.monotonic();status,headers,raw=self._request(url,body,'direct-local',timeout=45)
                rid=next((v for k,v in headers.items() if k.lower()=='x-request-id'),None)
                if status!=200 or not rid or b'data: [DONE]' not in raw:raise RuntimeError('Direct initialization incomplete')
                with gzip.open(directory/f'source-{index:02d}-response.sse.gz','xb') as f:f.write(raw)
                row={'source_i':src['i'],'intent_id':src['intent_id'],'request':body,'status':status,'elapsed_seconds':time.monotonic()-begin,'response_bytes':len(raw),'response_sha256':hashlib.sha256(raw).hexdigest(),'sse_done':True,'response_request_id':rid,'url':url};rows.append(row);save(directory/f'source-{index:02d}.json',row)
            self._arm['primed']=True;result={'success':True,'source_requests':4,'nonmeasurement':True,'direct_backend_counts':{'mock-a':2,'mock-b':2}}
            save(directory/'result.json',result);return result
        def snapshot(self,out,direction):
            if direction=='after':lifecycle.quiescence(self,Path(out))
            dest=self._inside(out)/'native-snapshots'/direction;dest.mkdir(parents=True,exist_ok=True)
            for key in ('mock','mock-slow'):
                for suffix,url in [('status','/admin/status'),('metrics','/metrics')]:
                    status,_,raw=self._request('http://127.0.0.1:%d%s'%(self._ports[key],url),timeout=10)
                    if status!=200:raise RuntimeError('Missing Mock snapshot')
                    (dest/f'{key}-{suffix}.txt').write_bytes(raw)
    stackroot=root/'c032';stackroot.mkdir()
    stack=Direct(stackroot,capacity=1024,base_name='native-stack') if kind=='D' else Gateway(stackroot,capacity=1024,base_name='nt',owner_root=root)
    lifecycle.attach(stack)
    return stack
def current_roles(stack):
    ps=__import__('psutil');live={}
    for rec in stack.processes:
        if rec.get('stopped'):continue
        p=ps.Process(rec['pid'])
        if not p.is_running() or abs(p.create_time()-rec['create_time'])>.001:raise RuntimeError('Owned service identity changed')
        live[rec['name']]=dict(pid=p.pid,creation=p.create_time(),rss=p.memory_info().rss)
    return live
def local_runner(m,root,stack,kind):
    # Legacy supervisor supplies the observed lifecycle/marker/GZip native stack and stop invariants.
    runner=m.parent.local_runner(root,30)
    while runner.LiveInventory.__name__=='NoCacheInventory':runner.LiveInventory=runner.LiveInventory.__bases__[0]
    pri=load('_long_priority_inventory',m.TASK/'prepare/priority-inventory.py')
    runner.LiveInventory=pri.bind_live_inventory(runner.LiveInventory)
    source=(HERE/'reference-parent-supervisor.txt').read_text(encoding='utf8')
    import ast
    src=ast.get_source_segment(source,next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=='run_arm'))
    for a,b in [("case = 'c030-' + role","case = 'c032-' + role"),('(6000, 30, 4)','(48000, 32, 4)'),('checkpoint-c030-dg22-w4-rp2','checkpoint-c032'),("scope': '"+m.SCOPE+"'","scope': '"+SCOPE+"'"),('elapsed > 240','lifecycle.native_remaining(stack) <= 0'),("evidence_bytes >= LIMITS['arm_early_bytes']","evidence_bytes >= min(LIMITS['arm_early_bytes'], _LONG_ACTIVE_LIMIT())"),("if not pilot:\n            save(out / 'resolved-config-audit.json', validate_cli(argv[2:]))","save(out / 'resolved-config-audit.json', _LONG_RESOLVED(argv))")]:
        if a not in src:raise RuntimeError('Missing sealed supervisor anchor: '+a)
        src=src.replace(a,b)
    src=src.replace('stack._overlap_load_start=time.monotonic()', 'lifecycle.mark_native(stack)')
    src=src.replace("json.loads(path.read_text(encoding='utf-8'))", 'json.loads(magic_read(path))')
    runner.magic_read=magic_read
    exec(compile(src,str(HERE/'run.py')+'::long_native_supervisor','exec'),runner.__dict__)
    save(root/'effective-supervisor.json',{'sha256':hashlib.sha256(src.encode()).hexdigest(),'source':src})
    runner.command=command;runner._LONG_RESOLVED=resolved
    runner.lifecycle=lifecycle
    previous_environment=runner.environment
    def fixed_environment(out):
        env=previous_environment(out)
        old=BASE/'native-record-end-observer-v2';new=SUITE/'observer'
        env['PYTHONPATH']=os.pathsep.join(str(new) if Path(p).resolve()==old.resolve() else p for p in env.get('PYTHONPATH','').split(os.pathsep))
        return observer_identity.bindenv(out,env)
    runner.environment=fixed_environment
    runner._LONG_ACTIVE_LIMIT=lambda:artifact_forecast()['active_arm_bound_bytes'][int(root.name[1:])-1]
    def collectors(root,out,stack):
        paths=roots(m)
        retry=[(stack.base/'dependencies/qdrant-storage').resolve(strict=True)] if kind=='G' else []
        own=runner.LiveInventory([out,stack.base],out/'live-inventory-history.jsonl',allowed_retry_roots=retry)
        all_=runner.LiveInventory(paths,root/'c032/aggregate-live-inventory-history-v2.jsonl',allowed_retry_roots=retry)
        return own,all_
    runner.live_collectors=collectors
    def headroom(r,path):
        if Path(path).resolve().parent!=root/'batches'/('c032-direct' if kind=='D' else 'c032-gateway'):raise ValueError('Native start receipt root mismatch')
        roles=current_roles(stack);available=m.run.psutil.virtual_memory().available
        expected={'mock','mock-slow'}|({'qdrant','embedding','reranker','gateway'} if kind=='G' else set())
        ok=set(roles)==expected and available>=12*GIB
        save(path,{'passed':ok,'required':12*GIB,'available':available,'owned_roles':roles,'expected':sorted(expected)})
        if not ok:raise RuntimeError('Actual services or native-start headroom invalid')
    runner._NATIVE_START_HEADROOM=headroom
    return runner
def admissible(m,index,rec,root):
    if not rec.get('root_admitted'):raise RuntimeError('Root admission not granted')
    g=m.graph('P')
    initial=rec['charged_before'];charge=g.bench.charged()
    if charge!=initial+(index-1)*CHARGE:raise RuntimeError('Ledger changed or incomplete prior arm')
    samples=[];begin=time.monotonic()
    for _ in range(7):
        avail=m.run.psutil.virtual_memory().available;samples.append({'at_utc':utc(),'available':avail})
        if avail<int(13.5*GIB):save(root/'stable-headroom.json',{'passed':False,'samples':samples});raise RuntimeError('Pre-arm memory insufficient')
        if len(samples)<7:time.sleep(5)
    save(root/'stable-headroom.json',{'passed':True,'samples':samples,'elapsed_seconds':time.monotonic()-begin})
    conflicting=[p.info for p in m.run.psutil.process_iter(['pid','name']) if (p.info['name'] or '').lower() in {'go.exe','compile.exe','link.exe','aiperf.exe'}]
    stock=m.run.inventory(roots(m)); forecast=rec['forecast_bytes_by_arm'][index-1];active=rec['active_arm_bound_bytes'][index-1]
    verdict=m.run.check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],projected_bytes=forecast,available_memory_bytes=m.run.psutil.virtual_memory().available,free_disk_bytes=m.run.psutil.disk_usage(BASE.anchor).free,charged_seconds=charge,reserved_seconds=CHARGE*(len(ORDER)-index+1)+14640+1000,candidate_slots_consumed=2,candidate_slot=3)
    verdict.update(inventory=stock,forecast_bytes=forecast,available_arm_bytes=active,conflicting_processes=conflicting)
    if active>=m.run.LIMITS['arm_early_bytes']:verdict['failures'].append('arm_forecast_exceeds_unchanged_early_gate')
    if active>forecast:verdict['failures'].append('inconsistent_forecast')
    if stock['errors']:verdict['failures'].append('inventory_errors')
    if conflicting:verdict['failures'].append('concurrent_owner_or_build')
    verdict['admitted']=not verdict['failures'];save(root/'admission.json',verdict)
    if not verdict['admitted']:raise RuntimeError('Admission denied: '+str(verdict['failures']))
    return g

def command(info,out,inputs,count=CAP,concurrency=C,workers=WORKERS):
    if (count,concurrency,workers)!=(CAP,C,WORKERS):raise ValueError('Wrong long-run native layout')
    import acquire_timeout_diagnostic_runner_v4 as frozen
    argv=frozen.command(info,Path(out),inputs,count,concurrency,workers)
    argv[argv.index('--record-processors')+1]=str(RP)
    argv[argv.index('--log-level')+1]='NOTICE'
    urls=info.get('urls',[info['endpoint'].split('/v1/')[0]])
    if not len(urls) in (1,2) or len(set(urls))!=len(urls):raise ValueError('Invalid endpoint count')
    for uri in urls:
        from urllib.parse import urlsplit
        u=urlsplit(uri)
        if u.scheme!='http' or u.hostname!='127.0.0.1' or u.path not in ('','/') or not u.port:raise ValueError('Nonlocal or invalid owned endpoint')
    ix=argv.index('--url');argv[ix:ix+2]=sum((['--url',u] for u in urls),[])
    return argv+['--url-strategy','round_robin','--benchmark-duration',str(DURATION),'--benchmark-grace-period',str(GRACE)]
def resolved(argv):
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _,bound,unused=app.parse_args(argv[2:],exit_on_error=False,print_error=False)
    cli=bound.arguments['cli_config'];cfg=resolve_config(cli,cli.config_file).benchmark
    phases=cfg.get_profiling_phases();ph=phases[0]; ds=cfg.get_default_dataset()
    urls=[str(u).rstrip('/') for u in cli.urls]
    if (unused or len(phases)!=1 or str(ph.type)!='concurrency' or
        (ph.requests,ph.concurrency,ph.duration,ph.grace_period)!=(CAP,C,DURATION,GRACE) or
        ph.sessions is not None or ph.prefill_concurrency is not None or ph.adaptive_scale or
        cfg.runtime.workers!=WORKERS or cfg.runtime.record_processors!=RP or
        not cli.disable_auto_fixed_schedule or str(ds.sampling)!='sequential' or str(ds.format)!='mooncake_trace' or
        str(ds.cache_bust.target)!='none' or str(cli.url_selection_strategy)!='round_robin' or
        not cli.use_server_token_count or not cli.streaming or len(set(urls))!=len(urls)):
        raise ValueError('AIPerf parsed layout/topology drift')
    return {'passed':True,'urls':urls,'url_selection_strategy':str(cli.url_selection_strategy),'workers':WORKERS,'record_processors':RP,'duration':DURATION,'cap':CAP,'concurrency':C}
def roots(m):
    return m.complete_inventory_roots()
def artifact_forecast():
    record=read(HERE/'resource-admission.json')
    expected={'scope':SCOPE,'protected_seconds':14640,'c64_reserved_seconds':1000,'reserved_seconds':CHARGE*len(ORDER)}
    if any(record.get(k)!=v for k,v in expected.items()):raise ValueError('Resource/budget specification mismatch')
    for k in ('forecast_bytes_by_arm','active_arm_bound_bytes'):
        v=record[k]
        if len(v)!=len(ORDER) or any(type(n)!=int or n<=0 for n in v):raise ValueError(k)
    return record
def prepare():
    if PLAN.exists() or CAMPAIGN.exists():raise FileExistsError('Always use fresh roots; never overwrite')
    m=retained();rec=m.binary_records(verify=True)['P']; mock=read(m.core.runtime_path)['mock']
    if sha(mock['path'])!=mock['sha256']:raise RuntimeError('Mock identity changed')
    data={name:sha(DATA/name) for name in ('requests.jsonl','labels.jsonl','workload-audit.json')}
    if data['requests.jsonl']!='51ad3cbd43a694b5a9b3590d947a1e174a6b50d371d4ef8dd915a71eadbff4ef' or data['labels.jsonl']!='f2354797140e0338c021773a0aaaf5d51d86ee1332caa0da32a24f0e7bce876d':raise ValueError('Canonical 48000 input differs')
    oldplan=read(OLD/'plan.json')
    validation=read(HERE/'offline-validation.json')
    if not validation.get('passed') or validation.get('services_started',validation.get('actual_services_started'))!=0 or not validation.get('cases',{}).get('G',{}).get('gateway_config_verified'):raise ValueError('D/G actual-start no-process fixture required')
    paths={str(HERE/'run.py'):sha(HERE/'run.py'),str(HERE/'reference-parent-supervisor.txt'):sha(HERE/'reference-parent-supervisor.txt'),str(HERE/'test-offline.py'):sha(HERE/'test-offline.py'),str(HERE/'offline-validation.json'):sha(HERE/'offline-validation.json'),
           str(OLD/'plan.json'):sha(OLD/'plan.json'),str(OLD/'inventory-roots.json'):sha(OLD/'inventory-roots.json'),
           str(DATA.parent/'native-loader-verification.json'):sha(DATA.parent/'native-loader-verification.json')}
    paths.update({str(p):sha(p) for p in [*sorted(HERE.glob('*.py')),*sorted((SUITE/'observer').rglob('*.py')),*sorted((SUITE/'observer').rglob('*.yaml')),*sorted((SUITE/'observer').rglob('entry_points.txt')),*sorted((SUITE/'observer').rglob('METADATA')),SUITE/'observer/manifest.json',SUITE/'observer/offline-validation.json',*sorted((SUITE/'reporting').glob('*.py'))]})
    paths[str(OLD/'run.py')]=sha(OLD/'run.py')
    paths[str(BASE/'c32-long-20261106/runner-src/plan.json')]=sha(BASE/'c32-long-20261106/runner-src/plan.json')
    artifact_forecast()
    paths[str(HERE/'resource-admission.json')]=sha(HERE/'resource-admission.json')
    for name,s in data.items():paths[str(DATA/name)]=s
    p={'scope':SCOPE,'order':list(ORDER),'concurrency':C,'workers':WORKERS,'record_processors':RP,'issue_seconds':DURATION,'request_safety_cap':CAP,'benchmark_grace_seconds':GRACE,'outer_seconds':OUTER,'arm_charge_seconds':CHARGE,'total_precharge_seconds':CHARGE*len(ORDER),'protected_seconds':14640,'C64_separately_pending_seconds':1000,'prearm_stable_memory_bytes':int(13.5*GIB),'stable_seconds':30,'native_start_memory_bytes':12*GIB,'runtime_memory_bytes':int(7.5*GIB),'data_root':str(DATA),'runtime':{'gateway':rec,'mock':mock},'parent_bindings':oldplan['normalized_config_sha256_by_configuration'],'files':paths,'roots':[str(x) for x in roots(m)],'created':utc(),'comparison':'One D/G pair; no baseline stability or paired repeatability claim'}
    CAMPAIGN.mkdir(parents=True);save(PLAN,p)
    for i,kind in enumerate(ORDER,1):
        root=CAMPAIGN/f'a{i:02d}';root.mkdir()
        info={'endpoint':'http://127.0.0.1:10001/v1/chat/completions','api_key':'offline-preview','model':'DeepSeek33BV3'}
        if kind=='D':info['urls']=['http://127.0.0.1:10001','http://127.0.0.1:10002']
        argv=command(info,root/'offline-preview',DATA/'requests.jsonl')
        save(root/'protocol.json',{**p,'arm_index':i,'arm_kind':kind,'cache_enabled':kind=='G','topology':'AIPerf RR -> two Mock nodes (no gateway processes)' if kind=='D' else 'AIPerf -> DG22+P full cache -> same two Mock nodes','cli_preview':argv,'resolved_preview':resolved(argv),'actual_initialization':'four predefined inputs before measurement; side-specific request IDs, source bytes and Do counts verified','source_of_performance':'whole native issuance population, n-1 first to last nonempty SSE content per Mock work unit'})
    return p
def verify():
    sch=read(PLAN);m=retained()
    if sch['scope']!=SCOPE or tuple(sch['order'])!=ORDER or sch['issue_seconds']!=600:raise ValueError('Plan drift')
    for p,h in sch['files'].items():
        if sha(p)!=h:raise ValueError('Frozen source changed: '+p)
    for p,h in read(OLD/'plan.json')['files'].items():
        if sha(p)!=h:raise ValueError('Inherited frozen dependency changed: '+p)
    m.binary_records(verify=True)
    for i,k in enumerate(ORDER,1):
        v=read(CAMPAIGN/f'a{i:02d}/protocol.json')
        if v['resolved_preview']!=resolved(v['cli_preview']) or len(v['resolved_preview']['urls'])!=(2 if k=='D' else 1):raise ValueError('Frozen CLI topology mismatch')
    return m

def opengz(path):
    path=Path(path)
    return magic_open(path)
def findout(d,name):
    options=[p for p in (d/name,d/(name+'.gz')) if p.is_file()]
    if len(options)!=1:raise ValueError('Expected exactly one native output '+str(d/name))
    return options[0]
def primary_quality(root,kind):
    role='direct' if kind=='D' else 'gateway'; b=root/'batches'/('c032-'+role); a=b/'artifacts'
    import matrix_timed_verify_v2 as mt
    n=mt.notices(magic_read(findout(a/'logs','aiperf.log')),CAP,DURATION)
    metric=read(a/'profile_export_aiperf.json'); total=int(metric['request_count']['avg'])
    if not 0<total<CAP or total!=n['issued'] or n['cancelled'] or n['errors'] or metric.get('error_summary') not in ([],None):raise ValueError('Native duration/count/error mismatch: '+str(n))
    if not DURATION<=metric['benchmark_duration']['avg']<=DURATION+GRACE:raise ValueError('Incorrect native benchmark duration')
    roles=set();workers=set();processors=set();sourceids=set(); rawmap={}; starts={};peak_events=[]
    ready=read(b/'native/ready.json'); ports={int(v) for k,v in ready['ports'].items() if k in (('mock','mock-slow') if kind=='D' else ('gateway',))}
    primes=[read(b/'native/prime'/f'source-{j:02}.json')['response_request_id'] for j in range(1,5)]
    if len(set(primes))!=4:raise ValueError('Actual initialization identity count')
    with opengz(findout(a,'profile_export_raw.jsonl')) as f:
        for l in f:
            z=json.loads(l);md=z['metadata'];x=md['x_request_id'];sid=md['conversation_id']
            if x in starts or sid in sourceids or z.get('status')!=200 or md.get('was_cancelled') or md.get('context_overflow_skip'):raise ValueError('Raw duplicate/failed/cancelled row')
            done=False;body=False
            for resp in z['responses']:
                for pk in resp.get('packets',[]):
                    if pk.get('name')!='data':continue
                    if pk['value']=='[DONE]':done=True;continue
                    chunk=json.loads(pk['value'])
                    body=body or any(ch.get('delta',{}).get('content') for ch in chunk.get('choices',[]))
            if not done or not body:raise ValueError('Raw stream missing body/DONE')
            sourceids.add(sid);rawmap[x]=sid;starts[x]=z['start_perf_ns'];workers.add(md['worker_id']);processors.add(md['record_processor_id'])
    with opengz(DATA/'requests.jsonl') as f:
        frozen={json.loads(l)['session_id'] for j,l in enumerate(f) if j<total}
    if sourceids!=frozen or len(starts)!=total or len(workers)!=WORKERS or len(processors)!=RP:raise ValueError('Prefix labels, workers, record processors or whole count mismatch')
    serverids=set(); matched_ports=collections.Counter(); request_ids=set()
    with opengz(findout(a,'profile_export.jsonl')) as f:
        for l in f:
            z=json.loads(l);md=z['metadata'];t=z['trace_data'];x=md['x_request_id'];request_headers={k.lower():v for k,v in t['request_headers'].items()}
            host,port_text=request_headers['host'].rsplit(':',1);port=int(port_text)
            if host!='127.0.0.1' or t.get('remote_port') is not None and int(t['remote_port'])!=port:raise ValueError('Native HTTP Host / actual peer mismatch')
            headers={k.lower():v for k,v in t['response_headers'].items()};rid=headers.get('x-request-id')
            if x in request_ids or rawmap.get(x)!=md['conversation_id'] or port not in ports or t['response_status_code']!=200 or not rid or rid in serverids:raise ValueError('Native processed peer/response identity mismatch')
            request_ids.add(x);serverids.add(rid);matched_ports[port]+=1
    if set(matched_ports)!=ports or len(serverids)!=total:raise ValueError('Not every expected peer actually used')
    layout=observer_identity.verify(b,workers,workers=WORKERS,record_processors=RP)
    save(root/'observer-layout-verification.json',layout)
    if not layout['passed']:raise ValueError('Observer/child identity gate: '+str(layout['issues']))
    ends={}
    for path in (a/'native-record-end-v1').glob('*.jsonl*'):
        with opengz(path) as f:
            for l in f:
                z=json.loads(l); x=z['client_uuid']
                if x in ends or x not in starts or rawmap[x]!=z['session_id'] or starts[x]!=z['start_perf_ns'] or not z['complete_native_SSE_marker'] or z['error_present'] or z['cancelled']:raise ValueError('Invalid native reader marker')
                ends[x]=z['consumer_sse_loop_finished_perf_ns']
    if set(ends)!=set(starts):raise ValueError('Record marker population mismatch')
    sidecars=observer_identity.verify_sidecars(b,starts,rawmap)
    save(root/'observer-sidecar-verification.json',sidecars)
    if not sidecars['passed']:raise ValueError('Observer sidecar gate: '+str(sidecars['issues']))
    for x in ends:peak_events.extend([(starts[x],1),(ends[x],-1)])
    active=peak=0
    for _,delta in sorted(peak_events):active+=delta;peak=max(peak,active)
    if active or peak!=C:raise ValueError('Real concurrency !=32: '+str(peak))
    hdr=collections.Counter(); witnesspid=set()
    for p in (a/'native-service-identity-v1').glob('*.json'):
        z=read(p);typ=z['service_type']
        if typ in ('worker','record_processor'):
            hdr[typ]+=1;witnesspid.add((z['pid'],z['create_time']))
    if hdr!=collections.Counter(worker=WORKERS,record_processor=RP) or len(witnesspid)!=WORKERS+RP:raise ValueError('Native worker/PID startup witness population invalid: '+str(hdr))
    stages={};nodecounts=collections.Counter()
    for k,node in [('mock','mock-a'),('mock-slow','mock-b')]:
        with opengz(findout(b/'native',k+'.stderr.log')) as f:
            for line in f:
                if '"mock_request_stages"' not in line:continue
                z=json.loads(line[line.index('{'):]);rid=z['request_id']
                if z['backend_id']!=node or rid in stages or z['status']!='completed':raise ValueError('Backend stage incomplete/duplicate')
                stages[rid]=node;nodecounts[node]+=1
    if not set(primes)<=set(stages):raise ValueError('Missing prime backends')
    for rid in primes:stages.pop(rid)
    cache=collections.Counter(); gatewayids=set()
    if kind=='D':
        if set(stages)!=serverids or not set(nodecounts)=={'mock-a','mock-b'}:raise ValueError('Direct physical node emissions != all AIPerf requests')
    else:
        with opengz(findout(b/'native','gateway.stdout.log')) as f:
            for line in f:
                if not line.lstrip().startswith('{'):continue
                z=json.loads(line)
                if z.get('msg')!='request' or z.get('request_id') in primes:continue
                rid=z['request_id'];s=z['cache_status']
                if rid not in serverids or rid in gatewayids or z['status']!=200 or s not in ('HIT','MISS'):raise ValueError('Gateway native population/caching/record uniqueness invalid')
                gatewayids.add(rid);cache[s]+=1
                if s=='MISS' and stages.get(rid)!=z.get('backend_id') or s=='HIT' and rid in stages:raise ValueError('Physical backend/HIT zero-origin mismatch')
        if gatewayids!=serverids or len(stages)!=cache['MISS']:raise ValueError('Gateway/Mock complete populations mismatch')
    quiescent=read(b/'dual-backend-quiescence.json')
    if not quiescent.get('passed') or not quiescent.get('before_stop'):raise ValueError('Missing end-of-work dual drain')
    receipt={'passed':True,'kind':kind,'real_peak_concurrency':peak,'successful_requests':total,'raw_count':total,'unique_inputs':len(sourceids),'service_identities':dict(hdr),'actual_peer_ports':dict(matched_ports),'mock_nodes_including_primes':dict(nodecounts),'prime_ids':primes,'cache_status_counts':dict(cache),'native_notice':n,'native_delivery_metrics':{k:metric.get(k) for k in ('time_to_first_token','time_per_output_token','request_throughput','benchmark_duration','output_token_throughput')}}
    save(root/'native-basic-verification.json',receipt)
    return receipt
def close_stack(m,stack,kind):
    if kind=='G':
        m.graph('P').acquire.close_role_stack(stack,'gateway');return
    stack.close()
    rows=[{'pid':r['pid'],'create_time':r['create_time'],'name':r['name'],'stopped':r['stopped']} for r in stack.processes]
    passed=stack._closed and all(r['stopped'] for r in rows)
    save(stack.base/'role-closed.json',{'closed':passed,'processes':rows,'surviving_owned_pids':[],'error':None if passed else 'direct not closed'})
    if not passed:raise RuntimeError('Owned direct stack not cleanly closed')
def activate(index):
    m=verify();rec=artifact_forecast()
    if not 1<=index<=len(ORDER):raise ValueError(index)
    kind=ORDER[index-1];root=CAMPAIGN/f'a{index:02d}'
    if (root/'dispatch.json').exists() or (root/'result.json').exists():raise FileExistsError('Do not repeat activated arm')
    if index>1 and read(CAMPAIGN/f'a{index-1:02d}/result.json')['state']!='complete':raise RuntimeError('Previous arm unresolved')
    from psutil import disk_usage
    bench=m.graph('P').bench
    with bench.dispatch_guard(SCOPE):
        admissible(m,index,rec,root)
        bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION',phase=SCOPE,path=str(root),tier=C,arm=kind,charged_seconds=CHARGE,charged_total_seconds=bench.charged()+CHARGE,rule='180s startup +780s native(600 issue+120grace+60export) +330s native/dual-drain/six-service exceptional cleanup =1290s lifecycle +10s accounting; failed activations retained')
        save(root/'dispatch.json',{'at_utc':utc(),'index':index,'kind':kind,'pid':os.getpid(),'plan_sha256':sha(PLAN)})
        state={'state':'preparing','kind':kind,'index':index};stack=None;closed=False
        try:
            stack=arm_stacks(m,root,kind);stack.start_dependencies()
            runner=local_runner(m,root,stack,kind);runner.run_arm(stack,root,'direct' if kind=='D' else 'gateway',DATA/'requests.jsonl',state,pilot=True)
            close_stack(m,stack,kind);closed=True
            save(root/'lifecycle-receipt.json',lifecycle.finish(stack))
            basic=primary_quality(root,kind)
            from archive_closed import archive
            archive(m,root,stack.base)
            state.update(state='complete',issued=basic['successful_requests'],finished=utc())
        except BaseException as exc:
            state.update(state='failed',failure=repr(exc),traceback=traceback.format_exc())
            raise
        finally:
            if stack is not None and not closed:
                try:close_stack(m,stack,kind)
                except BaseException as e:state.update(state='failed',cleanup_failure=repr(e))
            save(root/'result.json',state);bench.event(event='PHASE_CLOSED',phase=SCOPE,path=str(root),state=state['state'],failure=state.get('failure'))
        print(json.dumps(state));return state
if __name__=='__main__':
    from argparse import ArgumentParser
    cli=ArgumentParser();cli.add_argument('action',choices=['prepare','verify','activate','check-cli']);cli.add_argument('index',type=int,nargs='?');args=cli.parse_args()
    if args.action=='prepare':prepare()
    elif args.action=='verify':verify();print('immutable plan and AIPerf profiles verified')
    elif args.action=='check-cli':
        m=retained()
        for urls in [['http://127.0.0.1:50101','http://127.0.0.1:50102'],['http://127.0.0.1:50103']]:
            z=command({'endpoint':urls[0]+'/v1/chat/completions','urls':urls,'api_key':'offline-preview','model':'DeepSeek33BV3'},CAMPAIGN/'preview',DATA/'requests.jsonl')
            print(json.dumps(resolved(z)))
    else:activate(args.index)


