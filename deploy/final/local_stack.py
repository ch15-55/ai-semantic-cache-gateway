"""Owned local Mock + real CPU L3 stack. Default action only prints a plan."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def hidden_console():
    if os.name != 'nt':
        return {'start_new_session':True}
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = subprocess.SW_HIDE
    return {'startupinfo':startup, 'creationflags':subprocess.CREATE_NEW_CONSOLE | subprocess.CREATE_NEW_PROCESS_GROUP}


def interrupt_owned_console(pid, timeout=5):
    if os.name != 'nt':
        os.kill(pid,__import__('signal').SIGINT)
        return 0
    # The helper attaches only to this Popen's independent console. Group zero
    # cannot signal another console, and the helper ignores its own event.
    script = """import ctypes,sys,time
k=ctypes.WinDLL('kernel32',use_last_error=True)
Handler=ctypes.WINFUNCTYPE(ctypes.c_bool,ctypes.c_uint)
h=Handler(lambda event: True)
k.FreeConsole()
if not k.AttachConsole(int(sys.argv[1])): sys.exit(2)
k.SetConsoleCtrlHandler(h,True)
ok=k.GenerateConsoleCtrlEvent(1,0)
time.sleep(.15)
k.FreeConsole()
sys.exit(0 if ok else 3)
"""
    return subprocess.run([sys.executable,'-c',script,str(pid)],stdin=subprocess.DEVNULL,
                          stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=timeout,**hidden_console()).returncode


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


class Stack:
    def __init__(self, assets, build, output, direct=False):
        self.assets, self.build, self.output = map(lambda p: Path(p).resolve(), (assets, build, output))
        self.direct, self.processes, self.logs = direct, [], []
        self.closed = False
        self.config = json.loads((ROOT/'config/config.final.acceptance.yaml').read_text(encoding='utf-8'))
        manifest = json.loads((ROOT/'deploy/final/assets.json').read_text(encoding='utf-8'))
        self.asset_files = {key:self.assets/value['path'] for key,value in manifest['assets'].items()}
        self.manifest = manifest

    def verify(self):
        if not self.direct:
            for key,value in self.manifest['assets'].items():
                if sha(self.asset_files[key]) != value['sha256']:
                    raise RuntimeError(f'Asset identity mismatch: {key}')
            for relative,expected in self.manifest.get('llama_dll_sha256',{}).items():
                if sha(self.assets/relative) != expected:
                    raise RuntimeError(f'DLL identity mismatch: {relative}')
        receipt = json.loads((self.build/'build-receipt.json').read_text(encoding='utf-8'))
        if receipt['status']!='PASS':
            raise RuntimeError('Build receipt did not pass')
        for relative, expected in receipt['source_sha256'].items():
            if sha(ROOT/relative)!=expected:
                raise RuntimeError(f'Source/config drift: {relative}')
        for name,expected in receipt['binaries_sha256'].items():
            if sha(self.build/name)!=expected:
                raise RuntimeError(f'Binary drift: {name}')
        return receipt

    def commands(self):
        suffix = '.exe' if os.name=='nt' else ''
        commands={}
        if not self.direct:
            commands['qdrant']=[str(self.asset_files['qdrant']),'--config-path',str(self.output/'qdrant.json')]
            base=[str(self.asset_files['llama']),'-m']
            commands['embedding']=base+[str(self.asset_files['embedding_model']),'--host','127.0.0.1','--port','18181','--no-webui','-t','4','-ngl','0','--embedding','-c','2048','-np','8']
            commands['reranker']=base+[str(self.asset_files['reranker_model']),'--host','127.0.0.1','--port','18182','--no-webui','-t','4','-ngl','0','--reranking','-c','1024','-np','4']
        for node,port,prefill,tpot in [('mock-a',19001,120,8),('mock-b',19002,240,16)]:
            commands[node]=[str(self.build/('mock-backend'+suffix)),'-addr',f'127.0.0.1:{port}','-node-id',node,
                '-base-latency-ms',str(prefill),'-tpot-ms',str(tpot),'-queue-threshold','16','-queue-slope-ms','30',
                '-max-queue-delay-ms','800','-max-inflight','1024','-tpot-batch-threshold','6','-tpot-batch-slope','0.08',
                '-prefix-cache-capacity','64','-prefix-cache-hit-factor','0.25','-model-name','mock','-tokens-min','20',
                '-tokens-max','80','-error-rate','0','-overload-rate','0','-rng-seed','2026110101',
                '-tpot-max-multiple','4','-tpot-batch-profile','legacy','-stage-timing-header','-diagnostic-timings']
        if not self.direct:
            commands['gateway']=[str(self.build/('gateway'+suffix)),'-config',str(ROOT/'config/config.final.acceptance.yaml'),'-semantic-shutdown-drain','8s']
        return commands

    def request(self,url,data=None,method=None):
        raw=None if data is None else json.dumps(data).encode()
        request=urllib.request.Request(url,raw,{'Content-Type':'application/json'},method=method)
        with HTTP.open(request,timeout=30) as response:
            return json.load(response)

    def start(self):
        self.verify()
        self.output.mkdir(parents=True,exist_ok=False)
        ports=[19001,19002] if self.direct else [16333,16334,18181,18182,19001,19002,18090]
        for port in ports:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1',port))
        qdrant={'log_level':'WARN','service':{'host':'127.0.0.1','http_port':16333,'grpc_port':16334,'enable_cors':False},
            'storage':{'performance':{'max_optimization_threads':2,'max_search_threads':8},'wal':{'wal_capacity_mb':1,'wal_segments_ahead':0}},'telemetry_disabled':True}
        for key in ('storage_path','snapshots_path','temp_path'):
            directory=self.output/('qdrant-'+key.removesuffix('_path'))
            directory.mkdir()
            qdrant['storage'][key]=str(directory)
        (self.output/'qdrant.json').write_text(json.dumps(qdrant),encoding='utf-8')
        env={key:value for key,value in os.environ.items() if not key.upper().startswith('QDRANT__')}
        temp=self.output/'process-temp';temp.mkdir()
        env.update(GOMAXPROCS='4',RUN_MODE='development',MAAS_GATEWAY_ENABLE_TEST_CACHE_FIXTURE='0',TEMP=str(temp),TMP=str(temp),TMPDIR=str(temp))
        ready={'qdrant':'http://127.0.0.1:16333/healthz','embedding':'http://127.0.0.1:18181/health','reranker':'http://127.0.0.1:18182/health','mock-a':'http://127.0.0.1:19001/health','mock-b':'http://127.0.0.1:19002/health','gateway':'http://127.0.0.1:18090/healthz'}
        try:
            for role,command in self.commands().items():
                if role=='gateway':
                    vector=self.request('http://127.0.0.1:18181/v1/embeddings',{'model':'BAAI/bge-small-zh-v1.5','input':['RouteCache startup dependency probe']})['data'][0]['embedding']
                    if len(vector)!=512 or not all(isinstance(v,(int,float)) and __import__('math').isfinite(v) for v in vector):
                        raise RuntimeError('Embedding vector must contain 512 finite components')
                    self.request('http://127.0.0.1:16333/collections/routecache_final_acceptance',{'vectors':{'size':512,'distance':'Cosine'},'optimizers_config':{'default_segment_number':1},'wal_config':{'wal_capacity_mb':1}},'PUT')
                log=(self.output/(role+'.log')).open('xb');self.logs.append(log)
                process=subprocess.Popen(command,cwd=self.output,env=env,stdout=log,stderr=subprocess.STDOUT,**hidden_console())
                self.processes.append((role,process))
                deadline=time.monotonic()+120
                while True:
                    if process.poll() is not None:raise RuntimeError(f'{role} exited with {process.returncode}')
                    try:
                        with HTTP.open(ready[role],timeout=2) as response:
                            if response.status==200:break
                    except OSError:pass
                    if time.monotonic()>deadline:raise TimeoutError(f'{role} startup deadline')
                    time.sleep(.2)
            return {'gateway':'http://127.0.0.1:18090/v1/chat/completions','direct':['http://127.0.0.1:19001/v1/chat/completions','http://127.0.0.1:19002/v1/chat/completions'],'model':'DeepSeek33BV3','api_key':'sk-final-demo'}
        except BaseException:
            self.close();raise

    def close(self):
        if self.closed:
            return
        self.closed = True
        # Popen handles belong only to this invocation; never enumerate or kill unrelated services.
        records=[]
        deadline=time.monotonic()+40
        for role,process in reversed(self.processes):
            record={'role':role,'pid':process.pid,'forced':False,'semantic_drained':'unverified','stop_requested_ns':time.time_ns()}
            if process.poll() is None:
                try:record['interrupt_helper_exit']=interrupt_owned_console(process.pid,timeout=max(.001,min(5,deadline-time.monotonic())))
                except (OSError,subprocess.TimeoutExpired) as error:record['interrupt_error']=str(error)
                try:process.wait(timeout=max(0,min(15,deadline-time.monotonic())))
                except subprocess.TimeoutExpired:
                    record['forced']=True
                    process.kill()
                    try:process.wait(timeout=max(0,deadline-time.monotonic()))
                    except subprocess.TimeoutExpired:record['still_alive']=True
            record.update(exit_code=process.returncode,exited_ns=time.time_ns())
            records.append(record)
        for log in self.logs:log.close()
        if self.output.exists():
            with (self.output/'closed.json').open('x',encoding='utf-8') as handle:
                json.dump(records,handle,indent=2)
        if any(record.get('still_alive') for record in records):
            raise RuntimeError('Owned process closure incomplete at common 40 second deadline')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--assets',required=True,type=Path)
    parser.add_argument('--build',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--direct',action='store_true')
    parser.add_argument('--run',action='store_true')
    args=parser.parse_args()
    stack=Stack(args.assets,args.build,args.output,args.direct)
    if not args.run:print(json.dumps(stack.commands(),indent=2));return
    try:
        print(json.dumps(stack.start()),flush=True)
        while all(process.poll() is None for _,process in stack.processes):time.sleep(.5)
        raise RuntimeError('An owned service exited unexpectedly; retained logs contain its status')
    except KeyboardInterrupt:pass
    finally:stack.close()


if __name__=='__main__':main()
