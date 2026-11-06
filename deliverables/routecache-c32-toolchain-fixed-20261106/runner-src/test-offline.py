"""No process/network fixture for C32 direct/optimized stack and command paths."""
from pathlib import Path
import json
import tempfile
import types
from unittest.mock import patch
import inspect
import run

class FakeProcess:
    def poll(self):return None

def main():
    m=run.retained();outcomes={}
    with tempfile.TemporaryDirectory(dir=run.HERE,prefix='fixture-') as tmp:
        for kind in ('D','G'):
            root=Path(tmp)/kind;root.mkdir()
            with patch('subprocess.Popen',side_effect=AssertionError('offline Popen forbidden')):
                stack=run.arm_stacks(m,root,kind)
                role='direct' if kind=='D' else 'gateway';out=root/'batches'/('c032-'+role);out.mkdir(parents=True)
                calls=[];table={'mock':41001,'mock-slow':41002,'gateway':41003,'qdrant_http':41004,'qdrant_grpc':41005,'embedding':41006,'reranker':41007}
                def reserve(name):stack._ports[name]=table[name];return table[name]
                def spawn(name,argv,directory,ports=(),scope='dependency'):
                    rec={'name':name,'argv':argv,'scope':scope,'stopped':False,'pid':None,'create_time':None,'popen':FakeProcess(),'children':[],'captures':[]}
                    stack.processes.append(rec);calls.append(name);return rec
                stack._reserve=reserve;stack._spawn=spawn;stack._wait=lambda *a,**kw:None
                stack._json=lambda *a,**kw:{'result':{'points_count':0},'status':'ok'}
                stack.stop_arm=lambda :None
                stack.set_role(role);stack._dependencies_ready=True
                if kind=='G':
                    for k in ('qdrant_http','qdrant_grpc','embedding','reranker'):reserve(k)
                result=stack.start_arm('baseline' if kind=='D' else 'l3',out,'c032-'+role)
                cfg=run.resolved(run.command(result,out,run.DATA/'requests.jsonl'))
                if calls!=(['mock','mock-slow'] if kind=='D' else ['mock','mock-slow','gateway']):raise AssertionError(calls)
                if len(cfg['urls'])!=(2 if kind=='D' else 1):raise AssertionError(cfg)
                # Actual assembler must bind the proper deterministic, heterogeneous backend arguments.
                for n,base,decode in [(0,120,8),(1,240,16)]:
                    argv=stack.processes[n]['argv']
                    assert argv[argv.index('-base-latency-ms')+1]==str(base) and argv[argv.index('-tpot-ms')+1]==str(decode)
                    assert argv.count('-deterministic-request-seed=true')==1
                # Build the actual inherited timer/observer module without calling run_arm.
                adapted=run.local_runner(m,root,stack,kind)
                globals_=adapted.run_arm.__globals__
                assert globals_['_LONG_RESOLVED'] is run.resolved and ('c032-' in adapted.run_arm.__code__.co_consts)
                outcomes[kind]={'mock_and_gateway_start_calls':calls,'cli':cfg,'gateway_config_verified':kind=='G'}
    example={'endpoint':'http://127.0.0.1:41001/v1/chat/completions','api_key':'preview','model':'DeepSeek33BV3','urls':['http://127.0.0.1:41001','http://127.0.0.1:41002']}
    base=run.command(example,run.HERE/'unused-offline',run.DATA/'requests.jsonl')
    rejected=[]
    for flag,bad in [('--concurrency','30'),('--benchmark-duration','60'),('--record-processors','4'),('--request-count','6000'),('--workers-max','8')]:
        argv=list(base);argv[argv.index(flag)+1]=bad
        try:run.resolved(argv)
        except ValueError:rejected.append(flag)
        else:raise AssertionError('Accepted incompatible native argument '+flag)
    run.save(run.HERE/'offline-validation.json',{'passed':True,'run_source_sha256':run.sha(run.HERE/'run.py'),'actual_services_started':0,'http_calls':0,'cases':outcomes,'parent_frozen_code_reused':True,'incompatible_native_arguments_rejected':rejected})
    print(json.dumps(outcomes,sort_keys=True))
if __name__=='__main__':main()

