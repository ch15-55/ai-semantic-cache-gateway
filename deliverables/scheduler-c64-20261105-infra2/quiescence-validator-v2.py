"""Read the actual two-node pre-stop receipt; never manufacture a single-node one."""
import copy
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import psutil

EXPECTED={'mock':'mock-a','mock-slow':'mock-b'}


def number(x):return type(x) in (int,float) and math.isfinite(x)
def integer(x):return type(x) is int and x>=0


def validate_receipt(value):
    if not isinstance(value,dict) or value.get('passed') is not True or value.get('before_stop') is not True:
        raise ValueError('No actual successful pre-stop dual receipt')
    polls=value.get('polls')
    if not isinstance(polls,list) or not 1<=len(polls)<=1000:raise ValueError('Missing or invalid dual poll population')
    previous_elapsed=previous_arm=-1
    previous_counts={k:0 for k in EXPECTED}
    origin=None
    for index,poll in enumerate(polls):
        elapsed,arm=poll.get('elapsed_seconds'),poll.get('arm_elapsed_seconds')
        if not number(elapsed) or not number(arm) or not 0<=elapsed<10 or not elapsed<=arm<240:
            raise ValueError('Original 10-second quiescence or 240-second arm deadline violated')
        if elapsed<previous_elapsed or arm<previous_arm:raise ValueError('Poll clocks went backwards')
        if origin is not None and abs((arm-elapsed)-origin)>.01:raise ValueError('Poll clock origins disagree')
        origin=arm-elapsed;previous_elapsed,previous_arm=elapsed,arm
        nodes=poll.get('nodes')
        if not isinstance(nodes,dict) or set(nodes)!=set(EXPECTED):raise ValueError('Missing or unexpected physical node')
        quiet=True
        for stem,node_id in EXPECTED.items():
            state=nodes[stem]
            if not isinstance(state,dict) or state.get('node_id')!=node_id:raise ValueError('Node identity mismatch')
            for key in ('completed','failed','rejected','inflight','waiting','decoding_tokens'):
                if not integer(state.get(key)):raise ValueError('Unknown node counter: '+stem+'/'+key)
            if state['completed']<previous_counts[stem]:raise ValueError('Completion counter regressed')
            previous_counts[stem]=state['completed']
            if state['failed'] or state['rejected']:raise ValueError('Backend failure/rejection at drain')
            quiet=quiet and all(state[k]==0 for k in ('inflight','waiting','decoding_tokens'))
        if quiet!=(index==len(polls)-1):raise ValueError('Final poll must be the first all-node empty poll')
    return {'passed':True,'polls':len(polls),'final':polls[-1],'precise_quiescence_unix_ns':None,
        'counter_semantics':'Only drained/not-drained; whole decoding_tokens is never remaining work.'}


def validate_evidence(batch,bind):
    batch=Path(batch);armroot=batch.parent.parent;stack=armroot/'c064/nt'
    def read(path):return json.loads(bind(path).read_text('utf-8'))
    receipt=read(batch/'dual-backend-quiescence.json');result=validate_receipt(receipt)
    window=read(batch/'window.json');closed=read(batch/'native/closed.json')
    role=read(stack/'role-closed.json');ready=read(batch/'native/ready.json')
    before=read(batch/'native-snapshots/before/snapshot.json');after=read(batch/'native-snapshots/after/snapshot.json')
    lifecycle=[json.loads(x) for x in bind(stack/'lifecycle.jsonl').read_text('utf-8').splitlines()]
    if window.get('state')!='complete' or window.get('exit_code')!=0 or window.get('failure'):
        raise ValueError('Native window did not complete')
    if not role.get('closed') or role.get('surviving_owned_pids') or role.get('error'):raise ValueError('Role not closed')
    names=set(EXPECTED)|{'gateway'}
    exits={x['name']:x for x in closed['process_exits']}
    processes={x['name']:x for x in role['processes']}
    starts={x['name']:x for x in lifecycle if x.get('event')=='PROCESS_STARTED'}
    prepared={x['name']:x for x in lifecycle if x.get('event')=='PROCESS_PREPARED'}
    if any(set(x)!=names for x in (exits,processes,starts,prepared)):raise ValueError('Owned process population differs')
    for name in names:
        a,b,c=exits[name],processes[name],starts[name]
        if len({(x['pid'],x['create_time']) for x in (a,b,c)})!=1:raise ValueError('PID/creation-time lineage mismatch')
        if a.get('forced') or a.get('surviving_owned_pids') or a.get('unknown_owned_pids') or not b.get('stopped'):
            raise ValueError('Forced or surviving producer cannot prove pre-stop drain')
        if not integer(a.get('unix_ns')) or not c['unix_ns']<a['unix_ns']:raise ValueError('Process stop/start ordering invalid')
        try:
            proc=psutil.Process(a['pid'])
            if abs(proc.create_time()-a['create_time'])<.001 and proc.is_running():raise ValueError('Exact producer still running')
        except psutil.NoSuchProcess:pass
    final=result['final'];node_sums={}
    for stem,node_id in EXPECTED.items():
        argv=prepared[stem]['argv']
        def flag(name):
            if argv.count(name)!=1:raise ValueError('Missing/ambiguous actual process parameter '+name)
            return argv[argv.index(name)+1]
        if flag('-node-id')!=node_id or flag('-addr')!='127.0.0.1:'+str(ready['ports'][stem]):
            raise ValueError('Actual launch does not match observed node/port')
        if argv.count('-deterministic-request-seed=true')!=1:raise ValueError('Deterministic workload mode missing')
        post=read(batch/f'native-snapshots/after/{stem}-status.txt')
        pre=read(batch/f'native-snapshots/before/{stem}-status.txt')
        state=final['nodes'][stem]
        if any(x.get('node_id')!=node_id for x in (post,pre)):raise ValueError('Snapshot node identity mismatch')
        if state['completed']!=post.get('completed') or not 0<=pre.get('completed',-1)<=state['completed']:
            raise ValueError('Final/after/prerun completion population mismatch')
        for x in (pre,post,state):
            if x.get('deterministic_request_seed') is not True or x.get('model_name')!=flag('-model-name'):
                raise ValueError('Actual status/launch deterministic model identity mismatch')
        node_sums[node_id]={'before':pre['completed'],'after':post['completed']}
    # hetero_started is written after window.started_at and before first spawn.
    # The receipt has a monotonic elapsed value, not a Unix timestamp. Retain an
    # interval and source-order proof, never promote its mtime to a drain time.
    window_start=int(dt.datetime.fromisoformat(window['started_at_utc']).timestamp()*1e9)
    first_prepare=min(x['unix_ns'] for x in prepared.values())
    first_stop=min(x['unix_ns'] for x in exits.values())
    arm_ns=int(final['arm_elapsed_seconds']*1e9)
    lower,upper=window_start+arm_ns,first_prepare+arm_ns
    if not window_start<=first_prepare<before['unix_ns']<=after['unix_ns']<first_stop:
        raise ValueError('Window, launch, snapshots or stop ordering inconsistent')
    if not after['unix_ns']<=upper or lower>first_stop or upper<lower:
        raise ValueError('Monotonic drain elapsed contradicts actual launch/after/stop bracket')
    # The exact writer is frozen by both the original and current protocol.
    base=armroot.parent.parent
    writer=base/'heterogeneous-c30-20261105/run.py'
    writer_source=bind(writer).read_text('utf-8')
    save_at=writer_source.index("run.save(out / 'dual-backend-quiescence.json', {'passed': True, 'before_stop': True")
    stop_at=writer_source.index('super().stop_arm()',save_at)
    if save_at>=stop_at:raise ValueError('Source no longer writes successful receipt before stopping')
    result.update(node_completion_counts=node_sums,total_completed_including_initialization=sum(x['after'] for x in node_sums.values()),
        initialization_completed=sum(x['before'] for x in node_sums.values()),
        time_crosscheck={'window_started_unix_ns':window_start,'first_process_prepared_unix_ns':first_prepare,
            'after_snapshot_unix_ns':after['unix_ns'],'earliest_process_stop_unix_ns':first_stop,
            'quiescence_unix_interval_ns':[lower,upper],
            'interval_semantics':'Derived cross-clock consistency interval, assumes no wall-clock discontinuity; not an observed exact timestamp.',
            'frozen_writer_persists_dual_before_any_stop':True,'precise_quiescence_unix_ns':None},
        source_receipt='dual-backend-quiescence.json',native_exports_unchanged=True)
    return result


def selftest():
    state=lambda node:{'node_id':node,'completed':2,'failed':0,'rejected':0,'inflight':0,'waiting':0,'decoding_tokens':0}
    good={'passed':True,'before_stop':True,'polls':[{'elapsed_seconds':.01,'arm_elapsed_seconds':90.01,'nodes':{k:state(v) for k,v in EXPECTED.items()}}]}
    assert validate_receipt(good)['passed']
    bad=[]
    x=copy.deepcopy(good);del x['polls'][0]['nodes']['mock-slow'];bad.append(x)
    x=copy.deepcopy(good);x['polls'][0]['nodes']['mock-slow']['node_id']='mock-a';bad.append(x)
    for key in ('inflight','waiting','decoding_tokens'):
        x=copy.deepcopy(good);x['polls'][0]['nodes']['mock'][key]=1;bad.append(x)
    x=copy.deepcopy(good);x['polls'][0]['elapsed_seconds']=10;bad.append(x)
    x=copy.deepcopy(good);x['polls'][0]['arm_elapsed_seconds']=240;bad.append(x)
    x=copy.deepcopy(good);x['before_stop']=False;bad.append(x)
    x=copy.deepcopy(good);x['polls'][0]['nodes']['mock']['inflight']=None;bad.append(x)
    x=copy.deepcopy(good);x['polls']*=2;bad.append(x)
    for value in bad:
        try:validate_receipt(value)
        except ValueError:continue
        raise AssertionError('Invalid drain evidence accepted')
    return {'passed':True,'positive':1,'negative':len(bad),'cases':['complete','missing node','wrong identity','nonempty counters','deadline','before-stop','unknown counter','extra post-quiet poll']}


if __name__=='__main__':print(json.dumps(selftest()))
