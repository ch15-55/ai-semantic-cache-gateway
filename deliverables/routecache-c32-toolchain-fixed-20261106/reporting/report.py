"""Read-only recovery metrics for closed C32 DG22-full vs direct/raw Mock windows.

The optional artifacts are never created or repaired by this reporter.
"""
from __future__ import annotations
from pathlib import Path
from collections import Counter, defaultdict
from urllib.parse import urlsplit
import argparse, base64, csv, gzip, hashlib, importlib.util, io, json, math, statistics, sys, tempfile

HERE = Path(__file__).resolve().parent
BASE = HERE.parent.parent
sys.path.insert(0, str(BASE))
import independent_verify as native

ORDER = "DG"
EXPECTED = (32, 600, 4, 2)
EVIDENCE_LIMIT = 4 * 1024**2
GIB = 1024**3
FROZEN_P_SHA = "2721b8a0a4cd51402139a3f15e0ee435af7f9513516ce1689dece36abadebe9d"
FROZEN_MOCK_SHA = "9ae942ffad5c35d32fde7824b6c379d620fa81cbf55a8da7135c5845134ce1b7"
GATEWAY_FIELDS = ("msg", "request_id", "status", "cache_status", "tenant", "model", "cache_layer", "semantic_overlap_do_calls",
                  "handler_enter_unix_ns", "cache_first_write_unix_ns", "cache_stored",
                  "cache_leader_complete_unix_ns", "backend_generation_complete")

def hit_helper():
    path = HERE / "hit_provenance.py"
    spec = importlib.util.spec_from_file_location("_c32_existing_hit_verifier", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def artifact(path):
    base=Path(str(path).removesuffix(".gz"))
    found=[p for p in (base,Path(f"{base}.gz")) if p.is_file()]
    if len(found)!=1:raise ValueError(f"Expected exactly one plain/archive artifact: {path}; found {len(found)}")
    return found[0]

def opened(path):
    path = artifact(path)
    with path.open("rb") as check:
        compressed = check.read(2) == b"\x1f\x8b"
    return gzip.open(path, "rt", encoding="utf-8-sig") if compressed else path.open(encoding="utf-8-sig")

def load(path):
    with opened(path) as f: return json.load(f)

def lines(path, logs=False):
    with opened(path) as f:
        for line in f:
            if not line.strip(): continue
            if logs and not line.lstrip().startswith("{"): continue
            yield json.loads(line)

def stats(values):
    if not values: return {"n": 0, "mean": None, "p50": None, "p95": None, "p99": None}
    v = sorted(values); n = len(v)
    def quant(p):
        pos = (n-1)*p
        lo = int(pos)
        return v[lo] + (v[math.ceil(pos)]-v[lo])*(pos-lo)
    return {"n": n, "mean": math.fsum(v)/n, "p50": quant(.50), "p95": quant(.95), "p99": quant(.99), "min":v[0], "max":v[-1]}

def keyset(mapping, key, value):
    if not key or key in mapping: raise ValueError(f"Missing or duplicate {str(key)[:64]}")
    mapping[key] = value

def sha(path):
    with artifact(path).open("rb") as stream: return hashlib.file_digest(stream,"sha256").hexdigest()

def stage_records(batch):
    table, anonymous = {}, []
    logs = sorted({str(p).removesuffix(".gz") for p in (batch/"native").glob("mock*stderr.log*")})
    if not logs: raise FileNotFoundError("Mock stage logs")
    for path in logs:
        with opened(Path(path)) as f:
            for text in f:
                if '"mock_request_stages"' not in text: continue
                event = json.loads(text[text.index("{"):])
                if event.get("event") != "mock_request_stages": continue
                kept = {k:event.get(k) for k in ("status","backend_id","output_work_units","queue_wall_ms","prefill_wall_ms","first_content_elapsed_ms")}
                rid = event.get("request_id")
                if rid: keyset(table,rid,kept)
                else: anonymous.append(kept)
    return table, anonymous

def load_requests(art, data, issues):
    raw, traces, inputs, labels, errors = {}, {}, {}, {}, Counter()
    for row in lines(data/"requests.jsonl"):
        keyset(inputs,row["session_id"],row["payload"])
    for row in lines(data/"labels.jsonl"):
        keyset(labels,row["session_id"],row["cohort"])
    for record in lines(art/"profile_export_raw.jsonl"):
        meta = record.get("metadata") or {}
        uid, label = meta.get("x_request_id"), meta.get("conversation_id")
        if label not in inputs or inputs[label] != record.get("payload"):
            errors["input_mismatch"] += 1
        decoded=native.decode_sse(record)
        for issue in decoded["errors"]: errors[issue]+=1
        keyset(raw,uid,{"label":label,"worker_id":meta.get("worker_id"),"record_processor_id":meta.get("record_processor_id"),"start_perf_ns":record.get("start_perf_ns"),"credit_ns":meta.get("credit_issued_ns"),"request_error":record.get("error"),"decoded":decoded})
    for row in lines(art/"profile_export.jsonl"):
        meta=row.get("metadata") or {}; trace=row.get("trace_data") or {}
        headers={str(k).lower():str(v) for k,v in (trace.get("response_headers") or {}).items()}
        sent_headers={str(k).lower():str(v) for k,v in (trace.get("request_headers") or {}).items()}
        keyset(traces,meta.get("x_request_id"),{"label":meta.get("conversation_id"),"rid":headers.get("x-request-id"),
            "status":headers.get("x-cache-status"),"layer":headers.get("x-cache-layer"),"http":trace.get("response_status_code"),
            "port":trace.get("remote_port"),"native_ttft":native.native_value(row,"time_to_first_token"),
            "worker_id":meta.get("worker_id"),"host":sent_headers.get("host"),"raw_trace_error":bool(row.get("error"))})
    if raw.keys()!=traces.keys(): issues.append("raw vs trace UUID population mismatch")
    if len({r["label"] for r in raw.values()})!=len(raw):issues.append("repeated input ID")
    if errors:issues.append(f"raw decode/input errors {dict(errors)}")
    return raw,traces,inputs,labels

def hit_prover(root,batch,inputs,logs,raw,traces):
    helper=hit_helper()
    dirs=list(root.glob("*/nt/dependencies/qdrant-storage"))
    if len(dirs)!=1: raise ValueError("ambiguous or absent owned Qdrant payload storage")
    payloads=helper.recover_payloads(dirs[0])
    for p in payloads:
        p["body"]=json.loads(base64.b64decode(p["payload"]["value"],validate=True))
        p["content_sha256"]=helper.text_sha(helper.wording.content_value(p["payload"]))
    scopes=len({tuple(p["payload"].get(k) for k in helper.SCOPE_FIELDS) for p in payloads})
    sources=helper.prove_prime_availability(batch,payloads,logs,{})
    for uid,req in raw.items():
        t=traces.get(uid,{})
        if t.get("status")!="MISS":continue
        event=logs.get(t.get("rid")); dec=req["decoded"]
        if not event:continue
        q=inputs[req["label"]]
        sources.append({"source_kind":"measured_MISS","request_id":t["rid"],"request":q,"question":helper.question(q),
            "content_sha256":dec["content_sha256"],"source_log":event,"complete_successful_origin":not dec["errors"] and t["http"]==200 and event.get("backend_generation_complete") is True,
            "available_before_unix_ns":None,"availability_proved":False,"availability_basis":"final extent cannot prove pre-arrival availability"})
    by_sha=defaultdict(list);src_by_sha=defaultdict(list)
    for p in payloads:by_sha[p["content_sha256"]].append(p)
    for s in sources:src_by_sha[s["content_sha256"]].append(s)
    grammar=helper.wording.grammar_read()
    def prove(uid,req,t,stages):
        dec=req["decoded"]; rid=t["rid"]; digest=dec["content_sha256"]
        c={"Do_calls":int(rid in stages),"raw_stage_records":[stages[rid]] if rid in stages else []}
        if rid not in logs:return "UNKNOWN"
        return helper.check_hit({"response_request_id":rid,"cache_status":"HIT","label_id":req["label"],"layer":t["layer"]},
             inputs[req["label"]],logs[rid],dec,by_sha[digest],src_by_sha[digest],c,scopes,grammar)["verdict"]
    return prove

def diagnostic_layout(batch, raw, issues):
    ends={}; bad=0
    for path in sorted({str(p).removesuffix('.gz') for p in (batch/'artifacts/native-record-end-v1').glob('*.jsonl*')}):
        for row in lines(Path(path)):
            uid=row['client_uuid']; req=raw.get(uid)
            if uid in ends or not req or row.get('session_id')!=req['label'] or row.get('start_perf_ns')!=req['start_perf_ns'] or not row.get('complete_native_SSE_marker') or row.get('error_present') or row.get('cancelled'):
                bad+=1; continue
            ends[uid]=row['consumer_sse_loop_finished_perf_ns']
    events=[]
    for uid,end in ends.items():events.extend([(raw[uid]['start_perf_ns'],1),(end,-1)])
    active=peak=0
    for _,delta in sorted(events):active+=delta;peak=max(peak,active)
    identities=[load(Path(p)) for p in sorted({str(p).removesuffix('.gz') for p in (batch/'artifacts/native-service-identity-v1').glob('*.json*')})]
    roles=Counter(x.get('service_type') for x in identities)
    ids={(x.get('pid'),x.get('create_time')) for x in identities if x.get('service_type') in ('worker','record_processor')}
    if bad or active or len(ids)!=roles['worker']+roles['record_processor']:issues.append('invalid partial marker/service identity')
    complete=len(ends)==len(raw) and not bad and not active
    if not complete:issues.append(f'actual SSE-loop marker coverage incomplete: {len(ends)}/{len(raw)}; exact full-window peak UNKNOWN')
    return {'actual_peak':peak if complete else None,'worker_count':roles['worker'],'record_processor_count':roles['record_processor'],'marker_records':len(ends),'all_request_records':len(raw),'missing_marker_records':len(raw)-len(ends),'partial_marker_peak_lower_bound':peak,'full_marker_coverage':complete,'invalid_marker_rows':bad,'worker_raw_ids':len({x['worker_id'] for x in raw.values()}),'record_processor_raw_ids':len({x['record_processor_id'] for x in raw.values()})}

def sum_cpu_by_role(process_cpu):
    result=Counter()
    for (_,_,role),values in process_cpu.items():
        if values and all(isinstance(v,(int,float)) for v in values):result[role]+=max(values)-min(values)
    return result


def strict_layout(batch,raw,issues,workers=4,rp=2):
    """Full exact end-marker gate, independent of native exit code or HTTP 200."""
    directory=batch/'artifacts/native-record-end-v1'
    errors=[];ends={};rows_per_pid=Counter();bytes_per_pid=Counter()
    def fail(message):errors.append(message)
    candidates={str(p).removesuffix('.gz') for p in directory.glob('*.jsonl*')}
    for path in sorted(candidates):
        actual=artifact(Path(path)); name=Path(path).stem
        for row in lines(actual):
            uid=row.get('client_uuid'); req=raw.get(uid)
            if not req or uid in ends or row.get('request_client_uuid')!=uid or row.get('session_id')!=req.get('label') or row.get('start_perf_ns')!=req.get('start_perf_ns') or row.get('status')!=200 or row.get('error_present') or row.get('cancelled') or row.get('reasons') or row.get('complete_native_SSE_marker') is not True:
                fail('invalid, duplicate or foreign end UUID');continue
            start=row.get('start_perf_ns');last_content=row.get('last_content_perf_ns');last=row.get('last_message_perf_ns');end=row.get('consumer_sse_loop_finished_perf_ns')
            if not all(type(v) is int for v in (start,last_content,last,end)) or not start<=last_content<=last<=end:
                fail('end marker timestamps or boundary invalid');continue
            ends[uid]=end;rows_per_pid[name]+=1
        with opened(actual) as f:bytes_per_pid[name]=sum(len(x.encode('utf8')) for x in f)
    identities=[load(Path(p)) for p in sorted({str(p).removesuffix('.gz') for p in (batch/'artifacts/native-service-identity-v1').glob('*.json*')})]
    roles=Counter(x.get('service_type') for x in identities)
    identities_by_id={x.get('service_id'):x for x in identities}
    if len(identities_by_id)!=len(identities):fail('duplicate service identity')
    if roles['worker']!=workers or roles['record_processor']!=rp:fail('actual worker/result-processor population')
    worker_ids={r.get('worker_id') for r in raw.values()};rp_ids={r.get('record_processor_id') for r in raw.values()}
    if worker_ids!={x.get('service_id') for x in identities if x.get('service_type')=='worker'}:fail('raw worker identity coverage')
    if rp_ids!={x.get('service_id') for x in identities if x.get('service_type')=='record_processor'}:fail('raw result processor identity coverage')
    observer_identities=[x.get('observer_identity') for x in identities]
    if not identities or any(not value for value in observer_identities):fail('every actual native service must bind observer identity')
    elif any(value!=observer_identities[0] for value in observer_identities):fail('native child observer identities differ')
    else:
        binding=observer_identities[0];module=Path(binding.get('module_path',''))
        if not module.is_file() or sha(module)!=binding.get('module_sha256'):fail('loaded observer path/SHA drift')
        if not binding.get('configuration_sha256') or 'post native SSE-reader-loop marker' not in binding.get('timing_scope',''):fail('observer configuration/timing identity missing')
    statuses=[load(Path(p)) for p in sorted({str(p).removesuffix('.gz') for p in directory.glob('*.status.json*')})]
    if len(statuses)!=rp:fail('one final status per result processor required')
    registry=load(directory/'registry.json')
    status_ids={(v.get('pid'),v.get('create_time')) for v in statuses}
    registry_ids={(v.get('pid'),v.get('create_time')) for v in registry.get('writers',[])}
    if registry.get('valid') is not True or len(registry.get('writers',[]))!=rp or registry_ids!=status_ids:fail('registry writer identity coverage')
    covered_services=set()
    for value in statuses:
        name='native-end-'+str(value.get('pid'));caps=value.get('caps') or {}; service=value.get('service_id');covered_services.add(service)
        if value.get('closed') is not True or value.get('accepted') is not True or value.get('errors'):fail('observer failed or not closed/accepted')
        if value.get('records_seen')!=value.get('records_written') or value.get('records_written')!=rows_per_pid[name] or value.get('bytes_written')!=bytes_per_pid[name]:fail('observer status count/byte mismatch')
        if caps.get('records_per_PID',0)<48000 or caps.get('bytes_per_PID',0)<48000*caps.get('line_bytes',0) or caps.get('line_bytes',0)<1024 or caps.get('writers')!=2:fail('observer bounded capacity below full uneven 48000 population')
        witness=identities_by_id.get(service,{})
        if witness.get('service_type')!='record_processor' or (witness.get('pid'),witness.get('create_time'))!=(value.get('pid'),value.get('create_time')) or witness.get('observer_identity')!=value.get('observer_identity'):fail('status/native child observer identity mismatch')
    if covered_services!=rp_ids:fail('final status result-processor UUID coverage')
    if ends.keys()!=raw.keys():fail(f'exact full UUID coverage {len(ends)}/{len(raw)}')
    events=[]
    for uid,end in ends.items():events.extend([(raw[uid]['start_perf_ns'],1),(end,-1)])
    active=peak=0
    for _,delta in sorted(events):
        active+=delta;peak=max(peak,active)
        if active<0:fail('invalid end event ordering')
    if active:fail('unclosed exact intervals')
    issues.extend('observer: '+item for item in errors)
    return {'actual_peak':peak if not errors else None,'worker_count':roles['worker'],'record_processor_count':roles['record_processor'],'marker_records':len(ends),'all_request_records':len(raw),'missing_marker_records':len(raw)-len(ends),'full_marker_coverage':ends.keys()==raw.keys(),'all_statuses_closed_accepted':all(v.get('closed') is True and v.get('accepted') is True and not v.get('errors') for v in statuses),'observer_issues':errors,'observer_statuses':statuses,'all_native_service_observer_identities':identities}


def arm_summary(campaign,index,expected=EXPECTED,role=None,diagnostic=False):
    concurrency,seconds,workers,rp=expected
    role=role or ORDER[index-1]; root=campaign/f"a{index:02d}"; batch=root/f"batches/c{concurrency:03}-{'gateway' if role=='G' else 'direct'}"
    window,closed=native.require_closed(batch)
    art=batch/"artifacts";issues=[]
    def test(ok,msg):
        if not ok:issues.append(msg)
    agg=load(art/"profile_export_aiperf.json"); result=load(root/"result.json"); protocol=load(root/"protocol.json")
    launch=load(batch/"launch.json"); argv=launch["argv"]
    compact=(root/"native-basic-verification.json").is_file()
    if compact:
        witness=load(root/"native-basic-verification.json");counters=witness["native_notice"];n=counters["issued"]
        test(witness.get("passed") and witness.get("kind")==role and witness.get("successful_requests")==witness.get("raw_count")==witness.get("unique_inputs")==n,"compact native counters and closure")
        services=witness["service_identities"]
        lay={"actual_peak":witness["real_peak_concurrency"],"worker_count":services["worker"],"record_processor_count":services["record_processor"]}
        test(len(witness.get("prime_ids",[]))==4 and len(set(witness.get("prime_ids",[])))==4,"four distinct initialization IDs")
        test(result.get("issued")==n,"terminal runner all requests")
    elif diagnostic:
        from matrix_timed_verify_v2 import notices
        with opened(art/'logs/aiperf.log') as stream:counters=notices(stream.read(),protocol['request_safety_cap'],seconds)
        n=counters['issued'];witness={'prime_ids':[load(batch/'native/prime'/f'source-{j:02}.json')['response_request_id'] for j in range(1,5)]}
        lay={'actual_peak':None,'worker_count':None,'record_processor_count':None}
        issues.append('DIAGNOSTIC_ONLY: original window failure and missing end-marker contract remain non-passing')
        test(agg['request_count']['avg']==n,'native notice/aggregate complete count')
    else:
        integrity=load(batch/"matrix-integrity-verification.json");lay=load(batch/"layout-verification.json")
        costs=load(batch/"backend-cost-verification.json");marker=load(batch/"record-end-observation-verification.json");proc=load(batch/"native-processor-ownership-verification.json")
        counters=integrity["native_counters"];n=counters["issued"]
        test(integrity.get("passed") and n==integrity.get("issued_count")==result.get("issued") and lay.get("passed") and lay.get("concurrency")==concurrency,"legacy native duration/layout witness")
        test(marker.get("passed") and marker.get("unique_UUIDs")==n and proc.get("passed") and proc.get("covered_requests")==n,"processor ownership/markers")
        test(costs.get("passed") and costs.get("count_complete"),"origin cost verification")
    test(window.get("state")=="complete" and window.get("exit_code")==0 and result.get("state")=="complete","terminal arm/window success")
    test(n>0,"nonempty native issued denominator")
    recovery_path=root/'postprocess-recovery.json'; recovery=None
    if recovery_path.is_file():
        recovery=load(recovery_path); original=Path(recovery['original_result_copy'])
        test(recovery.get('passed') is True and recovery.get('state')=='complete' and recovery.get('kind')==role and recovery.get('index')==index and recovery.get('issued')==n and recovery.get('native_window_complete') is True and recovery.get('native_basic_passed') is True and recovery.get('ledger_unchanged') is True and recovery.get('new_load_seconds')==0 and recovery.get('services_started')==0,"offline recovery exact arm, count, closure and zero-load contract")
        test(sha(original)==recovery.get('original_result_sha256') and load(original).get('state')=='failed',"retained original failed receipt identity")
    test(counters.get("duration_seconds")==seconds and counters.get("request_safety_cap",0)>n,"complete time window/non-exhausted finite dataset")
    test(counters.get("errors")==counters.get("cancelled")==0 and counters.get("completed_including_errors")==n,"source counters errors/cancels/completions")
    if not diagnostic:test(lay.get("actual_peak")==concurrency and lay.get("worker_count")==workers and lay.get("record_processor_count")==rp,"actual worker/RP/concurrency")
    test(agg.get("is_complete") and not agg.get("was_cancelled") and not agg.get("error_summary"),"native aggregate integrity")
    data=Path(protocol.get("data_root") or campaign/"data")
    raw,traces,inputs,labels=load_requests(art,data,issues);test(len(raw)==len(traces)==n,"raw/trace full denominator")
    if not diagnostic:
        lay=strict_layout(batch,raw,issues,workers,rp)
    if diagnostic:
        lay=diagnostic_layout(batch,raw,issues)
        test(lay['worker_count']==workers and lay['record_processor_count']==rp and lay['worker_raw_ids']==workers and lay['record_processor_raw_ids']==rp,'actual native worker/RP identities')
    input_path=argv[argv.index("--input-file")+1]
    test(Path(input_path).resolve()==(data/"requests.jsonl").resolve(),"native actual input file differs from data contract")
    if expected==EXPECTED:
        test(protocol.get("scope") in ("native_C32_DG22P_FULL_vs_native_dual_direct_600s_pair1_v1", "native_C32_DG22P_FULL_vs_native_dual_direct_600s_fixed_toolchain_v1", "native_C32_DG22P_FULL_vs_native_dual_direct_600s_fixedtools_pair1_v1") and protocol.get("order")==list("DG") and protocol.get("arm_index")==index and protocol.get("arm_kind")==role,"C32 frozen pair1 protocol role/order/arm mismatch")
        test(argv[argv.index("--benchmark-duration")+1]=="600" and argv[argv.index("--concurrency")+1]=="32","native actual duration/concurrency")
        mock=protocol.get("runtime",{}).get("mock",{})
        test(mock.get("sha256")==FROZEN_MOCK_SHA and sha(Path(mock["path"]))==FROZEN_MOCK_SHA,"frozen Mock executable")
        if role=="G":
            candidate=protocol.get("runtime",{}).get("gateway",{})
            identity=candidate.get("sha256","")
            test(identity==FROZEN_P_SHA and sha(Path(candidate["path"]))==identity,"frozen parser P executable")
    test({z["label"] for z in raw.values()}==set(list(inputs)[:n]),"all credits covered the finite sequential input prefix")
    stage,anonymous=stage_records(batch);stages_consumed=set()
    test(all(x.get("status")=="completed" for x in list(stage.values())+anonymous),"unsuccessful backend stage")
    logs={}
    proof_issues=[]
    if role=="G":
        for rec in lines(batch/"native/gateway.stdout.log",logs=True):
            if rec.get("msg")=="request":
                g=rec.get("decode_guard_decision") or {}
                mini={k:rec.get(k) for k in GATEWAY_FIELDS}
                mini.update({"guard_phase":g.get("phase"),"guard_reason":g.get("reason"),"guard_changed":g.get("Original")!=g.get("Chosen") and g.get("redirected") is True,"guard_submitted":rec.get("decode_guard_observation_submitted") is True})
                keyset(logs,rec["request_id"],mini)
        if compact or diagnostic:
            cn=load(batch/"native/gateway-config-redacted.json"); binding=load(batch/"native/gateway-config-binding.json")
            test(binding.get("sha256") and binding.get("source_template_sha256"),"gateway config SHA identity witness")
        else:
            cfg=load(batch/"configuration-verification.json");cn=cfg.get("normalized_config") or {}
            test(cfg.get("passed"),"gateway config verification")
        l3=cn.get("cache",{}).get("l3") or {}; score=l3.get("score") or {}
        test((cn.get("cache") or {}).get("enabled") is True and l3.get("enabled") is True and l3.get("mode")=="enforce" and score.get("threshold")==.55 and score.get("margin")==.05 and (cn.get("routing",{}).get("decode_guard") or {}).get("enabled") is True,"complete gateway/DG22 guard config, fixed semantic thresholds")
        try:prove=hit_prover(root,batch,inputs,logs,raw,traces)
        except (OSError,ValueError,KeyError,TypeError) as ex:prove=None;issues.append("HIT source verifier unavailable: "+str(ex)[:200])
    else:
        test(not any((batch/"native").glob("gateway.std*")),"gateway process/log present in direct arm")
    group=defaultdict(lambda:{"t":[],"d":[],"u":0});nodes=defaultdict(lambda:{"count":0,"q":[],"p":[],"u":0});ports=Counter();verdicts=Counter()
    minute_groups=defaultdict(lambda:{"t":[],"d":[],"hits":0,"guard":Counter(),"reasons":Counter(),"redirects":0,"submitted":0})
    credit_values=[v['credit_ns'] for v in raw.values() if type(v.get('credit_ns')) is int]
    anchor=min(credit_values,default=None)
    test(len(credit_values)==n,"issuance timestamp minute cohort coverage")
    actual_do=Counter();all_tp=[];all_tt=[];total_units=0; request_errors=Counter()
    for uid, req in raw.items():
        t=traces.get(uid)
        if not t:continue
        z=req["decoded"]; rid=t.get("rid") if role=="G" else uid
        if t["label"]!=req["label"] or t["raw_trace_error"] or t["http"]!=200 or t["native_ttft"] is None or not math.isfinite(t["native_ttft"]):request_errors['trace_or_identity']+=1
        status=t["status"] if role=="G" else "DIRECT"
        if role=="G" and (rid not in logs or logs[rid]["cache_status"]!=status):request_errors["gateway_log_or_cache_status"]+=1
        has_origin=rid in stage
        if role=="G" and rid in logs:
            observed_do=logs[rid].get("semantic_overlap_do_calls")
            if type(observed_do) is not int or observed_do!=int(has_origin):
                request_errors["gateway_Do_vs_physical_origin"]+=1
        if has_origin:stages_consumed.add(rid)
        if status in ("DIRECT","MISS"):
            if not has_origin or stage[rid].get("output_work_units")!=z["completion_units"]:request_errors["real_origin_or_units"]+=1
        elif status=="HIT":
            if has_origin:request_errors["HIT_backended"]+=1
            try:v=prove(uid,req,t,stage) if prove else "UNKNOWN"
            except (ValueError,KeyError,TypeError) as ex:
                v="UNKNOWN"
                if len(proof_issues)<6:proof_issues.append(str(ex)[:150])
            verdicts[v]+=1
        elif status=="MERGED":
            if has_origin:request_errors["merge_backended"]+=1
        else:request_errors["cache_state_unrecognized"]+=1
        actual_do[status]+=int(has_origin);ports[str(t["port"])]+=1
        if has_origin:
            st=stage[rid]; node=nodes[st["backend_id"]];node["count"]+=1;node["u"]+=st["output_work_units"];node["q"].append(st["queue_wall_ms"]);node["p"].append(st["prefill_wall_ms"])
        if z["tpot_ms"] is None or t["native_ttft"] is None or z["completion_units"] is None:
            request_errors['undefined_metric']+=1;continue
        all_tp.append(z["tpot_ms"]);all_tt.append(t["native_ttft"]);total_units+=z["completion_units"]
        if anchor is not None and type(req['credit_ns']) is int:
            block=(req['credit_ns']-anchor)//60_000_000_000
            minute_groups[block]['t'].append(t['native_ttft'])
            minute_groups[block]['d'].append(z['tpot_ms'])
            minute_groups[block]['hits']+=int(status=='HIT')
            if role=='G' and status=='MISS' and rid in logs:
                event=logs[rid]
                minute_groups[block]['guard'][event.get('guard_phase') or 'unknown']+=1
                minute_groups[block]['reasons'][event.get('guard_reason') or 'unknown']+=1
                minute_groups[block]['redirects']+=int(event['guard_changed'])
                minute_groups[block]['submitted']+=int(event['guard_submitted'])
        co=labels.get(req["label"],"UNKNOWN")
        for k in (status,co,f"{co}/{status}"):
            grp=group[k];grp["t"].append(t["native_ttft"]);grp["d"].append(z["tpot_ms"]);grp["u"]+=z["completion_units"]
    if request_errors:issues.append(f"request join failures {dict(request_errors)}")
    if compact or diagnostic:
        test(set(stage)-stages_consumed==set(witness['prime_ids']) and not anonymous,"actual owned prime backend identity coverage")
        if compact:test(sum(witness.get('mock_nodes_including_primes',{}).values())==len(stage),"complete actual server stage population")
        ready=load(batch/'native/ready.json')
        expected_peer_roles=('mock','mock-slow') if role=='D' else ('gateway',)
        observed_peers=set(ports)-{'None'}
        expected_ports={str(ready['ports'][r]) for r in expected_peer_roles}
        test(observed_peers==expected_ports,"native ready vs actually observed peer ports (null remains unknown)")
        for tr in traces.values():
            endpoint=urlsplit('http://'+(tr['host'] or ''))
            test(endpoint.hostname in ('127.0.0.1','localhost') and str(endpoint.port) in expected_ports and (tr['port'] is None or endpoint.port==tr['port']),"actual outgoing Host does not agree with owned listener and any observed peer")
    test(not verdicts["UNKNOWN"] and not verdicts["INCORRECT_OR_PROTOCOL_FAILURE"],"HIT provenance has unknown/incorrect")
    test(len(all_tp)==n,"all-request arithmetic TPOT denominator")
    test(len(anonymous)+len(set(stage)-stages_consumed)==4,"four initialization responses separately accounted")
    test(len(nodes)==2,"both Mock nodes actually used")
    if role=="D":
        urls=[]
        for m,x in enumerate(argv):
            if x=="--url":
                for y in argv[m+1:]:
                    if y.startswith('-'):break
                    urls.append(y)
        expect={str(urlsplit(u).port) for u in urls}
        test('--url-strategy' in argv and argv[argv.index('--url-strategy')+1] in ('round_robin','round-robin') and len(expect)==2 and expect==set(ports)-{'None'},"direct two raw Mock URLs/actual observed trace peers")
        test(all(t['status'] in (None,'','DISABLED') for t in traces.values()),"direct arm contains cache status")
    test(agg["time_to_first_token"].get("unit")=="ms" and agg["time_to_first_token"].get("count")==n,"TTFT native ms/count")
    tt=stats(all_tt);test(tt["p99"] is not None and math.isclose(tt["p99"],agg["time_to_first_token"]["p99"],abs_tol=1e-6),"native aggregate TTFT vs all raw requests")
    native_tp=agg.get('inter_token_latency',{})
    test(native_tp.get('unit')=='ms' and native_tp.get('count')==n and isinstance(native_tp.get('avg'),(int,float)) and math.isclose(native_tp['avg'],statistics.mean(all_tp),rel_tol=1e-10,abs_tol=1e-9),"native TPOT vs full-denominator content/work-unit recompute")
    bench=agg["benchmark_duration"]["avg"];rps=native.metric(agg,"request_throughput");test(bench>0 and rps>0,"raw native throughput denominator")
    # C and D do not have comparable gateway CPU/RSS; maintain per-arm host and own-role context.
    resources=defaultdict(list);host_min=None;owned_rss=0;host_cpu=[];inventory_errors=[];process_cpu=defaultdict(list)
    for s in lines(batch/"resources.jsonl"):
        mem=s.get('available_memory_bytes')
        if isinstance(mem,(int,float)):host_min=mem if host_min is None else min(host_min,mem)
        if isinstance(s.get('host_cpu_percent'),(int,float)):host_cpu.append(s['host_cpu_percent'])
        inventory_errors.extend(s.get('inventory_errors',[]))
        ps=s.get('processes',[]); owned_rss=max(owned_rss,sum(p.get('rss',0) for p in ps))
        for p in ps:process_cpu[(p['pid'],p.get('create_time'),p.get('role'))].append(p.get('cpu_seconds'))
        for p in ps:
            if p.get('role')=='gateway':resources[(p['pid'],p.get('create_time'))].append((p.get('cpu_seconds'),p.get('rss')))
    cpu=sum(v[-1][0]-v[0][0] for v in resources.values() if v and all(isinstance(a,(int,float)) for a,b in v)) if resources else None
    rss=max((max(b for a,b in v) for v in resources.values() if v),default=None)
    if role=="D":test(not resources,"gateway present in direct owned process trace")
    test(not inventory_errors,"runtime inventory errors")
    stable=load(root/"stable-headroom.json");start=load(batch/"native-start-headroom.json")
    pre=protocol.get("prearm_stable_memory_bytes",int(13.5*GIB));native_min=protocol.get("native_start_memory_bytes",12*GIB);active_min=protocol.get("runtime_memory_bytes",int(7.5*GIB))
    test(stable.get("passed") and stable.get("elapsed_seconds",stable.get("seconds",0))>=30 and stable.get("samples") and all(s.get("available",0)>=pre for s in stable["samples"]) and start.get("available",0)>=native_min and host_min is not None and host_min>=active_min,"measured prestart/native/live operating memory gates")
    if compact or diagnostic:test(load(root/'admission.json').get('passed') is True or load(root/'admission.json').get('admitted') is True,"root resource admission receipt")
    for rec in (('dual-backend-quiescence.json',) if compact or diagnostic else ('final-resource-check.json','final-role-resource-check.json','dual-backend-quiescence.json')):
        try:z=load(batch/rec);test(z.get("passed") is True and (rec!="dual-backend-quiescence.json" or z.get("before_stop") is True),rec)
        except FileNotFoundError:issues.append("missing required "+rec)
    grouped={k:{"count":len(v["t"]),"native_TTFT_ms":stats(v["t"]),"delivery_TPOT_ms_per_Mock_unit":stats(v["d"]),"output_work_units":v["u"]} for k,v in sorted(group.items())}
    pernode={k:{"origin_requests":v["count"],"work_units":v["u"],"backend_queue_ms":stats(v["q"]),"backend_prefill_ms":stats(v["p"])} for k,v in sorted(nodes.items())}
    if proof_issues:issues.append("HIT proof errors: "+repr(proof_issues))
    evidence={"native_aggregate":str(artifact(art/"profile_export_aiperf.json")),"native_raw":str(artifact(art/"profile_export_raw.jsonl")),"raw_trace":str(artifact(art/"profile_export.jsonl")),"layout":str(root/"native-basic-verification.json" if compact else batch/"layout-verification.json"),"backend_cost":str(root/"native-basic-verification.json" if compact or diagnostic else artifact(batch/"backend-cost-verification.json")),"window":str(batch/"window.json"),"launch":str(batch/"launch.json"),"source_SSE_scope":"Mock work units; all issued, successful single-event cached delivery may be 0"}
    if recovery:
        evidence['postprocess_recovery']={'receipt':str(recovery_path),'original_failed_result':recovery['original_result_copy'],'original_failed_result_sha256':recovery['original_result_sha256'],'new_load_seconds':0,'original_failure_retained':True}
    if diagnostic:
        evidence['diagnostic_native_layout']=lay
        evidence['original_failed_window']=str(batch/'window.json')
        evidence['legacy_quiescence_failure_retained']=str(batch/'backend-quiescence.json')
        evidence['independent_actual_dual_quiescence']=str(batch/'dual-backend-quiescence.json')
        evidence['layout']=str(art/'native-record-end-v1')
        evidence['backend_cost']='Independent complete raw/trace/gateway/Mock stage linkage in this diagnostic; original failure retained'
    http_status=Counter(str(row["http"]) for row in traces.values())
    minute=[{"minute_from_first_credit":k+1,"requests":len(v["t"]),"HIT":v["hits"],"HIT_rate":v["hits"]/len(v["t"]),"successful_issuance_cohort_RPS":len(v["t"])/60,"RPS_definition":"successful requests issued in this 60-second credit cohort / 60s; full-arm RPS remains native", "native_TTFT_ms":stats(v["t"]),"avg_TPOT_ms_per_Mock_unit":statistics.mean(v["d"]),"G_MISS_guard_phase":dict(v["guard"]),"G_MISS_guard_reason":dict(v["reasons"]),"actual_guard_redirects":v["redirects"] if role=='G' else None,"observations_submitted_not_accepted":v["submitted"] if role=='G' else None} for k,v in sorted(minute_groups.items())]
    return {"arm":index,"role":role,"passed":not issues,"issues":issues,"issued":n,"success":counters.get("completed_including_errors",0)-counters.get("errors",0)-counters.get("cancelled",0),"errors":counters.get("errors"),"timeouts":sum(1 for req in raw.values() if req.get("request_error") and native.error_kind(req["request_error"])=="timeout"),"cancelled":counters.get("cancelled"),"observer_failures":len(lay.get("observer_issues",[])),"observer_verification":lay,"http_status":dict(http_status),"actual_peak":lay.get("actual_peak"),"workers":lay.get("worker_count"),"record_processors":lay.get("record_processor_count"),"issue_seconds":counters.get("duration_seconds"),"native_TTFT_ms":agg["time_to_first_token"],"native_RPS":rps,"all_request_TPOT_ms_per_Mock_unit":stats(all_tp),"delivered_work_units":total_units,"delivered_units_per_benchmark_second":total_units/bench,"executed_origin_units":sum(v["u"] for v in nodes.values()),"executed_units_per_benchmark_second":sum(v["u"] for v in nodes.values())/bench,"origins_excluding_primes":sum(actual_do.values()),"Do_by_role":dict(actual_do) if role=="G" else None,"actual_HIT_verdicts":dict(verdicts) if role=="G" else None,"raw_trace_port_populations":dict(ports),"groups":grouped,"per_origin_node":pernode,"minute_issuance_cohorts":minute,"sampled_gateway_CPU_seconds_per_success":cpu/n if cpu is not None else None,"sampled_gateway_peak_RSS_bytes":rss,"host_min_available_memory_bytes":host_min,"sampled_owned_peak_summed_RSS_bytes":owned_rss,"host_CPU_percent":stats(host_cpu),"owned_CPU_seconds_by_role":dict(sum_cpu_by_role(process_cpu)),"runtime_inventory_errors":inventory_errors,"native_effective_concurrency":agg.get("effective_concurrency"),"native_output_token_throughput":agg.get("output_token_throughput"),"benchmark_seconds_including_drain":bench,"all_request_HIT_rate":grouped.get("HIT",{}).get("count",0)/n,"REPEAT_internal_HIT_rate":grouped.get("REPEAT/HIT",{}).get("count",0)/grouped.get("REPEAT",{}).get("count",1),"evidence":evidence}

def compare(arms):
    t=lambda a:a["native_TTFT_ms"]["p99"];p=lambda a:a["all_request_TPOT_ms_per_Mock_unit"]["mean"]
    noise=None;pairs=[]
    if 1 in arms and 4 in arms:
        x,y=t(arms[1]),t(arms[4]);noise=abs(x-y)/((x+y)/2)
    for d,g in ((1,2),(4,3)):
        if d not in arms or g not in arms:continue
        a,b=arms[d],arms[g];gain_t=1-t(b)/t(a);gain_p=1-p(b)/p(a);gain_r=b["native_RPS"]/a["native_RPS"]-1
        gates={"full_evidence":a["passed"] and b["passed"],"P99_at_least_40pct":gain_t>=.40,"TPOT_at_least_30pct":gain_p>=.30,"control_P99_drift_at_most_5pct":None if noise is None else noise<=.05,"RPS_drop_at_most_3pct":gain_r>=-.03,"work_throughput_drop_at_most_3pct":b["delivered_units_per_benchmark_second"]/a["delivered_units_per_benchmark_second"]>=.97,"P50_regression_at_most_5pct":b["native_TTFT_ms"]["p50"]<=a["native_TTFT_ms"]["p50"]*1.05,"P95_regression_at_most_3pct":b["native_TTFT_ms"]["p95"]<=a["native_TTFT_ms"]["p95"]*1.03}
        pairs.append({"direct_arm":d,"gateway_arm":g,"TTFT_P99_reduction":gain_t,"TPOT_reduction":gain_p,"RPS_gain":gain_r,"gates":gates,"overall":gates["full_evidence"],"numerical_target_met":gain_t>=.40 and gain_p>=.30,"cross_round_stability":"unverified: only one D/G pair"})
    return {"baseline_D1_D4_P99_drift":noise,"pairs":pairs}

def put(path,text):
    if len(text.encode('utf8'))>EVIDENCE_LIMIT:raise ValueError("report output limit")
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile('w',encoding='utf8',dir=path.parent,prefix=path.name+'.',delete=False) as f:
        f.write(text);tmp=Path(f.name)
    tmp.replace(path)

def emit(out,arms):
    data={"experiment":"native C32, 600s issuance per arm, one D→G pair only. Direct hits raw fast/slow Mock; G uses frozen DG22 parser P full cache.","arms":list(arms.values()),"comparison":compare(arms),"scope":"C32 fixed Mock, native TTFT and RPS; all-request TPOT uses first-to-last visible body divided by Mock work units minus one. A single pair cannot establish order stability."}
    put(out/'SUMMARY.json',json.dumps(data,ensure_ascii=False,indent=2)+'\n')
    rows=['# C32 原生 AIPerf 600 秒对照','','D 为双 Mock 原生直连；G 为 DG22＋解析补丁 P，打开完整缓存。','','|臂|路径|成功/发出|实测并发|TTFT均值/P50/P95/P99 ms|平均TPOT ms/Mock工作单位|成功RPS|HIT / 回源|','|---|---|---:|---:|---|---:|---:|---|']
    if any(not a['passed'] for a in arms.values()):
        rows[3:3]=['','**完整性未通过，逐臂缺项见下文；未补造任何缺失记录。原始失败证据保留。**','']
    for a in arms.values():
        t=a['native_TTFT_ms'];hit=a.get('groups',{}).get('HIT',{}).get('count',0)
        rows.append(f"|{a['arm']}|{a['role']}|{a['success']}/{a['issued']}|{a['actual_peak'] if a['actual_peak'] is not None else 'UNKNOWN'}|"+' / '.join(f"{t[k]:.3f}" for k in ['avg','p50','p95','p99'])+f"|{a['all_request_TPOT_ms_per_Mock_unit']['mean']:.5f}|{a['native_RPS']:.4f}|{hit} / {a['origins_excluding_primes']}|")
    rows+=['','|同轮配对|P99下降|平均TPOT下降|RPS增长|全部门|','|---|---:|---:|---:|---|']
    for p in data['comparison']['pairs']:
        verdict=('完整性 PASS' if p['gates']['full_evidence'] else '完整性 FAIL')+'；数值目标'+('达到' if p['numerical_target_met'] else '未达到')+'；跨轮稳定未验证'
        rows.append(f"|D{p['direct_arm']}→G{p['gateway_arm']}|{p['TTFT_P99_reduction']:.2%}|{p['TPOT_reduction']:.2%}|{p['RPS_gain']:.2%}|{verdict}|")
    rows+=['','|臂|分组|请求数|TTFT均值/P50/P95/P99 ms|TPOT均值/P50/P95/P99 ms/Mock单位|输出工作单位|','|---|---|---:|---|---|---:|']
    for a in arms.values():
        for name,g in a['groups'].items():
            t=g['native_TTFT_ms'];p=g['delivery_TPOT_ms_per_Mock_unit']
            rows.append(f"|{a['role']}|{name}|{g['count']}|"+' / '.join(f"{t[k]:.4f}" for k in ('mean','p50','p95','p99'))+'|'+ ' / '.join(f"{p[k]:.4f}" for k in ('mean','p50','p95','p99'))+f"|{g['output_work_units']}|")
        p=a['all_request_TPOT_ms_per_Mock_unit']
        rows.append(f"|{a['role']}|ALL|{a['issued']}|见原生表|"+' / '.join(f"{p[k]:.4f}" for k in ('mean','p50','p95','p99'))+f"|{a['delivered_work_units']}|")
    rows+=['','两台 Mock 的实际回源分布（预热请求单列，不进入下表）。',
           '','|臂|节点|回源请求|执行工作单位|后端排队均值/P99 ms|','|---|---|---:|---:|---|']
    for a in arms.values():
        for node,n in a['per_origin_node'].items():
            rows.append(f"|{a['arm']}|{node}|{n['origin_requests']}|{n['work_units']}|{n['backend_queue_ms']['mean']:.3f} / {n['backend_queue_ms']['p99']:.3f}|")
    rows+=['','按实际发出时间每 60 秒分段，只用作稳定性诊断；分组样本全部计入原生全窗口。各请求平均 TPOT 用首、末非空正文时间差除以 Mock 工作单位数减一。',
           '','|臂|分钟|发出请求|HIT率|TTFT P99 ms|均值TPOT ms/Mock单位|成功发出队列RPS|guard改派|回退原因|','|---|---:|---:|---:|---:|---:|---:|---:|---|']
    for a in arms.values():
        for m in a['minute_issuance_cohorts']:
            rows.append(f"|{a['arm']}|{m['minute_from_first_credit']}|{m['requests']}|{m['HIT_rate']:.2%}|{m['native_TTFT_ms']['p99']:.3f}|{m['avg_TPOT_ms_per_Mock_unit']:.4f}|{m['successful_issuance_cohort_RPS']:.4f}|{m['actual_guard_redirects']}|{json.dumps(m['G_MISS_guard_reason'],ensure_ascii=False)}|")
    rows+=['','分钟 RPS 为该 60 秒发出队列中最终成功数/60 秒，整体 RPS 始终使用原生 benchmark_duration 分母。HIT 单帧正文按既定口径 TPOT=0；全请求均值含全部 HIT、MISS。原生 effective_concurrency 原值保留，与 SSE 循环边界并发不同。','','|臂|错误/超时/取消|全请求HIT率|REPEAT内部HIT率|输出工作单位/s|主机CPU峰值%|自有进程RSS峰值MiB|最低可用GiB|','|---|---|---:|---:|---:|---:|---:|---:|']
    for a in arms.values():
        rows.append(f"|{a['role']}|{a['errors']}/{a['timeouts']}/{a['cancelled']}|{a['all_request_HIT_rate']:.2%}|{a['REPEAT_internal_HIT_rate']:.2%}|{a['delivered_units_per_benchmark_second']:.4f}|{a['host_CPU_percent'].get('max',a['host_CPU_percent'].get('p99'))}|{a['sampled_owned_peak_summed_RSS_bytes']/1024**2:.3f}|{a['host_min_available_memory_bytes']/1024**3:.3f}|")
    rows+=['','详细校验状态、分组及原生证据路径见 SUMMARY.json；缺项保留失败或未知。']
    for a in arms.values():
        if a['issues']:rows.append(f"- 臂{a['arm']}：{'；'.join(a['issues'])}")
    put(out/'REPORT.md','\n'.join(rows)+'\n')

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--campaign',type=Path,required=True);parser.add_argument('--run-root',type=Path,default=BASE)
    which=parser.add_mutually_exclusive_group(required=True);which.add_argument('--arm',type=int,choices=range(1,5));which.add_argument('--all',action='store_true')
    parser.add_argument('--out',type=Path,default=HERE/'results');parser.add_argument('--diagnostic',action='store_true',help='Analyze terminal closed failed arm without promoting original missing evidence to PASS');args=parser.parse_args();arms={}
    first=load(args.campaign/'a01/protocol.json')
    expected_order=first.get('order',list(ORDER))
    if args.run_root.resolve()!=BASE.resolve():raise ValueError('run root does not match bound dependency root')
    if expected_order not in (list('DG'),list(ORDER)):raise ValueError("Unsupported native D/G order")
    for n in (range(1,len(expected_order)+1) if args.all else [args.arm]):
        a=arm_summary(args.campaign.resolve(),n,diagnostic=args.diagnostic);put(args.out/f'arm-{n:02}.json',json.dumps(a,ensure_ascii=False,indent=2)+'\n')
    for n in range(1,len(expected_order)+1):
        p=args.out/f'arm-{n:02}.json'
        if p.is_file():arms[n]=load(p)
    emit(args.out,arms)
    print(json.dumps({k:{"passed":v["passed"],"issued":v["issued"],"native_P99":v["native_TTFT_ms"]["p99"],"avg_TPOT":v["all_request_TPOT_ms_per_Mock_unit"]["mean"],"RPS":v["native_RPS"],"issues":v["issues"]} for k,v in arms.items()},ensure_ascii=False))
    return 0 if all(v['passed'] for v in arms.values()) else 2

if __name__=='__main__':sys.exit(main())

