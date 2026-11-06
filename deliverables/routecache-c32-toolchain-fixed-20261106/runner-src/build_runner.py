"""Create the owned C32 tool-only runner; exact old sources remain immutable."""
from pathlib import Path
import ast

HERE=Path(__file__).resolve().parent
BASE=HERE.parent.parent
OLD=BASE/'c32-long-20261106/runner-src'
source=(OLD/'run.py').read_text('utf-8')
def replace(a,b):
    global source
    if source.count(a)!=1:raise RuntimeError('Exact inherited anchor drift: '+a)
    source=source.replace(a,b)
replace("CAMPAIGN = BASE/'l32ab'", "CAMPAIGN = BASE/'l32fx'")
replace("DATA = SUITE/'data-plan/data'", "DATA = BASE/'c32-long-20261106/data-plan/data'")
source=source.replace('native_C32_DG22P_FULL_vs_native_dual_direct_600s_pair1_v1','native_C32_DG22P_FULL_vs_native_dual_direct_600s_fixedtools_pair1_v1')
replace('32,4,2,48000,600,120,840,850','32,4,2,48000,600,120,1290,1300')
replace('import traceback','import traceback\nimport inspect\nfrom io_magic import magic_open, magic_read\nimport lifecycle\nsys.path.insert(0,str(Path(__file__).resolve().parent.parent/"observer"))\nimport fixed_service_identity as observer_identity')
replace("def read(p):return json.loads(Path(p).read_text(encoding='utf-8-sig'))", 'def read(p):return json.loads(magic_read(p))')
replace("    native=g.native", "    native=g.native\n    for cls in g.Stack.__mro__:\n        snap=cls.__dict__.get('snapshot')\n        if hasattr(snap,'__code__') and 'quiescence' in snap.__code__.co_names:\n            snap.__globals__['quiescence']=lifecycle.quiescence")
start=source.index("            out=self._arm['directory'].parent;begin=time.monotonic();polls=[];error=None")
end=source.index("            try:native.NativeStack.stop_arm(self)", start)
source=source[:start]+"            out=self._arm['directory'].parent;error=None\n            try:lifecycle.quiescence(self,out,stage='stop')\n            except BaseException as exc:error=exc\n"+source[end:]
replace("        def snapshot(self,out,direction):\n            dest=", "        def snapshot(self,out,direction):\n            if direction=='after':lifecycle.quiescence(self,Path(out))\n            dest=")
replace("    if kind=='D':return Direct(stackroot,capacity=1024,base_name='native-stack')\n    return Gateway(stackroot,capacity=1024,base_name='nt',owner_root=root)", "    stack=Direct(stackroot,capacity=1024,base_name='native-stack') if kind=='D' else Gateway(stackroot,capacity=1024,base_name='nt',owner_root=root)\n    lifecycle.attach(stack)\n    return stack")
replace("('elapsed > 240','elapsed > 840')", "('elapsed > 240','lifecycle.native_remaining(stack) <= 0')")
replace("    runner.command=command;runner._LONG_RESOLVED=resolved", "    runner.command=command;runner._LONG_RESOLVED=resolved\n    runner.lifecycle=lifecycle\n    previous_environment=runner.environment\n    def fixed_environment(out):\n        env=previous_environment(out)\n        old=BASE/'native-record-end-observer-v2';new=SUITE/'observer'\n        env['PYTHONPATH']=os.pathsep.join(str(new) if Path(p).resolve()==old.resolve() else p for p in env.get('PYTHONPATH','').split(os.pathsep))\n        return observer_identity.bindenv(out,env)\n    runner.environment=fixed_environment")
replace("    exec(compile(src,str(HERE/'run.py')+'::long_native_supervisor','exec'),runner.__dict__)", "    src=src.replace('stack._overlap_load_start=time.monotonic()', 'lifecycle.mark_native(stack)')\n    src=src.replace(\"json.loads(path.read_text(encoding='utf-8'))\", 'json.loads(magic_read(path))')\n    runner.magic_read=magic_read\n    exec(compile(src,str(HERE/'run.py')+'::long_native_supervisor','exec'),runner.__dict__)\n    save(root/'effective-supervisor.json',{'sha256':hashlib.sha256(src.encode()).hexdigest(),'source':src})")
replace("    paths={str(HERE/'run.py')", "    paths={str(HERE/'run.py')") if False else None
replace("    artifact_forecast()\n    paths[str(HERE/'resource-admission.json')]", "    paths.update({str(p):sha(p) for p in [*sorted(HERE.glob('*.py')),*sorted((SUITE/'observer').rglob('*.py')),*sorted((SUITE/'observer').rglob('*.yaml')),*sorted((SUITE/'observer').rglob('entry_points.txt')),*sorted((SUITE/'observer').rglob('METADATA')),SUITE/'observer/manifest.json',SUITE/'observer/offline-validation.json',*sorted((SUITE/'reporting').glob('*.py'))]})\n    paths[str(OLD/'run.py')]=sha(OLD/'run.py')\n    paths[str(BASE/'c32-long-20261106/runner-src/plan.json')]=sha(BASE/'c32-long-20261106/runner-src/plan.json')\n    artifact_forecast()\n    paths[str(HERE/'resource-admission.json')]")
replace("    return gzip.open(path,'rt',encoding='utf-8') if path.suffix=='.gz' else path.open(encoding='utf-8')", "    return magic_open(path)")
replace("(a/'logs/aiperf.log').read_text(encoding='utf8')", "magic_read(findout(a/'logs','aiperf.log'))")
replace("(a/'native-record-end-v1').glob('*.jsonl')", "(a/'native-record-end-v1').glob('*.jsonl*')")
replace("    ends={}\n", "    layout=observer_identity.verify(b,workers,workers=WORKERS,record_processors=RP)\n    save(root/'observer-layout-verification.json',layout)\n    if not layout['passed']:raise ValueError('Observer/child identity gate: '+str(layout['issues']))\n    ends={}\n")
replace("    if set(ends)!=set(starts):raise ValueError('Record marker population mismatch')", "    if set(ends)!=set(starts):raise ValueError('Record marker population mismatch')\n    sidecars=observer_identity.verify_sidecars(b,starts,rawmap)\n    save(root/'observer-sidecar-verification.json',sidecars)\n    if not sidecars['passed']:raise ValueError('Observer sidecar gate: '+str(sidecars['issues']))")
replace("        m.run.archive_own_closed(root,stack.base)", "        archive_closed(m,root,stack.base)") if False else None
replace("            m.run.archive_own_closed(root,stack.base)", "            from archive_closed import archive\n            archive(m,root,stack.base)")
replace("rule='600s native +120s grace within 840s outer+10s accounting; failed activations retained'", "rule='180s startup +780s native(600 issue+120grace+60export) +330s native/dual-drain/six-service exceptional cleanup =1290s lifecycle +10s accounting; failed activations retained'")
replace("            close_stack(m,stack,kind);closed=True", "            close_stack(m,stack,kind);closed=True\n            save(root/'lifecycle-receipt.json',lifecycle.finish(stack))")
(HERE/'run.py').write_text(source,'utf-8')
(HERE/'reference-parent-supervisor.txt').write_bytes((OLD/'reference-parent-supervisor.txt').read_bytes())
# Adapt original no-load topology/CLI fixture, without reusing unrelated old C30 result files.
test=(OLD/'test-offline.py').read_text('utf-8')
start=test.index('    historic_ns=')
end=test.index("    run.save(run.HERE/'offline-validation.json'",start)
test=test[:start]+test[end:]
test=test.replace(",'historical_native_whole_population_recheck':{'requests':2377,'HIT':828,'MISS':1549,'source_only':True}", '')
(HERE/'test-offline.py').write_text(test,'utf-8')
