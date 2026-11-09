"""B24 staged dispatch, fresh C64 D/O; root is the only load dispatcher."""
import ast
import hashlib
from pathlib import Path
import time

SEAL = Path(__file__).resolve().parent
BASE = SEAL.parent.parent
BINDING = BASE / 'dual-track-20261104-01a1a60b/route-b/native_do_binding_v22.py'
RESOURCES = BINDING.with_name('native_do_binding_v22_attempt2.py')
for path, digest in (
    (BINDING, 'fd96e2802af31b5b864bdb5b93e7a11367741c60b6fc7f4fa0a69f7e927e9650'),
    (RESOURCES, '652ff408d24d04ee08180b05e79f1b252194bbc0b3b26b1e85e52ebe34faf089'),
):
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise RuntimeError('Pinned inherited binding/resource policy changed')

STABLE = {'minimum_available_bytes': 16 * 1024**3, 'duration_seconds': 30,
          'sample_interval_seconds': 5, 'samples_required': 7,
          'before_each_arm_precharge_and_start': True,
          'final_16GiB_recheck_after_original_preflight': True,
          'native_start_minimum_available_bytes_unchanged': 12 * 1024**3,
          'observation_scope': 'Seven discrete RAM samples over >=30s, not continuous telemetry.'}
source = BINDING.read_text('utf-8').replace('v22', 'v24').replace('B22', 'B24')

def once(old, new, count=1):
    global source
    if source.count(old) != count:
        raise RuntimeError('B24 binding anchor drift: ' + old)
    source = source.replace(old, new)

once('t-01a1a60b/b1', 't-01a1a6b3/b1', 2)
once("source=source.replace('38762','39762')", "source=source.replace('38762','40762')")
once('REVISION=22', 'REVISION=24')
once("OWN=(*OWN,str(SEAL/'native_do_binding_v24.py'))",
     "OWN=(*OWN,str(SEAL/'native_do_binding_v24.py'),str(BASE/'dual-track-20261104-01a1a60b/route-b/native_do_binding_v22.py'),str(BASE/'dual-track-20261104-01a1a60b/route-b/native_do_binding_v22_attempt2.py'))")
# Only the new candidate selects staged; direct keeps the exact legacy template.
source = source.replace('modular', 'staged')
anchor = "module=types.ModuleType('_route_b_native_DO_v24_binding')"
once(anchor, "once(\"'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True\",\"'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True,'stable_prearm_headroom':_STABLE_POLICY\",3)\n" + anchor)
once("module.__dict__['_NEW_REVIEW_GATE']=require_review",
     "module.__dict__['_NEW_REVIEW_GATE']=require_review\nmodule.__dict__['_STABLE_POLICY']=STABLE")
namespace = {'__file__': str(__file__), '__name__': '_b24_binding', 'STABLE': STABLE}
exec(compile(source, str(BINDING) + '::new-B24-identity-same-gates', 'exec'), namespace)
module = namespace['module']
c = module.c
resource_source = RESOURCES.read_text('utf-8')
guard_source = '\n\n'.join(ast.get_source_segment(resource_source, node)
                           for node in ast.parse(resource_source).body
                           if isinstance(node, ast.FunctionDef)
                           and node.name in ('stable_headroom', 'preflight'))
namespace.update(module=module, c=c, Path=Path, time=time, STABLE=STABLE, _preflight=c.preflight)
exec(compile(guard_source, str(RESOURCES) + '::unchanged-prearm-guards', 'exec'), namespace)
c.preflight = namespace['preflight']

if __name__ == '__main__':
    namespace['main']()
