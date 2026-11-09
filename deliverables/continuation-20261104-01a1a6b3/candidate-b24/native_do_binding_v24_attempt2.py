"""Fresh B24 protocol after rejected CP936 path generation; no prior arm reused."""
import hashlib
from pathlib import Path
import sys

if not sys.flags.utf8_mode:
    raise RuntimeError('PYTHONUTF8=1 required by inherited controller text decoding; no preparation or load')
PINNED = Path(__file__).resolve().with_name('native_do_binding_v24.py')
if hashlib.sha256(PINNED.read_bytes()).hexdigest() != 'cd1a14ea63bfe639b3ec8357b315a782b1a921b71d28658c610308d25ef773de':
    raise RuntimeError('Preserved B24 binding changed')
source = PINNED.read_text('utf-8')
if source.count('t-01a1a6b3/b1') != 1:
    raise RuntimeError('B24 short root anchor changed')
source = source.replace('t-01a1a6b3/b1', 't-01a1a6b3/b2')
anchor = "namespace = {'__file__': str(__file__), '__name__': '_b24_binding', 'STABLE': STABLE}"
if source.count(anchor) != 1:
    raise RuntimeError('B24 namespace anchor changed')
addition = '''once('native-do-plan-v24.json', 'native-do-plan-v24-attempt2.json')
once('nonscore_c064_native60_route_b_staged_DO_v24_v1', 'nonscore_c064_native60_route_b_staged_DO_v24_attempt2')
once('c{c:03d}-route-b-staged-do-v24-v1', 'c{c:03d}-route-b-staged-do-v24-attempt2')
once('route_b_staged_DO_plan_v24_v1', 'route_b_staged_DO_plan_v24_attempt2')
once('route_b_staged_native_DO_v24_v1', 'route_b_staged_native_DO_v24_attempt2')
'''
source = source.replace(anchor, addition + anchor)
context = {'__file__': str(__file__), '__name__': '_b24_attempt2'}
exec(compile(source, str(PINNED) + '::fresh-UTF8-protocol', 'exec'), context)
module = context['module']
module.OWN = (*module.OWN, str(Path(__file__).resolve()))
if module.ROOT.name != 'b2' or '\u7ade\u8d5b' not in str(module.c.ROOT):
    raise RuntimeError('Fresh root encoding mismatch')

if __name__ == '__main__':
    context['namespace']['main']()
