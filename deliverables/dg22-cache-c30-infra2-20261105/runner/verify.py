"""Same full/off validators; only the new infra2 experiment scope differs."""
from pathlib import Path
_BASE=Path(__file__).resolve().parents[2]
_SOURCE=(_BASE/'dg22-cache-c30-20261105/runner/verify.py').read_text('utf-8')
_OLD="SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_factorial_v1'"
assert _SOURCE.count(_OLD)==1
_SOURCE=_SOURCE.replace(_OLD,"SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_infra2_v1'")
exec(compile(_SOURCE,str(__file__)+'::unchanged-full-off-gates','exec'),globals())
