"""Resolution-aware cross-clock consistency; actual two-node evidence unchanged."""
import hashlib
import json
import math
from pathlib import Path

HERE=Path(__file__).resolve().parent
ENV=HERE/'clock-environment-v3.json'
SOURCE=HERE/'quiescence-validator-v2.py'
source=SOURCE.read_text('utf-8')


def utc_ns(value):
    import datetime as dt
    elapsed=dt.datetime.fromisoformat(value)-dt.datetime(1970,1,1,tzinfo=dt.timezone.utc)
    return ((elapsed.days*86400+elapsed.seconds)*1000000+elapsed.microseconds)*1000


def uncertainty_ns(arm_elapsed):
    evidence=json.loads(ENV.read_text('utf-8'))
    clocks=evidence['clock_info']
    # GetTickCount64 reads a quantized count. Subtracting two readings from the
    # same counter yields duration error within one clock quantum. For the two
    # different wall-clock boundary readings, use both reported resolutions;
    # retain UTC's one-microsecond serialization quantum and float conversion.
    if clocks['monotonic']['implementation']!='GetTickCount64()':
        raise ValueError('This elapsed uncertainty derivation requires the recorded GetTickCount64 clock')
    mono=clocks['monotonic']['resolution']
    wall=clocks['time']['resolution']
    serialization=evidence['datetime_resolution_seconds']
    for value in (mono,wall,serialization):
        if type(value) not in (int,float) or not 0<value<1:raise ValueError('Invalid clock-resolution evidence')
    return math.ceil((mono+2*wall+serialization+math.ulp(arm_elapsed))*1e9)+1


old="window_start=int(dt.datetime.fromisoformat(window['started_at_utc']).timestamp()*1e9)"
assert source.count(old)==1
source=source.replace(old,"window_start=_UTC_NS(window['started_at_utc'])")
old="    lower,upper=window_start+arm_ns,first_prepare+arm_ns"
new="""    raw_lower,raw_upper=window_start+arm_ns,first_prepare+arm_ns
    uncertainty=_UNCERTAINTY_NS(final['arm_elapsed_seconds'])
    lower,upper=raw_lower-uncertainty,raw_upper+uncertainty"""
assert source.count(old)==1;source=source.replace(old,new)
old="'quiescence_unix_interval_ns':[lower,upper],"
new="""'quiescence_unix_interval_ns':[lower,upper],
            'unexpanded_cross_clock_interval_ns':[raw_lower,raw_upper],
            'clock_uncertainty_ns_each_side':uncertainty,
            'clock_uncertainty_formula':'monotonic_resolution + 2*time_resolution + datetime_resolution + float_ulp(duration) + 1ns conversion',
            'clock_environment_sha256':hashlib.sha256(_CLOCK_ENV.read_bytes()).hexdigest(),"""
assert source.count(old)==1;source=source.replace(old,new)
source=source.replace('Derived cross-clock consistency interval, assumes no wall-clock discontinuity; not an observed exact timestamp.',
    'Resolution-expanded cross-clock consistency interval, assumes no wall-clock discontinuity; source order establishes pre-stop. Not an observed exact timestamp.')
namespace={'__file__':str(SOURCE),'__name__':'_dual_resolution_v3','_UTC_NS':utc_ns,'_UNCERTAINTY_NS':uncertainty_ns,'_CLOCK_ENV':ENV}
exec(compile(source,__file__+'::resolution-bound-only','exec'),namespace)
validate_receipt=namespace['validate_receipt']
validate_evidence=namespace['validate_evidence']
selftest=namespace['selftest']
