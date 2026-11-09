"""Pinned worker8 gate with only the owned scalar enum extension and coverage stop."""
from collections import Counter
from pathlib import Path
import hashlib
import inspect
import json
import sys
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
for path in (BASE, HERE):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
import matrix_timed_controller_v4 as parent
import matrix_timed_verify_v5 as sealed
from veto_scalar_gate import VETO_MODES


def clone_gate():
    # Copy the v2 namespace; source SHA checks still check the actual original file.
    prior = types.ModuleType('_standalone_v18_prior')
    prior.__dict__.update(vars(sealed.prior))
    source = inspect.getsource(sealed.prior.gateway_observations)
    source = parent.once(source, 'import acquire_timeout_diag_verify_v4 as observed',
                         'from veto_scalar_gate import observed')
    exec(compile(source, str(sealed.prior.__file__) + '::v18-scalar-import-only', 'exec'), prior.__dict__)
    source = parent.once(sealed.adapted_source(), 'import matrix_timed_verify_v2 as prior\n', '')
    module = types.ModuleType('_standalone_v18_whole')
    module.__file__ = sealed.__file__
    module.prior = prior
    module._WORKER_SOURCE = sealed.worker_source
    exec(compile(source, sealed.__file__ + '::owned-v18', 'exec'), module.__dict__)
    return module


GATE = clone_gate()


def mechanism_coverage(result):
    records = result.get('gateway_scalar_observations', {}).get('scalar_records', [])
    counts = Counter()
    for row in records:
        semantic = row.get('semantic_observation') or {}
        mode = (semantic.get('rerank') or {}).get('mode')
        if mode in VETO_MODES:
            counts[mode] += 1
    return {'veto_mode_counts': {name: counts[name] for name in VETO_MODES},
            'foreground_veto_count': sum(counts.values()),
            'selected_scalar_requests': len(records),
            'coverage_established': sum(counts.values()) > 0,
            'causal_latency_benefit_established': False,
            'background_RPC_started_or_completed': None,
            'speculative_worker_internal_duration_ns': None,
            'interpretation': 'Foreground local refusal before waiting for rerank; an optional speculative worker/RPC may already have started. Mode is not evidence of zero backend work or immediate slot release.'}


def verify(batch, labels_path, *, cap=6000, concurrency=64, arm='l3', protocol=None):
    if type(cap) is not int or cap != 6000 or type(concurrency) is not int or concurrency != 64 or arm != 'l3':
        raise ValueError('Standalone probe is only C64/cap6000/worker8 Gateway')
    result = GATE.verify(batch, labels_path, cap=cap, concurrency=concurrency, arm=arm, protocol=protocol)
    result['inherited_capture_integrity_passed'] = result.get('passed') is True
    result['standalone_mechanism_diagnostic'] = True
    result['performance_valid'] = False
    result['formal_pairs_added'] = 0
    result['paired_experiment'] = False
    if result.get('passed') is True:
        coverage = mechanism_coverage(result)
        stats = {}
        for tag in ('before', 'after'):
            payload = json.loads((Path(batch) / f'native/cache-stats-{tag}.json').read_text('utf-8'))
            semantic = payload.get('semantic_l3') or {}
            stage = semantic.get('stage') or {}
            stats[tag] = {
                'stage_counters': {name: stage.get(name) for name in
                    ('speculation_started', 'speculation_reused', 'speculation_discarded')},
                'observer_owned_slots': [row for row in ((semantic.get('slot_observation') or {}).get('classes') or [])
                                         if row.get('class') == 'speculation']}
        coverage['speculation_before_after'] = stats
        coverage['speculation_scope'] = 'started/reused/discarded count branch lifecycle, not actual RPCs. Observer-owned slot lifetimes are a separate measurement; absent/internal worker detail remains unknown.'
        result['mechanism_coverage'] = coverage
        result['mechanism_success'] = coverage['coverage_established']
        result['mechanism_stopped'] = not coverage['coverage_established']
        if coverage['selected_scalar_requests'] != result['issued_count']:
            result['issues'].append('standalone_veto_scalar_population_incomplete')
            result['passed'] = False
            result['mechanism_success'] = False
        elif not coverage['coverage_established']:
            result['mechanism_stop_reason'] = 'standalone_veto_mode_coverage_zero_stop'
    return result
