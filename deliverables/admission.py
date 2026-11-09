"""Inherited hard limits. No benchmark/process is started by this module."""
import datetime as dt
import json
from pathlib import Path

GIB = 1024**3
LIMITS = {'memory_floor_bytes': 7 * GIB, 'next_action_memory_reserve_bytes': 512 * 1024**2,
          'prestart_memory_floor_bytes': 8 * GIB, 'disk_floor_bytes': 32 * GIB,
          'arm_early_bytes': 768 * 1024**2, 'arm_hard_bytes': GIB,
          'aggregate_early_bytes': 24 * GIB, 'aggregate_hard_bytes': 32 * GIB,
          'audit_reserve_bytes': 112 * 1024**2, 'finish_reserve_bytes': 64 * 1024**2,
          'load_limit_seconds': 86400, 'outer_timeout_seconds': 900,
          'request_timeout_seconds': 120, 'complete_candidates_max': 3}
TARGETS = {'ttft_p99_reduction': .5, 'all_request_tpot_arithmetic_mean_reduction': .2,
           'new_window_p99_reduction': .3, 'independent_formal_pairs_minimum': 3,
           'formal_arm_seconds_minimum': 600, 'official_tpot_aggregation_defined': False}
DEADLINE = dt.datetime.fromisoformat('2026-11-11T09:59:26+08:00')
LAST_NEW_LOAD = dt.datetime.fromisoformat('2026-11-10T21:59:26+08:00')


def check(*, logical_bytes, allocated_bytes, projected_bytes, available_memory_bytes,
          free_disk_bytes, charged_seconds, reserved_seconds, candidate_slots_consumed,
          candidate_slot, now=None):
    now = now or dt.datetime.now(dt.timezone.utc)
    failures = []
    if max(logical_bytes, allocated_bytes) + projected_bytes >= LIMITS['aggregate_early_bytes']:
        failures.append('aggregate_early_gate')
    if available_memory_bytes < LIMITS['prestart_memory_floor_bytes']:
        failures.append('prestart_memory_gate')
    if free_disk_bytes < LIMITS['disk_floor_bytes'] + projected_bytes:
        failures.append('disk_reserve_gate')
    if charged_seconds + reserved_seconds > LIMITS['load_limit_seconds']:
        failures.append('total_load_budget')
    if candidate_slots_consumed > LIMITS['complete_candidates_max'] or not 1 <= candidate_slot <= 3:
        failures.append('candidate_limit')
    if now >= LAST_NEW_LOAD:
        failures.append('no_new_load_after_cutoff')
    return {'admitted': not failures, 'failures': failures,
            'aggregate_measure': 'max(logical_bytes, allocated_bytes) + projected_bytes',
            'limits': LIMITS, 'targets': TARGETS}


def require_controller_freeze(root):
    root = Path(root)
    freeze_path = root / 'execution-freeze.json'
    if not freeze_path.is_file():
        raise RuntimeError('No execution freeze/admission: no process may start')
    freeze = json.loads(freeze_path.read_text(encoding='utf-8'))
    if freeze.get('admitted') is not True:
        raise RuntimeError('Execution is not admitted; preserve resource/candidate/budget limits')
    raise RuntimeError('Controller under offline preparation; live inventory and ledger reservation not yet implemented')
