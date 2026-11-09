"""Owned strict extension for two foreground veto markers; frozen auditor untouched."""
from pathlib import Path
import hashlib
import sys
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
if str(BASE) not in sys.path:
    sys.path.insert(0, str(BASE))
SOURCE = BASE / 'acquire_timeout_diag_verify_v4.py'
SOURCE_SHA256 = '630efb60a4d80820e49a8e8511673ecd5bc52146c7cf2ff913cdfbfe8e55ec49'
VETO_MODES = ('mixed_veto', 'shortlist_veto')


def clone_observer():
    raw = SOURCE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != SOURCE_SHA256:
        raise RuntimeError('Frozen scalar auditor changed')
    module = types.ModuleType('_standalone_v18_scalar')
    module.__file__ = str(SOURCE)
    exec(compile(raw, str(SOURCE) + '::owned-v18', 'exec'), module.__dict__)
    original = module.validate_semantic
    module.MODES = (*module.MODES, *VETO_MODES)

    def validate_semantic(snapshot):
        result, issues = original(snapshot)
        if result is None:
            return result, issues
        for name in module.DEPENDENCIES:
            dep = result[name]
            if dep['mode'] not in VETO_MODES:
                continue
            if name != 'rerank':
                issues.append(name + ':veto_mode_only_allowed_for_rerank')
            if dep['status'] != '' or dep['gate'] != '':
                issues.append(name + ':veto_status_and_gate_must_be_empty')
            for key in (*module.DURATION_FIELDS, *module.RPC_FIELDS):
                if dep[key] is not None:
                    issues.append(name + ':veto_unobserved_value_must_be_null:' + key)
            if result['rerank_pool'] is not None:
                issues.append(name + ':veto_has_no_foreground_rerank_pool')
        return result, issues

    module.validate_semantic = validate_semantic
    return module


observed = clone_observer()
