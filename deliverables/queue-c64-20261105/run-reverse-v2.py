"""Fresh reverse pair; immutable gateway binaries and original resource limits."""
import copy
import importlib.util
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
spec = importlib.util.spec_from_file_location('_queue_original_round', HERE / 'run.py')
original = importlib.util.module_from_spec(spec)
spec.loader.exec_module(original)
run = original.run
from compaction_inventory import LiveInventory
run.CAMPAIGN = original.BASE / 'q25r2'
AMENDMENT = HERE / 'reverse-amendment.json'
local = run.c.local_runner
def local_runner(*args, **kwargs):
    module = local(*args, **kwargs)
    module.LiveInventory = LiveInventory
    return module
run.c.local_runner = local_runner
verify = run.verify_frozen
def verify_frozen():
    result = verify()
    for name, digest in run.read(AMENDMENT)['files'].items():
        if run.sha(Path(name)) != digest:
            raise RuntimeError('Reverse amendment changed: ' + name)
    return result
run.verify_frozen = verify_frozen


def prepare():
    if run.CAMPAIGN.exists() or AMENDMENT.exists():
        raise FileExistsError('Never overwrite an activated experiment')
    # Retain the failed half arm and its full charge. Archive only closed owned DB.
    failed = original.BASE / 'q25/a03'
    original.original_archive(failed, failed / 'c064/nt')
    run.CAMPAIGN.mkdir()
    shutil.copytree(original.BASE / 'q25/data', run.CAMPAIGN / 'data')
    files = {str(HERE / name): run.sha(HERE / name) for name in
             ('run-reverse-v2.py', 'compaction_inventory.py', 'test_compaction_inventory.py')}
    run.save(AMENDMENT, {'schema': 'queue_reverse_inventory_amendment_v1', 'at_utc': run.utc(),
        'files': files, 'failed_arm': str(failed), 'failed_arm_charge_retained': 250,
        'gateway_or_Mock_changes': False, 'original_plan_sha256': run.sha(run.PLAN),
        'original_gates_and_full_rescan_budgets_unchanged': True,
        'reverse_order': ['B25', 'B24'], 'additional_charge_seconds': 500,
        'policy_difference': 'Prescan witnessed regular six-digit RocksDB payload_index log may trigger bounded full rescan; partial inventory never accepted'})
    for i in (3, 4):
        root = run.CAMPAIGN / f'a{i:02d}'
        root.mkdir()
        p = copy.deepcopy(run.read(original.BASE / f'q25/a{i:02d}/protocol.json'))
        p.update(input_file=str(run.CAMPAIGN / 'data/requests.jsonl'),
                 labels_file=str(run.CAMPAIGN / 'data/labels.jsonl'),
                 reverse_amendment_sha256=run.sha(AMENDMENT), replacement_for_invalid_half_arm=(i == 3))
        p['script_sha256'].update(files)
        run.save(root / 'protocol.json', p)
    print('Fresh reverse pair frozen; failed arm retained; 500 additional seconds budgeted.')


if __name__ == '__main__':
    if sys.argv[1] == 'prepare':
        prepare()
    else:
        index = int(sys.argv[1])
        assert index in (3, 4)
        run.execute_one(index)
