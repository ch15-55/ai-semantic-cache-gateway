"""Declare native JSONL encoding after the complete owned client exits."""
import json
from pathlib import Path


def seal(batch):
    batch = Path(batch).resolve(strict=True)
    window = json.loads((batch / 'window.json').read_text(encoding='utf-8'))
    if window.get('state') != 'complete' or window.get('owned_children_still_alive'):
        raise RuntimeError('Only a closed complete native client can seal exports')
    artifacts = batch / 'artifacts'
    rows = []
    for name in ('profile_export.jsonl', 'profile_export_raw.jsonl'):
        source = artifacts / name
        with source.open('rb') as stream:
            if stream.read(2) != b'\x1f\x8b':
                raise RuntimeError('Native JSONL storage adapter missing: ' + name)
        destination = source.with_name(source.name + '.gz')
        if destination.exists():
            raise FileExistsError(destination)
        source.rename(destination)
        rows.append({'native_logical_name': name, 'stored_name': destination.name,
                     'encoding': 'gzip', 'bytes': destination.stat().st_size,
                     'decoded_bytes_hash_and_full_identity_verification': 'pending independent post-pair verification'})
    result = {'schema': 'native_aiperf_lossless_storage_v1', 'native_serializers_metrics_trace': 'unchanged',
              'scope': 'Filesystem encoding only, same adapter in both arms', 'files': rows}
    (artifacts / 'artifact-storage.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    return result
