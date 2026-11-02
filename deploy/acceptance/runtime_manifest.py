#!/usr/bin/env python3
"""Describe the actual installed Windows Mock runtime; no runtime secrets."""
import argparse
import hashlib
import json
import re
from pathlib import Path


def describe_file(payload, relative):
    path = payload / relative
    if not path.is_file() or path.is_symlink() or not path.resolve().is_relative_to(payload.resolve()):
        raise ValueError('Missing or unsafe runtime payload: ' + relative)
    return {'path': relative, 'bytes': path.stat().st_size,
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--payload', required=True, type=Path)
    parser.add_argument('--source-receipt', required=True, type=Path)
    parser.add_argument('--version', required=True)
    args = parser.parse_args()
    source = json.loads(args.source_receipt.read_text(encoding='utf-8-sig'))
    commit = source['base_commit']
    if args.version != '0.3.0' or not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('Runtime requires version 0.3.0 and an actual candidate commit')
    files = []
    for role, name in (('manager', 'acceptance-manager'), ('gateway', 'gateway'),
                       ('mock', 'mock-backend'), ('loadgen', 'loadgen')):
        files.append({'role': role, 'version': args.version,
                      **describe_file(args.payload, 'local-demo/' + name + '.exe')})
    manifest = {'schema': 'routecache_local_demo_runtime_v1', 'version': args.version,
                'source_commit': commit, 'source_tree_sha256': source['source_tree_sha256'],
                'source_dirty': source['git_status_dirty'], 'files': files,
                'gateway_config': describe_file(args.payload, 'local-demo/gateway-mock.yaml')}
    (args.payload / 'local-demo/runtime-manifest.json').write_text(
        json.dumps(manifest, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
