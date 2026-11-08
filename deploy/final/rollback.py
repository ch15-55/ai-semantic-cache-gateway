"""Materialize the frozen B24 comparison source in a new directory."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('destination', type=Path)
    args = parser.parse_args()
    dest = args.destination.resolve()
    if dest == ROOT or ROOT in dest.parents or dest.exists():
        raise SystemExit('Destination must be new and outside this source tree')
    manifest = json.loads((ROOT / 'docs/releases/b24/rollback.json').read_text(encoding='utf-8'))
    shutil.copytree(ROOT, dest, ignore=shutil.ignore_patterns('.git','output','bin','*.exe','*.log','__pycache__'))
    for relative, expected in manifest['restore'].items():
        asset = ROOT / 'docs/releases/b24/source' / (relative+'.txt' if relative.endswith('.go') else relative)
        raw = asset.read_bytes()
        if hashlib.sha256(raw).hexdigest() != expected:
            raise RuntimeError('Rollback asset identity mismatch: '+relative)
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
    for relative in manifest['remove']:
        (dest / relative).unlink(missing_ok=True)
    (dest/'README.md').write_text('# Frozen B24 comparison source\n\n'
        'This copy is the fixed B24 comparison and rollback baseline. '
        'Use Go1.27.1: `go build -trimpath -p 1 -mod=readonly -o output/gateway-b24.exe ./cmd/gateway`. '
        'Use `config/config.b24.acceptance.yaml` for the equivalent local full-cache configuration '
        'with the DG22-only guard removed. Do not use the DG22+P default build/deployment entry '
        'to claim a B24 runtime identity. Original 46-file seal: `docs/releases/b24/rollback.json`.\n',encoding='utf-8')
    print(f'B24 source restored: {dest}')


if __name__ == '__main__':
    main()
