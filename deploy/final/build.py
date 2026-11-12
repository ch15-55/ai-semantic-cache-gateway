"""Portable, immutable build receipt for the L3 semantic reuse candidate."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]
VERSION = 'l3-semantic-reuse-20261112'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def source_identity():
    files = [ROOT / 'go.mod', ROOT / 'go.sum', ROOT / 'config/config.final.acceptance.yaml']
    for folder in ('cmd/gateway', 'internal', 'services/mock-backend'):
        files.extend(p for p in (ROOT / folder).rglob('*.go') if not p.name.endswith('_test.go'))
    return {p.relative_to(ROOT).as_posix(): sha(p) for p in sorted(files)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--go', default=os.environ.get('MAAS_GATEWAY_GO_BIN', 'go'))
    args = parser.parse_args()
    output = args.output or ROOT / 'output' / ('final-build-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
    if not output.is_absolute():
        output = ROOT / output
    output.mkdir(parents=True, exist_ok=False)
    before = source_identity()
    env = os.environ.copy()
    env.update(CGO_ENABLED='0', GOWORK='off', GOTOOLCHAIN='local', GOMAXPROCS='4', GOENV='off',
               GOOS='windows' if os.name == 'nt' else 'linux', GOARCH='amd64',
               GOAMD64='v1', GOFLAGS='', GOEXPERIMENT='')
    version = subprocess.check_output([args.go, 'version'], cwd=ROOT, env=env, text=True).strip()
    release = re.fullmatch(r'go version go1\.27\.(0|[1-9][0-9]*) (?:windows|linux)/amd64', version)
    if release is None or int(release.group(1)) < 4:
        raise SystemExit('This candidate requires a released Go 1.27.x toolchain >= 1.27.4 (Windows/Linux amd64)')
    commands = []
    status = 'FAIL'
    try:
        for name, package in (('gateway', './cmd/gateway'), ('mock-backend', './services/mock-backend')):
            target = output / (name + ('.exe' if os.name == 'nt' else ''))
            flags = ['-trimpath','-buildvcs=false','-p','1','-mod=readonly']
            if name == 'gateway':
                flags += ['-ldflags=-X main.version='+VERSION]
            command = [args.go, 'build', *flags, '-o', str(target), package]
            with (output / (name + '.build.log')).open('x', encoding='utf-8') as log:
                result = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
            commands.append({'target':name, 'package':package, 'flags':flags, 'exit_code':result.returncode})
            if result.returncode:
                raise RuntimeError(f'{name} build failed; retained log in {output}')
        if source_identity() != before:
            raise RuntimeError('Compiler inputs changed during build')
        status = 'PASS'
    finally:
        receipt = {'candidate':VERSION, 'version':VERSION, 'status':status, 'go':version,
                   'environment':{key:env[key] for key in ('CGO_ENABLED','GOWORK','GOTOOLCHAIN','GOMAXPROCS','GOENV','GOOS','GOARCH','GOAMD64','GOFLAGS','GOEXPERIMENT')},
                   'source_sha256':before, 'commands':commands,
                   'binaries_sha256':{p.name:sha(p) for p in output.iterdir() if p.name in ('gateway','gateway.exe','mock-backend','mock-backend.exe')},
                   'config':'config/config.final.acceptance.yaml', 'historical_performance_transfer':False}
        (output / 'build-receipt.json').write_text(json.dumps(receipt, indent=2)+'\n', encoding='utf-8')
    print(output)


if __name__ == '__main__':
    main()
