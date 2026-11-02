#!/usr/bin/env python3
"""CI build helper: retain exact downloaded module license/notice texts."""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--source',required=True,type=Path)
    parser.add_argument('--payload',required=True,type=Path)
    args=parser.parse_args()
    root=args.source.resolve(strict=True)
    notices=args.payload/'licenses'
    notices.mkdir(parents=True,exist_ok=True)
    subprocess.run(['go','mod','download'],cwd=root,check=True)
    raw=subprocess.check_output(['go','list','-m','-json','all'],cwd=root,text=True)
    decoder=json.JSONDecoder()
    modules=[]
    position=0
    while position<len(raw):
        while position<len(raw) and raw[position].isspace(): position+=1
        if position==len(raw):break
        value,position=decoder.raw_decode(raw,position)
        modules.append(value)
    records=[]
    for module in modules:
        if module.get('Main'):continue
        directory=module.get('Dir')
        if not directory:
            version=module.get('Version')
            if not version:raise SystemExit('Unpinned module source cannot be licensed: '+module['Path'])
            # Go's pruned default download omits some test-only graph modules.
            # Download that exact graph version outside the source module, so its
            # license can be retained without changing go.mod or go.sum.
            environment=dict(os.environ);environment['GOWORK']='off'
            downloaded=json.loads(subprocess.check_output(
                ['go','mod','download','-json',module['Path']+'@'+version],
                cwd=notices.resolve(),env=environment,text=True))
            directory=downloaded.get('Dir')
            if downloaded.get('Path')!=module['Path'] or downloaded.get('Version')!=version or downloaded.get('Error') or not directory:
                raise SystemExit('Exact pinned module source/license unavailable for '+module['Path'])
        files=[path for path in Path(directory).iterdir() if path.is_file() and re.match(r'^(license|licence|copying|copyright|notice)',path.name,re.I)]
        if not files:raise SystemExit('License audit required for '+module['Path'])
        folder=notices/(module['Path'].replace('/','__')+'@'+module['Version'])
        folder.mkdir(parents=True,exist_ok=True)
        for path in files:
            shutil.copyfile(path,folder/path.name)
        records.append({'module':module['Path'],'version':module['Version'],'files':[{'path':(folder/path.name).relative_to(args.payload).as_posix(),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()} for path in files]})
    goroot=Path(subprocess.check_output(['go','env','GOROOT'],text=True).strip())
    go_license=goroot/'LICENSE'
    if go_license.exists():
        shutil.copyfile(go_license,notices/'Go-LICENSE.txt')
    else:
        override=Path(os.environ.get('ROUTECACHE_GO_LICENSE_FILE',''))
        if not override.is_absolute() or not override.is_file() or override.is_symlink():
            raise SystemExit('Missing GOROOT/LICENSE; ROUTECACHE_GO_LICENSE_FILE must name an existing absolute regular file')
        if subprocess.check_output(['go','env','GOVERSION'],text=True).strip()!='go1.27.1':
            raise SystemExit('Go license override is pinned to go1.27.1')
        # Canonical copyright source: https://go.dev/LICENSE. Exact bytes were
        # retained from the SHA256-verified go1.27.1 CI server payload.
        content=override.read_bytes()
        if hashlib.sha256(content).hexdigest()!='911f8f5782931320f5b8d1160a76365b83aea6447ee6c04fa6d5591467db9dad':
            raise SystemExit('Go go1.27.1 license override SHA256 mismatch')
        (notices/'Go-LICENSE.txt').write_bytes(content)
    (notices/'go-module-inventory.json').write_text(json.dumps(records,indent=2)+'\n')


if __name__=='__main__':main()
