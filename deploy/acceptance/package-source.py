#!/usr/bin/env python3
"""Package actual candidate bytes and independently replayable source lineage."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
import zipfile
from pathlib import Path
from source_integrity import (IntegrityError,assert_files,canonical_records,git,
    git_source_records,is_git_source,sha_bytes,sha_file,verify_lineage,write_baseline)


def raw_patch(base,candidate,working):
    # Compare actual bytes; preserve CRLF/LF changes hidden by Git clean filters.
    result=subprocess.run(['git','-c','core.quotePath=true','diff','--no-index','--binary','--full-index',
                           '--no-renames','--src-prefix=a/','--dst-prefix=b/','--','base','candidate'],
                          cwd=working,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    if result.returncode not in (0,1):raise IntegrityError('Cannot generate complete raw-byte review patch')
    lines=[];in_hunk=False
    for line in result.stdout.splitlines(keepends=True):
        if line.startswith(b'diff --git '):in_hunk=False
        if not in_hunk and line.startswith((b'diff --git ',b'--- ',b'+++ ',b'Binary files ')):
            for old,new in ((b'a/base/',b'a/'),(b'a/candidate/',b'a/'),(b'b/base/',b'b/'),(b'b/candidate/',b'b/')):
                line=line.replace(old,new)
        if line.startswith(b'@@'):in_hunk=True
        lines.append(line)
    return b''.join(lines)


def create_bundle(root,output,base_commit=None):
    if not is_git_source(root):raise IntegrityError('Bundle creation requires original Git source; extracted bundles are verified, not re-certified')
    records=git_source_records(root)
    if base_commit is None:
        provenance=root/'docs/desktop-acceptance/source-provenance.json'
        base_commit=json.loads(provenance.read_text(encoding='utf-8-sig'))['base_commit'] if provenance.exists() else 'HEAD'
    base_commit=git(root,'rev-parse',base_commit+'^{commit}').stdout.decode().strip()
    base_tree=git(root,'rev-parse',base_commit+'^{tree}').stdout.decode().strip()
    current_commit=git(root,'rev-parse','HEAD').stdout.decode().strip()
    output.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='routecache-source-build-',dir=output.parent) as temporary:
        work=Path(temporary);base=work/'base';candidate=work/'candidate'
        base.mkdir();candidate.mkdir()
        baseline=work/'SOURCE-BASELINE.tar'
        write_baseline(root,base_commit,baseline)
        commit_object=work/'SOURCE-BASE-COMMIT.bin'
        commit_object.write_bytes(git(root,'cat-file','commit',base_commit).stdout)
        from source_integrity import read_baseline
        read_baseline(baseline,base_tree,base)
        for record in records:
            source=root/record['path'];destination=candidate/record['path']
            destination.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(source,destination)
            if os.name!='nt':destination.chmod(0o755 if record['mode']=='100755' else 0o644)
        assert_files(candidate,records);assert_files(root,records)
        patch=work/'SOURCE-DIFF.patch'
        patch.write_bytes(raw_patch(base,candidate,work))
        lock=json.loads((root/'deploy/acceptance/tools.lock.json').read_text(encoding='utf-8-sig'))
        manifest={'schema':'routecache_candidate_source_v2','version':lock['product_version'],'status':lock['release_status'],
                  'source_prefix':'routecache-source','base_commit':base_commit,'base_tree':base_tree,
                  'captured_git_head':current_commit,'captured_git_status_dirty':bool(git(root,'status','--porcelain').stdout),
                  'files':records,'source_tree_sha256':sha_bytes(canonical_records(records)),
                  'review_patch_sha256':sha_file(patch),'baseline_tar_sha256':sha_file(baseline),
                  'base_commit_object_sha256':sha_file(commit_object),
                  'verification_method':'recomputed-original-Git-commit/tree/blob + reapplied-raw-byte-diff + all-file-SHA256',
                  'publisher_signature':'not_provided'}
        verify_lineage(candidate,manifest,work)
        manifest_path=work/'SOURCE-MANIFEST.json'
        manifest_path.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        with zipfile.ZipFile(output,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as archive:
            for record in records:archive.write(candidate/record['path'],'routecache-source/'+record['path'])
            for path in (manifest_path,patch,baseline,commit_object):archive.write(path,path.name)
        return {'path':output.name,'bytes':output.stat().st_size,'sha256':sha_file(output),
                'source_manifest_sha256':sha_file(manifest_path),'source_tree_sha256':manifest['source_tree_sha256'],
                'base_commit':base_commit,'lineage_check':'actually-replayed-at-bundle-creation',
                'publisher_signature':'not_provided'}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--source',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--base-commit')
    parser.add_argument('--isolated-build-host',action='store_true')
    args=parser.parse_args()
    if not args.isolated_build_host:parser.error('Run source archive creation on the isolated build host.')
    root=args.source.resolve(strict=True);output=args.output.resolve()
    if not args.output.is_absolute() or output.is_relative_to(root) or output.exists():parser.error('Use a fresh absolute output ZIP outside source.')
    print(json.dumps(create_bundle(root,output,args.base_commit),ensure_ascii=False))


if __name__=='__main__':main()
