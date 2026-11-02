"""Source identity for Git trees and externally anchored, .git-free source bundles.

Verification never trusts a manifest's claimed status. It hashes every file,
checks the original Git commit/tree/blob identities, reapplies the exact raw-byte
patch in a new temporary directory, and compares that result with the candidate.
An external manifest SHA256 is mandatory for an extracted source bundle. This is
content/lineage verification, not a publisher signature or a test-result claim.
"""
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

IGNORE = {'.git','bin','obj','__pycache__','.pytest_cache','node_modules'}
GENERATED_ROOTS = {'cache','artifacts','output','tmp'}
PRIVATE_SUFFIXES = {'.key','.pem','.pfx','.p12','.env'}
MAX_SOURCE_BYTES = 2 << 30


class IntegrityError(ValueError):
    pass


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha_file(path):
    digest=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):
            digest.update(chunk)
    return digest.hexdigest()


def safe_name(name):
    path=PurePosixPath(name)
    if not name or '\\' in name or ':' in name or any(ord(char)<32 or ord(char)==127 for char in name) or path.is_absolute() or any(part in ('','..','.') for part in name.split('/')) or '.git' in path.parts:
        raise IntegrityError('Unsafe source path: '+repr(name))
    return path


def selected(name):
    # Traversal sees real Git metadata; prune it before validating candidate paths.
    # Manifest records still call safe_name first and cannot register .git files.
    if '.git' in PurePosixPath(name).parts:return False
    path=safe_name(name)
    return path.parts[0] not in GENERATED_ROOTS and not any(part in IGNORE for part in path.parts) and path.suffix.lower() not in PRIVATE_SUFFIXES


def canonical_records(records):
    return json.dumps(sorted(records,key=lambda item:item['path']),ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()


def git(root,*args,check=True):
    result=subprocess.run(['git','-C',str(root),*args],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    if check and result.returncode:
        raise IntegrityError('Git source operation failed: '+args[0])
    return result


def is_git_source(root):
    # Do not accidentally inherit a parent repository for an extracted source tree.
    return (root/'.git').exists()


def git_source_records(root):
    raw=git(root,'ls-files','--cached','--others','--exclude-standard','-z').stdout
    names=sorted(set(name.decode('utf-8') for name in raw.split(b'\0') if name))
    indexed={}
    for entry in git(root,'ls-files','--stage','-z').stdout.split(b'\0'):
        if not entry:continue
        meta,name=entry.split(b'\t',1)
        mode,_,stage=meta.split()
        if stage!=b'0':raise IntegrityError('Unmerged index cannot be packaged')
        indexed[name.decode('utf-8')]=mode.decode()
    records=[]
    for name in names:
        if not selected(name):continue
        path=root/Path(name)
        if path.is_symlink():raise IntegrityError('Source symlink requires explicit support: '+name)
        if not path.exists():continue
        if not path.is_file():raise IntegrityError('Not a regular source file: '+name)
        mode=indexed.get(name,'100644')
        if mode not in ('100644','100755'):raise IntegrityError('Unsupported source file mode: '+name)
        # POSIX executable-bit modifications are real working-tree changes.
        if os.name!='nt':mode='100755' if path.stat().st_mode&0o111 else '100644'
        records.append({'path':name,'mode':mode,'bytes':path.stat().st_size,'sha256':sha_file(path)})
    return records


def assert_files(root,records):
    seen=set()
    for record in records:
        name=record.get('path','')
        safe_name(name)
        if name in seen or not selected(name):raise IntegrityError('Duplicate/private/excluded source record: '+name)
        seen.add(name)
        path=root/Path(name)
        if not path.is_file() or path.is_symlink() or path.stat().st_size!=record.get('bytes') or sha_file(path)!=record.get('sha256'):
            raise IntegrityError('Source bytes do not match trusted manifest: '+name)
        if record.get('mode') not in ('100644','100755'):raise IntegrityError('Invalid source mode: '+name)
    for path in root.rglob('*'):
        name=path.relative_to(root).as_posix()
        if not selected(name):continue
        if path.is_symlink():raise IntegrityError('Unexpected source symlink: '+name)
        if path.is_file() and name not in seen:raise IntegrityError('Unlisted source file: '+name)


def object_id(kind,data):
    return hashlib.sha1(kind.encode()+b' '+str(len(data)).encode()+b'\0'+data).hexdigest()


def tree_id(files):
    tree={}
    for name,mode,data in files:
        node=tree
        parts=safe_name(name).parts
        for part in parts[:-1]:
            previous=node.setdefault(part,{})
            if not isinstance(previous,dict):raise IntegrityError('Tree path collision')
            node=previous
        if parts[-1] in node:raise IntegrityError('Duplicate tree path')
        node[parts[-1]]=(mode,object_id('blob',data))
    def visit(node):
        entries=[]
        for name,value in node.items():
            if isinstance(value,dict):mode,identity='40000',visit(value); sort_name=(name+'/').encode()
            else:mode,identity=value;sort_name=name.encode()
            entries.append((sort_name,mode.encode()+b' '+name.encode()+b'\0'+bytes.fromhex(identity)))
        return object_id('tree',b''.join(raw for _,raw in sorted(entries)))
    return visit(tree)


def write_baseline(root,commit,destination):
    """Archive canonical Git blobs; git archive applies checkout/EOL filters."""
    entries=git(root,'ls-tree','-r','-z','--full-tree',commit).stdout.split(b'\0')
    process=subprocess.Popen(['git','-C',str(root),'cat-file','--batch'],
                             stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    try:
        with tarfile.open(destination,'w',format=tarfile.PAX_FORMAT) as archive:
            for entry in entries:
                if not entry:continue
                metadata,raw_name=entry.split(b'\t',1)
                mode,kind,identity=metadata.split()
                name=raw_name.decode('utf-8');safe_name(name)
                if kind!=b'blob' or mode not in (b'100644',b'100755'):
                    raise IntegrityError('Unsupported original Git tree entry: '+name)
                process.stdin.write(identity+b'\n');process.stdin.flush()
                header=process.stdout.readline().strip().split()
                if len(header)!=3 or header[0]!=identity or header[1]!=b'blob':
                    raise IntegrityError('Original Git blob unavailable: '+name)
                length=int(header[2]);data=process.stdout.read(length)
                if len(data)!=length or process.stdout.read(1)!=b'\n' or object_id('blob',data)!=identity.decode():
                    raise IntegrityError('Original Git blob identity mismatch: '+name)
                member=tarfile.TarInfo(name);member.size=length;member.mtime=0
                member.mode=0o755 if mode==b'100755' else 0o644
                archive.addfile(member,io.BytesIO(data))
        process.stdin.close()
        if process.wait(timeout=30):raise IntegrityError('Original Git blob stream failed')
    finally:
        for stream in (process.stdin,process.stdout,process.stderr):
            if stream is not None and not stream.closed:stream.close()
        if process.poll() is None:process.kill();process.wait()


def read_baseline(path,expected_tree,destination=None):
    files=[];total=0;names=set()
    with tarfile.open(path,'r:') as archive:
        for member in archive:
            if member.isdir():continue
            if not member.isfile():raise IntegrityError('Non-regular baseline archive entry')
            name=member.name
            safe_name(name)
            if name in names:raise IntegrityError('Duplicate baseline archive entry')
            names.add(name);total+=member.size
            if member.size<0 or total>MAX_SOURCE_BYTES:raise IntegrityError('Baseline archive exceeds bound')
            stream=archive.extractfile(member)
            data=stream.read(member.size+1)
            if len(data)!=member.size:raise IntegrityError('Invalid baseline member length')
            mode='100755' if member.mode&0o111 else '100644'
            files.append((name,mode,data))
            if destination is not None:
                target=destination/Path(name)
                target.parent.mkdir(parents=True,exist_ok=True)
                target.write_bytes(data)
                if os.name!='nt':target.chmod(0o755 if mode=='100755' else 0o644)
    if tree_id(files)!=expected_tree:raise IntegrityError('Baseline Git tree identity mismatch')
    return files


def verify_lineage(root,manifest,metadata_dir):
    patch=metadata_dir/'SOURCE-DIFF.patch'
    baseline=metadata_dir/'SOURCE-BASELINE.tar'
    commit_path=metadata_dir/'SOURCE-BASE-COMMIT.bin'
    for path,expected in ((patch,manifest['review_patch_sha256']),(baseline,manifest['baseline_tar_sha256']),(commit_path,manifest['base_commit_object_sha256'])):
        if not path.is_file() or path.is_symlink() or sha_file(path)!=expected:raise IntegrityError('Lineage companion mismatch: '+path.name)
    commit=commit_path.read_bytes()
    if object_id('commit',commit)!=manifest['base_commit']:raise IntegrityError('Original Git commit identity mismatch')
    first=commit.split(b'\n',1)[0]
    if first!=b'tree '+manifest['base_tree'].encode():raise IntegrityError('Original commit/tree binding mismatch')
    with tempfile.TemporaryDirectory(prefix='routecache-source-lineage-') as temporary:
        replay=Path(temporary)
        read_baseline(baseline,manifest['base_tree'],replay)
        # git apply requires no .git directory and refuses paths outside replay.
        if patch.stat().st_size:
            result=subprocess.run(['git','apply','--binary','--whitespace=nowarn',str(patch.resolve())],cwd=replay,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            if result.returncode:raise IntegrityError('Full source diff does not apply to original baseline')
        assert_files(replay,manifest['files'])
    assert_files(root,manifest['files'])
    if sha_bytes(canonical_records(manifest['files']))!=manifest['source_tree_sha256']:
        raise IntegrityError('Candidate source record identity mismatch')


def describe_source(root,trusted_manifest_sha256=None):
    root=Path(root).resolve(strict=True)
    bundle_metadata=(root.parent/'SOURCE-MANIFEST.json').exists()
    if is_git_source(root) and not bundle_metadata:
        records=git_source_records(root)
        commit=git(root,'rev-parse','HEAD').stdout.decode().strip()
        # The fingerprint is from actual bytes, including dirty and untracked files.
        return {'schema':'routecache_build_source_v2','origin':'git-working-tree','base_commit':commit,
                'git_status_dirty':bool(git(root,'status','--porcelain').stdout),
                'source_tree_sha256':sha_bytes(canonical_records(records)),'files':records,
                'verification':{'content':'actual-working-tree-sha256','publisher_signature':'not_provided'}}
    if (root/'.git').exists() or (root/'.git').is_symlink():
        raise IntegrityError('Extracted source bundle contains unexpected Git metadata')
    metadata=root.parent
    manifest_path=metadata/'SOURCE-MANIFEST.json'
    trusted=trusted_manifest_sha256 or os.environ.get('ROUTECACHE_SOURCE_MANIFEST_SHA256','')
    if not re.fullmatch('[0-9a-fA-F]{64}',trusted):raise IntegrityError('Extracted source requires an externally obtained ROUTECACHE_SOURCE_MANIFEST_SHA256')
    if not manifest_path.is_file() or manifest_path.is_symlink() or sha_file(manifest_path)!=trusted.lower():raise IntegrityError('Source manifest does not match external SHA256 anchor')
    manifest=json.loads(manifest_path.read_text(encoding='utf-8'))
    if manifest.get('schema')!='routecache_candidate_source_v2' or manifest.get('source_prefix')!=root.name:raise IntegrityError('Unsupported standalone source bundle schema/layout')
    verify_lineage(root,manifest,metadata)
    return {'schema':'routecache_build_source_v2','origin':'externally-anchored-source-bundle',
            'base_commit':manifest['captured_git_head'],'lineage_base_commit':manifest['base_commit'],
            'git_status_dirty':None,'files':manifest['files'],
            'source_tree_sha256':manifest['source_tree_sha256'],
            'verification':{'content':'all-files-sha256','lineage':'commit/tree/blob-and-reapplied-complete-diff',
                            'external_manifest_sha256':trusted.lower(),'publisher_signature':'not_provided'}}
