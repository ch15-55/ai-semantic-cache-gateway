"""Archive only actual, closed campaign-owned evidence with byte-exact recovery."""
from pathlib import Path
import gzip
import hashlib
import json
import os
import shutil
import time
import psutil
from io_magic import magic_open

def digest(path):
    with Path(path).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def save(path,value):
    path=Path(path);path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n','utf-8')
def closed_producers(root,stackbase):
    closed=json.loads((stackbase/'role-closed.json').read_text('utf-8'))
    if not closed['closed'] or closed.get('surviving_owned_pids') or closed.get('error'):raise RuntimeError('No exact producer closure')
    processes=list(closed['processes'])
    for file in (root/'batches').glob('*/artifacts/native-service-identity-v1/*.json'):
        processes.append(json.loads(file.read_text('utf-8')))
    for rec in processes:
        try:
            p=psutil.Process(rec['pid'])
            if abs(p.create_time()-rec['create_time'])<.001 and p.is_running():raise RuntimeError('Owned producer still alive')
        except psutil.NoSuchProcess:pass
    return processes
def archive(parent,root,stackbase):
    root=Path(root).resolve(strict=True);stackbase=Path(stackbase).resolve(strict=True)
    campaign=Path(__file__).resolve().parents[2]/'l32fx'
    if root.parent!=campaign or root.name not in ('a01','a02') or not stackbase.is_relative_to(root):raise ValueError('Exact campaign ownership required')
    processes=closed_producers(root,stackbase)
    # Retain the frozen underlying storage checks, without the obsolete C30 JSON layer.
    helper=parent.run.archive_own_closed
    if helper.__name__=='archive':helper=helper.__globals__.get('original_archive')
    if helper is None or helper.__name__!='archive_own_closed':raise RuntimeError('Unexpected archive dependency')
    storage_entries=helper(root,stackbase)
    from archive_replace import LockedFile
    selected=[]
    for batch in (root/'batches').iterdir():
        selected.extend(batch.glob('resources.jsonl'))
        selected.extend(batch.glob('*inventory*.jsonl'))
        selected.extend((batch/'artifacts/native-record-end-v1').glob('*.jsonl'))
    selected.extend((root/'c032').glob('*inventory*.jsonl'))
    entries=[]
    for path in sorted(selected):
        path=path.resolve(strict=True)
        if not path.is_relative_to(root) or path.is_symlink():raise ValueError('Archive ownership failure')
        with path.open('rb') as f:
            if f.read(2)==b'\x1f\x8b':continue
        target=path.with_name(path.name+'.gz')
        if target.exists():raise FileExistsError(target)
        stat=path.stat()
        with LockedFile(path,delete=True) as locked:
            rawsha=hashlib.file_digest(locked.stream,'sha256').hexdigest();locked.stream.seek(0)
            with target.open('xb') as output,gzip.GzipFile(fileobj=output,mode='wb',compresslevel=6,mtime=0) as gz:
                shutil.copyfileobj(locked.stream,gz,1024**2)
            with gzip.open(target,'rb') as recovered:back=hashlib.file_digest(recovered,'sha256').hexdigest()
            if back!=rawsha:raise RuntimeError('Archive byte roundtrip mismatch')
            entry={'source':str(path),'source_sha256':rawsha,'source_bytes':stat.st_size,'source_file_id':[stat.st_dev,stat.st_ino],'source_mtime_ns':stat.st_mtime_ns,'archive':str(target),'archive_sha256':digest(target),'archive_bytes':target.stat().st_size,'restored_sha256':back}
            entries.append(entry)
            save(root/'tool-evidence-restore-map.json',{'scope':'only_this_new_closed_arm_actual_artifacts','entries':entries,'roundtrip_verified':True})
            locked.mark_delete()
    save(root/'closed-archive-receipt.json',{'passed':True,'actual_manifest':['dependencies/qdrant-storage/**/*','resources.jsonl','*inventory*.jsonl','native-record-end-v1/*.jsonl'],'obsolete_C30_JSON_required':False,'process_identities':processes,'storage_entries':storage_entries,'tool_entries':entries,'at_unix':time.time(),'scope':'new_closed_owned_campaign_only'})
    return storage_entries+entries
