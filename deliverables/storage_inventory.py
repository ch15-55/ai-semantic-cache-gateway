"""Read-only, explicit-root Windows evidence inventory; standard library only."""
from __future__ import annotations

import argparse
import ctypes
from ctypes import wintypes
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import time

GIB = 1024 ** 3
DEPENDENCY_EXCLUSIONS = ("venv", "tiktoken-cache", "uv-cache")


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


class Standard(ctypes.Structure):
    _fields_ = [("allocation", ctypes.c_longlong), ("end", ctypes.c_longlong),
                ("links", wintypes.DWORD), ("delete_pending", ctypes.c_ubyte),
                ("directory", ctypes.c_ubyte)]


class MemoryStatus(ctypes.Structure):
    _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD),
                ("total_physical", ctypes.c_ulonglong), ("available_physical", ctypes.c_ulonglong),
                ("total_pagefile", ctypes.c_ulonglong), ("available_pagefile", ctypes.c_ulonglong),
                ("total_virtual", ctypes.c_ulonglong), ("available_virtual", ctypes.c_ulonglong),
                ("available_extended_virtual", ctypes.c_ulonglong)]


def _kernel():
    if os.name != "nt":
        raise RuntimeError("Frozen FILE_STANDARD_INFO inventory requires Windows")
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                             wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    k.CreateFileW.restype = wintypes.HANDLE
    k.GetFileInformationByHandleEx.argtypes = [wintypes.HANDLE, ctypes.c_int,
                                              ctypes.c_void_p, wintypes.DWORD]
    k.CloseHandle.argtypes = [wintypes.HANDLE]
    return k


def allocated_file_bytes(path, kernel=None):
    """Return AllocationSize and link count, without opening file data for reading."""
    k = kernel or _kernel()
    handle = k.CreateFileW(str(path), 0x80, 7, None, 3, 0, None)
    if handle == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_last_error(), "CreateFileW", str(path))
    try:
        info = Standard()
        if not k.GetFileInformationByHandleEx(handle, 1, ctypes.byref(info), ctypes.sizeof(info)):
            raise OSError(ctypes.get_last_error(), "FILE_STANDARD_INFO", str(path))
        return int(info.allocation), int(info.links)
    finally:
        k.CloseHandle(handle)


def available_memory_bytes():
    status = MemoryStatus()
    status.length = ctypes.sizeof(status)
    if not _kernel().GlobalMemoryStatusEx(ctypes.byref(status)):
        raise OSError(ctypes.get_last_error(), "GlobalMemoryStatusEx")
    return int(status.available_physical)


def resource_observation(path):
    return {"at_utc": utc(), "available_memory_bytes": available_memory_bytes(),
            "disk_free_bytes": shutil.disk_usage(path).free}


def frozen_roots(audit_path):
    audit_path = Path(audit_path).resolve(strict=True)
    data = json.loads(audit_path.read_text(encoding="utf-8"))
    roots = [Path(row["root"]) for row in data["evidence_inventory"]["roots"]]
    if not roots or any(not p.is_absolute() or not p.is_dir() for p in roots):
        raise ValueError("All explicitly frozen evidence roots must exist and be absolute")
    resolved = [p.resolve(strict=True) for p in roots]
    if len(set(resolved)) != len(resolved):
        raise ValueError("Duplicate frozen roots")
    for left in resolved:
        if any(left != right and left in right.parents for right in resolved):
            raise ValueError("Nested frozen roots would duplicate accounting")
    if audit_path.parent not in resolved:
        raise ValueError("Current evidence root must be included")
    return resolved


def inventory(roots, exclusions=DEPENDENCY_EXCLUSIONS):
    """Count unique physical IDs once across explicit roots; never scan their parent."""
    started = utc()
    begin = time.monotonic()
    kernel = _kernel()
    seen = set()
    rows = []
    errors = []
    alias_count = alias_bytes = 0
    unique_logical = unique_allocated = 0
    for root in [Path(p).resolve(strict=True) for p in roots]:
        logical = allocated = own_logical = own_allocated = count = 0
        def walk_error(error):
            errors.append({"path": error.filename, "error": repr(error)})
        for folder, dirs, names in os.walk(root, followlinks=False, onerror=walk_error):
            dirs[:] = [n for n in dirs if n not in exclusions]
            for name in names:
                path = Path(folder) / name
                try:
                    stat = path.stat(follow_symlinks=False)
                    if getattr(stat, "st_file_attributes", 0) & 0x400:
                        raise RuntimeError("reparse point requires explicit inventory review")
                    size, links = allocated_file_bytes(path, kernel)
                    count += 1
                    logical += stat.st_size
                    allocated += size
                    identity = (stat.st_dev, stat.st_ino)
                    if identity in seen:
                        alias_count += 1
                        alias_bytes += stat.st_size
                        continue
                    seen.add(identity)
                    own_logical += stat.st_size
                    own_allocated += size
                except (OSError, RuntimeError) as error:
                    errors.append({"path": str(path), "error": repr(error)})
        unique_logical += own_logical
        unique_allocated += own_allocated
        rows.append({"root": str(root), "files": count, "logical_path_sum_bytes": logical,
                     "allocated_path_sum_bytes": allocated, "unique_logical_bytes": own_logical,
                     "unique_allocated_bytes": own_allocated})
    return {"schema": "explicit_roots_windows_inventory_v1", "started_at_utc": started,
            "finished_at_utc": utc(), "scan_seconds": time.monotonic() - begin,
            "scan_is_atomic": False, "logical_bytes": unique_logical if not errors else None,
            "allocated_bytes": unique_allocated if not errors else None,
            "partial_logical_bytes": unique_logical, "partial_allocated_bytes": unique_allocated,
            "gate_bytes": max(unique_logical, unique_allocated) if not errors else None,
            "hardlink_alias_count": alias_count, "hardlink_alias_logical_bytes": alias_bytes,
            "exclusions": list(exclusions), "roots": rows, "errors": errors}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--audit", type=Path, default=Path(__file__).with_name("constraints-audit.json"))
    args = parser.parse_args()
    result = inventory(frozen_roots(args.audit))
    result["host"] = resource_observation(args.audit.parent)
    print(json.dumps(result, ensure_ascii=True))
