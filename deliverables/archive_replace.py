"""Replace exactly authorized closed evidence files with verified gzip archives.

Default is read-only review. Deletion requires --execute, an explicit exact-path
user authorization, closure review, full hashes, and a Windows exclusive handle.
No recursive operation, shell deletion, service control, or ledger write exists.
"""
from __future__ import annotations

import argparse
import ctypes
from ctypes import wintypes
import datetime as dt
import gzip
import hashlib
import json
import msvcrt
import os
from pathlib import Path
import time

from storage_inventory import GIB, frozen_roots, inventory, resource_observation, utc

HERE = Path(__file__).resolve().parent
ALLOWED_NAMES = {"profile_export_raw.jsonl", "profile_export.jsonl", "gateway.stdout.log"}
CHUNK = 1024 ** 2


def sha(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, value):
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=True, indent=1)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def canonical(path):
    return os.path.normcase(str(Path(path).resolve(strict=True)))


def stat_identity(path):
    s = Path(path).stat(follow_symlinks=False)
    return {"bytes": s.st_size, "mtime_ns": s.st_mtime_ns,
            "device": s.st_dev, "inode": s.st_ino, "links": s.st_nlink}


def reject_reparse(path):
    for part in (Path(path), *Path(path).parents):
        if getattr(part.stat(follow_symlinks=False), "st_file_attributes", 0) & 0x400:
            raise RuntimeError("Reparse/junction path is not authorized: " + str(part))


def kernel():
    if os.name != "nt":
        raise RuntimeError("Windows exclusive-handle deletion required")
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                             wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    k.CreateFileW.restype = wintypes.HANDLE
    k.CloseHandle.argtypes = [wintypes.HANDLE]
    k.SetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.c_int,
                                            ctypes.c_void_p, wintypes.DWORD]
    k.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR,
                                           wintypes.DWORD, wintypes.DWORD]
    k.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k.OpenProcess.restype = wintypes.HANDLE
    k.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    k.GetProcessTimes.argtypes = [wintypes.HANDLE, ctypes.c_void_p, ctypes.c_void_p,
                                  ctypes.c_void_p, ctypes.c_void_p]
    return k


def original_process_state(pid, created):
    k = kernel()
    handle = k.OpenProcess(0x1000 | 0x100000, False, int(pid))
    if not handle:
        error = ctypes.get_last_error()
        return {"state": "pid_absent_original_exited" if error == 87 else "unknown", "winerror": error}
    try:
        values = [ctypes.c_ulonglong() for _ in range(4)]
        if not k.GetProcessTimes(handle, *[ctypes.byref(v) for v in values]):
            return {"state": "unknown", "winerror": ctypes.get_last_error()}
        current = (values[0].value - 116444736000000000) / 10000000
        if created is None:
            return {"state": "historical_creation_time_unrecorded", "current_creation_time": current}
        if abs(current - created) >= 0.001:
            return {"state": "pid_reused_original_exited", "current_creation_time": current}
        wait = k.WaitForSingleObject(handle, 0)
        return {"state": "original_exited" if wait == 0 else "original_alive" if wait == 258 else "unknown",
                "current_creation_time": current}
    finally:
        k.CloseHandle(handle)


class LockedFile:
    """No other data read/write/delete handle can coexist for a deletion source."""
    def __init__(self, path, delete=False):
        self.path = Path(path)
        self.delete = delete

    def __enter__(self):
        reject_reparse(self.path)
        self.k = kernel()
        access = 0x80000000 | (0x10000 if self.delete else 0)
        share = 0 if self.delete else 1  # archive permits readers, never writers or rename/delete
        handle = self.k.CreateFileW(str(self.path), access, share, None, 3, 0x08000000, None)
        if handle == ctypes.c_void_p(-1).value:
            raise OSError(ctypes.get_last_error(), "Exclusive evidence handle unavailable", str(self.path))
        self.handle = handle
        try:
            buffer = ctypes.create_unicode_buffer(32768)
            length = self.k.GetFinalPathNameByHandleW(handle, buffer, len(buffer), 0)
            if not length or length >= len(buffer):
                raise RuntimeError("Final handle path unconfirmed")
            final = buffer.value
            if final.startswith("\\\\?\\"):
                final = final[4:]
            if os.path.normcase(str(Path(final))) != canonical(self.path):
                raise RuntimeError("Handle path differs from exact authorized source")
            self.fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
            self.stream = os.fdopen(self.fd, "rb", closefd=True)
            return self
        except BaseException:
            self.k.CloseHandle(handle)
            raise

    def mark_delete(self):
        if not self.delete:
            raise RuntimeError("No DELETE access authorized")
        disposition = ctypes.c_ubyte(1)
        if not self.k.SetFileInformationByHandle(self.handle, 4, ctypes.byref(disposition), 1):
            raise OSError(ctypes.get_last_error(), "Single authorized file disposition failed", str(self.path))

    def __exit__(self, *args):
        self.stream.close()


def stream_sha(stream, guard):
    digest = hashlib.sha256()
    size = 0
    while chunk := stream.read(CHUNK):
        guard()
        digest.update(chunk)
        size += len(chunk)
    return digest.hexdigest(), size


def verify_archive(entry, guard):
    with LockedFile(entry["archive"]) as locked:
        verify_locked_archive(entry, locked, guard)


def verify_locked_archive(entry, locked, guard):
    compressed_sha, compressed_bytes = stream_sha(locked.stream, guard)
    if (compressed_sha, compressed_bytes) != (entry["archive_sha256"], entry["archive_bytes"]):
        raise RuntimeError("Archive SHA/length changed")
    locked.stream.seek(0)
    with gzip.GzipFile(fileobj=locked.stream, mode="rb") as decoded:
        decoded_sha, decoded_bytes = stream_sha(decoded, guard)
    if (decoded_sha, decoded_bytes) != (entry["source_sha256"], entry["source_bytes"]):
        raise RuntimeError("Complete gzip decoded SHA/length mismatch")


class ResourceGuard:
    def __init__(self, audit_path):
        self.roots = frozen_roots(audit_path)
        self.path = Path(audit_path).parent
        self.last = 0
        self.observations = []

    def __call__(self):
        host = resource_observation(self.path)
        if host["available_memory_bytes"] < 7 * GIB or host["disk_free_bytes"] < 32 * GIB:
            raise RuntimeError("Inherited live memory/disk guard denied")
        if time.monotonic() - self.last >= 3:
            data = inventory(self.roots)
            self.last = time.monotonic()
            self.observations.append({**host, "gate_bytes": data["gate_bytes"]})
            if data["errors"] or data["gate_bytes"] >= 31 * GIB:
                raise RuntimeError("Replacement inventory incomplete or reaches31GiB stop")


def validate_contract(work, authorization_path):
    authorization_path = Path(authorization_path).resolve(strict=True)
    authorization = json.loads(authorization_path.read_text(encoding="utf-8"))
    if authorization_path.parent != work or authorization.get("schema") != "routecache_archive_authorization_v1":
        raise RuntimeError("Exact local authorization file required")
    if (authorization.get("status") != "explicit_user_granted" or
        authorization.get("ownership_transferred") is not True or
        not authorization.get("user_quote") or not authorization.get("chat_id")):
        raise RuntimeError("Explicit user ownership transfer and replacement authorization missing")
    plan_path = work / "archive-preparation.json"
    review_path = work / "archive-ownership-review.json"
    if sha(plan_path) != authorization["archive_preparation_sha256"]:
        raise RuntimeError("Archive preparation bytes differ from authorization")
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    review = json.loads(review_path.read_text(encoding="utf-8"))
    if review["authorization_sha256"] != sha(authorization_path):
        raise RuntimeError("Closure review is not bound to this user authorization")
    entries = authorization.get("entries", [])
    if len(entries) not in (14, 20):
        raise RuntimeError("Authorization must name exactly14 or20 individual originals")
    planned = {canonical(v["source"]): v for v in plan["archives"]}
    reviewed = {canonical(v["source"]): v for v in review["files"]}
    keys = [canonical(v["source"]) for v in entries]
    if len(set(keys)) != len(keys):
        raise RuntimeError("Duplicate authorization paths")
    for entry, key in zip(entries, keys):
        source = Path(entry["source"])
        archive = Path(entry["archive"])
        if not source.is_absolute() or source.name not in ALLOWED_NAMES or work in source.resolve().parents:
            raise RuntimeError("Source is not an individual permitted historical evidence file")
        if canonical(archive.parent) != canonical(work / "evidence-archives"):
            raise RuntimeError("Archive outside owned exact archive directory")
        if key not in planned or key not in reviewed:
            raise RuntimeError("Path absent from frozen preparation or ownership review")
        original = planned[key]
        for field in ("archive", "source_sha256", "archive_sha256", "source_bytes", "archive_bytes"):
            if entry[field] != original[field]:
                raise RuntimeError("Exact path/hash/length authorization differs: " + field)
        closure = reviewed[key]
        if not closure["window_closed"] or not closure["native_closed"] or not closure["ownership_transferred"]:
            raise RuntimeError("Active or unknown source owner/closure refused")
        if closure.get("original_native_instance_alive"):
            raise RuntimeError("Original writer process remains alive")
        entry["expected_stat"] = original["source_stat_before"]
        entry["restore_command"] = original["restore_command"]
    return authorization, entries, review_path


def verify_source(entry, locked, guard):
    current = stat_identity(entry["source"])
    if current != entry["expected_stat"] or current["links"] != 1:
        raise RuntimeError("Source stat, physical identity or link count changed")
    opened = os.fstat(locked.stream.fileno())
    if (opened.st_dev, opened.st_ino, opened.st_nlink) != (current["device"], current["inode"], 1):
        raise RuntimeError("Exclusive handle physical identity differs")
    source_sha, source_bytes = stream_sha(locked.stream, guard)
    if (source_sha, source_bytes) != (entry["source_sha256"], entry["source_bytes"]):
        raise RuntimeError("Original complete SHA/length changed")
    if stat_identity(entry["source"]) != current:
        raise RuntimeError("Original stat changed while exclusively held")


def execute(work, authorization_path, guard):
    work = Path(work).resolve(strict=True)
    receipt_path = work / "archive-replacement.json"
    map_path = work / "archive-replacement-map.json"
    if receipt_path.exists() or map_path.exists():
        raise RuntimeError("Replacement receipt exists; no automatic replay")
    authorization, entries, review_path = validate_contract(work, authorization_path)
    guard()
    budget_audit = work / "budget-reservations-audit.json"
    protected_ledgers = {}
    if budget_audit.is_file():
        budget_sources = json.loads(budget_audit.read_text(encoding="utf-8"))["source_receipts"]
        protected_ledgers = {path: sha(path) for path in budget_sources
                             if Path(path).name.endswith("ledger.jsonl")}
    # Complete preflight of the whole whitelist before any mutation.
    for index, entry in enumerate(entries, 1):
        with LockedFile(entry["source"], delete=True) as locked:
            verify_source(entry, locked, guard)
            verify_archive(entry, guard)
        print(json.dumps({"event": "replacement_preflight_verified", "index": index}, ensure_ascii=True), flush=True)
    mapping = {"schema": "lossless_original_archive_mapping_v1", "created_at_utc": utc(),
               "authorization_sha256": sha(authorization_path), "ownership_review_sha256": sha(review_path),
               "restore_policy": "Exclusive original-path create only, with full restored SHA/length validation; never overwrite an existing file",
               "entries": [{k: v for k, v in entry.items() if k != "expected_stat"} for entry in entries]}
    save(map_path, mapping)
    state = {"schema": "authorized_lossless_archive_replacement_v1", "started_at_utc": utc(),
             "state": "mapping_persisted_before_original_removal", "authorization": str(authorization_path),
             "authorization_sha256": sha(authorization_path), "mapping": str(map_path),
             "mapping_sha256": sha(map_path), "ownership_review_sha256": sha(review_path),
             "producer_script_sha256": sha(Path(__file__)), "historical_ledgers_modified": False,
             "protected_ledger_sha256_before": protected_ledgers,
             "removed": [], "failure": None, "exact_whitelist": [e["source"] for e in entries]}
    save(receipt_path, state)
    try:
        for entry in entries:
            guard()
            # Keep the archive protected against writes/deletion until the original
            # source's exclusive handle has closed and its single-file deletion finishes.
            with LockedFile(entry["archive"]) as locked_archive:
                with LockedFile(entry["source"], delete=True) as locked:
                    verify_source(entry, locked, guard)
                    verify_locked_archive(entry, locked_archive, guard)
                    state["pending_single_source"] = entry["source"]
                    save(receipt_path, state)
                    locked.mark_delete()
            if Path(entry["source"]).exists():
                raise RuntimeError("Original still exists after exclusive delete-handle close")
            state["removed"].append({"source": entry["source"], "archive": entry["archive"],
                                      "source_sha256": entry["source_sha256"],
                                      "archive_sha256": entry["archive_sha256"],
                                      "original_bytes": entry["source_bytes"], "at_utc": utc(),
                                      "writer_check": "exclusive READ+DELETE handle share0 held across full source/archive verification and single-file delete disposition"})
            state.pop("pending_single_source", None)
            save(receipt_path, state)
            print(json.dumps({"event": "authorized_original_replaced", "count": len(state["removed"]),
                              "source": entry["source"]}, ensure_ascii=True), flush=True)
        state["state"] = "complete_exact_authorized_replacement"
    except BaseException as error:
        state.update(state="stopped_partial_preserving_archives", failure=repr(error))
        raise
    finally:
        state["finished_at_utc"] = utc()
        state["protected_ledger_sha256_after"] = {path: sha(path) for path in protected_ledgers}
        state["protected_ledgers_unchanged"] = state["protected_ledger_sha256_after"] == protected_ledgers
        if not state["protected_ledgers_unchanged"]:
            state.update(state="stopped_external_ledger_change_observed", failure="Protected ledger SHA changed; no ledger was written by archive replacement")
        if hasattr(guard, "observations"):
            state["resource_observations"] = guard.observations
        save(receipt_path, state)
    return state


def build_review(work):
    plan = json.loads((work / "archive-preparation.json").read_text(encoding="utf-8"))
    auth_path = work / "archive-authorization.json"
    auth = json.loads(auth_path.read_text(encoding="utf-8"))
    transferred = {canonical(v["source"]) for v in auth["entries"]}
    files = []
    for entry in plan["archives"]:
        source = Path(entry["source"])
        batch = next(p for p in source.parents if (p / "window.json").is_file())
        window_path = batch / "window.json"
        closed_path = batch / "native/closed.json"
        window = json.loads(window_path.read_text(encoding="utf-8"))
        closed = json.loads(closed_path.read_text(encoding="utf-8"))
        native = closed.get("process_exits", [])
        native_ok = bool(native) and all(v.get("exit_code") is not None and
                                       not v.get("surviving_owned_pids") and not v.get("unknown_owned_pids")
                                       and not v.get("stop_error") for v in native)
        aiperf = "aiperf_pid" in window
        window_ok = (window.get("state") == "complete" and window.get("exit_code") == 0 and
                     window.get("owned_children_still_alive") == []) if aiperf else (
                     bool(window.get("finished_at_utc")) and window.get("result", {}).get("jmeter_exit_code") == 0)
        log_writer = next((v for v in native if v["name"] == "gateway"), None) if source.name == "gateway.stdout.log" else None
        row = {"source": str(source), "batch": str(batch), "window_closed": window_ok,
               "native_closed": native_ok, "window_receipt": str(window_path),
               "window_receipt_sha256": sha(window_path), "native_closed_receipt": str(closed_path),
               "native_closed_receipt_sha256": sha(closed_path),
               "ownership_transferred": canonical(source) in transferred,
               "semantic_drain": "unverified; not required to archive closed immutable bytes",
               "stat_stability_is_not_process_exit_proof": True,
               "exclusive_no_writer_handle_required_before_replacement": True,
               "original_native_instance_alive": False}
        if log_writer:
            campaign = next(p for p in batch.parents if list(p.glob("native-stack*/lifecycle.jsonl")))
            matched = []
            for lifecycle in campaign.glob("native-stack*/lifecycle.jsonl"):
                events = [json.loads(s) for s in lifecycle.read_text(encoding="utf-8").splitlines() if s.strip()]
                starts = [v for v in events if v.get("event") == "PROCESS_STARTED" and v.get("pid") == log_writer["pid"] and abs(v.get("create_time", 0)-log_writer["create_time"]) < 0.001]
                stops = [v for v in events if v.get("event") == "PROCESS_STOPPED" and v.get("pid") == log_writer["pid"] and abs(v.get("create_time", 0)-log_writer["create_time"]) < 0.001]
                if starts and stops:
                    matched.append({"path": str(lifecycle), "sha256": sha(lifecycle),
                                    "process_started_unix_ns": starts[-1]["unix_ns"],
                                    "process_stopped_unix_ns": stops[-1]["unix_ns"]})
            current = original_process_state(log_writer["pid"], log_writer["create_time"])
            row.update(producer_kind="native_gateway_stdout", original_process_identity=log_writer,
                       lifecycle_matches=matched, current_original_process_observation=current,
                       original_native_instance_alive=current["state"] == "original_alive")
            if not matched:
                row["native_closed"] = False
        else:
            row.update(producer_kind="aiperf_native_export", original_client_pid=window.get("aiperf_pid"),
                       original_client_creation_time=None,
                       process_identity_limitation="Client Popen wait/poll exit and children-empty receipt exist, but exact exporter-worker creation identities were not retained; no PID-only assertion or stat stability is used as exit proof. Explicit ownership transfer plus an exclusive share0 file handle is required to rule out any current writer at mutation time.")
        files.append(row)
    review = {"schema": "archive_original_ownership_review_v1", "created_at_utc": utc(),
              "authorization_sha256": sha(auth_path), "user_quote": auth["user_quote"],
              "status": "closed_windows_with_execution_time_exclusive_writer_guard_required",
              "files": files, "all_window_and_native_receipts_closed": all(v["window_closed"] and v["native_closed"] for v in files),
              "original_native_process_still_alive_count": sum(v["original_native_instance_alive"] for v in files),
              "aiperf_creation_identity_unrecorded_count": sum(v["producer_kind"] == "aiperf_native_export" for v in files),
              "originals_modified": False}
    save(work / "archive-ownership-review.json", review)
    return review


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--build-review", action="store_true")
    parser.add_argument("--authorization", type=Path, default=HERE / "archive-authorization.json")
    args = parser.parse_args()
    if args.build_review:
        review = build_review(HERE)
        print(json.dumps({k:v for k,v in review.items() if k != "files"}, ensure_ascii=True))
    elif args.execute:
        result = execute(HERE, args.authorization, ResourceGuard(HERE / "constraints-audit.json"))
        print(json.dumps({"state": result["state"], "removed_count": len(result["removed"])}, ensure_ascii=True))
    else:
        print("Read-only default: use --build-review; original replacement requires explicit --execute and exact authorization.")
