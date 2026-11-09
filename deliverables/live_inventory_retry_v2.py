"""Default-deny live Qdrant WAL retry; frozen inventory and gates are unchanged."""
import json
import os
from pathlib import Path
import stat
import time

import storage_inventory as frozen

MAX_ATTEMPTS = 3
MAX_ELAPSED_SECONDS = 45
MAX_HISTORY_BYTES = 8 * 1024 ** 2


class LiveInventoryFailure(RuntimeError):
    def __init__(self, reason, attempts, high_water, last_snapshot=None):
        self.reason, self.attempts = reason, attempts
        self.high_water, self.last_snapshot = dict(high_water), last_snapshot
        super().__init__(reason)


def _identity(value):
    return value.st_dev, value.st_ino


def _plain(path, directory):
    value = path.lstat()
    if getattr(value, 'st_file_attributes', 0) & 0x400:
        raise ValueError('Reparse point is not an authorized retry object')
    if not (stat.S_ISDIR(value.st_mode) if directory else stat.S_ISREG(value.st_mode)):
        raise ValueError('Unexpected retry object type')
    return _identity(value)


class LiveInventory:
    def __init__(self, roots, history_path, *, allowed_retry_roots=(), scan=None, clock=None,
                 max_attempts=MAX_ATTEMPTS, max_elapsed_seconds=MAX_ELAPSED_SECONDS,
                 max_history_bytes=MAX_HISTORY_BYTES):
        if type(max_attempts) is not int or not 1 <= max_attempts <= MAX_ATTEMPTS:
            raise ValueError('Live inventory attempts must be bounded by3')
        if type(max_elapsed_seconds) not in (int, float) or not 0 < max_elapsed_seconds <= MAX_ELAPSED_SECONDS:
            raise ValueError('Live inventory retry elapsed budget must be bounded by45s')
        if type(max_history_bytes) is not int or not 1 <= max_history_bytes <= MAX_HISTORY_BYTES:
            raise ValueError('Retry history must be bounded by8MiB')
        self.roots = tuple(Path(root).resolve(strict=True) for root in roots)
        if not self.roots or any(not root.is_dir() for root in self.roots):
            raise ValueError('Explicit inventory directories must exist')
        self.history_path = Path(history_path).resolve()
        if not any(self.history_path.is_relative_to(root) for root in self.roots):
            raise ValueError('Retry history must be inside a declared inventoried root')
        self.allowed, self.allowed_chains = self._validate_retry_roots(allowed_retry_roots)
        self.scan, self.clock = scan or frozen.inventory, clock or time.monotonic
        self.max_attempts, self.max_elapsed_seconds = max_attempts, max_elapsed_seconds
        self.max_history_bytes = max_history_bytes
        self.high_water = {'logical_bytes': 0, 'allocated_bytes': 0}
        self.poll = 0
        self._append({'event': 'policy', 'schema': 'live_inventory_retry_v2',
            'roots': [str(root) for root in self.roots],
            'allowed_retry_roots': [str(root) for root in self.allowed],
            'default_retry': False, 'pattern': 'collections/<id>/<decimal-shard>/wal/.atomicwrite<suffix>',
            'requires_prescan_regular_file_and_same_plain_directory_identities': True,
            'max_attempts': max_attempts, 'max_elapsed_seconds': max_elapsed_seconds,
            'max_history_bytes': max_history_bytes, 'closed_inventory_unchanged': True,
            'deadline_semantics': 'Checked before and after synchronous calls; no hard interruption of in-flight OS calls.'}, create=True)

    def _validate_retry_roots(self, supplied_roots):
        allowed, chains = {}, {}
        for supplied in supplied_roots:
            path = Path(supplied)
            if not path.is_absolute() or '..' in path.parts:
                raise ValueError('Retry roots must be explicit absolute paths')
            # Reject aliases before resolve can erase a junction/symlink component.
            chain = tuple((component, _plain(component, True))
                          for component in reversed((path, *path.parents)))
            path = path.resolve(strict=True)
            if path.name != 'qdrant-storage' or not any(path.is_relative_to(root) for root in self.roots):
                raise ValueError('Only an inventoried active Qdrant storage root may be authorized')
            if path in allowed:
                raise ValueError('Duplicate retry root')
            allowed[path], chains[path] = _plain(path, True), chain
        if len(allowed) > 1:
            raise ValueError('Only the current single active Qdrant storage root may be allowed')
        return allowed, chains

    def set_allowed_retry_roots(self, roots):
        """Caller verifies old owner closed/new owner active; counters never reset."""
        allowed, chains = self._validate_retry_roots(roots)
        self._append({'event': 'retry_policy_change', 'poll': self.poll,
            'previous_allowed_retry_roots': [str(root) for root in self.allowed],
            'allowed_retry_roots': [str(root) for root in allowed],
            'high_water_bytes': dict(self.high_water)})
        self.allowed, self.allowed_chains = allowed, chains

    def _append(self, value, create=False):
        raw = (json.dumps(value, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
        current = 0 if create else self.history_path.stat().st_size
        if current + len(raw) > self.max_history_bytes:
            raise RuntimeError('live_inventory_history_byte_budget')
        with self.history_path.open('xb' if create else 'ab') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())

    def _witnesses(self):
        result = {}
        for root, identity in self.allowed.items():
            if any(_plain(parent, True) != prior for parent, prior in self.allowed_chains[root]):
                raise ValueError('Authorized storage directory identity changed')
            collections = root / 'collections'
            collection_identity = _plain(collections, True)
            with os.scandir(collections) as entries:
                collection_paths = [Path(entry.path) for entry in entries if entry.is_dir(follow_symlinks=False)]
            for collection in collection_paths:
                c_identity = _plain(collection, True)
                with os.scandir(collection) as entries:
                    shards = [Path(entry.path) for entry in entries if entry.name.isdecimal() and entry.is_dir(follow_symlinks=False)]
                for shard in shards:
                    s_identity = _plain(shard, True)
                    wal = shard / 'wal'
                    try:
                        w_identity = _plain(wal, True)
                    except FileNotFoundError:
                        continue  # No witness here; a later missing path cannot qualify.
                    parents = (*self.allowed_chains[root], (collections, collection_identity),
                               (collection, c_identity), (shard, s_identity), (wal, w_identity))
                    with os.scandir(wal) as entries:
                        for entry in entries:
                            if not entry.name.startswith('.atomicwrite') or entry.name == '.atomicwrite':
                                continue
                            path = Path(entry.path)
                            try:
                                file_identity = _plain(path, False)
                            except FileNotFoundError:
                                continue  # Unobserved object type remains unknown.
                            result[path] = {'file_identity': file_identity, 'parents': parents}
        return result

    def _retryable(self, errors, witnesses):
        if not errors or not isinstance(errors, list) or any(not root.is_dir() for root in self.roots):
            return False
        for error in errors:
            if not isinstance(error, dict) or not str(error.get('error', '')).startswith('FileNotFoundError('):
                return False
            raw_path = error.get('path')
            if not isinstance(raw_path, str):
                return False
            path = Path(raw_path)
            if not path.is_absolute() or '..' in path.parts or path not in witnesses:
                return False
            witness = witnesses[path]
            try:
                if any(_plain(parent, True) != identity for parent, identity in witness['parents']):
                    return False
                path.lstat()
            except FileNotFoundError as missing:
                # Only the target itself may be absent; separately recheck every parent.
                try:
                    if any(_plain(parent, True) != identity for parent, identity in witness['parents']):
                        return False
                except (OSError, ValueError):
                    return False
                continue
            except (OSError, ValueError):
                return False
            return False
        return True

    def collect(self):
        self.poll += 1
        started, last = self.clock(), None
        for attempt in range(1, self.max_attempts + 1):
            if self.clock() - started >= self.max_elapsed_seconds:
                raise LiveInventoryFailure('live_inventory_elapsed_budget', attempt - 1, self.high_water, last)
            try:
                witnesses = self._witnesses()
                if self.clock() - started >= self.max_elapsed_seconds:
                    raise TimeoutError('live_inventory_witness_elapsed_budget')
                last = self.scan(self.roots)
            except Exception as error:
                self._append({'event': 'scan_exception', 'poll': self.poll, 'attempt': attempt,
                    'elapsed_seconds': self.clock() - started, 'error': repr(error)})
                raise LiveInventoryFailure('live_inventory_scan_exception', attempt, self.high_water) from error
            self._append({'event': 'scan', 'poll': self.poll, 'attempt': attempt,
                'elapsed_seconds': self.clock() - started, 'original_inventory': last,
                'prescan_regular_temp_witnesses': [str(path) for path in witnesses]})
            elapsed = self.clock() - started
            errors = last.get('errors')
            complete = errors == []
            names = ('logical_bytes', 'allocated_bytes') if complete else ('partial_logical_bytes', 'partial_allocated_bytes')
            values = [last.get(name) for name in names]
            if any(type(value) is not int or value < 0 for value in values):
                raise LiveInventoryFailure('live_inventory_invalid_byte_fields', attempt, self.high_water, last)
            for name, value in zip(self.high_water, values):
                self.high_water[name] = max(self.high_water[name], value)
            if elapsed >= self.max_elapsed_seconds:
                raise LiveInventoryFailure('live_inventory_elapsed_budget', attempt, self.high_water, last)
            if complete:
                if last.get('gate_bytes') != max(values):
                    raise LiveInventoryFailure('live_inventory_invalid_gate', attempt, self.high_water, last)
                result = dict(last)
                result.update(gate_bytes=max(self.high_water.values()),
                    fresh_inventory_gate_bytes=last['gate_bytes'], high_water_bytes=dict(self.high_water),
                    retry_history_path=str(self.history_path), retry_attempts=attempt,
                    retry_elapsed_seconds=elapsed, poll=self.poll,
                    gate_measure='Maximum of prior complete, partial lower bounds, and fresh complete; missing bytes stay missing')
                self._append({'event': 'complete', 'poll': self.poll, 'attempts': attempt,
                    'gate_bytes': result['gate_bytes'], 'fresh_gate_bytes': last['gate_bytes'],
                    'high_water_bytes': self.high_water})
                if self.clock() - started >= self.max_elapsed_seconds:
                    raise LiveInventoryFailure('live_inventory_elapsed_budget', attempt, self.high_water, last)
                return result
            if not self._retryable(errors, witnesses):
                raise LiveInventoryFailure('live_inventory_nonretryable_error', attempt, self.high_water, last)
        raise LiveInventoryFailure('live_inventory_attempt_budget', self.max_attempts, self.high_water, last)
