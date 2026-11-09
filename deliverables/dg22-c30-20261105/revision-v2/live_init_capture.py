"""Passive read1 archive plus bounded, raw-stream initialization evidence."""
import copy
import gzip
import hashlib
import json
from pathlib import Path
import threading
import time

CHUNK_BYTES = 65536
MAX_LINE_BYTES = 128 * 1024
MAX_PREFIX_BYTES = 1024 * 1024
MAX_ROWS = 4


class Read1Capture:
    def __init__(self, source, destination):
        self.source, self.destination = source, Path(destination)
        self.decoded_bytes, self.digest, self.error = 0, hashlib.sha256(), None
        self._lock, self._carry, self._rows = threading.Lock(), bytearray(), []
        self._prefix_bytes, self._tap_error = 0, None
        self._tap = self.destination.name == 'gateway.stdout.log.gz'
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _prefix(self, chunk):
        with self._lock:
            if not self._tap or self._tap_error or len(self._rows) == MAX_ROWS:
                return
            self._prefix_bytes += len(chunk)
            if self._prefix_bytes > MAX_PREFIX_BYTES:
                self._tap_error = 'initialization prefix exceeds registered byte bound'
                self._carry.clear()
                return
            self._carry.extend(chunk)
            while b'\n' in self._carry:
                line, _, rest = self._carry.partition(b'\n')
                self._carry = bytearray(rest)
                if len(line) > MAX_LINE_BYTES:
                    self._tap_error = 'initialization JSON line exceeds registered byte bound'
                    break
                try:
                    text = line.decode('utf-8', errors='strict')
                    # Frozen gateway prints seven human startup banner lines.
                    # They are never request evidence; JSON-shaped records
                    # must parse strictly, without replacement/error skipping.
                    if not text.lstrip().startswith(('{', '[')):
                        continue
                    row = json.loads(text)
                    if not isinstance(row, dict):
                        raise ValueError('JSON log record is not an object')
                except (UnicodeError, ValueError) as error:
                    self._tap_error = repr(error)
                    break
                if row.get('msg') == 'request':
                    self._rows.append(row)
                    if len(self._rows) == MAX_ROWS:
                        self._carry.clear()
                        return
            if len(self._carry) > MAX_LINE_BYTES:
                self._tap_error = 'unterminated initialization JSON line exceeds byte bound'
            if self._tap_error:
                self._carry.clear()

    def _run(self):
        try:
            # read1 returns currently available pipe bytes without waiting to fill
            # 64KiB. Archive encoding/level/mtime remain the frozen contract.
            if not callable(getattr(self.source, 'read1', None)):
                raise TypeError('Owned subprocess stream must expose BufferedReader.read1')
            with self.destination.open('xb') as raw:
                with gzip.GzipFile(filename='', fileobj=raw, mode='wb', compresslevel=6, mtime=0) as compressed:
                    while chunk := self.source.read1(CHUNK_BYTES):
                        self.decoded_bytes += len(chunk)
                        self.digest.update(chunk)
                        compressed.write(chunk)
                        self._prefix(chunk)
            with self._lock:
                if self._tap and len(self._rows) < MAX_ROWS and not self._tap_error:
                    self._tap_error = 'EOF before four complete initialization request JSON lines'
        except Exception as error:
            self.error = repr(error)
        finally:
            self.source.close()

    def prefix(self):
        with self._lock:
            return {'rows': copy.deepcopy(self._rows), 'error': self._tap_error or self.error,
                    'prefix_bytes': self._prefix_bytes, 'carry_bytes': len(self._carry),
                    'source': 'raw subprocess capture memory; complete newline JSON only',
                    'max_rows': MAX_ROWS, 'max_line_bytes': MAX_LINE_BYTES,
                    'max_prefix_bytes': MAX_PREFIX_BYTES}

    def status(self):
        return {'path': str(self.destination), 'decoded_bytes': self.decoded_bytes,
                'decoded_sha256': self.digest.hexdigest(), 'alive': self.thread.is_alive(),
                'error': self.error, 'encoding': 'gzip', 'compression_level': 6,
                'buffer_bytes': CHUNK_BYTES}

    def finish(self):
        self.thread.join(timeout=5)
        result = self.status()
        if result['alive'] or result['error']:
            raise RuntimeError('Log capture did not close cleanly: '+repr(result))
        return result


def validate_initialization(rows, sources, kind):
    if len(rows) != 4 or len(sources) != 4:
        raise RuntimeError('Exactly four initialization request records required')
    ids = [r.get('request_id') for r in rows]
    response_ids = [r.get('response_request_id') for r in sources]
    if (any(not isinstance(i, str) or not i for i in ids + response_ids) or
            len(set(ids)) != 4 or len(set(response_ids)) != 4 or set(ids) != set(response_ids)):
        raise RuntimeError('Initialization HTTP/log request IDs are missing, duplicate or unequal')
    by_id = {r['request_id']: r for r in rows}
    ordered = [by_id[i] for i in response_ids]
    for source, row in zip(sources, ordered):
        if (source.get('status') != 200 or source.get('sse_done') is not True or
                row.get('status') != 200 or row.get('backend_generation_complete') is not True or
                row.get('cache_status') != 'DISABLED' or
                len(row.get('gateway_dispatch_attempts_elapsed_ms', [])) != 1 or
                len(row.get('route_decision_evidence', [])) != 1):
            raise RuntimeError('Initialization failed, cache-enabled, retried or ambiguous dispatch')
    contexts = [r.get('decode_guard_decision') for r in ordered]
    if kind != 'B24' and (any(not isinstance(c, dict) for c in contexts) or
            [c.get('sequence') for c in contexts] != [1, 2, 3, 4] or
            any(c.get('warmup') is not True or c.get('phase') != 'initialization' for c in contexts)):
        raise RuntimeError('Candidate did not exclude exactly four initialization Picks')
    return {'passed': True, 'requests': 4, 'single_dispatch_each': True,
            'request_ids': response_ids, 'raw_prefix_request_ids': ids,
            'source_request_join': [{'source_i': i, 'response_request_id': rid, 'request_id': rid}
                                    for i, rid in enumerate(response_ids, 1)],
            'actual_node_distribution': {node: sum(r.get('backend_id') == node for r in ordered)
                                         for node in ('mock-a', 'mock-b')},
            'guard_contexts': contexts,
            'clock': 'Candidate anchors its phase on the next Pick; never log arrival/flush time'}


def bind_graph(g, kind, read, save):
    old_stack = g.Stack
    # Heterogeneous _spawn was compiled with a copied globals dictionary.
    # Bind the ACTUAL callable, not merely the ancestor native module.
    old_stack._spawn.__globals__['LogCapture'] = Read1Capture
    if old_stack._spawn.__globals__.get('LogCapture') is not Read1Capture:
        raise RuntimeError('Effective subprocess capture binding absent')

    class StackV2(old_stack):
        def prime(self, arm):
            request = self._request
            http = []

            def observed_request(url, body=None, *args, **kwargs):
                result = request(url, body, *args, **kwargs)
                if url == self._arm['endpoint'] and body is not None:
                    status, headers, raw = result
                    normalized = {str(k).lower(): v for k, v in headers.items()}
                    http.append({'status': status, 'sse_done': b'data: [DONE]' in raw,
                                 'response_request_id': normalized.get('x-request-id'),
                                 'response_sha256': hashlib.sha256(raw).hexdigest()})
                return result

            self._request = observed_request
            try:
                # Only skip DG22's broken plain/live-file reader. All retained
                # HTTP setup, no-retry semantics and source evidence stay intact.
                value = super(old_stack, self).prime(arm)
            finally:
                self._request = request
            native = Path(self._arm['directory'])
            proof_path = native/'prime/strict-initialization.json'
            try:
                sources = [read(native/'prime'/f'source-{i:02d}.json') for i in range(1, 5)]
                if value.get('source_requests') != 4 or value.get('success') is not True or len(http) != 4:
                    raise RuntimeError('Initialization HTTP population is not exactly four successes')
                for source, response in zip(sources, http):
                    if any(source.get(k) != response[k] for k in ('status', 'sse_done', 'response_sha256')):
                        raise RuntimeError('Initialization HTTP/source evidence mismatch')
                    if source.get('response_request_id', response['response_request_id']) != response['response_request_id']:
                        raise RuntimeError('Initialization source/header ID mismatch')
                    source['response_request_id'] = response['response_request_id']
                captures = [c for p in self.processes if p['name'] == 'gateway' for c in p['captures']
                            if c.destination.name == 'gateway.stdout.log.gz']
                if len(captures) != 1 or not isinstance(captures[0], Read1Capture):
                    raise RuntimeError('Actual gateway stdout read1 capture absent')
                deadline = time.monotonic() + 2
                snapshot = captures[0].prefix()
                while not snapshot['error'] and len(snapshot['rows']) < 4 and time.monotonic() < deadline:
                    time.sleep(.01)
                    snapshot = captures[0].prefix()
                if snapshot['error']:
                    raise RuntimeError('Initialization prefix invalid: '+str(snapshot['error']))
                proof = validate_initialization(snapshot.pop('rows'), sources, kind)
                proof.update(capture=snapshot, http_responses=http, infrastructure_revision='C30-infra2')
                save(proof_path, proof)
            except BaseException as error:
                save(proof_path, {'passed': False, 'error': repr(error), 'http_responses': http,
                                  'infrastructure_revision': 'C30-infra2'})
                raise
            return value

    g.Stack = StackV2
    return g
