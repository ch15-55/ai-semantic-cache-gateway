"""Bridge one native vLLM KV event publisher to a RouteCache HTTP stream."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import queue
import re
from pathlib import Path
import signal
import threading
import time

import msgpack
import zmq
from zmq.utils.monitor import recv_monitor_message

MAX_WIRE_BYTES = 8 << 20
MAX_FRAME_KEYS = 4096
MAX_BLOCKS = 65536
MAX_CLIENTS = 16
REPLAY_END = b"\xff" * 8

LOG = logging.getLogger("kv-events")


def native_key(value):
    if type(value) is int and 0 <= value < 1 << 64:
        return f"native:{value:016x}"
    if isinstance(value, bytes) and len(value) == 32:
        return "native:" + value.hex()
    raise ValueError("unsupported native block hash")


def decode_batch(payload, rank):
    if len(payload) > MAX_WIRE_BYTES:
        raise ValueError("oversized KV event batch")
    batch = msgpack.unpackb(payload, raw=False, max_array_len=MAX_BLOCKS)
    if not isinstance(batch, list) or len(batch) not in (2, 3):
        raise ValueError("expected vLLM array-encoded KVEventBatch")
    ts, frames = batch[:2]
    if type(ts) not in (float, int) or not math.isfinite(ts) or not 0 < ts < 9_000_000_000:
        raise ValueError("invalid KV event timestamp")
    actual_rank = batch[2] if len(batch) == 3 else None
    if actual_rank is not None and (type(actual_rank) is not int or actual_rank < 0):
        raise ValueError("invalid publisher rank")
    if actual_rank is not None and actual_rank != rank:
        raise ValueError("unexpected publisher rank")
    if not isinstance(frames, list):
        raise ValueError("invalid KV event list")

    events = []
    for event in frames:
        if not isinstance(event, list) or not event:
            raise ValueError("expected tagged KV cache event array")
        kind = event[0]
        if kind == "AllBlocksCleared":
            events.append((kind, []))
            continue
        if kind not in ("BlockStored", "BlockRemoved"):
            raise ValueError("unknown KV cache event tag")
        medium_idx = 6 if kind == "BlockStored" else 2
        if len(event) <= medium_idx or not isinstance(event[1], list):
            raise ValueError("invalid block delta")
        medium = event[medium_idx]
        if medium is not None and not isinstance(medium, str):
            raise ValueError("invalid block medium")
        if medium not in (None, "GPU"):
            continue
        keys = [native_key(key) for key in event[1]]
        events.extend((kind, keys[i:i+MAX_FRAME_KEYS]) for i in range(0, len(keys), MAX_FRAME_KEYS))
    return int(ts * 1e9), events


def load_mappings(path, cap):
    with path.open("rb") as source:
        data = source.read(MAX_WIRE_BYTES + 1)
    if len(data) > MAX_WIRE_BYTES:
        raise ValueError("mapping file too large")
    obj = json.loads(data)
    if not isinstance(obj, dict) or not isinstance(obj.get("revision"), str) or not obj["revision"].strip():
        raise ValueError("mapping file needs a model revision")
    if not isinstance(obj.get("mappings"), list):
        raise ValueError("mapping file needs a mappings list")
    mappings, refs = {}, 0
    for row in obj["mappings"]:
        if not isinstance(row, dict):
            raise ValueError("invalid prefix mapping")
        block, hashes = row.get("block_hash"), row.get("block_hashes")
        if (not isinstance(block, str) or not re.fullmatch(r"block:(?:[0-9a-f]{1,16}|[0-9a-f]{64})", block)
                or block in mappings or not isinstance(hashes, list) or not 1 <= len(hashes) <= MAX_FRAME_KEYS
                or any(not isinstance(key, str) or not re.fullmatch(r"native:(?:[0-9a-f]{16}|[0-9a-f]{64})", key)
                       for key in hashes) or len(hashes) != len(set(hashes))):
            raise ValueError("invalid prefix mapping")
        refs += len(hashes)
        if refs > cap:
            raise ValueError("mapping references exceed inventory limit")
        mappings[block] = hashes
    return obj["revision"], mappings


class Inventory:
    def __init__(self, instance, model, cap, revision=None, mappings=None):
        self.identity = {"instance_id": instance, "model": model, "native": True}
        self.cap = cap
        self.keys = set()
        self.clock = 0
        self.revision = revision
        self.mappings = mappings or {}
        self.mapping_index = {}
        self.mapping_ready = set()
        for block, hashes in self.mappings.items():
            for key in hashes:
                self.mapping_index.setdefault(key, set()).add(block)
        self.online = False
        self.clients = set()
        self.lock = threading.Lock()

    def frame(self, kind, keys, timestamp, snapshot=False):
        value = self.identity | {"type": kind, "timestamp_ns": timestamp}
        if keys:
            value["block_hashes"] = keys
        if snapshot:
            value["snapshot"] = True
        return value

    def set_online(self, online):
        with self.lock:
            self.online = online
            if not online:
                self.keys.clear()
                self.mapping_ready.clear()
                for client in tuple(self.clients):
                    self.remove_client(client)

    def remove_client(self, client):
        self.clients.discard(client)
        # A disconnected consumer must discard all pending deltas.
        while True:
            try:
                client.get_nowait()
            except queue.Empty:
                break
        client.put_nowait(None)

    def next_frame(self, kind, keys, timestamp=0):
        self.clock = max(timestamp, self.clock + 1)
        return self.frame(kind, keys, self.clock)

    def mapping_frame(self, block):
        frame = self.next_frame("NativeBlocksMapped", self.mappings[block])
        return frame | {"block_hash": block, "revision": self.revision}

    def broadcast(self, frame):
        for client in tuple(self.clients):
            try:
                client.put_nowait(frame)
            except queue.Full:
                LOG.warning("slow HTTP subscriber disconnected")
                self.remove_client(client)

    def publish(self, timestamp, events):
        with self.lock:
            if not self.online:
                return
            for kind, keys in events:
                if kind == "BlockStored" and len(self.keys.union(keys)) > self.cap:
                    LOG.warning("block inventory capacity exceeded; dropping stale state")
                    kind, keys = "AllBlocksCleared", []
                touched = {block for key in keys for block in self.mapping_index.get(key, ())}
                if kind == "BlockStored":
                    self.keys.update(keys)
                elif kind == "BlockRemoved":
                    self.keys.difference_update(keys)
                    self.mapping_ready.difference_update(touched)
                else:
                    self.keys.clear()
                    self.mapping_ready.clear()
                self.broadcast(self.next_frame(kind, keys, timestamp))
                if kind == "BlockStored":
                    for block in sorted(touched - self.mapping_ready):
                        if self.keys.issuperset(self.mappings[block]):
                            self.mapping_ready.add(block)
                            self.broadcast(self.mapping_frame(block))

    @contextmanager
    def subscribe(self):
        client = queue.Queue(maxsize=128)
        with self.lock:
            if not self.online or len(self.clients) >= MAX_CLIENTS:
                initial = None
            else:
                keys = sorted(self.keys)
                # Snapshot first. Small deltas avoid the HTTP line-size bound
                # even when the inventory contains full 256-bit hashes.
                chunks = [keys[i:i+MAX_FRAME_KEYS] for i in range(0, len(keys), MAX_FRAME_KEYS)] or [[]]
                self.clock = max(1, self.clock, len(chunks))
                initial = [self.frame("BlockStored", chunk, self.clock-len(chunks)+i+1, i == 0)
                           for i, chunk in enumerate(chunks)]
                initial.extend(self.mapping_frame(block) for block in sorted(self.mapping_ready))
                self.clients.add(client)
        try:
            yield initial, client
        finally:
            with self.lock:
                self.clients.discard(client)


def parse_frames(frames, topic, rank):
    if frames and frames[0] != topic:
        return None
    if len(frames) != 3 or len(frames[1]) != 8:
        raise ValueError("invalid native PUB multipart frame")
    seq = int.from_bytes(frames[1], "big")
    if frames[1] == REPLAY_END:
        raise ValueError("reserved live sequence number")
    return seq, decode_batch(frames[2], rank)


def replay_batches(context, address, topic, rank, start, stop):
    if not address or stop - start > 10000:
        return None
    sock = context.socket(zmq.DEALER)
    sock.linger = 0
    sock.setsockopt(zmq.MAXMSGSIZE, MAX_WIRE_BYTES)
    sock.connect(address)
    deadline = time.monotonic() + 1
    result, total = [], 0
    try:
        sock.send_multipart([b"", start.to_bytes(8, "big")])
        while start + len(result) < stop:
            remaining = max(0, int((deadline - time.monotonic()) * 1000))
            if not sock.poll(remaining):
                return None
            response = sock.recv_multipart()
            if len(response) != 4 or response[0] != b"" or response[2] == REPLAY_END:
                return None
            total += len(response[3])
            if total > MAX_WIRE_BYTES:
                return None
            parsed = parse_frames(response[1:], topic, rank)
            if parsed is None or parsed[0] != start + len(result):
                return None
            result.append(parsed[1])
    finally:
        sock.close()
    return result


def consume(context, settings, inventory, stop):
    sock = context.socket(zmq.SUB)
    sock.linger = 0
    sock.setsockopt(zmq.RCVHWM, 10000)
    sock.setsockopt(zmq.MAXMSGSIZE, MAX_WIRE_BYTES)
    sock.setsockopt(zmq.HEARTBEAT_IVL, 1000)
    sock.setsockopt(zmq.HEARTBEAT_TIMEOUT, 3000)
    topic = settings.topic.encode()
    sock.setsockopt(zmq.SUBSCRIBE, topic)
    monitor = sock.get_monitor_socket(zmq.EVENT_HANDSHAKE_SUCCEEDED | zmq.EVENT_DISCONNECTED)
    sock.connect(settings.endpoint)
    poll = zmq.Poller()
    poll.register(sock, zmq.POLLIN)
    poll.register(monitor, zmq.POLLIN)
    previous = -1
    online = False
    try:
        while not stop.is_set():
            ready = dict(poll.poll(100))
            if monitor in ready:
                message = recv_monitor_message(monitor)
                online = message["event"] == zmq.EVENT_HANDSHAKE_SUCCEEDED
                if not online:
                    LOG.warning("native publisher disconnected after sequence %d", previous)
                    previous = -1
                    # Do not retain an event queued before the disconnect.
                    while sock.poll(0):
                        sock.recv_multipart()
                inventory.set_online(online)
            if sock not in ready or not sock.poll(0):
                continue
            frames = sock.recv_multipart()
            if not online:
                continue
            try:
                parsed = parse_frames(frames, topic, settings.rank)
                if parsed is None:
                    continue
                seq, (ts, events) = parsed
                if seq <= previous:
                    if seq < previous:
                        LOG.warning("out-of-order native sequence %d after %d", seq, previous)
                    continue
                if seq != previous + 1:
                    LOG.warning("native sequence gap: expected %d, received %d", previous + 1, seq)
                    replay = replay_batches(context, settings.replay_endpoint, topic, settings.rank, previous + 1, seq)
                    if replay is None:
                        inventory.publish(ts, [("AllBlocksCleared", [])])
                    else:
                        for replay_ts, replay_events in replay:
                            inventory.publish(replay_ts, replay_events)
                        LOG.info("recovered %d native batches", len(replay))
                inventory.publish(ts, events)
                previous = seq
            except (ValueError, OverflowError, msgpack.UnpackException, zmq.ZMQError) as exc:
                LOG.warning("invalid native event batch: %s", type(exc).__name__)
                inventory.publish(time.time_ns(), [("AllBlocksCleared", [])])
                previous = -1
    finally:
        inventory.set_online(False)
        sock.disable_monitor()
        monitor.close()
        sock.close()


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def do_GET(self):
        if self.path == "/health":
            self.send_response(200 if self.server.inventory.online else 503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path not in ("/events", "/events.ndjson"):
            self.send_error(404)
            return
        if self.server.auth and self.headers.get("Authorization") != self.server.auth:
            self.send_error(401)
            return
        sse = self.path == "/events"
        with self.server.inventory.subscribe() as (initial, client):
            if initial is None:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream" if sse else "application/x-ndjson")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            try:
                for frame in initial:
                    self.send_frame(frame, sse)
                while not self.server.stopping.is_set():
                    try:
                        frame = client.get(timeout=self.server.heartbeat)
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n" if sse else b"\n")
                        self.wfile.flush()
                        continue
                    if frame is None:
                        break
                    self.send_frame(frame, sse)
            except OSError:
                return

    def do_POST(self):
        hasher = getattr(self.server, "hasher", None)
        if self.path != "/v1/native-blocks" or hasher is None:
            self.send_error(404)
            return
        if self.server.auth and self.headers.get("Authorization") != self.server.auth:
            self.send_error(401)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1 << 20:
                self.send_error(413)
                return
            result = hasher.blocks(json.loads(self.rfile.read(length)))
        except (TypeError, ValueError, OSError):
            self.send_error(422)
            return
        body = json.dumps(result, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_frame(self, frame, sse):
        line = json.dumps(frame, separators=(",", ":")).encode()
        self.wfile.write(b"data: " + line + b"\n\n" if sse else line + b"\n")
        self.wfile.flush()

    def log_message(self, fmt, *args):
        LOG.debug(fmt, *args)


def main():
    import os
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--replay-endpoint")
    parser.add_argument("--topic", default="")
    parser.add_argument("--rank", type=int, default=0)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8115)
    parser.add_argument("--heartbeat", type=float, default=1)
    parser.add_argument("--max-blocks", type=int, default=MAX_BLOCKS)
    parser.add_argument("--mapping-file", type=Path, help="attested RouteCache boundaries for this engine revision")
    parser.add_argument("--tokenizer", type=Path, help="local vLLM tokenizer directory")
    parser.add_argument("--block-size", type=int, default=16)
    parser.add_argument("--hash-algo", choices=("sha256", "sha256_cbor"), default="sha256")
    parser.add_argument("--revision", help="matching Gateway cache_revision for dynamic hashing")
    parser.add_argument("--int-block-hashes", action="store_true", help="match VLLM_KV_EVENTS_USE_INT_BLOCK_HASHES=1")
    settings = parser.parse_args()
    if not 1 <= settings.block_size <= 128:
        parser.error("--block-size must be in [1,128]")
    hasher = None
    if settings.tokenizer:
        from vllm_native_blocks import NativeBlocks

        if settings.host != "127.0.0.1" or not settings.revision or not os.getenv("PYTHONHASHSEED"):
            parser.error("dynamic hashing requires IPv4 loopback, --revision and the engine PYTHONHASHSEED")
        try:
            hasher = NativeBlocks.load(settings, os.environ["PYTHONHASHSEED"])
        except (ImportError, ValueError, OSError) as exc:
            parser.error(f"cannot load the local tokenizer or hash serializer: {exc}")
    if not 1 <= settings.max_blocks <= MAX_BLOCKS or not .05 <= settings.heartbeat <= 30 or settings.rank < 0:
        parser.error("invalid inventory cap, heartbeat interval, or rank")
    try:
        mapping = load_mappings(settings.mapping_file, settings.max_blocks) if settings.mapping_file else (None, {})
    except (ValueError, OSError):
        parser.error("cannot load a valid native block mapping file")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    stopping = threading.Event()
    context = zmq.Context()
    inventory = Inventory(settings.instance, settings.model, settings.max_blocks, *mapping)
    with ThreadingHTTPServer((settings.host, settings.port), Handler) as server:
        server.inventory, server.stopping, server.heartbeat = inventory, stopping, settings.heartbeat
        token = os.getenv("ROUTECACHE_KV_BRIDGE_TOKEN")
        server.auth = "Bearer " + token if token else None
        server.hasher = hasher
        worker = threading.Thread(target=consume, args=(context, settings, inventory, stopping))
        worker.start()

        def shutdown(*_):
            stopping.set()

        signal.signal(signal.SIGTERM, shutdown)
        signal.signal(signal.SIGINT, shutdown)
        if hasattr(signal, "SIGBREAK"):
            signal.signal(signal.SIGBREAK, shutdown)
        server.timeout = .2
        try:
            while worker.is_alive() and not stopping.is_set():
                server.handle_request()
        finally:
            stopping.set()
            worker.join()
            context.term()


if __name__ == "__main__":
    main()

