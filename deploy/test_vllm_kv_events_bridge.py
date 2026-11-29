"""Exercise native MessagePack PUB frames through the bridge and Go subscriber."""
import concurrent.futures
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import msgpack
import zmq

try:
    from . import vllm_kv_events_bridge as bridge
except ImportError:
    import vllm_kv_events_bridge as bridge

ROOT = Path(__file__).resolve().parents[1]
TOPIC = b"kv.test"
BIN_SUFFIX = ".exe" if os.name == "nt" else ""


def wait_for(call, predicate, timeout=8):
    end = time.monotonic() + timeout
    value = None
    while time.monotonic() < end:
        try:
            value = call()
            if predicate(value):
                return value
        except HTTPError as error:
            error.close()
        except (OSError, URLError):
            pass
        time.sleep(.004)
    raise AssertionError(f"state did not converge: {value!r}")


def get_json(url):
    with urlopen(url, timeout=.5) as reply:
        return json.load(reply)


def health(url):
    with urlopen(url, timeout=.5) as reply:
        return reply.status


def random_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def store(*hashes):
    return ["BlockStored", hashes, None, [11, 12], 2, None, "GPU"]


def remove(*hashes):
    return ["BlockRemoved", hashes, "GPU"]


def frame(seq, *events):
    return [TOPIC, seq.to_bytes(8, "big"), msgpack.packb([time.time(), events, 0])]


def stats(values):
    values = sorted(values)
    return {f"p{p}_ms": round(values[math.ceil(p / 100 * len(values))-1]/1e6, 3) for p in (50, 95, 99)}


@contextmanager
def child(args, **kwargs):
    p = subprocess.Popen(args, stdin=subprocess.PIPE, creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                         **kwargs)
    try:
        yield p
    finally:
        p.stdin.close()
        if p.poll() is None and args[0] == sys.executable:
            if os.name == "nt":
                p.send_signal(signal.CTRL_BREAK_EVENT)
            else:
                p.terminate()
        try:
            p.wait(timeout=6)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)
        if p.stdout is not None:
            p.stdout.close()


class NativeDecodeTests(unittest.TestCase):
    def test_arrays_and_hash_domains(self):
        _, events = bridge.decode_batch(frame(0, store(0, (1<<64)-1, b"X"*32), remove(0),
                                              ["AllBlocksCleared"])[2], 0)
        self.assertEqual(events, [("BlockStored", ["native:"+"0"*16, "native:"+"f"*16, "native:"+"58"*32]),
                                  ("BlockRemoved", ["native:"+"0"*16]), ("AllBlocksCleared", [])])
        older = msgpack.packb([time.time(), [store(1)], None])
        self.assertEqual(bridge.decode_batch(older, 1)[1][0][1], [bridge.native_key(1)])
        with self.assertRaises(ValueError):
            bridge.decode_batch(frame(0, store(1))[2], 2)
        for invalid in (-1, True, b"short", "hash"):
            with self.assertRaises(ValueError):
                bridge.native_key(invalid)
        self.assertIsNone(bridge.parse_frames([TOPIC+b"suffix", b"", b""], TOPIC, 0))


class GoSubscriberTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.temp = Path(temp.name)
        prebuilt = os.environ.get("ROUTECACHE_KV_GO_PROBE")
        if prebuilt:
            cls.probe = Path(prebuilt).resolve(strict=True)
            return
        cls.probe = cls.temp / ("kv-test" + BIN_SUFFIX)
        env = os.environ | {"GOTOOLCHAIN": "local", "GOPROXY": "off", "GOSUMDB": "off", "CGO_ENABLED": "0"}
        go = env.get("ROUTECACHE_GO_BIN", "go")
        subprocess.run([go, "test", "-mod=vendor", "-c", "-o", str(cls.probe), "./internal/prefix"],
                       cwd=ROOT, env=env, check=True, timeout=150)

    def exercise(self, path):
        context = zmq.Context()
        pub = context.socket(zmq.PUB)
        pub.linger = 0
        publisher = f"tcp://127.0.0.1:{pub.bind_to_random_port('tcp://127.0.0.1')}"
        listen = random_port()
        http = f"http://127.0.0.1:{listen}"
        replay = context.socket(zmq.ROUTER)
        replay.linger = 0
        replay_endpoint = f"tcp://127.0.0.1:{replay.bind_to_random_port('tcp://127.0.0.1')}"
        replay_frames = {}
        stopping = threading.Event()

        def replay_worker():
            while not stopping.is_set():
                if not replay.poll(25):
                    continue
                client, empty, seq = replay.recv_multipart()
                response = replay_frames.get(int.from_bytes(seq, "big"))
                if response:
                    replay.send_multipart([client, empty, *response])
                replay.send_multipart([client, empty, b"", bridge.REPLAY_END, b""])

        worker = threading.Thread(target=replay_worker)
        worker.start()
        observed, matches = [], 0
        log_path = self.temp / ("bridge" + path.replace("/", "-") + ".log")
        try:
            with log_path.open("wb") as log, child(
                [sys.executable, "-B", str(ROOT/"deploy/vllm_kv_events_bridge.py"),
                 "--endpoint", publisher, "--replay-endpoint", replay_endpoint, "--topic", TOPIC.decode(),
                 "--instance", "origin", "--model", "engine", "--port", str(listen), "--heartbeat", ".1"],
                stdout=log, stderr=subprocess.STDOUT,
            ), child(
                [str(self.probe), "-test.run", "^TestNativeKVBridgeProbe$", "-test.v"],
                env=os.environ | {"ROUTECACHE_KV_BRIDGE_TEST_URL": http+path}, stdout=subprocess.PIPE,
                text=True, encoding="utf-8",
            ) as probe:
                def discover():
                    for line in probe.stdout:
                        if line.startswith("PROBE "):
                            return "http://" + line.split()[1]
                    raise RuntimeError("Go prefix probe did not start")

                with concurrent.futures.ThreadPoolExecutor() as executor:
                    go_url = executor.submit(discover).result(timeout=8)
                def state(keys, connected=True):
                    nonlocal matches
                    expected = sorted(map(bridge.native_key, keys))
                    result = wait_for(lambda: get_json(go_url),
                                      lambda s: s["connected"] == connected and s["keys"] == expected)
                    self.assertFalse(result["controls_weight"])
                    if connected:
                        self.assertTrue(result["native"])
                    matches += 1
                    return result
                wait_for(lambda: health(http+"/health"), lambda status: status == 200)
                state([])
                time.sleep(.12)  # let native PUB subscriptions propagate
                bytes_key = b"a"*32
                pub.send_multipart(frame(0, store(9, bytes_key)))
                observed.append(state([9, bytes_key])["lag_ns"])
                pub.send_multipart(frame(1, store(10), remove(9)))
                observed.append(state([10, bytes_key])["lag_ns"])
                # Deliver the missing removal through the native ROUTER replay.
                replay_frames[2] = frame(2, remove(bytes_key))
                pub.send_multipart(frame(3, store(11)))
                observed.append(state([10, 11])["lag_ns"])
                pub.send_multipart(frame(1, store(999)))  # reordered frame
                state([10, 11])
                # Report the unfillable gap and stop advertising old blocks.
                pub.send_multipart(frame(5, store(12)))
                observed.append(state([12])["lag_ns"])
                pub.send_multipart(frame(6, ["AllBlocksCleared"]))
                observed.append(state([])["lag_ns"])
                for seq in range(7, 39):
                    pub.send_multipart(frame(seq, store(seq+100), remove(seq+99)))
                    observed.append(state([seq+100])["lag_ns"])
                disconnect = time.perf_counter_ns()
                pub.close()
                state([], connected=False)
                invalidated = time.perf_counter_ns() - disconnect
                pub = context.socket(zmq.PUB)
                pub.linger = 0
                rebound = time.perf_counter_ns()
                pub.bind(publisher)
                wait_for(lambda: health(http+"/health"), lambda status: status == 200)
                state([])
                time.sleep(.12)
                pub.send_multipart(frame(0, store(21, 22), remove(22)))
                observed.append(state([21])["lag_ns"])
                recovery_ns = time.perf_counter_ns() - rebound
                pub.send_multipart(frame(1, ["AllBlocksCleared"]))
                observed.append(state([])["lag_ns"])
            logs = log_path.read_text(encoding="utf-8")
            self.assertIn("native sequence gap: expected 2, received 3", logs)
            self.assertIn("recovered 1 native batches", logs)
            self.assertIn("native sequence gap: expected 4, received 5", logs)
            self.assertIn("out-of-order native sequence 1 after 3", logs)
        finally:
            stopping.set()
            worker.join(timeout=2)
            replay.close()
            pub.close()
            context.term()
        return {"format": "sse" if path == "/events" else "ndjson", "assertions": matches,
                "synced": matches, "samples": len(observed), "lag": stats(observed), "lag_ns": observed,
                "disconnect_invalidation_ms": round(invalidated/1e6, 3),
                "reconnect_through_publish_ms": round(recovery_ns/1e6, 3)}

    def test_end_to_end(self):
        results = [self.exercise(path) for path in ("/events", "/events.ndjson")]
        raw = json.dumps(results, indent=2)
        receipt = os.environ.get("ROUTECACHE_KV_BRIDGE_RECEIPT")
        if receipt:
            Path(receipt).write_text(raw+"\n", encoding="utf-8")
        print("KV_BRIDGE_RECEIPT", json.dumps(results, separators=(",", ":")))

    def test_native_mapping_routes_scheduler(self):
        context = zmq.Context()
        pub = context.socket(zmq.PUB)
        pub.linger = 0
        endpoint = f"tcp://127.0.0.1:{pub.bind_to_random_port('tcp://127.0.0.1')}"
        bridge_port = random_port()
        address = f"http://127.0.0.1:{bridge_port}"
        try:
            with child(
                [str(self.probe), "-test.run", "^TestNativeKVBridgeProbe$", "-test.v"],
                env=os.environ | {"ROUTECACHE_KV_BRIDGE_TEST_URL": address + "/events"},
                stdout=subprocess.PIPE, text=True, encoding="utf-8",
            ) as probe:
                def discover():
                    for line in probe.stdout:
                        if line.startswith("PROBE "):
                            return "http://" + line.split()[1]
                    raise RuntimeError("Go routing probe did not start")

                with concurrent.futures.ThreadPoolExecutor() as pool:
                    go_url = pool.submit(discover).result(timeout=8)
                before = wait_for(lambda: get_json(go_url), lambda row: row["selected"] == "soft")
                mapping = self.temp / "native-mapping.json"
                mapping.write_text(json.dumps({
                    "revision": "test-v1",
                    "mappings": [{"block_hash": before["route_block"],
                                  "block_hashes": [bridge.native_key(71), bridge.native_key(72)]}],
                }), encoding="utf-8")
                with (self.temp / "route-bridge.log").open("wb") as log, child(
                    [sys.executable, "-B", str(ROOT / "deploy/vllm_kv_events_bridge.py"),
                     "--endpoint", endpoint, "--topic", TOPIC.decode(), "--instance", "origin",
                     "--model", "engine", "--port", str(bridge_port), "--heartbeat", ".1",
                     "--mapping-file", str(mapping)], stdout=log, stderr=subprocess.STDOUT,
                ):
                    wait_for(lambda: health(address + "/health"), lambda status: status == 200)
                    wait_for(lambda: get_json(go_url), lambda row: row["connected"])
                    time.sleep(.12)
                    pub.send_multipart(frame(0, store(71, 72)))
                    stored = wait_for(lambda: get_json(go_url), lambda row: row["mapped"] and
                                      row["selected"] == "origin" and row["origin_weight"] == 1)
                    pub.send_multipart(frame(1, remove(71)))
                    removed = wait_for(lambda: get_json(go_url), lambda row: row["mapped"] and
                                       row["selected"] == "soft" and row["origin_weight"] == 0)
                    pub.close()
                    fallback = wait_for(lambda: get_json(go_url), lambda row: not row["connected"] and
                                        not row["mapped"] and row["origin_weight"] > 0)
                states = {"before": before, "stored": stored, "removed": removed, "fallback": fallback}
                receipt = os.environ.get("ROUTECACHE_KV_ROUTING_RECEIPT")
                if receipt:
                    Path(receipt).write_text(json.dumps(states, indent=2) + "\n", encoding="utf-8")
                print("KV_NATIVE_ROUTING", json.dumps({k: [v["selected"], v["origin_weight"]]
                                                        for k, v in states.items()}))
        finally:
            pub.close()
            context.term()


if __name__ == "__main__":
    unittest.main()

