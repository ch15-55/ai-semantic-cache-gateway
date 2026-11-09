import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("native_reproduce", Path(__file__).with_name("native_reproduce.py"))
entry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(entry)


class NativeEntryTests(unittest.TestCase):
    def test_direct_topology_cannot_point_to_one_gateway(self):
        with self.assertRaises(ValueError):
            entry.command(sys.executable, "D", ["http://127.0.0.1:8080"], Path("input"), Path("out"))

    def test_remote_or_decorated_endpoints_rejected(self):
        for url in ("https://127.0.0.1:8080", "http://example.com:8080", "http://user@127.0.0.1:8080", "http://127.0.0.1:8080/v1", "http://127.0.0.1:8080?x=1"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                entry.command(sys.executable, "G", [url], Path("input"), Path("out"))

    def test_equivalent_direct_addresses_and_empty_userinfo_rejected(self):
        for protocol in ("portable", "acceptance"):
            for urls in (["http://127.0.0.1:8080", "http://127.0.0.1:8080/"],
                         ["http://127.0.0.1:080", "http://127.0.0.1:80"],
                         ["http://127.0.0.1", "http://127.0.0.1:80"],
                         ["http://@127.0.0.1:8081", "http://127.0.0.1:8080"]):
                with self.subTest(protocol=protocol, urls=urls), self.assertRaises(ValueError):
                    entry.command(sys.executable, "D", urls, Path("input"), Path("out"), protocol=protocol)

    def test_official_parser_retains_frozen_shapes(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name) / "input.jsonl"
            source.write_text('{}\n', encoding="utf-8")
            for role, urls, concurrency in (("D", ["http://127.0.0.1:19101", "http://127.0.0.1:19102"], 32), ("G", ["http://127.0.0.1:19103"], 64)):
                args = entry.command(sys.executable, role, urls, source, Path(name) / "out", concurrency)
                parsed = entry.resolve(args)
                self.assertEqual(len(parsed["urls"]), len(urls))
                self.assertEqual((parsed["concurrency"], parsed["requests_cap"], parsed["workers"], parsed["record_processors"]),
                                 (concurrency, 48000, 4, 2))
                acceptance = entry.command(sys.executable, role, urls, source, Path(name) / "out", concurrency, "acceptance")
                self.assertEqual(acceptance, entry.sealed_profiles.command(
                    sys.executable, role, urls, source, Path(name) / "out" / "artifacts", concurrency))
                official = entry.resolve(acceptance, "acceptance")
                expected = (48000, 4, 2, 600, 120) if concurrency == 32 else (6000, 8, 4, 60, 120)
                self.assertEqual(tuple(official[key] for key in ("cap", "workers", "record_processors", "issue", "grace")), expected)
                self.assertEqual(official["urls"], urls)

    def test_acceptance_execute_keeps_the_receipt_redacted(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            source = root / "input.jsonl"
            source.write_text("{}\n", encoding="utf-8")
            output = root / "profile"
            cli = [str(entry.__file__), "profile", "--role", "G", "--protocol", "acceptance", "--concurrency", "64",
                   "--url", "http://127.0.0.1:19103", "--input", str(source), "--out", str(output), "--execute"]
            key = "unit-test-placeholder"
            with (
                patch.object(sys, "argv", cli),
                patch.object(entry, "INPUT_SHA", entry.digest(source)),
                patch.dict(os.environ, ROUTECACHE_LOCAL_KEY=key),
                patch.object(entry, "run_owned", return_value={"returncode": 0, "error": None, "cleanup_failures": []}) as launch,
            ):
                entry.main()
            actual = launch.call_args.args[0]
            self.assertEqual(actual[actual.index("--api-key") + 1], key)
            raw = (output / "native-command.json").read_text(encoding="utf-8")
            self.assertNotIn(key, raw)
            receipt = json.loads(raw)
            self.assertEqual(receipt["profile_source_sha256"], entry.digest(entry.sealed_profiles.__file__))
            self.assertEqual(receipt["formal_acceptance"], "NOT_EVALUATED")
            self.assertEqual(receipt["resolved"]["cap"], 6000)

    def test_timeout_reaps_owned_parent(self):
        with tempfile.TemporaryDirectory() as name:
            with (Path(name) / "stdout").open("wb") as out, (Path(name) / "stderr").open("wb") as err:
                result = entry.run_owned([sys.executable, "-c", "import time; time.sleep(30)"], os.environ.copy(), out, err, .2)
            self.assertEqual(result["error"], "TimeoutError")
            self.assertEqual(result["cleanup_failures"], [])
            self.assertEqual(result["formal_acceptance"], "NOT_EVALUATED")


if __name__ == "__main__":
    unittest.main()
