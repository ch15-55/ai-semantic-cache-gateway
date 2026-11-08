import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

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

    def test_official_parser_retains_frozen_shapes(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name) / "input.jsonl"
            source.write_text('{}\n', encoding="utf-8")
            for role, urls, concurrency in (("D", ["http://127.0.0.1:19101", "http://127.0.0.1:19102"], 32), ("G", ["http://127.0.0.1:19103"], 64)):
                args = entry.command(sys.executable, role, urls, source, Path(name) / "out", concurrency)
                parsed = entry.resolve(args)
                self.assertEqual(len(parsed["urls"]), len(urls))
                self.assertEqual(parsed["concurrency"], concurrency)

    def test_timeout_reaps_owned_parent(self):
        with tempfile.TemporaryDirectory() as name:
            with (Path(name) / "stdout").open("wb") as out, (Path(name) / "stderr").open("wb") as err:
                result = entry.run_owned([sys.executable, "-c", "import time; time.sleep(30)"], os.environ.copy(), out, err, .2)
            self.assertEqual(result["error"], "TimeoutError")
            self.assertEqual(result["cleanup_failures"], [])
            self.assertEqual(result["formal_acceptance"], "NOT_EVALUATED")


if __name__ == "__main__":
    unittest.main()
