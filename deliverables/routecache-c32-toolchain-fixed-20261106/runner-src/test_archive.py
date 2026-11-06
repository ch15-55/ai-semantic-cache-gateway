"""Exercise the actual closed archive against synthetic owned evidence only."""
import ast
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]
sys.path.insert(0, str(BASE))

import psutil
from archive_replace import LockedFile
import archive_closed as ac
from io_magic import magic_read


def inherited_storage_helper():
    """Use the exact existing storage helper with a synthetic retained parent."""
    path = BASE / 'overhead-c64-20261105/run.py'
    source = path.read_text('utf-8')
    node = next(node for node in ast.parse(source).body
                if isinstance(node, ast.FunctionDef)
                and node.name == 'archive_own_closed')
    namespace = dict(read=lambda p: json.loads(Path(p).read_text('utf-8')),
                     save=ac.save, sha=ac.digest, LockedFile=LockedFile,
                     psutil=psutil, hashlib=hashlib, gzip=gzip, shutil=shutil)
    exec(compile(ast.get_source_segment(source, node),
                 str(path) + '::synthetic-fixture', 'exec'), namespace)
    return namespace['archive_own_closed']


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.storage_helper = staticmethod(inherited_storage_helper())
        child = subprocess.Popen(
            [sys.executable, '-B', '-c', 'import time; time.sleep(.1)'],
            creationflags=subprocess.CREATE_NO_WINDOW)
        cls.dead = {'pid': child.pid,
                    'create_time': psutil.Process(child.pid).create_time(),
                    'name': 'synthetic-closed-producer', 'stopped': True}
        if child.wait(timeout=10) != 0:
            raise RuntimeError('Synthetic producer did not exit cleanly')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='archive-fixture-', dir=HERE)
        self.base = Path(self.temp.name)
        self.root = self.base / 'l32fx/a01'
        self.stack = self.root / 'c032/native-stack'
        self.storage = self.stack / 'dependencies/qdrant-storage'
        self.storage.mkdir(parents=True)
        self.batch = self.root / 'batches/c032-direct'
        self.marker = self.batch / 'artifacts/native-record-end-v1'
        self.marker.mkdir(parents=True)
        identities = self.batch / 'artifacts/native-service-identity-v1'
        identities.mkdir(parents=True)
        ac.save(identities / 'closed.json', self.dead)
        ac.save(self.stack / 'role-closed.json',
                {'closed': True, 'processes': [self.dead],
                 'surviving_owned_pids': [], 'error': None})
        self.payload = '{"session_id":"合成","complete":true}\n'.encode('utf-8') * 5
        self.files = [self.storage / 'closed.db',
                      self.batch / 'resources.jsonl',
                      self.batch / 'live-inventory-history.jsonl',
                      self.marker / 'processor.jsonl',
                      self.root / 'c032/aggregate-inventory.jsonl']
        for path in self.files:
            path.write_bytes(self.payload)
        self.identities = {str(path): path.stat() for path in self.files}
        self.parent = SimpleNamespace(
            run=SimpleNamespace(archive_own_closed=self.storage_helper))
        self.module_file = patch.object(
            ac, '__file__',
            str(self.base / 'suite/runner-src/archive_closed.py'))
        self.module_file.start()

    def tearDown(self):
        self.module_file.stop()
        self.temp.cleanup()

    def test_actual_manifest_roundtrip_and_identity_without_c30_duplicates(self):
        self.assertFalse((self.batch / 'matrix-integrity-verification.json').exists())
        self.assertFalse((self.batch / 'backend-cost-verification.json').exists())
        entries = ac.archive(self.parent, self.root, self.stack)
        self.assertEqual(len(entries), len(self.files))
        for path in self.files:
            self.assertFalse(path.exists())
            archive = path.with_name(path.name + '.gz')
            self.assertEqual(gzip.decompress(archive.read_bytes()), self.payload)
            self.assertEqual(magic_read(archive), self.payload.decode('utf-8'))
        mapping = json.loads((self.root / 'tool-evidence-restore-map.json').read_text())
        self.assertTrue(mapping['roundtrip_verified'])
        self.assertEqual(len(mapping['entries']), 4)
        for entry in mapping['entries']:
            stat = self.identities[entry['source']]
            self.assertEqual(entry['source_file_id'], [stat.st_dev, stat.st_ino])
            self.assertEqual(entry['source_bytes'], len(self.payload))
            self.assertEqual(entry['source_mtime_ns'], stat.st_mtime_ns)
            self.assertEqual(entry['source_sha256'], entry['restored_sha256'])
            self.assertEqual(entry['archive_sha256'], ac.digest(entry['archive']))
        receipt = json.loads((self.root / 'closed-archive-receipt.json').read_text())
        self.assertTrue(receipt['passed'])
        self.assertFalse(receipt['obsolete_C30_JSON_required'])
        self.assertEqual(len(receipt['process_identities']), 2)
        storage_map = json.loads((self.root / 'restore-map.json').read_text())
        self.assertEqual(len(storage_map['entries']), 1)

    def test_live_producer_rejected_without_mutation(self):
        ac.save(self.stack / 'role-closed.json',
                {'closed': True, 'processes': [
                    {'pid': os.getpid(), 'create_time': psutil.Process().create_time()}],
                 'surviving_owned_pids': [], 'error': None})
        with self.assertRaisesRegex(RuntimeError, 'still alive'):
            ac.archive(self.parent, self.root, self.stack)
        self.assertTrue(all(path.exists() for path in self.files))
        self.assertFalse((self.root / 'closed-archive-receipt.json').exists())

    def test_live_native_child_rejected(self):
        witness = self.batch / 'artifacts/native-service-identity-v1/live.json'
        ac.save(witness, {'pid': os.getpid(),
                          'create_time': psutil.Process().create_time()})
        with self.assertRaisesRegex(RuntimeError, 'still alive'):
            ac.archive(self.parent, self.root, self.stack)
        self.assertTrue(all(path.exists() for path in self.files))

    def test_wrong_campaign_and_outside_stack_rejected(self):
        outsider = self.base / 'outside'
        outsider.mkdir()
        with self.assertRaisesRegex(ValueError, 'ownership'):
            ac.archive(self.parent, self.root, outsider)
        with self.assertRaisesRegex(ValueError, 'ownership'):
            ac.archive(self.parent, outsider, outsider)
        self.assertTrue(all(path.exists() for path in self.files))

    def test_already_compressed_and_recovered_magic(self):
        compressed = self.marker / 'processor.jsonl'
        compressed.write_bytes(gzip.compress(self.payload))
        frozen = compressed.read_bytes()
        entries = ac.archive(self.parent, self.root, self.stack)
        self.assertEqual(len(entries), len(self.files) - 1)
        self.assertEqual(compressed.read_bytes(), frozen)
        self.assertEqual(magic_read(compressed), self.payload.decode('utf-8'))
        restored = self.root / 'restored-original-name.jsonl'
        restored.write_bytes((self.batch / 'resources.jsonl.gz').read_bytes())
        self.assertEqual(magic_read(restored), self.payload.decode('utf-8'))


if __name__ == '__main__':
    unittest.main(verbosity=2)
