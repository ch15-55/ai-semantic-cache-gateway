"""Bounded full rescan for witnessed, owned RocksDB compaction log removal."""
import os
from pathlib import Path
import re

from live_inventory_retry_v2 import LiveInventory as Parent, _plain


class LiveInventory(Parent):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._append({'event': 'compaction_witness_extension',
            'pattern': 'collections/<owned>/<decimal-shard>/segments/<UUID>/payload_index/<six-digits>.log',
            'same_prescan_witness_parent_identity_and_retry_budgets': True})

    def _witnesses(self):
        result = super()._witnesses()
        for root in self.allowed:
            collections = root / 'collections'
            parents = (*self.allowed_chains[root], (collections, _plain(collections, True)))
            for collection in collections.iterdir():
                if not collection.is_dir():
                    continue
                cp = (*parents, (collection, _plain(collection, True)))
                for shard in collection.iterdir():
                    if not shard.name.isdecimal() or not shard.is_dir():
                        continue
                    segments = shard / 'segments'
                    try:
                        sp = (*cp, (shard, _plain(shard, True)), (segments, _plain(segments, True)))
                    except FileNotFoundError:
                        continue
                    for segment in segments.iterdir():
                        if re.fullmatch(r'[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}', segment.name) is None:
                            continue
                        payload = segment / 'payload_index'
                        try:
                            pp = (*sp, (segment, _plain(segment, True)), (payload, _plain(payload, True)))
                            with os.scandir(payload) as entries:
                                for entry in entries:
                                    if re.fullmatch(r'[0-9]{6}\.log', entry.name) is None:
                                        continue
                                    path = Path(entry.path)
                                    try:
                                        identity = _plain(path, False)
                                    except FileNotFoundError:
                                        continue
                                    result[path] = {'file_identity': identity, 'parents': pp}
                        except FileNotFoundError:
                            continue  # No witness: any later inventory error still fails closed.
        return result
