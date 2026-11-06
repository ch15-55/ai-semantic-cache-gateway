"""All evidence readers use bytes, never an extension, to select gzip."""
from pathlib import Path
import gzip
def magic_open(path):
    path=Path(path)
    with path.open('rb') as f:compressed=f.read(2)==b'\x1f\x8b'
    return gzip.open(path,'rt',encoding='utf-8-sig') if compressed else path.open(encoding='utf-8-sig')
def magic_read(path):
    with magic_open(path) as f:return f.read()
