"""Verify only this published package; no services or benchmark runs."""
from pathlib import Path
import hashlib
import json
import re
from urllib.parse import unquote, urlsplit

root = Path(__file__).resolve().parent
manifest = json.loads((root / 'manifest.json').read_text('utf-8'))
for name, entry in manifest['files'].items():
    path = root / name
    raw = path.read_bytes().replace(b'\r\n', b'\n')
    if hashlib.sha256(raw).hexdigest() != entry['canonical_lf_sha256']:
        raise SystemExit('SHA256 mismatch: ' + name)
    if path.suffix.lower() == '.md':
        for target in re.findall(r'(?<!!)\[[^\]]+\]\(([^)]+)\)', raw.decode('utf-8')):
            target = target.strip('<>')
            if urlsplit(target).scheme or target.startswith('#'):
                continue
            linked = (path.parent / unquote(target.split('#', 1)[0])).resolve()
            if not linked.is_relative_to(root) or not linked.exists():
                raise SystemExit('Broken package link: ' + name + ' -> ' + target)
print('OK: %d published files; %s' % (len(manifest['files']), manifest['publication_state']))
