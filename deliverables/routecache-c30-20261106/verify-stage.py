"""Verify the published B24 gateway source, optional overlays and aggregate C30 metrics."""
import hashlib
import json
from pathlib import Path

stage = Path(__file__).resolve().parent
repo = stage.parents[1]
source = json.loads((stage / "source-identities.json").read_text(encoding="utf-8"))
evidence = json.loads((stage / "evidence/source-digests.json").read_text(encoding="utf-8"))

def check(path, expected, *, normalize=False):
    raw = path.read_bytes()
    if normalize:
        raw = raw.replace(b"\r\n", b"\n")
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected:
        raise SystemExit(f"SHA-256 mismatch: {path.relative_to(repo)}")

for name, digest in source["baseline_git_blobs_sha256"].items():
    check(repo / name, digest, normalize=True)
for name, digest in source["published_experimental_patches_sha256"].items():
    check(stage / "variants" / name, digest, normalize=True)
csv_path = stage / "evidence/c30-metrics.csv"
# The published CSV is a text artifact; its registered hash uses LF line endings.
check(csv_path, evidence["aggregate_file"]["sha256"], normalize=True)
print(f"OK: {len(source['baseline_git_blobs_sha256'])} source files, 2 patches and C30 metrics.")
