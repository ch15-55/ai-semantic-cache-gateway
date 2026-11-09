"""Same full request/work gates; native concurrency64 instead of30."""
import hashlib
from pathlib import Path
path=Path(__file__).resolve().parent.parent/'heterogeneous-c30-20261105/verify.py'
assert hashlib.sha256(path.read_bytes()).hexdigest()=='94b10dfc0aef810495734bd0431b214642787cca7486948bdd96b22c1bafe987'
source=path.read_text('utf-8').replace('C30','C64').replace('concurrency=30','concurrency=64')
source=source.replace('(30,)','(64,)').replace('(6000, 30,','(6000, 64,')
exec(compile(source,str(path)+'::same-gates-C64','exec'),globals())
