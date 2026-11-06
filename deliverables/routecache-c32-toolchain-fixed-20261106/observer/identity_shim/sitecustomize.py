"""Chain original gzip/phase observers, then lazily capture C30 identities."""
import os
from pathlib import Path
import runpy
import sys

chain = os.environ.get('ROUTECACHE_C30_SERVICE_IDENTITY_CHAIN')
if chain:
    # Preserve original initialization/error handling before adding this hook.
    runpy.run_path(chain, run_name='_rc_original_sitecustomize')

root = os.environ.get('ROUTECACHE_C30_SERVICE_IDENTITY_ROOT')
if root:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from fixed_service_identity import error_witness, install
    try:
        install(root)
    except BaseException:
        error_witness(root, 'identity_sitecustomize_install_failure')
