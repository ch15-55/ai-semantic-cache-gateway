"""Bounded, lossless native-process log capture; no benchmark traffic generation."""
import gzip
import hashlib
from pathlib import Path
import threading


class LogCapture:
    def __init__(self, source, destination):
        self.source = source
        self.destination = Path(destination)
        self.decoded_bytes = 0
        self.digest = hashlib.sha256()
        self.error = None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            with self.destination.open('xb') as raw:
                with gzip.GzipFile(filename='', fileobj=raw, mode='wb', compresslevel=6, mtime=0) as compressed:
                    while chunk := self.source.read(65536):
                        self.decoded_bytes += len(chunk)
                        self.digest.update(chunk)
                        compressed.write(chunk)
        except Exception as error:
            self.error = repr(error)
        finally:
            self.source.close()

    def finish(self):
        self.thread.join(timeout=5)
        result = self.status()
        if result['alive'] or result['error']:
            raise RuntimeError(f'Log capture incomplete: {result}')
        return result

    def status(self):
        return {'path': str(self.destination), 'decoded_bytes': self.decoded_bytes,
                'decoded_sha256': self.digest.hexdigest(), 'alive': self.thread.is_alive(),
                'error': self.error, 'encoding': 'gzip', 'compression_level': 6, 'buffer_bytes': 65536}
