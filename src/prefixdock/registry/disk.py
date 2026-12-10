from pathlib import Path
from tempfile import NamedTemporaryFile
import os

from .contracts import Export


class Directory:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _filename(self, key):
        return self.root / f'{key}.json'

    def commit(self, item):
        target = self._filename(item.key)
        with NamedTemporaryFile(dir=self.root, prefix='.stage-', delete=False) as staging:
            path = Path(staging.name)
            try:
                staging.write(item.digest.encode() + b'\n' + item.payload)
                staging.flush()
                os.fsync(staging.fileno())
            except BaseException:
                path.unlink(missing_ok=True)
                raise
        try:
            try:
                os.link(path, target)
            except FileExistsError:
                prior = self.load(item.key)
                prior.document()
                if prior.digest != item.digest:
                    raise ValueError('export already exists with another digest') from None
            else:
                descriptor = os.open(self.root, os.O_RDONLY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
        finally:
            path.unlink(missing_ok=True)

    def load(self, key):
        try:
            with self._filename(key).open('rb') as handle:
                tag = handle.readline(67).strip()
                if len(tag) != 64:
                    raise ValueError('invalid registry integrity line')
                payload = handle.read()
            return Export(key, payload, tag.decode('ascii'))
        except FileNotFoundError as exc:
            raise KeyError(key) from exc

    def keys(self):
        for path in self.root.glob('*.json'):
            if path.is_file():
                yield path.stem
