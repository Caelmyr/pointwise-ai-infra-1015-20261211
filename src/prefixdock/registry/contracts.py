from dataclasses import dataclass
from hashlib import sha256
import json

from ..pagebook.contracts import checked_id
from ..seal.contracts import Prefix


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


@dataclass(frozen=True)
class Export:
    key: str
    payload: bytes
    digest: str

    @classmethod
    def prepare(cls, report):
        key = checked_id(report['export'])
        for raw in report['latest']:
            if Prefix.from_dict(raw).export != key:
                raise ValueError('foreign candidate in report')
        for raw in report.get('positions', ()):
            if raw.get('export') != key:
                raise ValueError('foreign position in report')
        payload = canonical(report)
        return cls(key, payload, sha256(payload).hexdigest())

    def document(self):
        if sha256(self.payload).hexdigest() != self.digest:
            raise ValueError('export record corrupted')
        report = json.loads(self.payload)
        if report['export'] != self.key:
            raise ValueError('registry identity mismatch')
        return report
