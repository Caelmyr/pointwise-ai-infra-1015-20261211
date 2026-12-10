from dataclasses import dataclass
from hashlib import sha256
from struct import Struct

from ..pagebook.contracts import MAX_PAGES, TensorLayout, checked_id

MARK = Struct('>I32s')


def merkle_input(rows):
    check = sha256()
    for row in rows:
        check.update(bytes.fromhex(row.checksum))
    return check.digest()


@dataclass(frozen=True, order=True)
class Prefix:
    export: str
    stream: int
    generation: int
    pages: int
    digest: str
    layout: TensorLayout
    start: int
    stop: int

    def __post_init__(self):
        checked_id(self.export)
        if not 1 <= self.pages <= MAX_PAGES or self.generation < 1 or self.stream < 1:
            raise ValueError('invalid candidate identity')
        if len(self.digest) != 64 or len(bytes.fromhex(self.digest)) != 32 or not 0 <= self.start < self.stop:
            raise ValueError('invalid candidate evidence')

    @classmethod
    def from_dict(cls, values):
        return cls(**{**values, 'layout': TensorLayout(**values['layout'])})
