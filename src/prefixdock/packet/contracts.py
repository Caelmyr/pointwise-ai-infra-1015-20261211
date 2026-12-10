from dataclasses import dataclass
from enum import IntEnum
from struct import Struct

SYNC = b'KV\xc2\x81'
HEADER = Struct('>4sHBBI')
CHECKSUM = Struct('>I')
MAX_BODY = 8192


class Kind(IntEnum):
    OPEN = 1
    PAGE = 2
    SEAL = 3
    CLOSE = 4


@dataclass(frozen=True)
class Block:
    kind: Kind
    stream: int
    number: int
    payload: bytes
    start: int
    stop: int

    def __post_init__(self):
        if not 1 <= self.stream <= 255 or not 0 <= self.number < 2**32:
            raise ValueError('invalid wire identity')
        if self.start < 0 or self.stop - self.start != HEADER.size + len(self.payload) + CHECKSUM.size:
            raise ValueError('invalid block extent')


@dataclass(frozen=True)
class Corruption:
    start: int
    stop: int
    reason: str

    @property
    def skipped(self):
        return self.stop - self.start
