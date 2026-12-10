from dataclasses import dataclass
from enum import IntEnum
from struct import Struct

SYNC = b'KV\xc2\x81'
HEADER = Struct('>4sHBBI')
CHECKSUM = Struct('>I')
GENERATION_PREFIX = Struct('>I')
MAX_BODY = 8192
GENERATION_PREFIX_SIZE = GENERATION_PREFIX.size


class Kind(IntEnum):
    OPEN = 1
    PAGE = 2
    SEAL = 3
    CLOSE = 4
    # Generation-bearing page: header number is the local position; the payload
    # starts with an unsigned big-endian generation followed by a PAGE-sized
    # tensor page. The generation may refer to an older stream generation whose
    # retransmission arrives after a newer OPEN.
    GENPAGE = 5
    # Compatibility aliases for the same wire type 5.
    GEN_PAGE = 5
    GENERATION_PAGE = 5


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
