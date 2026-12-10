from dataclasses import dataclass
from hashlib import sha256
import re

_NAME = re.compile(r'[a-zA-Z][a-zA-Z0-9._-]{0,47}\Z')
MAX_PAGES = 16384
EVENT_CAP = 256

# Page-arrival classifications. ``foreign`` covers type-5 pages whose embedded
# generation is not the live session generation (including late retransmissions
# of archived generations).
OUTCOME_FILL = 'fill'
OUTCOME_REPLAY = 'replay'
OUTCOME_CONFLICT = 'conflict'
OUTCOME_FOREIGN = 'foreign'


def checked_id(value):
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise ValueError('invalid identifier')
    return value


@dataclass(frozen=True, order=True)
class TensorLayout:
    model: str
    revision: str
    page_bytes: int

    def __post_init__(self):
        checked_id(self.model)
        checked_id(self.revision)
        if not 1 <= self.page_bytes <= 8192:
            raise ValueError('page dimensions outside supported range')

    @classmethod
    def decode(cls, payload):
        try:
            model, revision, width = payload.decode('ascii').split(':')
        except ValueError as exc:
            raise ValueError('invalid layout declaration') from exc
        if not width.isdecimal() or len(width) > 4:
            raise ValueError('invalid page width')
        return cls(model, revision, int(width))

    def encode(self):
        return f'{self.model}:{self.revision}:{self.page_bytes}'.encode('ascii')


@dataclass(frozen=True)
class Page:
    position: int
    checksum: str
    start: int
    stop: int

    @classmethod
    def of(cls, block):
        return cls(block.number, sha256(block.payload).hexdigest(), block.start, block.stop)


@dataclass(frozen=True)
class PageEvent:
    """Bounded, chunk-independent record of one page-frame classification."""

    stream: int
    position: int
    outcome: str
    page_generation: int
    arrival_generation: int | None
    checksum: str | None
    start: int
    stop: int
    detail: str | None = None


@dataclass(frozen=True)
class GenPageReceipt:
    outcome: str
    generation: int
    position: int
    page: Page | None = None
