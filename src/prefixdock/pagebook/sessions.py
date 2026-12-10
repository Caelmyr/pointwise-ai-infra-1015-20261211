from dataclasses import dataclass, field
from hashlib import sha256

from ..packet.contracts import GENERATION_PREFIX
from .contracts import (MAX_PAGES, OUTCOME_CONFLICT, OUTCOME_FILL,
                         OUTCOME_FOREIGN, OUTCOME_REPLAY, Page, TensorLayout)


@dataclass
class Session:
    stream: int
    generation: int
    layout: TensorLayout
    opening: int
    pages: dict[int, Page] = field(default_factory=dict)
    conflicts: set[int] = field(default_factory=set)
    next_contiguous: int = 0
    duplicate_count: int = 0
    fill_count: int = 0
    closed: bool = False

    def store(self, block):
        """Store a legacy type-2 PAGE, which always belongs to this session."""
        return self.store_page(block.number, block.payload, block.start, block.stop)

    def store_page(self, position, page_bytes, start, stop):
        if not 0 <= position < MAX_PAGES or len(page_bytes) != self.layout.page_bytes:
            raise ValueError('invalid page dimensions or position')
        page = Page(position, sha256(page_bytes).hexdigest(), start, stop)
        prior = self.pages.get(position)
        if prior is not None:
            if prior.checksum == page.checksum:
                self.duplicate_count += 1
                return OUTCOME_REPLAY, prior
            self.conflicts.add(position)
            raise ValueError('position has conflicting bytes')
        self.pages[position] = page
        self.fill_count += 1
        while self.next_contiguous in self.pages:
            self.next_contiguous += 1
        return OUTCOME_FILL, page

    def classify_archived(self, position, page_bytes):
        """Read-only classification of a late page aimed at this generation."""
        if not 0 <= position < MAX_PAGES or len(page_bytes) != self.layout.page_bytes:
            return None, 'invalid dimensions'
        checksum = sha256(page_bytes).hexdigest()
        prior = self.pages.get(position)
        if prior is None:
            return OUTCOME_FOREIGN, 'unknown_position'
        if prior.checksum == checksum:
            return OUTCOME_REPLAY, 'archived_replay'
        self.conflicts.add(position)
        return OUTCOME_CONFLICT, 'archived_conflict'

    def missing(self, stop):
        if not 0 <= stop <= MAX_PAGES:
            raise ValueError('invalid position limit')
        return [index for index in range(stop) if index not in self.pages]


class SessionBook:
    def __init__(self):
        self.sessions = {}
        self.epochs = {}
        # Supersede/closed generations retained so type-5 historical
        # retransmissions can be classified without touching the live session.
        self.archives = {}

    def open(self, block):
        if block.number == 0 or block.number <= self.epochs.get(block.stream, 0):
            raise ValueError('stream generation must advance')
        scope = TensorLayout.decode(block.payload)
        previous = self.sessions.get(block.stream)
        if previous is not None:
            self.archives[(block.stream, previous.generation)] = previous
        state = Session(block.stream, block.number, scope, block.start)
        self.sessions[block.stream] = state
        self.epochs[block.stream] = block.number
        return state

    def require(self, stream):
        state = self.sessions.get(stream)
        if state is None or state.closed:
            raise ValueError('stream has no active session')
        return state

    def current(self, stream):
        return self.sessions.get(stream)

    def locate_generation(self, stream, generation):
        current = self.sessions.get(stream)
        if current is not None and current.generation == generation:
            return current
        return self.archives.get((stream, generation))

    def close(self, block):
        state = self.require(block.stream)
        if block.number != state.generation or block.payload:
            raise ValueError('close refers to the wrong session')
        state.closed = True
        self.archives[(block.stream, state.generation)] = state
        return state


def parse_genpage(payload):
    if len(payload) < GENERATION_PREFIX.size:
        raise ValueError('genpage payload too short')
    generation = GENERATION_PREFIX.unpack(payload[:GENERATION_PREFIX.size])[0]
    if generation < 1:
        raise ValueError('genpage generation invalid')
    return generation, payload[GENERATION_PREFIX.size:]
