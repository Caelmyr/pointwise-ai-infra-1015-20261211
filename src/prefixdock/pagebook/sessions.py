from dataclasses import dataclass, field

from .contracts import MAX_PAGES, Page, TensorLayout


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
    closed: bool = False

    def store(self, block):
        if len(block.payload) != self.layout.page_bytes or not 0 <= block.number < MAX_PAGES:
            raise ValueError('invalid page dimensions or position')
        page = Page.of(block)
        prior = self.pages.get(page.position)
        if prior is not None:
            if prior.checksum == page.checksum:
                self.duplicate_count += 1
                return prior
            self.conflicts.add(page.position)
            raise ValueError('position has conflicting bytes')
        self.pages[page.position] = page
        while self.next_contiguous in self.pages:
            self.next_contiguous += 1
        return page

    def missing(self, stop):
        if not 0 <= stop <= MAX_PAGES:
            raise ValueError('invalid position limit')
        return [index for index in range(stop) if index not in self.pages]


class SessionBook:
    def __init__(self):
        self.sessions = {}
        self.epochs = {}

    def open(self, block):
        if block.number == 0 or block.number <= self.epochs.get(block.stream, 0):
            raise ValueError('stream generation must advance')
        scope = TensorLayout.decode(block.payload)
        state = Session(block.stream, block.number, scope, block.start)
        self.sessions[block.stream] = state
        self.epochs[block.stream] = block.number
        return state

    def require(self, stream):
        state = self.sessions.get(stream)
        if state is None or state.closed:
            raise ValueError('stream has no active session')
        return state

    def close(self, block):
        state = self.require(block.stream)
        if block.number != state.generation or block.payload:
            raise ValueError('close refers to the wrong session')
        state.closed = True
        return state
