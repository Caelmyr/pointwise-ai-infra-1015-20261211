from dataclasses import dataclass

from ..pagebook.contracts import TensorLayout

LAYOUT = TensorLayout('atlas', 'tile-1', 8)


@dataclass(frozen=True)
class Workload:
    pages: int
    streams: int = 1
    intermediate: tuple[int, ...] = ()

    def __post_init__(self):
        if not 1 <= self.pages <= 16384 or not 1 <= self.streams <= 32:
            raise ValueError('fixture range exceeded')
        if tuple(sorted(set(self.intermediate))) != self.intermediate:
            raise ValueError('marks must be distinct and increasing')
        if any(not 1 <= position < self.pages for position in self.intermediate):
            raise ValueError('mark outside fixture')

    def shape(self):
        return {'pages': self.pages, 'streams': self.streams,
                'seals_per_stream': len(self.intermediate) + 1, 'width': LAYOUT.page_bytes}
