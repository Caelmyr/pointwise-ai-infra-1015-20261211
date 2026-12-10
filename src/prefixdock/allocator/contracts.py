from dataclasses import dataclass

from ..pagebook.contracts import checked_id


@dataclass(frozen=True)
class Ticket:
    job: str
    pages: int
    start: int
    proof: str
    counter: int

    def __post_init__(self):
        checked_id(self.job)
        if not 1 <= self.pages <= 16384 or self.start < 0 or self.counter < 1:
            raise ValueError('invalid slot allocation')
        if len(self.proof) != 64 or len(bytes.fromhex(self.proof)) != 32:
            raise ValueError('invalid prefix proof')

    @property
    def stop(self):
        return self.start + self.pages


def first_span(used, pages, capacity):
    cursor = 0
    for left, right in used:
        if right <= left or left < cursor or right > capacity:
            raise ValueError('allocator slot map inconsistent')
        if cursor + pages <= left:
            return cursor
        cursor = right
    if cursor + pages <= capacity:
        return cursor
    raise ValueError('no contiguous page range available')
