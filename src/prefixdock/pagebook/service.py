from dataclasses import asdict

from ..packet.contracts import Kind
from .sessions import SessionBook


class PageBook:
    def __init__(self):
        self.book = SessionBook()

    def apply(self, frame):
        match frame.kind:
            case Kind.OPEN:
                return self.book.open(frame)
            case Kind.PAGE:
                return self.book.require(frame.stream).store(frame)
            case Kind.CLOSE:
                return self.book.close(frame)
            case _:
                raise ValueError('unexpected pagebook operation')

    def session(self, stream):
        return self.book.require(stream)

    def status(self):
        return [self.inspect(stream, 0) for stream in sorted(self.book.sessions)]

    def inspect(self, stream, through):
        entry = self.book.sessions.get(stream)
        if entry is None:
            raise KeyError(stream)
        return {'stream': stream, 'generation': entry.generation, 'layout': asdict(entry.layout),
                'unique': len(entry.pages), 'duplicates': entry.duplicate_count,
                'contiguous': entry.next_contiguous, 'conflicts': sorted(entry.conflicts),
                'missing': entry.missing(through), 'closed': entry.closed}

    def page_receipt(self, stream, position):
        entry = self.book.sessions.get(stream)
        if entry is None or position not in entry.pages:
            raise KeyError((stream, position))
        page = entry.pages[position]
        return {'stream': stream, 'generation': entry.generation, 'conflicted': position in entry.conflicts,
                **asdict(page)}

    def coverage(self, stream):
        entry = self.book.sessions.get(stream)
        if entry is None:
            raise KeyError(stream)
        intervals = []
        for position in sorted(entry.pages.keys() - entry.conflicts):
            if intervals and intervals[-1][1] == position:
                intervals[-1][1] += 1
            else:
                intervals.append([position, position + 1])
        return {'stream': stream, 'generation': entry.generation,
                'intervals': intervals, 'conflicts': sorted(entry.conflicts)}
