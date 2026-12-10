from collections import Counter, deque
from dataclasses import asdict

from ..packet.contracts import Kind
from .contracts import (EVENT_CAP, MAX_PAGES, OUTCOME_CONFLICT,
                         OUTCOME_FOREIGN, OUTCOME_REPLAY, GenPageReceipt,
                         PageEvent)
from .sessions import SessionBook, parse_genpage


class PageBook:
    def __init__(self, event_cap=EVENT_CAP):
        if not 0 <= event_cap <= 10000:
            raise ValueError('invalid event sample budget')
        self.book = SessionBook()
        self.event_cap = event_cap
        self.events = deque(maxlen=event_cap)
        self.outcomes = Counter()

    def _record(self, block, outcome, page_generation, position,
                checksum=None, detail=None):
        self.outcomes[outcome] += 1
        current = self.book.current(block.stream)
        arrival_generation = current.generation if current is not None else None
        self.events.append(PageEvent(
            stream=block.stream, position=position, outcome=outcome,
            page_generation=page_generation, arrival_generation=arrival_generation,
            checksum=checksum, start=block.start, stop=block.stop, detail=detail))

    def apply(self, frame):
        match frame.kind:
            case Kind.OPEN:
                return self.book.open(frame)
            case Kind.PAGE:
                state = self.book.require(frame.stream)
                try:
                    outcome, page = state.store(frame)
                except ValueError as exc:
                    if str(exc) == 'position has conflicting bytes':
                        self._record(frame, OUTCOME_CONFLICT, state.generation, frame.number)
                    raise
                self._record(frame, outcome, state.generation, frame.number, page.checksum)
                return page
            case Kind.GENPAGE:
                return self.apply_genpage(frame)
            case Kind.CLOSE:
                return self.book.close(frame)
            case _:
                raise ValueError('unexpected pagebook operation')

    def apply_genpage(self, block):
        generation, page_bytes = parse_genpage(block.payload)
        if not 0 <= block.number < MAX_PAGES:
            raise ValueError('invalid page position')
        current = self.book.current(block.stream)
        live = (current is not None and not current.closed
                and current.generation == generation)
        if live:
            try:
                outcome, page = current.store_page(
                    block.number, page_bytes, block.start, block.stop)
            except ValueError as exc:
                if str(exc) == 'position has conflicting bytes':
                    self._record(block, OUTCOME_CONFLICT, generation, block.number)
                raise
            self._record(block, outcome, generation, block.number, page.checksum)
            return GenPageReceipt(outcome, generation, block.number, page)
        # The embedded generation is not the live session: classify against any
        # retained generation state, but never mutate live continuity evidence.
        target = self.book.locate_generation(block.stream, generation)
        detail = 'foreign_generation'
        checksum = None
        if target is not None:
            outcome, note = target.classify_archived(block.number, page_bytes)
            detail = note or detail
            if outcome == OUTCOME_REPLAY:
                checksum = target.pages[block.number].checksum
            elif outcome == OUTCOME_CONFLICT:
                # An archived conflict is recorded as a classification event;
                # the sealed bytes and their shorter prefix stay untouched.
                checksum = target.pages.get(block.number).checksum \
                    if block.number in target.pages else None
                self._record(block, OUTCOME_CONFLICT, generation, block.number,
                             checksum, detail)
                return GenPageReceipt(OUTCOME_CONFLICT, generation, block.number, None)
        self._record(block, OUTCOME_FOREIGN, generation, block.number, checksum, detail)
        return GenPageReceipt(OUTCOME_FOREIGN, generation, block.number, None)

    def classification(self):
        return {'outcomes': dict(self.outcomes),
                'events': [asdict(event) for event in self.events]}

    def catalog(self):
        """One descriptor per retained page (live and archived generations).

        Unlike embedding page ranges in every seal row, this catalog is sized
        by the number of distinct pages actually received; a position query
        joins the entries with ``position < sealed page count``.
        """
        states = {}
        for state in self.book.sessions.values():
            states[(state.stream, state.generation)] = state
        for key, state in self.book.archives.items():
            states[key] = state
        catalog = []
        for stream, generation in sorted(states):
            state = states[(stream, generation)]
            for position in sorted(state.pages):
                page = state.pages[position]
                catalog.append({'stream': stream, 'generation': generation,
                                 'position': position, 'checksum': page.checksum,
                                 'start': page.start, 'stop': page.stop,
                                 'conflicted': position in state.conflicts})
        return catalog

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
