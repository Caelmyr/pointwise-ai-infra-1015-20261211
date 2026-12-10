from dataclasses import asdict

from .contracts import MARK, MAX_PAGES, Prefix, merkle_input


class CursorGrid:
    def __init__(self, export, max_marks=4096):
        if max_marks < 1:
            raise ValueError('invalid seal limit')
        self.export = export
        self.max_marks = max_marks
        self.rows = {}

    def candidate(self, block, session):
        if len(block.payload) != MARK.size or block.number != session.generation:
            raise ValueError('seal generation or structure mismatch')
        length, reported = MARK.unpack(block.payload)
        if not 1 <= length <= MAX_PAGES:
            raise ValueError('seal position outside supported range')
        if length > session.next_contiguous or any(index < length for index in session.conflicts):
            raise ValueError('seal does not cover a unique contiguous prefix')
        page_rows = [session.pages[index] for index in range(length)]
        if merkle_input(page_rows) != reported:
            raise ValueError('seal digest mismatch')
        key = session.stream, session.generation, length
        previous = self.rows.get(key)
        if previous is not None:
            return previous
        if len(self.rows) == self.max_marks:
            raise ValueError('seal limit exceeded')
        result = Prefix(self.export, session.stream, session.generation, length, reported.hex(),
                        session.layout, session.opening, block.stop)
        self.rows[key] = result
        return result

    def latest(self):
        current = {}
        for (stream, generation, pages), row in self.rows.items():
            if stream not in current or (generation, pages) > (current[stream].generation, current[stream].pages):
                current[stream] = row
        return [asdict(current[stream]) for stream in sorted(current)]

    def positions(self):
        """Every independently verified seal position, in stable order."""
        return self.audit()

    def audit(self):
        return [asdict(self.rows[key]) for key in sorted(self.rows)]

    def evidence_window(self, stream, generation, page_count):
        try:
            row = self.rows[stream, generation, page_count]
        except KeyError as exc:
            raise ValueError('no evidence for requested prefix') from exc
        return {'start': row.start, 'stop': row.stop, 'digest': row.digest}
