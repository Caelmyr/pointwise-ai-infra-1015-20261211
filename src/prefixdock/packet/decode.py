from zlib import crc32

from .contracts import Block, CHECKSUM, Corruption, HEADER, Kind, MAX_BODY, SYNC


class Decoder:
    def __init__(self, max_body=MAX_BODY):
        if not 1 <= max_body <= MAX_BODY:
            raise ValueError('invalid body budget')
        self.max_body = max_body
        self.payload = bytearray()
        self.mode = 'header'
        self.offset = 0
        self.needed = HEADER.size
        self.staged = None
        self.closed = False
        self.peak_bytes = 0

    def read(self, view):
        if self.closed:
            raise ValueError('decoder is closed')
        position = 0
        while position < len(view):
            count = min(len(view) - position, self.needed - len(self.payload))
            self.payload.extend(view[position: position + count])
            position += count
            self.offset += count
            self.peak_bytes = max(self.peak_bytes, len(self.payload))
            if len(self.payload) == self.needed:
                event = self._advance()
                if event is not None:
                    yield event

    def _advance(self):
        raw = bytes(self.payload)
        if self.mode == 'header':
            magic, length, kind, stream, seq = HEADER.unpack(raw)
            if magic != SYNC or length > self.max_body or stream == 0:
                self.closed = True
                raise ValueError(f'invalid packet header at {self.offset - HEADER.size}')
            self.payload.clear()
            self.staged = (raw, kind, stream, seq)
            self.needed = length + CHECKSUM.size
            self.mode = 'body'
            return None
        header, kind, stream, seq = self.staged
        start = self.offset - len(header) - len(raw)
        data, checksum = raw[:-CHECKSUM.size], raw[-CHECKSUM.size:]
        self.payload.clear()
        self.needed = HEADER.size
        self.mode = 'header'
        self.staged = None
        if CHECKSUM.unpack(checksum)[0] != crc32(data, crc32(header)):
            return Corruption(start, self.offset, 'crc')
        if kind not in Kind._value2member_map_:
            return Corruption(start, self.offset, 'kind')
        return Block(Kind(kind), stream, seq, data, start, self.offset)

    def finish(self):
        if self.closed:
            return None
        self.closed = True
        size = len(self.payload)
        if self.mode == 'body':
            size += HEADER.size
        self.payload.clear()
        if size:
            return Corruption(self.offset - size, self.offset, 'truncated')
        return None
