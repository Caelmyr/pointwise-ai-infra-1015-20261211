from pathlib import Path
from zlib import crc32

from .contracts import CHECKSUM, GENERATION_PREFIX, HEADER, Kind, MAX_BODY, SYNC
from .decode import Decoder


def frames(chunks, maximum=MAX_BODY):
    decoder = Decoder(maximum)
    for data in chunks:
        yield from decoder.read(memoryview(data))
    last = decoder.finish()
    if last is not None:
        yield last


def encode(kind, stream, number, payload=b''):
    if len(payload) > MAX_BODY or not 1 <= stream <= 255 or not 0 <= number < 2**32:
        raise ValueError('invalid frame elements')
    header = HEADER.pack(SYNC, len(payload), int(Kind(kind)), stream, number)
    return header + payload + CHECKSUM.pack(crc32(payload, crc32(header)))


def encode_genpage(stream, position, generation, page):
    if not 1 <= generation < 2**32:
        raise ValueError('invalid page generation')
    return encode(Kind.GENPAGE, stream, position, GENERATION_PREFIX.pack(generation) + page)


def read_blocks(path, width):
    if not 1 <= width <= 2**20:
        raise ValueError('block width outside supported range')
    with Path(path).open('rb') as source:
        while block := source.read(width):
            yield block


def frame_index(chunks):
    result = []
    for block in frames(chunks):
        row = {'start': block.start, 'stop': block.stop}
        if hasattr(block, 'reason'):
            row['fault'] = block.reason
        else:
            row.update(kind=block.kind.name, seq=block.number, stream=block.stream,
                       payload_bytes=len(block.payload))
        result.append(row)
    return result


def inspect_range(path, start, stop, width=4096):
    if not 0 <= start < stop or not 1 <= width <= 65536:
        raise ValueError('invalid frame inspection range')
    between = []
    for index in frames(read_blocks(path, width)):
        if index.start >= stop:
            break
        if index.stop > start:
            row = {'start': index.start, 'stop': index.stop,
                   'inside': start <= index.start and index.stop <= stop}
            row['type'] = index.reason if hasattr(index, 'reason') else index.kind.name
            between.append(row)
    return {'range': [start, stop], 'frames': between}
