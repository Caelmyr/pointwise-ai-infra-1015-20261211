from hashlib import sha256
from random import Random

from ..packet.contracts import Kind
from ..packet.service import encode
from ..seal.contracts import MARK
from .contracts import LAYOUT, Workload


def page_of(stream, index):
    return bytes([stream]) + index.to_bytes(3, 'big') + b'KVv1'


def generate(spec, *, first_stream=1, generation=1, duplicate_at=None):
    if first_stream + spec.streams > 256:
        raise ValueError('too many stream IDs')
    markers = set(spec.intermediate) | {spec.pages}
    for stream in range(first_stream, first_stream + spec.streams):
        check = sha256()
        yield encode(Kind.OPEN, stream, generation, LAYOUT.encode())
        for index in range(spec.pages):
            page = page_of(stream, index)
            check.update(sha256(page).digest())
            payload_index = index if index != duplicate_at else index - 1
            yield encode(Kind.PAGE, stream, payload_index, page_of(stream, payload_index))
            position = index + 1
            if position in markers:
                yield encode(Kind.SEAL, stream, generation, MARK.pack(position, check.digest()))
        yield encode(Kind.CLOSE, stream, generation)


def paired(gap=False):
    first = generate(Workload(4, intermediate=(2,)), duplicate_at=3 if gap else None)
    second = generate(Workload(2), first_stream=2)
    return b''.join((*first, *second))


def irregular(data, seed, maximum):
    if maximum < 1:
        raise ValueError('invalid split maximum')
    random = Random(seed)
    cursor = 0
    while cursor < len(data):
        width = random.randrange(1, maximum + 1)
        yield data[cursor:cursor + width]
        cursor += width
