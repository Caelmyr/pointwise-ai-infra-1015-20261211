from hashlib import sha256
from random import Random

from ..packet.contracts import Kind
from ..packet.service import encode, encode_genpage
from ..seal.contracts import MARK
from .contracts import LAYOUT, Workload


def page_of(stream, index):
    return bytes([stream]) + index.to_bytes(3, 'big') + b'KVv1'


def gen2_page(index):
    return b'G2' + index.to_bytes(2, 'big') + b'KVv2'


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


def generation_replay():
    """Type-5 scenario exercising fill/replay/conflict/foreign classification.

    Stream 1 first completes generation 1 with verified seals at pages 2 and 4
    and closes. A new OPEN starts generation 2; type-5 pages then carry both
    current-generation and stale generation-1 identities, including a late
    gen-1 historical retransmission that arrives after the new OPEN.
    """
    frames = []
    stream = 1
    gen1 = 1
    frames.append(encode(Kind.OPEN, stream, gen1, LAYOUT.encode()))
    pages1 = [page_of(stream, index) for index in range(4)]
    for index in range(2):
        frames.append(encode(Kind.PAGE, stream, index, pages1[index]))
    digest2 = sha256(b''.join(sha256(page).digest() for page in pages1[:2])).digest()
    frames.append(encode(Kind.SEAL, stream, gen1, MARK.pack(2, digest2)))
    for index in range(2, 4):
        frames.append(encode(Kind.PAGE, stream, index, pages1[index]))
    digest4 = sha256(b''.join(sha256(page).digest() for page in pages1)).digest()
    frames.append(encode(Kind.SEAL, stream, gen1, MARK.pack(4, digest4)))
    frames.append(encode(Kind.CLOSE, stream, gen1))

    gen2 = 2
    frames.append(encode(Kind.OPEN, stream, gen2, LAYOUT.encode()))
    q0, q1 = gen2_page(0), gen2_page(1)
    frames.append(encode_genpage(stream, 0, gen2, q0))          # genuine fill
    frames.append(encode_genpage(stream, 0, gen2, q0))          # identical resend
    frames.append(encode_genpage(stream, 1, gen2, q1))          # genuine fill
    frames.append(encode_genpage(stream, 1, gen1, pages1[1]))   # stale gen-1 replay after new OPEN
    frames.append(encode_genpage(stream, 1, gen2, b'conflict')) # conflicting current-gen bytes
    frames.append(encode_genpage(stream, 2, gen1, pages1[2]))   # archived gen-1 replay
    frames.append(encode_genpage(stream, 7, 9, b'foreign!'))   # unknown generation
    digest1g2 = sha256(sha256(q0).digest()).digest()
    frames.append(encode(Kind.SEAL, stream, gen2, MARK.pack(1, digest1g2)))
    frames.append(encode(Kind.CLOSE, stream, gen2))
    return b''.join(frames)


def irregular(data, seed, maximum):
    if maximum < 1:
        raise ValueError('invalid split maximum')
    random = Random(seed)
    cursor = 0
    while cursor < len(data):
        width = random.randrange(1, maximum + 1)
        yield data[cursor:cursor + width]
        cursor += width
