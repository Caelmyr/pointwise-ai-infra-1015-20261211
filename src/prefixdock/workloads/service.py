from math import ceil
from time import perf_counter
import tracemalloc

from ..packet.service import frame_index
from ..restore.contracts import Request
from ..seal.service import analyze
from .contracts import LAYOUT, Workload
from .producer import generate, generation_replay, irregular, paired


def write_example(path, with_gap=False, with_gen=False):
    if with_gen:
        page_stream = generation_replay()
    else:
        page_stream = paired(with_gap)
    with open(path, 'xb') as handle:
        handle.write(page_stream)
    return {'path': str(path), 'bytes': len(page_stream), 'records': len(frame_index([page_stream]))}


def demo(registry, restorer):
    example = 'example'
    report = registry.ingest(example, [paired()])
    candidates = [Request('workerA', example, 1, LAYOUT), Request('workerB', example, 2, LAYOUT)]
    matrix = restorer.matrix(candidates)
    grants = []
    errors = []
    for item in candidates:
        try:
            grant = restorer.handoff(item)
        except ValueError as exc:
            errors.append({'job': item.job, 'reason': str(exc)})
        else:
            grants.append(grant)
    return {'frames': report['stats']['frames'], 'demand': matrix['demand'],
            'grants': grants, 'denied': errors, 'pool': restorer.pool.audit()}


def fuzz(runs, seed):
    if not 1 <= runs <= 1000:
        raise ValueError('invalid fuzz size')
    examples = [paired(), paired(True)]
    for payload in examples:
        expected = analyze('sample', [payload])
        if expected != analyze('sample', (bytes([b]) for b in payload)):
            raise AssertionError('one-byte verification mismatch')
        for turn in range(runs):
            if expected != analyze('sample', irregular(payload, seed + turn, 49)):
                raise AssertionError('irregular split verification mismatch')
    return {'equivalent_runs': len(examples) * (runs + 1), 'seed': seed}


def bench(count, repeats):
    profile = Workload(count)
    if not 1 <= repeats <= 20:
        raise ValueError('invalid repeat count')
    durations = []
    tracemalloc.start()
    try:
        for _ in range(repeats):
            start = perf_counter()
            latest = analyze('bench', generate(profile))
            durations.append(perf_counter() - start)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    return {'pages': count, 'results': latest['latest'][0]['pages'], 'repeat': repeats, 'peak_bytes': peak,
            'pages_per_second': count * repeats / sum(durations),
            'p95_ms': 1000 * sorted(durations)[ceil(.95 * repeats) - 1]}


def truncations(positions):
    payload = paired()
    limit = len(payload)
    grid = []
    for stop in positions:
        if not 0 <= stop <= limit:
            raise ValueError('test cut outside data')
        left = analyze('cut', [payload[:stop]])
        right = analyze('cut', irregular(payload[:stop], stop, 14))
        if left != right:
            raise AssertionError('truncated file changed under different cuts')
        grid.append({'stop': stop, 'frames': left['stats'].get('frames', 0),
                     'errors': left['stats'].get('faults', 0),
                     'cursors': [row['pages'] for row in left['latest']]})
    return grid


def layers(count, streams):
    fixture = Workload(count, streams)
    report = analyze('probe', generate(fixture))
    return {'shape': fixture.shape(), 'received': report['stats'].get('page', 0),
            'usable': sum(choice['pages'] for choice in report['latest'])}


def fixed_cut(chunks, seed, ceiling):
    sample = b''.join(chunks)
    expected = frame_index([sample])
    actual = frame_index(irregular(sample, seed, ceiling))
    if expected != actual:
        raise AssertionError('frame index changed')
    return {'bytes': len(sample), 'frames': len(actual), 'seed': seed}
