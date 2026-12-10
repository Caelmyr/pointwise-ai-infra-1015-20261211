from argparse import ArgumentParser
from pathlib import Path
import json
import sys

from .allocator.service import Pool
from .api import listen
from .packet.service import frame_index, inspect_range, read_blocks
from .pagebook.contracts import TensorLayout
from .registry.service import Registry
from .restore.contracts import BatchRequest, Request
from .restore.service import Restorer
from .workloads.service import bench, demo, fuzz, layers, truncations, write_example


def run(args=None):
    parser = ArgumentParser(description='Recover sealed inference KV prefixes')
    parser.add_argument('--directory', type=Path, default=Path('.dock'))
    parser.add_argument('--capacity', type=int, default=4)
    actions = parser.add_subparsers(dest='action', required=True)
    op = actions.add_parser('ingest')
    op.add_argument('export')
    op.add_argument('file')
    op.add_argument('--chunk', type=int, default=65536)
    split = actions.add_parser('index')
    split.add_argument('file')
    split.add_argument('--chunk', type=int, default=65536)
    actions.add_parser('export').add_argument('export')
    actions.add_parser('inspect').add_argument('export')
    actions.add_parser('exports').add_argument('--after', default='')
    actions.add_parser('verify-exports')
    actions.add_parser('stats').add_argument('export')
    compare = actions.add_parser('compare')
    compare.add_argument('first')
    compare.add_argument('second')
    span = actions.add_parser('frame-range')
    span.add_argument('file')
    span.add_argument('start', type=int)
    span.add_argument('stop', type=int)
    cut = actions.add_parser('fault-replay')
    cut.add_argument('cuts', type=int, nargs='+')
    gen = actions.add_parser('layers')
    gen.add_argument('pages', type=int)
    gen.add_argument('streams', type=int)
    actions.add_parser('pool-check')
    positions = actions.add_parser('positions')
    positions.add_argument('export')
    positions.add_argument('stream', type=int, nargs='?')
    position = actions.add_parser('position')
    position.add_argument('export')
    position.add_argument('stream', type=int)
    position.add_argument('pages', type=int)
    position.add_argument('--generation', type=int, default=None)
    events = actions.add_parser('events')
    events.add_argument('export')
    for name in ('handoff', 'preview', 'verify-ticket', 'observe'):
        handoff = actions.add_parser(name)
        handoff.add_argument('job')
        handoff.add_argument('export')
        handoff.add_argument('stream', type=int)
        handoff.add_argument('--model', default='atlas')
        handoff.add_argument('--revision', default='tile-1')
        handoff.add_argument('--page-bytes', type=int, default=8)
        handoff.add_argument('--minimum', type=int, default=1)
    batch_preview = actions.add_parser('batch-preview', aliases=('preview-batch',))
    batch_preview.add_argument('request_file')
    handoff_batch = actions.add_parser(
        'handoff-batch',
        aliases=('batch', 'joint', 'multi', 'multi-handoff', 'handoff-multi',
                 'batch-handoff', 'joint-handoff', 'turn-handoff'))
    handoff_batch.add_argument('request_file')
    release = actions.add_parser('release')
    release.add_argument('job')
    release.add_argument('ticket_pos', nargs='?', type=int, default=None,
                         metavar='TICKET')
    release.add_argument('--ticket', '--counter', dest='ticket', type=int, default=None)
    actions.add_parser('pool')
    actions.add_parser('demo')
    check = actions.add_parser('fuzz')
    check.add_argument('--runs', type=int, default=10)
    check.add_argument('--seed', type=int, default=3)
    timer = actions.add_parser('bench')
    timer.add_argument('--pages', type=int, default=1000)
    timer.add_argument('--repeats', type=int, default=3)
    fixture = actions.add_parser('sample')
    fixture.add_argument('path')
    fixture_mode = fixture.add_mutually_exclusive_group()
    fixture_mode.add_argument('--gap', action='store_true')
    fixture_mode.add_argument('--gen', action='store_true')
    api = actions.add_parser('listen')
    api.add_argument('--bind', default='127.0.0.1')
    api.add_argument('--port', type=int, default=8080)
    options = parser.parse_args(args)
    try:
        value = execute(options)
    except (KeyError, ValueError, OSError) as exc:
        print(json.dumps({'error': str(exc)}), file=sys.stderr)
        return 1
    if value is not None:
        print(json.dumps(value, sort_keys=True))
    return 0


def execute(op):
    if op.action in ('batch', 'joint', 'multi', 'multi-handoff', 'handoff-multi',
                     'batch-handoff', 'joint-handoff', 'turn-handoff'):
        op.action = 'handoff-batch'
    if op.action == 'preview-batch':
        op.action = 'batch-preview'
    match op.action:
        case 'bench':
            return bench(op.pages, op.repeats)
        case 'fuzz':
            return fuzz(op.runs, op.seed)
        case 'sample':
            return write_example(op.path, op.gap, op.gen)
        case 'frame-range':
            return inspect_range(op.file, op.start, op.stop)
        case 'fault-replay':
            return truncations(op.cuts)
        case 'layers':
            return layers(op.pages, op.streams)
        case 'index':
            return frame_index(read_blocks(op.file, op.chunk))
    registry = Registry(op.directory / 'exports')
    match op.action:
        case 'ingest':
            return registry.ingest(op.export, read_blocks(op.file, op.chunk))
        case 'export':
            return registry.load(op.export)
        case 'stats':
            return registry.stats(op.export)
        case 'compare':
            return registry.diff(op.first, op.second)
        case 'inspect':
            return registry.inspect(op.export)
        case 'exports':
            return registry.listing(after=op.after)
        case 'verify-exports':
            return registry.quarantine()
        case 'positions':
            return {'export': op.export,
                    'positions': registry.positions(op.export, op.stream)}
        case 'position':
            return registry.position(op.export, op.stream, op.pages, op.generation)
        case 'events':
            return registry.classification(op.export)
    pool = Pool(op.directory / 'failover.db', op.capacity)
    restorer = Restorer(registry, pool)
    match op.action:
        case 'handoff' | 'preview' | 'verify-ticket' | 'observe':
            req = Request(op.job, op.export, op.stream, TensorLayout(op.model, op.revision, op.page_bytes), op.minimum)
            action = {'handoff': restorer.handoff, 'preview': restorer.preview, 'verify-ticket': restorer.verify,
                      'observe': restorer.session_observation}
            return action[op.action](req)
        case 'batch-preview' | 'handoff-batch' | 'batch':
            if op.request_file == '-':
                document = json.loads(sys.stdin.read())
            else:
                document = json.loads(Path(op.request_file).read_text())
            spec = BatchRequest.from_dict(document)
            if op.action == 'batch-preview':
                return restorer.batch_preview(spec)
            return restorer.handoff_batch(spec)
        case 'release':
            counter = op.ticket if op.ticket is not None else op.ticket_pos
            if counter is not None:
                return pool.release_ticket(op.job, counter)
            return pool.release(op.job)
        case 'pool-check':
            return pool.checks()
        case 'pool':
            return pool.audit()
        case 'demo':
            return demo(registry, restorer)
        case 'listen':
            listen(registry, restorer, op.bind, op.port)


if __name__ == '__main__':
    raise SystemExit(run())
