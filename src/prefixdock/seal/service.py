from collections import Counter, deque

from ..packet.contracts import Corruption, Kind
from ..packet.service import frames
from ..pagebook.contracts import checked_id
from ..pagebook.service import PageBook
from .verify import CursorGrid


def analyze(export, chunks, fault_cap=30, event_cap=256):
    checked_id(export)
    if not 0 <= fault_cap <= 1000:
        raise ValueError('invalid error sample limit')
    if not 0 <= event_cap <= 10000:
        raise ValueError('invalid event sample limit')
    book = PageBook(event_cap=event_cap)
    grid = CursorGrid(export)
    count = Counter()
    sample = deque(maxlen=fault_cap)
    for block in frames(chunks):
        count['frames'] += 1
        if isinstance(block, Corruption):
            reason = block.reason
        else:
            try:
                if block.kind == Kind.SEAL:
                    grid.candidate(block, book.session(block.stream))
                else:
                    book.apply(block)
                count[block.kind.name.lower()] += 1
                continue
            except ValueError as exc:
                reason = str(exc)
        sample.append({'start': block.start, 'stop': block.stop, 'reason': reason})
        count['faults'] += 1
    classification = book.classification()
    return {'export': export, 'stats': dict(count), 'errors': list(sample),
            'sessions': book.status(), 'latest': grid.latest(),
            'positions': grid.positions(), 'page_catalog': book.catalog(),
            'page_outcomes': classification['outcomes'],
            'page_events': classification['events']}


def eligible_in(report, stream, *, model=None, revision=None):
    rows = report['latest']
    return [row for row in rows if row['stream'] == stream
            and (model is None or row['layout']['model'] == model)
            and (revision is None or row['layout']['revision'] == revision)]


def workload_summary(report):
    totals = Counter()
    names = Counter()
    for entry in report['latest']:
        layout = entry['layout']
        group = layout['model'], layout['revision'], layout['page_bytes']
        totals[group] += entry['pages']
        names[group] += 1
    parts = []
    for model, revision, width in sorted(totals):
        identity = model, revision, width
        parts.append({'model': model, 'revision': revision, 'page_bytes': width,
                      'pages': totals[identity], 'streams': names[identity],
                      'bytes': totals[identity] * width})
    return {'export': report['export'], 'layouts': parts}


def recognize_losses(report):
    windows = []
    for row in report['sessions']:
        if row['contiguous'] == row['unique'] and not row['conflicts']:
            continue
        windows.append({'stream': row['stream'], 'generation': row['generation'],
                        'hidden_pages': row['unique'] - row['contiguous'], 'conflicts': row['conflicts']})
    reasons = Counter(error['reason'] for error in report['errors'])
    return {'export': report['export'], 'affected': windows, 'sample_reasons': dict(reasons),
            'all_faults': report['stats'].get('faults', 0)}


def proof_reference(report, stream):
    candidates = eligible_in(report, stream)
    if len(candidates) != 1:
        raise ValueError('stream has no selected proof')
    row = candidates[0]
    return {'bounds': [row['start'], row['stop']], 'digest': row['digest'], 'pages': row['pages']}
