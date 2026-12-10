from dataclasses import asdict
from hashlib import sha256
from json import dumps

from ..pagebook.contracts import TensorLayout
from .contracts import (POLICY_PARALLEL, POLICY_TAIL_FIRST, RestorePlan)
from ..seal.contracts import Prefix


def grant_hash(plan):
    return sha256(dumps(plan.identity(), ensure_ascii=True).encode()).hexdigest()


def plan_for(request, candidates):
    valid = []
    reasons = set()
    for item in candidates:
        prefix = Prefix.from_dict(item)
        if prefix.export != request.export or prefix.stream != request.stream:
            reasons.add('source differs')
        elif prefix.layout != request.layout:
            reasons.add('layout differs')
        elif prefix.pages < request.minimum:
            reasons.add('too short')
        else:
            valid.append(prefix)
    if not valid:
        text = ', '.join(sorted(reasons)) or 'no sealed prefix'
        raise ValueError(text)
    chosen = max(valid, key=lambda row: (row.generation, row.pages, row.digest))
    return RestorePlan.from_prefix(request, chosen)


def grid_for(requests, fetch):
    found = []
    problems = []
    for request in requests:
        try:
            plan = plan_for(request, fetch(request.export, request.stream))
        except (ValueError, KeyError) as exc:
            problems.append({'job': request.job, 'reason': str(exc)})
        else:
            found.append(plan)
    return found, problems


def dry_run(plans, spans):
    available = [list(edge) for edge in spans]
    placements = []
    for plan in plans:
        for edge in available:
            if edge[1] - edge[0] >= plan.length:
                placements.append({'job': plan.job, 'length': plan.length, 'start': edge[0]})
                edge[0] += plan.length
                break
        else:
            placements.append({'job': plan.job, 'length': plan.length, 'blocked': 'range_unavailable'})
    return placements


def plan_from_row(request, row):
    layout = TensorLayout(**row['layout'])
    return RestorePlan(request.job, row['export'], row['stream'], row['generation'],
                       row['pages'], row['digest'], layout.model, layout.revision,
                       layout.page_bytes, row['start'], row['stop'])


def match_position_plans(item, rows):
    """Every verified position that satisfies one batch item's constraints."""
    request = item.to_request()
    valid, reasons = [], set()
    for row in rows:
        if row.get('export') != item.export or row.get('stream') != item.stream:
            reasons.add('source differs')
            continue
        try:
            layout = TensorLayout(**row['layout'])
        except (ValueError, TypeError):
            reasons.add('invalid layout')
            continue
        if layout != item.layout:
            reasons.add('layout differs')
            continue
        if row['pages'] < item.minimum:
            reasons.add('too short')
            continue
        valid.append(plan_from_row(request, row))
    return valid, reasons


def choose_position(item, plans, policy):
    """Pick the recovery position for an item under the batch policy."""
    if not plans:
        return None, 'no sealed prefix'
    if item.position is not None:
        exact = [plan for plan in plans if plan.length == item.position]
        if not exact:
            return None, f'no verified position with {item.position} pages'
        return max(exact, key=lambda plan: (plan.generation, plan.length, plan.proof)), None
    if policy == POLICY_PARALLEL:
        # Lease the shortest verified prefix so every eligible process starts at
        # once; the stream's longer tail is recorded as pages to recompute.
        return min(plans, key=lambda plan: (plan.length, plan.generation, plan.proof)), None
    # tail-first (default): lease the fullest verified prefix, eliminating tail
    # recomputation for multi-position streams.
    return max(plans, key=lambda plan: (plan.generation, plan.length, plan.proof)), None


def allocation_order(entries, policy):
    """Deterministic grant order for pre-checked entries with a chosen plan."""
    eligible = [entry for entry in entries if entry.get('chosen') is not None]
    if policy == POLICY_PARALLEL:
        return sorted(eligible, key=lambda entry: (entry['item'].stream, entry['item'].job))
    return sorted(eligible,
                  key=lambda entry: (-entry['chosen'].length,
                                     entry['item'].stream, entry['item'].job))


def project_placements(ordered, free_spans):
    """First-fit projection of where ordered plans would land."""
    available = [list(edge) for edge in free_spans]
    projected = {}
    for entry in ordered:
        plan = entry['chosen']
        for edge in available:
            if edge[1] - edge[0] >= plan.length:
                projected[entry['item'].job] = {'start': edge[0], 'pages': plan.length}
                edge[0] += plan.length
                break
        else:
            projected[entry['item'].job] = {'start': None, 'pages': plan.length,
                                            'blocked': 'range_unavailable'}
    return projected


def position_summary(plan):
    return {'export': plan.export, 'stream': plan.stream, 'generation': plan.generation,
            'pages': plan.length, 'digest': plan.proof,
            'layout': {'model': plan.model, 'revision': plan.revision,
                       'page_bytes': plan.byte_width},
            'source_start': plan.source_start, 'source_stop': plan.source_stop}


def plan_as_dict(plan):
    return asdict(plan)
