from ..seal.contracts import Prefix
from .contracts import RestorePlan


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
