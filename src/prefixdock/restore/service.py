from dataclasses import asdict
from hashlib import sha256
from json import dumps

from .selection import grid_for, plan_for


def grant_hash(plan):
    identity = [plan.export, plan.stream, plan.generation, plan.length,
                plan.proof, plan.model, plan.revision, plan.byte_width]
    return sha256(dumps(identity, ensure_ascii=True).encode()).hexdigest()


class Restorer:
    def __init__(self, registry, pool):
        self.registry = registry
        self.pool = pool

    def preview(self, request):
        candidates = self.registry.candidates(request.export, request.stream)
        return asdict(plan_for(request, candidates))

    def handoff(self, request):
        candidates = self.registry.candidates(request.export, request.stream)
        plan = plan_for(request, candidates)
        ticket = self.pool.allocate(plan.job, plan.length, grant_hash(plan))
        return {'prefix': asdict(plan), 'ticket': ticket}

    def matrix(self, requests):
        accepted, denied = grid_for(requests, self.registry.candidates)
        available = self.pool.audit()
        pages = sum(choice.length for choice in accepted)
        return {'eligible': [asdict(row) for row in accepted], 'errors': denied,
                'demand': pages, 'spare': available['spare'], 'overcommit': max(0, pages - available['spare'])}

    def verify(self, request):
        result = self.preview(request)
        from .contracts import RestorePlan

        plan = RestorePlan(**result)
        expected = grant_hash(plan)
        slots = self.pool.audit()
        for ticket in slots['active']:
            if ticket['job'] == request.job:
                return {'job': request.job, 'matches': ticket['proof'] == expected,
                        'counter': ticket['counter'], 'pages': ticket['pages']}
        return {'job': request.job, 'matches': False, 'counter': None, 'pages': 0}

    def forecast(self, requests):
        from .selection import dry_run

        chosen, errors = grid_for(requests, self.registry.candidates)
        slots = self.pool.audit()
        placements = dry_run(chosen, slots['free'])
        return {'results': placements, 'errors': errors, 'spare': slots['spare']}

    def session_observation(self, request):
        source = self.registry.load(request.export)
        active = [row for row in source['sessions'] if row['stream'] == request.stream]
        if not active:
            raise ValueError('stream missing from registry')
        current = active[0]
        stock = self.pool.position(request.job)
        observation = {'source_stream': current, 'job': request.job, 'ticket': stock,
                       'export_digest': source['digest']}
        try:
            plan = self.preview(request)
        except ValueError as exc:
            observation['blocked'] = str(exc)
        else:
            observation['prefix'] = plan
            observation['fit'] = (self.pool.would_fit(plan['length'])
                                  if plan['length'] <= self.pool.capacity else [])
        return observation


    def preflight(self, request):
        plan = self.preview(request)
        proof = self.registry.proof(request.export, request.stream)
        if proof['bounds'] != [plan['source_start'], plan['source_stop']] or proof['digest'] != plan['proof']:
            raise ValueError('registry proof has changed during preflight')
        return {'plan': plan, 'source': proof, 'pool': self.pool.checks()}
