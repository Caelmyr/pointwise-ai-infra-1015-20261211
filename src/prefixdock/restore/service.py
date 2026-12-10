from dataclasses import asdict

from .contracts import BatchRequest
from .desk import BatchJournal
from .selection import (allocation_order, choose_position, grant_hash,
                        grid_for, match_position_plans, plan_for,
                        position_summary, project_placements)


class Restorer:
    def __init__(self, registry, pool):
        self.registry = registry
        self.pool = pool
        self.batches = BatchJournal(pool.slots.database)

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

    # ------------------------------------------------------------------ joint

    def _prepare_entries(self, batch):
        """Evaluate every batch item against all verified seal positions."""
        entries = []
        for item in batch.items:
            rows = self.registry.positions(item.export, item.stream)
            plans, reasons = match_position_plans(item, rows)
            chosen, reason = choose_position(item, plans, batch.policy)
            if chosen is None and not plans and reasons:
                reason = ', '.join(sorted(reasons))
            longest = max(plans, key=lambda plan: (plan.length, plan.generation, plan.proof)) \
                if plans else None
            entries.append({'item': item, 'plans': plans, 'chosen': chosen,
                            'longest': longest, 'reasons': reasons, 'reason': reason})
        return entries

    @staticmethod
    def _disposition(entry, *, ticket=None, projected=None, state=None, reason=None):
        item = entry['item']
        chosen = entry['chosen']
        longest = entry['longest']
        if state is None:
            state = 'started' if ticket is not None else 'denied'
        disposition = {
            'job': item.job, 'export': item.export, 'stream': item.stream,
            'state': state,
            'layout': asdict(item.layout), 'minimum': item.minimum,
            'requested_position': item.position,
            'position': position_summary(chosen) if chosen is not None else None,
            'ticket': ticket,
            'wait_pages': 0, 'recompute_pages': 0, 'tail_positions': [],
            'reason': reason,
        }
        if chosen is not None and longest is not None and longest.length > chosen.length:
            disposition['recompute_pages'] = longest.length - chosen.length
            disposition['tail_positions'] = list(range(chosen.length, longest.length))
            disposition['recompute_evidence'] = position_summary(longest)
        if state == 'waiting':
            disposition['wait_pages'] = chosen.length if chosen is not None else 0
            if projected is not None:
                disposition['projection'] = projected
        elif projected is not None:
            disposition['projection'] = projected
        if state == 'denied' and reason is None:
            disposition['reason'] = entry['reason'] or ', '.join(sorted(entry['reasons'])) \
                or 'no sealed prefix'
        return disposition

    def batch_preview(self, batch):
        if isinstance(batch, dict):
            batch = BatchRequest.from_dict(batch)
        entries = self._prepare_entries(batch)
        slots = self.pool.audit()
        ordered = allocation_order(entries, batch.policy)
        projected = project_placements(ordered, slots['free'])
        dispositions = []
        for entry in entries:  # original request order in the report
            item = entry['item']
            projection = projected.get(item.job)
            if entry['chosen'] is None:
                dispositions.append(self._disposition(entry, state='denied'))
            elif projection is not None and projection.get('start') is None:
                disp = self._disposition(entry, state='waiting',
                                         reason='no contiguous page range', projected=projection)
            else:
                disp = self._disposition(entry, state='would_start', projected=projection)
            dispositions.append(disp)
        summary = self._batch_summary(batch, dispositions, slots)
        return {'batch': batch.batch, 'policy': batch.policy, 'replayed': False,
                'capacity': self.pool.capacity, 'read_only': True,
                'summary': summary, 'dispositions': dispositions,
                'pool': {'capacity': slots['capacity'], 'spare': slots['spare'],
                         'free': slots['free'], 'active': slots['active']}}

    def handoff_batch(self, batch):
        if isinstance(batch, dict):
            batch = BatchRequest.from_dict(batch)
        fingerprint = batch.fingerprint()
        prior = self.batches.get(batch.batch)
        if prior is not None:
            if prior['request_hash'] != fingerprint:
                raise ValueError('batch identifier already bound to another request')
            return {**prior['result'], 'replayed': True}

        entries = self._prepare_entries(batch)
        ordered = allocation_order(entries, batch.policy)
        tickets = {}
        for entry in ordered:
            item = entry['item']
            chosen = entry['chosen']
            if chosen is None:
                continue
            if chosen.length > self.pool.capacity:
                entry['allocation_error'] = (
                    f'position needs {chosen.length} pages, outside pool capacity '
                    f'{self.pool.capacity}')
                continue
            try:
                tickets[item.job] = self.pool.allocate(
                    item.job, chosen.length, grant_hash(chosen))
            except ValueError as exc:
                message = str(exc)
                entry['allocation_error'] = message
                if 'already holds' in message:
                    entry['allocation_state'] = 'denied'
                else:
                    entry['allocation_state'] = 'waiting'

        dispositions = []
        for entry in entries:
            item = entry['item']
            ticket = tickets.get(item.job)
            if ticket is not None:
                dispositions.append(self._disposition(entry, ticket=ticket))
            elif entry['chosen'] is None:
                dispositions.append(self._disposition(entry, state='denied'))
            elif entry.get('allocation_state') == 'denied':
                dispositions.append(self._disposition(
                    entry, state='denied', reason=entry.get('allocation_error')))
            elif entry.get('allocation_error', '').startswith('position needs'):
                dispositions.append(self._disposition(
                    entry, state='denied', reason=entry['allocation_error']))
            else:
                reason = entry.get('allocation_error') or 'no contiguous page range'
                dispositions.append(self._disposition(
                    entry, state='waiting', reason=reason))

        pool_view = self.pool.audit()
        result = {'batch': batch.batch, 'policy': batch.policy,
                  'capacity': self.pool.capacity, 'read_only': False,
                  'summary': self._batch_summary(batch, dispositions, pool_view),
                  'dispositions': dispositions,
                  'pool': {'capacity': pool_view['capacity'], 'spare': pool_view['spare'],
                           'free': pool_view['free'], 'active': pool_view['active']}}
        stored, _ = self.batches.record(batch.batch, fingerprint, result)
        return {**stored, 'replayed': False}

    @staticmethod
    def _batch_summary(batch, dispositions, pool_view):
        started = [d for d in dispositions if d['state'] == 'started']
        waiting = [d for d in dispositions if d['state'] == 'waiting']
        denied = [d for d in dispositions if d['state'] == 'denied']
        would = [d for d in dispositions if d['state'] == 'would_start']
        return {
            'requests': len(dispositions),
            'started': len(started),
            'would_start': len(would),
            'waiting': len(waiting),
            'denied': len(denied),
            'startable_streams': [d['stream'] for d in started or would],
            'waiting_streams': [d['stream'] for d in waiting],
            'denied_jobs': [d['job'] for d in denied],
            'slot_pages': sum(d['ticket']['pages'] for d in started if d.get('ticket')),
            'wait_pages': sum(d['wait_pages'] for d in waiting),
            'recompute_pages': sum(d['recompute_pages'] for d in dispositions),
            'pool_spare': pool_view['spare'],
        }

    # Descriptive alias for callers that name the joint entry as a batch handoff.
    batch_handoff = handoff_batch
