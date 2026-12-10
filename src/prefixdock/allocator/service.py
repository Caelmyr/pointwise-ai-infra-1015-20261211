from dataclasses import asdict
from pathlib import Path

from ..pagebook.contracts import checked_id
from .slots import SlotLedger


class Pool:
    def __init__(self, path, capacity):
        database = Path(path)
        database.parent.mkdir(parents=True, exist_ok=True)
        self.slots = SlotLedger(database, capacity)
        self.capacity = capacity

    def allocate(self, job, pages, proof):
        return asdict(self.slots.take(checked_id(job), pages, proof))

    def release(self, job):
        return {'job': checked_id(job), 'released': self.slots.release(job)}

    def release_ticket(self, job, counter):
        return self.slots.release_ticket(checked_id(job), counter)

    # Callback-style alias for ticket-scoped release notifications.
    release_callback = release_ticket

    def audit(self):
        cursor = 0
        free = []
        grants = self.slots.all()
        for ticket in grants:
            if ticket.start < cursor or ticket.stop > self.capacity:
                raise ValueError('overlapping or out of bounds pool grant')
            if ticket.start > cursor:
                free.append([cursor, ticket.start])
            cursor = ticket.stop
        if cursor < self.capacity:
            free.append([cursor, self.capacity])
        return {'capacity': self.capacity, 'spare': sum(stop - start for start, stop in free),
                'largest_open': max((stop - start for start, stop in free), default=0),
                'free': free, 'active': [asdict(ticket) for ticket in grants]}

    def position(self, job):
        found = self.slots.snapshot(checked_id(job))
        if found is None:
            return {'job': job, 'held': False}
        return {'held': True, 'stop': found.stop, **asdict(found)}

    def checks(self):
        layout = self.audit()
        occupied = sum(item['pages'] for item in layout['active'])
        if occupied + layout['spare'] != layout['capacity']:
            raise ValueError('pool capacity does not reconcile')
        recent = self.slots.high_water()
        if any(item['counter'] > recent for item in layout['active']):
            raise ValueError('ticket counter exceeds ledger')
        return {'issued': recent, 'occupied': occupied, 'free': layout['spare']}

    def would_fit(self, pages):
        if not 1 <= pages <= self.capacity:
            raise ValueError('invalid forecast page count')
        spans = self.audit()['free']
        return [{'start': start, 'stop': start + pages} for start, stop in spans if stop - start >= pages]
