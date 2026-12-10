import sqlite3
from contextlib import closing, contextmanager

from .contracts import Ticket, first_span

_LAYOUT = '''
CREATE TABLE IF NOT EXISTS counters (id INTEGER PRIMARY KEY AUTOINCREMENT);
CREATE TABLE IF NOT EXISTS configuration (capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS grants (
    job TEXT PRIMARY KEY, pages INTEGER NOT NULL, start INTEGER NOT NULL,
    proof TEXT NOT NULL, counter INTEGER NOT NULL UNIQUE
);
'''


class SlotLedger:
    def __init__(self, database, capacity):
        if not 1 <= capacity <= 16384:
            raise ValueError('invalid pool capacity')
        self.database = database
        self.capacity = capacity
        with closing(sqlite3.connect(database)) as conn:
            conn.executescript(_LAYOUT)
        with self.mutation() as conn:
            row = conn.execute('SELECT capacity FROM configuration').fetchone()
            if row is None:
                conn.execute('INSERT INTO configuration VALUES (?)', (capacity,))
            elif row[0] != capacity:
                raise ValueError('pool configuration changed')

    @contextmanager
    def mutation(self):
        with closing(sqlite3.connect(self.database)) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            yield conn

    def take(self, job, pages, proof):
        if type(pages) is not int or not 1 <= pages <= self.capacity:
            raise ValueError('requested page count outside pool capacity')
        if not isinstance(proof, str) or len(proof) != 64:
            raise ValueError('invalid requested proof')
        if len(bytes.fromhex(proof)) != 32:
            raise ValueError('invalid proof width')
        with self.mutation() as conn:
            found = conn.execute('SELECT * FROM grants WHERE job = ?', (job,)).fetchone()
            if found is not None:
                ticket = Ticket(*found)
                if (ticket.pages, ticket.proof) == (pages, proof):
                    return ticket
                raise ValueError('job already holds another prefix grant')
            spans = conn.execute('SELECT start, start + pages FROM grants ORDER BY start')
            start = first_span(spans, pages, self.capacity)
            counter = conn.execute('INSERT INTO counters DEFAULT VALUES').lastrowid
            ticket = Ticket(job, pages, start, proof, counter)
            conn.execute('INSERT INTO grants VALUES (?, ?, ?, ?, ?)', (job, pages, start, proof, counter))
            return ticket

    def release(self, job):
        with self.mutation() as conn:
            return bool(conn.execute('DELETE FROM grants WHERE job = ?', (job,)).rowcount)

    def release_ticket(self, job, counter):
        """Release only the grant whose monotone ticket counter matches.

        A late release callback for an older ticket must never delete a newer
        grant held by the same task identifier after a restart/re-handoff.
        """
        if type(counter) is not int or counter < 1:
            raise ValueError('invalid ticket counter')
        with self.mutation() as conn:
            row = conn.execute('SELECT counter FROM grants WHERE job = ?', (job,)).fetchone()
            if row is None:
                return {'job': job, 'released': False, 'reason': 'unknown_job',
                        'presented_counter': counter, 'active_counter': None}
            active_counter = row[0]
            if active_counter != counter:
                return {'job': job, 'released': False, 'reason': 'stale_ticket',
                        'presented_counter': counter, 'active_counter': active_counter}
            conn.execute('DELETE FROM grants WHERE job = ? AND counter = ?', (job, counter))
            return {'job': job, 'released': True, 'reason': 'released',
                    'presented_counter': counter, 'active_counter': None,
                    'released_counter': counter}

    def all(self):
        with closing(sqlite3.connect(self.database)) as conn:
            return [Ticket(*row) for row in conn.execute('SELECT * FROM grants ORDER BY start')]

    def snapshot(self, job):
        with closing(sqlite3.connect(self.database)) as conn:
            result = conn.execute('SELECT * FROM grants WHERE job = ?', (job,)).fetchone()
        return Ticket(*result) if result is not None else None

    def high_water(self):
        with closing(sqlite3.connect(self.database)) as conn:
            return conn.execute('SELECT coalesce(max(id), 0) FROM counters').fetchone()[0]
