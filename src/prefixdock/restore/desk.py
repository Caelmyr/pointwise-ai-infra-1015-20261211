import json
import sqlite3
from contextlib import closing
from pathlib import Path

from ..registry.contracts import canonical
_LAYOUT = '''
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    result TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT (datetime('now'))
);
'''


class BatchJournal:
    """Durable record of a joint request turn.

    Re-submitting the same batch identifier with the same canonical request
    returns the original dispositions and tickets instead of allocating again.
    A reused identifier with a different request is rejected, mirroring export
    name rebinding protection.
    """

    def __init__(self, database):
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.database)) as conn:
            conn.executescript(_LAYOUT)

    def get(self, batch_id):
        with closing(sqlite3.connect(self.database)) as conn:
            row = conn.execute(
                'SELECT request_hash, result FROM batches WHERE batch_id = ?',
                (batch_id,)).fetchone()
        if row is None:
            return None
        return {'request_hash': row[0], 'result': json.loads(row[1])}

    def record(self, batch_id, request_hash, result):
        payload = canonical(result).decode('utf-8')
        try:
            with closing(sqlite3.connect(self.database)) as conn, conn:
                row = conn.execute(
                    'SELECT request_hash, result FROM batches WHERE batch_id = ?',
                    (batch_id,)).fetchone()
                if row is not None:
                    if row[0] != request_hash:
                        raise ValueError('batch identifier already bound to another request')
                    return json.loads(row[1]), True
                conn.execute('INSERT INTO batches (batch_id, request_hash, result) VALUES (?, ?, ?)',
                             (batch_id, request_hash, payload))
        except sqlite3.IntegrityError:
            # A concurrent identical turn won the insert; replay its journal row.
            prior = self.get(batch_id)
            if prior is None:
                raise
            if prior['request_hash'] != request_hash:
                raise ValueError('batch identifier already bound to another request')
            return prior['result'], True
        return result, False
