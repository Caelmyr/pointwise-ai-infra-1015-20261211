from ..pagebook.contracts import checked_id
from ..seal.service import analyze, eligible_in
from .contracts import Export
from .disk import Directory


class Registry:
    def __init__(self, root):
        self.directory = Directory(root)

    def ingest(self, name, chunks):
        document = analyze(name, chunks)
        entry = Export.prepare(document)
        self.directory.commit(entry)
        return {'digest': entry.digest, **document}

    def load(self, name):
        record = self.directory.load(checked_id(name))
        return {'digest': record.digest, **record.document()}

    def candidates(self, name, stream):
        return eligible_in(self.load(name), stream)

    def positions(self, name, stream=None):
        """All verified seal positions for an export, optionally one stream."""
        document = self.load(name)
        rows = document.get('positions')
        if rows is None:
            # Records written before multi-position indexing only keep latest.
            rows = document['latest']
        if stream is not None:
            if not 1 <= stream <= 255:
                raise ValueError('invalid stream')
            rows = [row for row in rows if row['stream'] == stream]
        return rows

    def position(self, name, stream, pages, generation=None):
        if not 1 <= pages <= 16384:
            raise ValueError('invalid sealed page count')
        document = self.load(name)
        rows = document.get('positions')
        if rows is None:
            rows = document['latest']
        rows = [row for row in rows if row['stream'] == stream]
        matches = [row for row in rows if row['pages'] == pages
                   and (generation is None or row['generation'] == generation)]
        if not matches:
            available = sorted({(row['generation'], row['pages']) for row in rows})
            raise KeyError(
                f'no verified position stream={stream} pages={pages} available={available}')
        result = dict(matches[0])
        catalog = document.get('page_catalog', [])
        result['page_ranges'] = [
            {'position': item['position'], 'checksum': item['checksum'],
             'start': item['start'], 'stop': item['stop']}
            for item in catalog
            if item['stream'] == stream and item['generation'] == result['generation']
            and item['position'] < pages
        ]
        return result

    def classification(self, name):
        document = self.load(name)
        return {'export': name,
                'page_outcomes': document.get('page_outcomes', {}),
                'page_events': document.get('page_events', [])}

    list_positions = positions

    def listing(self, *, after='', limit=100):
        if not 1 <= limit <= 500:
            raise ValueError('registry page outside supported range')
        if after:
            checked_id(after)
        keys = sorted(key for key in self.directory.keys() if key > after)[:limit]
        return {'exports': keys, 'after': keys[-1] if keys else after}

    def inspect(self, name):
        entry = self.load(name)
        active = sum(not item['closed'] for item in entry['sessions'])
        ready = sum(row['pages'] for row in entry['latest'])
        positions = entry.get('positions', entry['latest'])
        return {'export': name, 'digest': entry['digest'], 'active_streams': active,
                'restorable_pages': ready, 'seal_positions': len(positions),
                'faults': entry['stats'].get('faults', 0)}

    def quarantine(self):
        checked, bad = [], []
        for key in sorted(self.directory.keys()):
            try:
                self.load(key)
            except (ValueError, KeyError):
                bad.append(key)
            else:
                checked.append(key)
        return {'healthy': checked, 'unreadable': bad}

    def diff(self, first, second):
        left = self.load(first)
        right = self.load(second)
        before = {row['stream']: row for row in left['latest']}
        after = {row['stream']: row for row in right['latest']}
        changes = []
        for stream in sorted(before.keys() | after.keys()):
            old, new = before.get(stream), after.get(stream)
            if old == new:
                continue
            changes.append({'stream': stream, 'left': old['pages'] if old else 0,
                            'right': new['pages'] if new else 0,
                            'left_digest': old['digest'] if old else None,
                            'right_digest': new['digest'] if new else None})
        return {'left': first, 'right': second, 'changes': changes}

    def stats(self, name):
        from ..seal.service import recognize_losses, workload_summary

        document = self.load(name)
        return {**workload_summary(document), 'loss': recognize_losses(document)}


    def proof(self, name, stream):
        from ..seal.service import proof_reference

        return proof_reference(self.load(name), stream)
