import json
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.__main__ import run
from prefixdock.allocator.service import Pool
from prefixdock.api import route
from prefixdock.registry.service import Registry
from prefixdock.restore.service import Restorer
from prefixdock.workloads.producer import paired


class TestEntry(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state = self.root / 'state'
        self.input = self.root / 'export.kv'
        self.input.write_bytes(paired())

    def cli(self, *args, code=0):
        out = StringIO()
        err = StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            result = run(['--directory', str(self.state), *map(str, args)])
        self.assertEqual(result, code, err.getvalue())
        self.assertFalse(out.getvalue() if code else err.getvalue())
        return json.loads(err.getvalue() if code else out.getvalue())

    def api(self, method, target, body=b''):
        if not hasattr(self, 'runtimes'):
            db = Registry(self.root / 'api-index')
            pool = Pool(self.root / 'api.db', 4)
            self.runtimes = db, Restorer(db, pool)
        return route(*self.runtimes, method, target, body)

    def test_cli_gives_page_range_and_receipt(self):
        exported = self.cli('ingest', 'worker', self.input, '--chunk', 1)
        self.assertEqual([c['pages'] for c in exported['latest']], [4, 2])
        preview = self.cli('preview', 'tryA', 'worker', 1)
        self.assertEqual(preview['source_start'], 0)
        self.assertGreater(preview['source_stop'], 0)
        claim = self.cli('handoff', 'tryA', 'worker', 1)
        self.assertEqual(claim['prefix'], preview)
        self.assertEqual(claim['ticket']['start'], 0)
        self.assertEqual(claim['ticket']['pages'], 4)
        self.assertTrue(self.cli('verify-ticket', 'tryA', 'worker', 1)['matches'])
        self.assertEqual(self.cli('pool-check'), {'issued': 1, 'occupied': 4, 'free': 0})

    def test_cli_comparison_keeps_input_attribution(self):
        first = self.cli('ingest', 'full', self.input)
        self.input.write_bytes(paired(True))
        gap = self.cli('ingest', 'gap', self.input, '--chunk', 5)
        self.assertNotEqual(first['digest'], gap['digest'])
        compared = self.cli('compare', 'full', 'gap')
        a_row = compared['changes'][0]
        self.assertEqual((a_row['stream'], a_row['left'], a_row['right']), (1, 4, 2))
        self.assertEqual(self.cli('stats', 'gap')['loss']['all_faults'], 1)
        self.assertEqual(self.cli('inspect', 'full')['restorable_pages'], 6)
        self.assertEqual(self.cli('verify-exports'), {'healthy': ['full', 'gap'], 'unreadable': []})

    def test_cli_source_frames_and_error_result(self):
        raw = self.input.read_bytes()
        all_frames = self.cli('index', self.input, '--chunk', 4)
        self.assertEqual(len(all_frames), 13)
        self.assertEqual(all_frames[-1]['stop'], len(raw))
        window = self.cli('frame-range', self.input, 3, all_frames[1]['stop'])
        self.assertEqual([row['inside'] for row in window['frames']], [False, True])
        result = self.cli('index', self.input, '--chunk', 0, code=1)
        self.assertIn('width', result['error'])
        self.assertFalse(self.state.exists())

    def test_cli_room_recovered_after_release(self):
        self.cli('ingest', 'full', self.input)
        first = self.cli('handoff', 'first', 'full', 1)
        outcome = self.cli('handoff', 'second', 'full', 2, code=1)
        self.assertIn('contiguous', outcome['error'])
        self.assertTrue(self.cli('release', 'first')['released'])
        self.assertEqual(self.cli('pool')['spare'], 4)
        next_ticket = self.cli('handoff', 'second', 'full', 2)['ticket']
        self.assertEqual(next_ticket['start'], first['ticket']['start'])
        self.assertEqual(next_ticket['pages'], 2)
        self.assertGreater(next_ticket['counter'], first['ticket']['counter'])

    def test_api_routes_follow_registry_and_slot_ledger(self):
        expected = {'GET /pool', 'POST /exports', 'POST /handoff'}
        self.assertEqual(self.api('GET', '/healthz'), (200, {'status': 'ok'}))
        self.assertTrue(expected.issubset(self.api('GET', '/routes')[1]['routes']))
        status, result = self.api('POST', '/exports?export=move', paired())
        self.assertEqual(status, 201)
        self.assertEqual(self.api('GET', '/exports?export=move'), (200, result))
        request = {'job': 'resume', 'export': 'move', 'stream': 2,
                   'layout': {'model': 'atlas', 'revision': 'tile-1', 'page_bytes': 8}}
        status, grant = self.api('POST', '/handoff', json.dumps(request).encode())
        self.assertEqual(status, 201)
        self.assertEqual(grant['ticket']['pages'], 2)
        self.assertEqual(self.api('GET', '/pool')[1]['spare'], 2)
        self.assertEqual(self.api('POST', '/release?job=resume'), (200, {'job': 'resume', 'released': True}))
        self.assertEqual(self.api('GET', '/pool')[1]['active'], [])

    def test_api_rejects_duplicate_names_and_mismatches(self):
        self.assertEqual(self.api('POST', '/exports?export=alpha&export=beta', paired())[0], 422)
        self.assertEqual(self.api('GET', '/exports')[1]['exports'], [])
        self.assertEqual(self.api('GET', '/not-existing')[0], 404)
        self.assertEqual(self.api('GET', '/exports?export=ghost')[0], 404)
        self.api('POST', '/exports?export=good', paired())
        wrong = {'job': 'pause', 'export': 'good', 'stream': 1,
                 'layout': {'model': 'atlas', 'revision': 'tile-2', 'page_bytes': 8}}
        status, result = self.api('POST', '/handoff', json.dumps(wrong).encode())
        self.assertEqual(status, 422)
        self.assertEqual(result, {'error': 'layout differs'})
        self.assertEqual(self.api('GET', '/pool')[1]['spare'], 4)

    def test_cut_probe_output_uses_actual_capture_prefix(self):
        result = self.cli('fault-replay', 0, 5, 392)
        self.assertEqual(result[0]['cursors'], [])
        self.assertEqual(result[1]['errors'], 1)
        self.assertEqual(result[-1]['frames'], 13)
        self.assertEqual(result[-1]['cursors'], [4, 2])
        self.assertFalse(self.state.exists())

    def test_ingestion_conflict_does_not_change_live_ticket(self):
        first = self.cli('ingest', 'handover', self.input)
        saved = self.cli('handoff', 'job', 'handover', 1)['ticket']
        self.input.write_bytes(paired(True))
        error = self.cli('ingest', 'handover', self.input, code=1)
        self.assertIn('already exists', error['error'])
        self.assertEqual(self.cli('export', 'handover'), first)
        observed = self.cli('observe', 'job', 'handover', 1)
        self.assertEqual(observed['ticket']['counter'], saved['counter'])
        self.assertEqual(observed['ticket']['stop'], 4)
        self.assertEqual(observed['fit'], [])

    def test_new_pool_size_rejected_with_open_grant(self):
        self.cli('ingest', 'handover', self.input)
        first = self.cli('handoff', 'ready', 'handover', 2)
        with redirect_stderr(StringIO()) as error:
            self.assertEqual(run(['--directory', str(self.state), '--capacity', '6', 'pool']), 1)
        self.assertEqual(json.loads(error.getvalue())['error'], 'pool configuration changed')
        current = self.cli('pool')
        self.assertEqual(current['active'], [first['ticket']])
        self.assertEqual(current['spare'], 2)

    def test_release_unknown_job_does_not_move_assignments(self):
        self.cli('ingest', 'handover', self.input)
        registered = self.cli('handoff', 'active', 'handover', 2)['ticket']
        status = self.cli('release', 'already-done')
        self.assertEqual(status, {'job': 'already-done', 'released': False})
        self.assertEqual(self.cli('pool')['active'], [registered])
        self.assertEqual(self.cli('pool-check'), {'issued': 1, 'occupied': 2, 'free': 2})

    def test_sample_uses_inspectable_local_format(self):
        target = self.root / 'different.kv'
        generated = self.cli('sample', target, '--gap')
        self.assertEqual(generated['records'], 13)
        self.assertEqual(generated['bytes'], len(paired()))
        self.assertEqual(target.read_bytes(), paired(True))
        table = self.cli('index', target)
        pages = [item['seq'] for item in table if item['kind'] == 'PAGE' and item['stream'] == 1]
        self.assertEqual(pages, [0, 1, 2, 2])
        result = self.cli('ingest', 'partial', target)
        self.assertEqual(result['latest'][0]['pages'], 2)
        self.assertEqual(result['sessions'][0]['duplicates'], 1)
        self.assertEqual(result['stats']['faults'], 1)

    def test_wrong_minimum_never_holds_pool_slots(self):
        self.cli('ingest', 'full', self.input)
        issue = self.cli('handoff', 'worker', 'full', 2, '--minimum', 3, code=1)
        self.assertEqual(issue, {'error': 'too short'})
        self.assertEqual(self.cli('pool-check')['issued'], 0)
