import json
import sys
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

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / 'examples'
COMPLETE_DIGEST_S1_4 = '316ac4a81f941bcbafeb4f786f50de46369bbc3e97a9240b535d6915544667f8'
PREFIX_DIGEST_S1_2 = 'f5c8f06f738cd325b70a02db0b859d0b6303de24ada4812a50cf4656a83fc6db'
COMPLETE_DIGEST_S2_2 = 'fbe672976ac32010fe527d8a0843771d9f108dd8ba77f758a5a9c2b23a15a1eb'
LAYOUT = {'model': 'atlas', 'revision': 'tile-1', 'page_bytes': 8}


class JointDeskCLITest(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.state = self.root / 'state'
        self.turn = self.root / 'turn.json'
        self.turn.write_text((EXAMPLES / 'turn.json').read_text())
        self.parallel_turn = self.root / 'turn-parallel.json'
        self.parallel_turn.write_text((EXAMPLES / 'turn-parallel.json').read_text())
        self.cli('ingest', 'evacuation', str(EXAMPLES / 'complete.kv'), '--chunk', '1')
        self.cli('ingest', 'gap-evac', str(EXAMPLES / 'gap.kv'), '--chunk', '1')

    def cli(self, *args, code=0, directory=None, capacity=None):
        out, err = StringIO(), StringIO()
        argv = ['--directory', str(directory or self.state)]
        if capacity is not None:
            argv += ['--capacity', str(capacity)]
        argv += [*map(str, args)]
        with redirect_stdout(out), redirect_stderr(err):
            result = run(argv)
        self.assertEqual(result, code, err.getvalue())
        if code:
            self.assertFalse(out.getvalue(), out.getvalue())
            return json.loads(err.getvalue())
        self.assertFalse(err.getvalue(), err.getvalue())
        return json.loads(out.getvalue())

    def test_positions_query_lists_both_stream1_seals_with_ranges(self):
        result = self.cli('positions', 'evacuation', '1')
        rows = [(r['generation'], r['pages'], r['start'], r['stop'], r['digest'])
                for r in result['positions']]
        self.assertEqual(rows, [
            (1, 2, 0, 130, PREFIX_DIGEST_S1_2),
            (1, 4, 0, 230, COMPLETE_DIGEST_S1_4),
        ])
        detail = self.cli('position', 'evacuation', '1', '4')
        self.assertEqual([p['position'] for p in detail['page_ranges']], [0, 1, 2, 3])
        self.assertEqual((detail['page_ranges'][0]['start'], detail['page_ranges'][-1]['stop']),
                         (30, 178))
        self.cli('position', 'evacuation', '1', '3', code=1)

    def test_tail_first_batch_starts_full_stream1_and_waits_stream2(self):
        result = self.cli('handoff-batch', str(self.turn))
        self.assertFalse(result['replayed'])
        summary = result['summary']
        self.assertEqual((summary['requests'], summary['started'], summary['waiting'],
                          summary['denied']), (2, 1, 1, 0))
        self.assertEqual((summary['slot_pages'], summary['wait_pages'],
                          summary['recompute_pages']), (4, 2, 0))
        dispositions = {d['job']: d for d in result['dispositions']}
        recovery_a = dispositions['recoveryA']
        recovery_b = dispositions['recoveryB']
        self.assertEqual(recovery_a['layout'], LAYOUT)
        self.assertEqual(recovery_a['position']['layout'], LAYOUT)
        self.assertEqual(recovery_b['position']['layout'], LAYOUT)
        self.assertEqual(recovery_a['state'], 'started')
        self.assertEqual((recovery_a['ticket']['counter'], recovery_a['ticket']['start'],
                          recovery_a['ticket']['pages']), (1, 0, 4))
        self.assertEqual(recovery_a['position']['pages'], 4)
        self.assertEqual(recovery_a['position']['digest'], COMPLETE_DIGEST_S1_4)
        self.assertEqual((recovery_a['position']['source_start'],
                          recovery_a['position']['source_stop']), (0, 230))
        self.assertEqual(recovery_a['recompute_pages'], 0)
        self.assertEqual(recovery_b['state'], 'waiting')
        self.assertIsNone(recovery_b['ticket'])
        self.assertEqual(recovery_b['wait_pages'], 2)
        self.assertEqual(recovery_b['reason'], 'no contiguous page range available')
        self.assertEqual(recovery_b['position']['digest'], COMPLETE_DIGEST_S2_2)
        self.assertEqual((recovery_b['position']['source_start'],
                          recovery_b['position']['source_stop']), (246, 376))
        pool = self.cli('pool')
        self.assertEqual([(t['job'], t['start'], t['pages'], t['counter'])
                          for t in pool['active']], [('recoveryA', 0, 4, 1)])
        self.assertEqual(self.cli('pool-check'),
                         {'issued': 1, 'occupied': 4, 'free': 0})

    def test_repeating_same_batch_replays_journal_and_never_reallocates(self):
        first = self.cli('handoff-batch', str(self.turn))
        second = self.cli('handoff-batch', str(self.turn))
        self.assertFalse(first['replayed'])
        self.assertTrue(second['replayed'])
        self.assertEqual(
            [d['ticket']['counter'] if d['ticket'] else None
             for d in second['dispositions']], [1, None])
        self.assertEqual(self.cli('pool-check')['issued'], 1)
        rebound = self.root / 'turn-rebound.json'
        payload = json.loads(self.turn.read_text())
        payload['policy'] = 'parallel'
        rebound.write_text(json.dumps(payload))
        error = self.cli('handoff-batch', str(rebound), code=1)
        self.assertIn('already bound', error['error'])

    def test_release_restart_same_job_stale_callback_and_next_claim(self):
        self.cli('handoff-batch', str(self.turn))  # T1 counter 1
        self.assertEqual(self.cli('release', 'recoveryA'),
                         {'job': 'recoveryA', 'released': True})
        # A fresh CLI invocation is a new process reopening the same ledger;
        # the same task identifier obtains a new ticket (counter 2).
        renewed = self.cli('handoff', 'recoveryA', 'evacuation', '1')
        self.assertEqual(renewed['ticket']['counter'], 2)
        self.assertEqual((renewed['ticket']['start'], renewed['ticket']['pages']), (0, 4))
        # The renewed grant binds the same verified stream-1 four-page prefix.
        self.assertEqual(renewed['prefix']['proof'], COMPLETE_DIGEST_S1_4)
        # The old ticket's release callback must not remove the new grant.
        stale = self.cli('release', 'recoveryA', '--ticket', '1')
        self.assertEqual(stale, {
            'job': 'recoveryA', 'released': False, 'reason': 'stale_ticket',
            'presented_counter': 1, 'active_counter': 2})
        active = self.cli('pool')['active']
        self.assertEqual([(t['job'], t['counter'], t['start'], t['pages']) for t in active],
                         [('recoveryA', 2, 0, 4)])
        # Returning the new ticket by its own counter frees the slots.
        returned = self.cli('release', 'recoveryA', '--ticket', '2')
        self.assertTrue(returned['released'])
        self.assertEqual(returned['reason'], 'released')
        self.assertEqual(self.cli('pool-check'), {'issued': 2, 'occupied': 0, 'free': 4})
        # The stream-2 restorer that waited in the batch is the next claimant.
        next_ticket = self.cli('handoff', 'recoveryB', 'evacuation', '2')
        self.assertEqual((next_ticket['ticket']['counter'], next_ticket['ticket']['start'],
                          next_ticket['ticket']['pages']), (3, 0, 2))
        self.assertEqual(next_ticket['prefix']['proof'], COMPLETE_DIGEST_S2_2)
        self.assertEqual(self.cli('pool-check'), {'issued': 3, 'occupied': 2, 'free': 2})

    def test_gap_file_never_issues_four_page_ticket(self):
        positions = self.cli('positions', 'gap-evac', '1')['positions']
        self.assertEqual([(r['pages'], r['start'], r['stop']) for r in positions],
                         [(2, 0, 130)])
        denied = self.cli('handoff', 'gap-four', 'gap-evac', '1', '--minimum', '4', code=1)
        self.assertEqual(denied['error'], 'too short')
        grant = self.cli('handoff', 'gap-two', 'gap-evac', '1')
        self.assertEqual((grant['ticket']['pages'], grant['ticket']['start']), (2, 0))
        self.assertEqual(grant['prefix']['proof'], PREFIX_DIGEST_S1_2)
        self.assertTrue(self.cli('verify-ticket', 'gap-two', 'gap-evac', '1')['matches'])

    def test_parallel_policy_starts_both_and_records_two_recomputed_pages(self):
        result = self.cli('handoff-batch', str(self.parallel_turn))
        summary = result['summary']
        self.assertEqual((summary['started'], summary['recompute_pages'],
                          summary['slot_pages'], summary['pool_spare']), (2, 2, 4, 0))
        dispositions = {d['job']: d for d in result['dispositions']}
        a, b = dispositions['recoveryA'], dispositions['recoveryB']
        self.assertEqual((a['state'], a['position']['pages'], a['ticket']['start'],
                          a['ticket']['pages'], a['ticket']['counter']),
                         ('started', 2, 0, 2, 1))
        self.assertEqual(a['recompute_pages'], 2)
        self.assertEqual(a['tail_positions'], [2, 3])
        self.assertEqual(a['recompute_evidence']['pages'], 4)
        self.assertEqual(a['recompute_evidence']['digest'], COMPLETE_DIGEST_S1_4)
        self.assertEqual((b['ticket']['start'], b['ticket']['pages'], b['ticket']['counter']),
                         (2, 2, 2))
        self.assertEqual(b['recompute_pages'], 0)

    def test_batch_preview_does_not_spend_counters(self):
        result = self.cli('batch-preview', str(self.turn))
        self.assertTrue(result['read_only'])
        states = {d['job']: d['state'] for d in result['dispositions']}
        self.assertEqual(states, {'recoveryA': 'would_start', 'recoveryB': 'waiting'})
        self.assertEqual(self.cli('pool-check'), {'issued': 0, 'occupied': 0, 'free': 4})

    def test_ineligible_and_overcapacity_items_get_no_ticket(self):
        request = {
            'batch': 'turn-denials',
            'policy': 'tail-first',
            'requests': [
                {'job': 'wrong-layout', 'export': 'evacuation', 'stream': 1,
                 'layout': {'model': 'atlas', 'revision': 'tile-3', 'page_bytes': 8}},
                {'job': 'missing-stream', 'export': 'evacuation', 'stream': 9,
                 'layout': LAYOUT},
                {'job': 'ghost-position', 'export': 'evacuation', 'stream': 1,
                 'layout': LAYOUT, 'position': 3},
                {'job': 'big-one', 'export': 'evacuation', 'stream': 1,
                 'layout': LAYOUT, 'position': 4},
                {'job': 'small-one', 'export': 'evacuation', 'stream': 2,
                 'layout': LAYOUT},
            ],
        }
        path = self.root / 'denials.json'
        path.write_text(json.dumps(request))
        cap_state = self.root / 'cap-state'
        self.cli('ingest', 'evacuation', str(EXAMPLES / 'complete.kv'), '--chunk', '1',
                 directory=cap_state)
        result = self.cli('handoff-batch', str(path), capacity=2, directory=cap_state)
        by_job = {d['job']: d for d in result['dispositions']}
        self.assertEqual(by_job['wrong-layout']['state'], 'denied')
        self.assertEqual(by_job['wrong-layout']['reason'], 'layout differs')
        self.assertEqual(by_job['missing-stream']['state'], 'denied')
        self.assertEqual(by_job['ghost-position']['state'], 'denied')
        self.assertIn('no verified position with 3 pages', by_job['ghost-position']['reason'])
        self.assertEqual(by_job['big-one']['state'], 'denied')
        self.assertIn('outside pool capacity', by_job['big-one']['reason'])
        self.assertIsNone(by_job['big-one']['ticket'])
        self.assertEqual(by_job['small-one']['state'], 'started')
        self.assertEqual((by_job['small-one']['ticket']['start'],
                          by_job['small-one']['ticket']['pages'],
                          by_job['small-one']['ticket']['counter']), (0, 2, 1))
        audit = self.cli('pool', directory=cap_state, capacity=2)
        self.assertEqual([t['job'] for t in audit['active']], ['small-one'])
        self.assertEqual(self.cli('pool-check', directory=cap_state, capacity=2),
                         {'issued': 1, 'occupied': 2, 'free': 0})

    def test_unknown_policy_rejected(self):
        path = self.root / 'bad-policy.json'
        payload = json.loads(self.turn.read_text())
        payload['policy'] = 'magic'
        path.write_text(json.dumps(payload))
        error = self.cli('handoff-batch', str(path), code=1)
        self.assertIn('unknown batch policy', error['error'])

    def test_batch_alias_stdin_and_positional_ticket_callback(self):
        # A short alias and stdin request file both drive the joint entry.
        out, err = StringIO(), StringIO()
        old_stdin = sys.stdin
        sys.stdin = StringIO(self.turn.read_text())
        try:
            with redirect_stdout(out), redirect_stderr(err):
                rc = run(['--directory', str(self.state), 'joint', '-'])
        finally:
            sys.stdin = old_stdin
        self.assertEqual(rc, 0, err.getvalue())
        batch = json.loads(out.getvalue())
        self.assertFalse(batch['replayed'])
        self.assertEqual(batch['dispositions'][0]['ticket']['counter'], 1)
        # Positional ticket form returns the matching ticket.
        returned = self.cli('release', 'recoveryA', '1')
        self.assertTrue(returned['released'])
        # Renew under the same task id, then the old positional callback is stale.
        renewed = self.cli('handoff', 'recoveryA', 'evacuation', '1')
        self.assertEqual(renewed['ticket']['counter'], 2)
        stale = self.cli('release', 'recoveryA', '1')
        self.assertFalse(stale['released'])
        self.assertEqual(stale['reason'], 'stale_ticket')
        self.assertEqual(self.cli('pool')['active'][0]['counter'], 2)


class JointDeskAPITest(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        registry = Registry(self.root / 'exports')
        registry.ingest('evacuation', [(EXAMPLES / 'complete.kv').read_bytes()])
        self.pool = Pool(self.root / 'pool.db', 4)
        self.restorer = Restorer(registry, self.pool)

    def call(self, method, target, body=b''):
        return route(self.restorer.registry, self.restorer, method, target, body)

    def test_http_batch_positions_and_ticket_callback(self):
        batch = (EXAMPLES / 'turn.json').read_bytes()
        status, result = self.call('POST', '/handoff-batch', batch)
        self.assertEqual(status, 201)
        self.assertEqual(result['summary']['started'], 1)
        status, positions = self.call('GET', '/positions?export=evacuation&stream=1')
        self.assertEqual(status, 200)
        self.assertEqual([r['pages'] for r in positions['positions']], [2, 4])
        # Plain return of T1, then restart-equivalent new handoff for same job.
        status, released = self.call('POST', '/release?job=recoveryA')
        self.assertEqual(status, 200)
        self.assertEqual(released, {'job': 'recoveryA', 'released': True})
        handoff_body = json.dumps({'job': 'recoveryA', 'export': 'evacuation', 'stream': 1,
                                   'layout': LAYOUT}).encode()
        status, grant = self.call('POST', '/handoff', handoff_body)
        self.assertEqual(status, 201)
        self.assertEqual(grant['ticket']['counter'], 2)
        # Stale callback for counter 1 via query string keeps counter 2.
        status, callback = self.call('POST', '/release?job=recoveryA&ticket=1')
        self.assertEqual(status, 200)
        self.assertFalse(callback['released'])
        self.assertEqual(callback['reason'], 'stale_ticket')
        status, pool = self.call('GET', '/pool')
        self.assertEqual(pool['active'][0]['counter'], 2)
        # JSON-body callback for the genuine new ticket returns the slots.
        status, returned = self.call('POST', '/release',
                                     json.dumps({'job': 'recoveryA', 'ticket': 2}).encode())
        self.assertTrue(returned['released'])
        status, pool = self.call('GET', '/pool')
        self.assertEqual(pool['active'], [])
        # The waiting stream-2 restorer can now claim through the API too.
        body = json.dumps({'job': 'recoveryB', 'export': 'evacuation', 'stream': 2,
                           'layout': LAYOUT}).encode()
        status, grant_b = self.call('POST', '/handoff', body)
        self.assertEqual(status, 201)
        self.assertEqual(grant_b['ticket']['counter'], 3)

    def test_http_batch_validation_error_is_422(self):
        bad = json.dumps({'batch': 'x', 'policy': 'nope', 'requests': []}).encode()
        status, result = self.call('POST', '/handoff-batch', bad)
        self.assertEqual(status, 422)
        self.assertIn('unknown batch policy', result['error'])


class TicketLedgerCallbackTest(TestCase):
    def test_stale_counter_release_preserves_new_grant(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'ledger.db', 4)
            proof = 'ab' * 32
            first = pool.allocate('task', 4, proof)
            self.assertEqual(first['counter'], 1)
            self.assertTrue(pool.release('task')['released'])
            reopened = Pool(Path(temp) / 'ledger.db', 4)
            second = reopened.allocate('task', 4, proof)
            self.assertEqual(second['counter'], 2)
            stale = reopened.release_ticket('task', 1)
            self.assertFalse(stale['released'])
            self.assertEqual(stale['reason'], 'stale_ticket')
            self.assertEqual(reopened.position('task')['counter'], 2)
            genuine = reopened.release_ticket('task', 2)
            self.assertTrue(genuine['released'])
            self.assertEqual(reopened.audit()['active'], [])
            next_owner = reopened.allocate('next', 2, proof)
            self.assertEqual((next_owner['counter'], next_owner['start']), (3, 0))
