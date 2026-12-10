from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.allocator.service import Pool
from prefixdock.pagebook.contracts import TensorLayout
from prefixdock.registry.service import Registry
from prefixdock.restore.contracts import Request
from prefixdock.restore.service import Restorer
from prefixdock.workloads.contracts import LAYOUT
from prefixdock.workloads.producer import paired


class TestRestore(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        registry = Registry(self.root / 'registry')
        registry.ingest('input', [paired()])
        registry.ingest('gap', [paired(True)])
        self.restorer = Restorer(registry, Pool(self.root / 'pool.db', 4))
        self.a = Request('jobA', 'input', 1, LAYOUT)
        self.b = Request('jobB', 'input', 2, LAYOUT)

    def test_correct_prefix_proof_and_layout(self):
        plan = self.restorer.preview(self.a)
        self.assertEqual(plan['generation'], 1)
        self.assertEqual(plan['length'], 4)
        self.assertEqual(plan['byte_width'], 8)
        self.assertEqual(plan['export'], 'input')
        proof = self.restorer.preflight(self.a)
        self.assertEqual(proof['source']['digest'], plan['proof'])
        self.assertEqual(proof['source']['bounds'], [plan['source_start'], plan['source_stop']])
        self.assertEqual(proof['pool']['free'], 4)

    def test_preview_and_forecast_are_read_only(self):
        summary = self.restorer.matrix([self.a, self.b])
        self.assertEqual(summary['demand'], 6)
        self.assertEqual(summary['spare'], 4)
        self.assertEqual(summary['overcommit'], 2)
        forecast = self.restorer.forecast([self.a, self.b])
        self.assertEqual(forecast['results'][0], {'job': 'jobA', 'length': 4, 'start': 0})
        self.assertEqual(forecast['results'][1]['blocked'], 'range_unavailable')
        self.assertFalse(self.restorer.pool.position('jobA')['held'])

    def test_mismatched_tensor_layout_does_not_allocate(self):
        wrong = Request('jobA', 'input', 1, TensorLayout('atlas', 'tile-3', 8))
        with self.assertRaisesRegex(ValueError, 'layout differs'):
            self.restorer.handoff(wrong)
        self.assertEqual(self.restorer.pool.audit()['spare'], 4)
        mixed = self.restorer.matrix([wrong, self.b])
        self.assertEqual(mixed['errors'][0]['job'], 'jobA')
        self.assertEqual(mixed['demand'], 2)

    def test_missing_page_uses_earlier_seal(self):
        altered = Request('jobA', 'gap', 1, LAYOUT)
        ref = self.restorer.preview(altered)
        self.assertEqual(ref['length'], 2)
        with self.assertRaisesRegex(ValueError, 'too short'):
            self.restorer.handoff(Request('jobA', 'gap', 1, LAYOUT, minimum=3))
        self.assertEqual(self.restorer.pool.audit()['spare'], 4)
        grant = self.restorer.handoff(altered)
        self.assertEqual(grant['ticket']['start'], 0)
        self.assertEqual(self.restorer.handoff(self.b)['ticket']['start'], 2)

    def test_receipt_binds_export_even_when_digest_matches(self):
        g = self.restorer.handoff(self.b)
        fresh = Restorer(Registry(self.root / 'registry'), Pool(self.root / 'pool.db', 4))
        self.assertEqual(fresh.verify(self.b), {'job': 'jobB', 'matches': True,
                                               'counter': g['ticket']['counter'], 'pages': 2})
        changed = Request('jobB', 'gap', 2, LAYOUT)
        self.assertEqual(fresh.preview(self.b)['proof'], fresh.preview(changed)['proof'])
        self.assertFalse(fresh.verify(changed)['matches'])
        with self.assertRaisesRegex(ValueError, 'already holds'):
            fresh.handoff(changed)

    def test_observe_current_pool_and_source(self):
        self.restorer.handoff(self.a)
        result = self.restorer.session_observation(self.a)
        self.assertTrue(result['source_stream']['closed'])
        self.assertTrue(result['ticket']['held'])
        self.assertEqual(result['prefix']['length'], 4)
        self.assertEqual(result['fit'], [])
        pending = self.restorer.session_observation(self.b)
        self.assertFalse(pending['ticket']['held'])
        self.assertEqual(pending['fit'], [])
