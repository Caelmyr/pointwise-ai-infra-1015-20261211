from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.allocator.service import Pool


class TestAllocator(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / 'pool.db'
        self.pool = Pool(self.database, 6)
        self.proof = 'ab' * 32

    def test_adjacent_allocations_and_single_gap(self):
        a = self.pool.allocate('a', 2, self.proof)
        b = self.pool.allocate('b', 1, self.proof)
        self.assertEqual((a['start'], b['start']), (0, 2))
        self.assertEqual(self.pool.audit()['free'], [[3, 6]])
        self.assertEqual(self.pool.audit()['spare'], 3)
        self.assertEqual(self.pool.position('b')['stop'], 3)
        self.assertEqual(self.pool.would_fit(2), [{'start': 3, 'stop': 5}])

    def test_fragmentation_blocks_contiguous_lease(self):
        for job in ('a', 'b', 'c'):
            self.pool.allocate(job, 2, self.proof)
        self.pool.release('a')
        self.pool.release('c')
        tape = self.pool.audit()
        self.assertEqual(tape['spare'], 4)
        self.assertEqual(tape['largest_open'], 2)
        with self.assertRaisesRegex(ValueError, 'no contiguous'):
            self.pool.allocate('big', 3, self.proof)
        self.assertEqual(self.pool.audit(), tape)
        self.assertEqual(self.pool.checks()['issued'], 3)

    def test_same_prefix_retry_does_not_reserve_twice(self):
        first = self.pool.allocate('retry', 3, self.proof)
        new_owner = Pool(self.database, 6)
        self.assertEqual(new_owner.allocate('retry', 3, self.proof), first)
        self.assertEqual(len(new_owner.audit()['active']), 1)
        self.assertEqual(new_owner.checks(), {'issued': 1, 'occupied': 3, 'free': 3})
        with self.assertRaisesRegex(ValueError, 'already holds'):
            new_owner.allocate('retry', 2, self.proof)

    def test_release_reuses_range_and_advances_counter(self):
        first = self.pool.allocate('task', 2, self.proof)
        self.assertTrue(self.pool.release('task')['released'])
        self.assertFalse(self.pool.release('task')['released'])
        self.assertEqual(self.pool.position('task'), {'job': 'task', 'held': False})
        second = self.pool.allocate('task', 2, self.proof)
        self.assertEqual(second['start'], first['start'])
        self.assertGreater(second['counter'], first['counter'])
        self.assertEqual(self.pool.checks()['occupied'], 2)

    def test_pool_configuration_survives_reopening(self):
        self.pool.allocate('active', 1, self.proof)
        with self.assertRaisesRegex(ValueError, 'changed'):
            Pool(self.database, 7)
        same = Pool(self.database, 6)
        self.assertEqual(same.audit()['spare'], 5)
        self.assertEqual(same.audit()['active'][0]['job'], 'active')
        self.assertEqual(same.checks()['issued'], 1)

    def test_bad_requests_do_not_spend_a_counter(self):
        for pages, proof in ((0, self.proof), (7, self.proof), (1, 'x' * 64), (1, 'short')):
            with self.subTest(pages=pages, proof=proof), self.assertRaises(ValueError):
                self.pool.allocate('bad', pages, proof)
        self.assertEqual(self.pool.audit()['active'], [])
        self.assertEqual(self.pool.checks(), {'issued': 0, 'occupied': 0, 'free': 6})
