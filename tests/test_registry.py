from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.registry.service import Registry
from prefixdock.workloads.producer import paired


class TestRegistry(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.registry = Registry(self.root)
        self.complete = paired()
        self.gap = paired(True)

    def test_reopen_and_page_names(self):
        first = self.registry.ingest('first', [self.complete])
        self.registry.ingest('second', [self.gap])
        loaded = Registry(self.root)
        self.assertEqual(loaded.load('first'), first)
        self.assertEqual(loaded.listing(limit=1), {'exports': ['first'], 'after': 'first'})
        self.assertEqual(loaded.listing(after='first'), {'exports': ['second'], 'after': 'second'})
        self.assertEqual(loaded.listing(after='second'), {'exports': [], 'after': 'second'})

    def test_same_input_different_cut_is_idempotent(self):
        base = self.registry.ingest('same', [self.complete])
        other = self.registry.ingest('same', (bytes([byte]) for byte in self.complete))
        self.assertEqual(other, base)
        files = list(self.root.iterdir())
        self.assertEqual([file.name for file in files], ['same.json'])
        self.assertEqual(files[0].read_bytes().splitlines()[0].decode(), base['digest'])

    def test_attempt_to_rebind_preserves_bytes(self):
        before = self.registry.ingest('evac', [self.complete])
        with self.assertRaisesRegex(ValueError, 'another digest'):
            self.registry.ingest('evac', [self.gap])
        self.assertEqual(self.registry.load('evac'), before)
        self.assertEqual([x.name for x in self.root.iterdir()], ['evac.json'])
        self.assertEqual(self.registry.candidates('evac', 1)[0]['pages'], 4)

    def test_broken_export_is_reported_without_affecting_good_one(self):
        self.registry.ingest('complete', [self.complete])
        self.registry.ingest('bad', [self.gap])
        target = self.root / 'bad.json'
        target.write_bytes(target.read_bytes()[:-5])
        with self.assertRaisesRegex(ValueError, 'corrupted'):
            self.registry.load('bad')
        self.assertEqual(self.registry.quarantine(), {'healthy': ['complete'], 'unreadable': ['bad']})
        self.assertEqual(self.registry.inspect('complete')['restorable_pages'], 6)

    def test_failed_read_leaves_no_export(self):
        def damaged():
            yield self.complete
            yield b'X' * 32

        with self.assertRaisesRegex(ValueError, 'invalid packet header'):
            self.registry.ingest('damaged', damaged())
        self.assertEqual(self.registry.listing()['exports'], [])
        with self.assertRaises(KeyError):
            self.registry.load('damaged')
        self.assertEqual(list(self.root.iterdir()), [])

    def test_compare_explains_coverage_loss(self):
        self.registry.ingest('complete', [self.complete])
        self.registry.ingest('gap', [self.gap])
        result = self.registry.diff('complete', 'gap')
        changes = {row['stream']: row for row in result['changes']}
        self.assertEqual((changes[1]['left'], changes[1]['right']), (4, 2))
        self.assertNotEqual(changes[1]['left_digest'], changes[1]['right_digest'])
        self.assertEqual(self.registry.stats('gap')['loss']['all_faults'], 1)
        self.assertEqual(self.registry.proof('gap', 1)['pages'], 2)
