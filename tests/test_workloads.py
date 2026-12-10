from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.packet.service import frame_index
from prefixdock.seal.service import analyze
from prefixdock.workloads.contracts import Workload
from prefixdock.workloads.producer import generate, irregular, paired
from prefixdock.workloads.service import bench, fixed_cut, fuzz, layers, truncations, write_example


class TestWorkloads(TestCase):
    def test_prime_page_count_keeps_odd_tail(self):
        result = layers(17, 3)
        self.assertEqual(result['usable'], 51)
        self.assertEqual(result['received'], 51)
        self.assertEqual(result['shape'], {'pages': 17, 'streams': 3, 'seals_per_stream': 1, 'width': 8})
        sample = analyze('probe', generate(Workload(17, 3, (3, 13))))
        self.assertEqual(sample['stats']['seal'], 9)
        self.assertEqual([item['pages'] for item in sample['latest']], [17] * 3)

    def test_random_slices_are_local_and_replayable(self):
        data = paired()
        first = list(irregular(data, 43, 11))
        again = list(irregular(data, 43, 11))
        changing = list(irregular(data, 29, 11))
        self.assertEqual(b''.join(changing), data)
        self.assertEqual(first, again)
        self.assertNotEqual(first, changing)
        self.assertTrue(all(1 <= len(x) <= 11 for x in first))
        self.assertEqual(fixed_cut(first, 19, 6), {'bytes': len(data), 'frames': 13, 'seed': 19})

    def test_cut_before_opening_and_after_close(self):
        data = paired()
        rows = truncations([0, 2, len(data) - 1, len(data)])
        self.assertEqual(rows[0], {'stop': 0, 'frames': 0, 'errors': 0, 'cursors': []})
        self.assertEqual(rows[1]['errors'], 1)
        self.assertEqual(rows[2]['errors'], 1)
        self.assertEqual(rows[2]['cursors'], [4, 2])
        self.assertEqual(rows[-1]['errors'], 0)
        self.assertEqual(rows[-1]['cursors'], [4, 2])

    def test_probe_measures_streamed_data(self):
        result = bench(27, 2)
        self.assertEqual(result['pages'], 27)
        self.assertEqual(result['results'], 27)
        self.assertEqual(result['repeat'], 2)
        self.assertGreater(result['peak_bytes'], 0)
        self.assertGreater(result['pages_per_second'], 0)
        self.assertGreater(result['p95_ms'], 0)

    def test_seeded_fuzz_replays_both_equal_size_cases(self):
        sample = fuzz(4, 17)
        self.assertEqual(sample['seed'], 17)
        self.assertEqual(sample['equivalent_runs'], 10)
        self.assertEqual(len(paired()), len(paired(True)))
        self.assertEqual(len(frame_index([paired()])), len(frame_index([paired(True)])))

    def test_export_samples_do_not_overwrite(self):
        with TemporaryDirectory() as directory:
            target = Path(directory) / 'example.bin'
            info = write_example(target, True)
            self.assertEqual(info['bytes'], target.stat().st_size)
            self.assertEqual(info['records'], 13)
            self.assertEqual(target.read_bytes(), paired(True))
            with self.assertRaises(FileExistsError):
                write_example(target, False)
            self.assertEqual(target.read_bytes(), paired(True))
