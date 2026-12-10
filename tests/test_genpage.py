from hashlib import sha256
from pathlib import Path
from unittest import TestCase

from prefixdock.packet.contracts import Kind
from prefixdock.packet.service import encode, encode_genpage, frames
from prefixdock.pagebook.contracts import TensorLayout
from prefixdock.pagebook.service import PageBook
from prefixdock.seal.service import analyze
from prefixdock.workloads.producer import generation_replay, irregular, paired


def frame(kind, stream, number, payload=b''):
    return next(frames([encode(kind, stream, number, payload)]))


def catalog_pages(report, stream, generation, sealed_pages):
    return [item for item in report['page_catalog']
            if item['stream'] == stream and item['generation'] == generation
            and item['position'] < sealed_pages]


class TestGenPage(TestCase):
    LAYOUT = TensorLayout('atlas', 'tile-1', 8)

    def test_type5_frame_carries_generation_prefix_and_local_position(self):
        raw = encode_genpage(3, 7, 2, b'12345678')
        block = next(frames([raw]))
        self.assertEqual(block.kind, Kind.GENPAGE)
        self.assertEqual(block.stream, 3)
        self.assertEqual(block.number, 7)
        self.assertEqual(block.payload[:4], (2).to_bytes(4, 'big'))
        self.assertEqual(block.payload[4:], b'12345678')
        self.assertEqual(block.start, 0)
        self.assertEqual(block.stop, len(raw))

    def test_current_generation_genpage_fills_replays_and_conflicts(self):
        book = PageBook()
        book.apply(frame(Kind.OPEN, 1, 1, self.LAYOUT.encode()))
        q0, q1 = b'pagezero', b'page-one'
        first = book.apply(next(frames([encode_genpage(1, 0, 1, q0)])))
        self.assertEqual(first.page.checksum, sha256(q0).hexdigest())
        replay = book.apply(next(frames([encode_genpage(1, 0, 1, q0)])))
        self.assertEqual(replay.page.checksum, first.page.checksum)
        book.apply(next(frames([encode_genpage(1, 1, 1, q1)])))
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            book.apply(next(frames([encode_genpage(1, 1, 1, b'otherbyt')])))
        result = book.inspect(1, 2)
        self.assertEqual(result['contiguous'], 2)
        self.assertEqual(result['conflicts'], [1])
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(book.classification()['outcomes'],
                         {'fill': 2, 'replay': 1, 'conflict': 1})
        # The first bytes are preserved for independent verification.
        self.assertEqual(book.page_receipt(1, 1)['checksum'], sha256(q1).hexdigest())

    def test_foreign_generation_retransmit_after_new_open_is_isolated(self):
        data = generation_replay()
        report = analyze('gen', [data])
        outcomes = report['page_outcomes']
        self.assertEqual(outcomes['foreign'], 3)
        self.assertEqual(outcomes['conflict'], 1)
        foreign = [e for e in report['page_events'] if e['outcome'] == 'foreign']
        archived = [e for e in foreign if e['detail'] == 'archived_replay']
        self.assertEqual([(e['page_generation'], e['position']) for e in archived],
                         [(1, 1), (1, 2)])
        self.assertTrue(any(e['detail'] == 'foreign_generation' for e in foreign))
        # The new generation's short seal still verifies despite the conflict.
        positions = [(r['generation'], r['pages']) for r in report['positions']]
        self.assertIn((1, 2), positions)
        self.assertIn((1, 4), positions)
        self.assertIn((2, 1), positions)
        gen2 = [r for r in report['positions'] if r['generation'] == 2][0]
        self.assertEqual((gen2['pages'], gen2['start'], gen2['stop']), (1, 246, 524))
        self.assertEqual([p['position'] for p in catalog_pages(report, 1, 2, 1)], [0])
        # Exactly the one conflicting current-gen frame is an error sample.
        self.assertEqual(len(report['errors']), 1)
        self.assertIn('conflicting bytes', report['errors'][0]['reason'])

    def test_genpage_candidate_identical_under_any_split(self):
        data = generation_replay()
        base = analyze('gen', [data])
        splits = [
            analyze('gen', (bytes([b]) for b in data)),
            analyze('gen', irregular(data, 11, 3)),
            analyze('gen', irregular(data, 23, 17)),
            analyze('gen', [data[0:9], data[9:400], data[400:]]),
        ]
        for report in splits:
            self.assertEqual(report['positions'], base['positions'])
            self.assertEqual(report['page_catalog'], base['page_catalog'])
            self.assertEqual(report['page_outcomes'], base['page_outcomes'])
            self.assertEqual(report['page_events'], base['page_events'])

    def test_genpage_dimension_mismatch_is_an_error_without_evidence(self):
        # GENPAGE page body shorter than the OPEN-declared width is rejected.
        raw = b''.join([
            encode(Kind.OPEN, 1, 1, self.LAYOUT.encode()),
            encode_genpage(1, 0, 1, b'short'),
        ])
        report = analyze('gen', [raw])
        self.assertEqual(report['positions'], [])
        self.assertTrue(any('invalid page dimensions' in e['reason'] for e in report['errors']))
        self.assertEqual(report['page_outcomes'].get('fill', 0), 0)

    def test_shipped_examples_match_producer_and_keep_multiple_positions(self):
        root = Path(__file__).resolve().parents[1]
        complete = (root / 'examples' / 'complete.kv').read_bytes()
        gap = (root / 'examples' / 'gap.kv').read_bytes()
        self.assertEqual(complete, paired())
        self.assertEqual(gap, paired(True))
        report = analyze('evacuation', [complete])
        by_stream = {}
        for row in report['positions']:
            by_stream.setdefault(row['stream'], []).append((row['generation'], row['pages']))
        self.assertEqual(sorted(by_stream[1]), [(1, 2), (1, 4)])
        self.assertEqual(by_stream[2], [(1, 2)])
        # Each position window runs from its OPEN to its own SEAL and the
        # catalog joins the exact page frames covered by the sealed prefix.
        row2 = next(r for r in report['positions'] if r['stream'] == 1 and r['pages'] == 2)
        row4 = next(r for r in report['positions'] if r['stream'] == 1 and r['pages'] == 4)
        self.assertEqual((row2['start'], row2['stop']), (0, 130))
        self.assertEqual((row4['start'], row4['stop']), (0, 230))
        pages2 = catalog_pages(report, 1, 1, 2)
        pages4 = catalog_pages(report, 1, 1, 4)
        self.assertEqual([p['position'] for p in pages2], [0, 1])
        self.assertEqual([p['position'] for p in pages4], [0, 1, 2, 3])
        self.assertEqual([(p['start'], p['stop']) for p in pages2],
                         [(30, 54), (54, 78)])
        for page in pages4:
            self.assertLess(page['start'], page['stop'])

    def test_gap_capture_keeps_short_prefix_and_rejects_fake_long_seal(self):
        root = Path(__file__).resolve().parents[1]
        gap = (root / 'examples' / 'gap.kv').read_bytes()
        report = analyze('gap', [gap])
        self.assertEqual([(r['stream'], r['pages']) for r in report['positions']],
                         [(1, 2), (2, 2)])
        self.assertEqual(report['stats']['faults'], 1)
        self.assertEqual(report['page_outcomes'], {'fill': 5, 'replay': 1})

    def test_complete_candidates_equal_for_byte_irregular_and_whole_splits(self):
        from prefixdock.packet.service import read_blocks

        root = Path(__file__).resolve().parents[1]
        path = root / 'examples' / 'complete.kv'
        data = path.read_bytes()
        expected = analyze('evacuation', [data])['positions']
        splits = [
            analyze('evacuation', (bytes([byte]) for byte in data))['positions'],
            analyze('evacuation', read_blocks(path, 1))['positions'],
            analyze('evacuation', read_blocks(path, 7))['positions'],
            analyze('evacuation', irregular(data, 49, 49))['positions'],
            analyze('evacuation', irregular(data, 3, 3))['positions'],
        ]
        for positions in splits:
            self.assertEqual(positions, expected)
        self.assertEqual([(r['stream'], r['generation'], r['pages']) for r in expected],
                         [(1, 1, 2), (1, 1, 4), (2, 1, 2)])

    def test_bounded_event_log_keeps_counters_complete(self):
        data = b''.join(encode_genpage(1, i % 4, 1, bytes([65 + i % 26]) * 8)
                        for i in range(40))
        # No OPEN: every genpage is unattached and classified foreign-ish via
        # the no-current-session path; the log sample is bounded but counts all.
        report = analyze('gen', [data], event_cap=5)
        self.assertLessEqual(len(report['page_events']), 5)
        self.assertEqual(sum(report['page_outcomes'].values()), 40)
