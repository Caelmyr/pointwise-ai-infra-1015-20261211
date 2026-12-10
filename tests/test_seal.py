from hashlib import sha256
from unittest import TestCase

from prefixdock.packet.contracts import Kind
from prefixdock.packet.service import encode, frames
from prefixdock.pagebook.service import PageBook
from prefixdock.seal.contracts import MARK, Prefix, merkle_input
from prefixdock.seal.service import analyze, eligible_in, proof_reference, recognize_losses, workload_summary
from prefixdock.seal.verify import CursorGrid
from prefixdock.workloads.producer import paired


class TestSeal(TestCase):
    def test_duplicate_gap_cannot_fake_complete_seal(self):
        ordinary, overlap = paired(), paired(True)
        self.assertEqual(len(ordinary), len(overlap))
        complete = analyze('source', [ordinary])
        partial = analyze('source', [overlap])
        self.assertEqual(complete['stats']['frames'], partial['stats']['frames'])
        self.assertEqual([row['pages'] for row in complete['latest']], [4, 2])
        self.assertEqual([row['pages'] for row in partial['latest']], [2, 2])
        self.assertIn('unique contiguous prefix', partial['errors'][0]['reason'])

    def test_digest_is_ordered_by_page_position(self):
        source = b''.join((encode(Kind.OPEN, 1, 3, b'net:tile:2'),
                           encode(Kind.PAGE, 1, 1, b'bb'), encode(Kind.PAGE, 1, 0, b'aa')))
        ordered = sha256(sha256(b'aa').digest() + sha256(b'bb').digest()).digest()
        reverse = sha256(sha256(b'bb').digest() + sha256(b'aa').digest()).digest()
        seed = encode(Kind.SEAL, 1, 3, MARK.pack(2, reverse))
        proof = encode(Kind.SEAL, 1, 3, MARK.pack(2, ordered))
        report = analyze('network', [source, seed, proof])
        self.assertEqual(report['errors'][0]['reason'], 'seal digest mismatch')
        self.assertEqual(report['latest'][0]['digest'], ordered.hex())
        self.assertEqual(report['latest'][0]['stop'], len(source + seed + proof))

    def test_evidence_proof_matches_open_to_seal(self):
        data = paired()
        report = analyze('start', [data])
        ref = proof_reference(report, 2)
        rec = Prefix.from_dict(report['latest'][1])
        self.assertEqual(ref['digest'], rec.digest)
        subset = list(frames([data[rec.start: rec.stop]]))
        self.assertEqual(subset[0].kind, Kind.OPEN)
        self.assertEqual(subset[-1].kind, Kind.SEAL)
        self.assertEqual([x.stream for x in subset], [2, 2, 2, 2])

    def test_explicit_generation_and_layout(self):
        source = b''.join((encode(Kind.OPEN, 1, 3, b'net:tile:2'), encode(Kind.PAGE, 1, 0, b'aa')))
        ordered = sha256(sha256(b'aa').digest()).digest()
        stale = encode(Kind.SEAL, 1, 2, MARK.pack(1, ordered))
        current = encode(Kind.SEAL, 1, 3, MARK.pack(1, ordered))
        report = analyze('network', [source, stale, current])
        self.assertEqual(report['errors'][0]['reason'], 'seal generation or structure mismatch')
        self.assertEqual(len(eligible_in(report, 1, model='net', revision='tile')), 1)
        self.assertFalse(eligible_in(report, 1, revision='new'))

    def test_fault_sample_cap_keeps_latest(self):
        payload = b''.join(encode(Kind.PAGE, 1, i, b'x') for i in range(9))
        result = analyze('invalid', [payload], fault_cap=2)
        self.assertEqual(result['stats']['faults'], 9)
        self.assertEqual(len(result['errors']), 2)
        self.assertEqual(result['errors'][-1]['stop'], len(payload))
        losses = recognize_losses(result)
        self.assertEqual(losses['sample_reasons'], {'stream has no active session': 2})
        self.assertEqual(losses['all_faults'], 9)

    def test_earlier_seal_can_be_examined_in_grid(self):
        book, grid = PageBook(), CursorGrid('verify')
        for item in frames([paired()]):
            if item.kind == Kind.SEAL:
                grid.candidate(item, book.session(item.stream))
            else:
                book.apply(item)
        evidence = grid.evidence_window(1, 1, 2)
        self.assertEqual(evidence['start'], 0)
        self.assertLess(evidence['stop'], grid.evidence_window(1, 1, 4)['stop'])
        self.assertEqual([r['pages'] for r in grid.audit()], [2, 4, 2])
        self.assertEqual([r['pages'] for r in grid.latest()], [4, 2])

    def test_layout_summary_values(self):
        base = analyze('train', [paired()])
        rows = workload_summary(base)['layouts']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['streams'], 2)
        self.assertEqual(rows[0]['pages'], 6)
        self.assertEqual(rows[0]['bytes'], 48)
        self.assertEqual(rows[0]['page_bytes'], 8)
