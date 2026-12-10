from unittest import TestCase

from prefixdock.packet.contracts import Kind
from prefixdock.packet.service import encode, frames
from prefixdock.pagebook.contracts import TensorLayout
from prefixdock.pagebook.service import PageBook


def block(kind, stream, position, data=b''):
    return next(frames([encode(kind, stream, position, data)]))


class TestPageBook(TestCase):
    def setUp(self):
        self.book = PageBook()
        self.layout = TensorLayout('atlas', 'tile-2', 3)
        self.book.apply(block(Kind.OPEN, 4, 1, self.layout.encode()))

    def add(self, index, data=b'abc', stream=4):
        return self.book.apply(block(Kind.PAGE, stream, index, data))

    def test_gap_closes_only_when_missing_position_arrives(self):
        self.add(3)
        self.add(1)
        self.add(0)
        interim = self.book.inspect(4, 4)
        self.assertEqual(interim['contiguous'], 2)
        self.assertEqual(interim['missing'], [2])
        self.assertEqual(self.book.coverage(4)['intervals'], [[0, 2], [3, 4]])
        self.add(2)
        self.assertEqual(self.book.inspect(4, 4)['contiguous'], 4)

    def test_exact_replay_retains_first_proof(self):
        first = self.add(2)
        duplicate = self.add(2)
        self.assertEqual(duplicate, first)
        result = self.book.inspect(4, 3)
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(result['unique'], 1)
        self.assertEqual(result['missing'], [0, 1])
        self.assertEqual(self.book.page_receipt(4, 2)['checksum'], first.checksum)

    def test_conflicting_page_marked_without_replacing_bytes(self):
        first = self.add(0)
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            self.add(0, b'zzz')
        result = self.book.page_receipt(4, 0)
        self.assertTrue(result['conflicted'])
        self.assertEqual(result['checksum'], first.checksum)
        self.assertEqual(self.book.coverage(4)['intervals'], [])
        self.assertEqual(self.book.inspect(4, 1)['conflicts'], [0])

    def test_encoder_session_per_stream(self):
        self.book.apply(block(Kind.OPEN, 1, 1, b'iris:dense:3'))
        self.add(2, stream=1)
        self.add(0)
        state = self.book.status()
        self.assertEqual([row['stream'] for row in state], [1, 4])
        self.assertEqual([row['layout']['model'] for row in state], ['iris', 'atlas'])
        self.assertEqual([row['contiguous'] for row in state], [0, 1])

    def test_close_requires_same_generation(self):
        with self.assertRaisesRegex(ValueError, 'wrong session'):
            self.book.apply(block(Kind.CLOSE, 4, 2))
        self.assertFalse(self.book.inspect(4, 1)['closed'])
        self.book.apply(block(Kind.CLOSE, 4, 1))
        self.assertTrue(self.book.inspect(4, 1)['closed'])
        with self.assertRaisesRegex(ValueError, 'no active'):
            self.add(1)
        with self.assertRaisesRegex(ValueError, 'must advance'):
            self.book.apply(block(Kind.OPEN, 4, 1, b'atlas:tile-2:3'))

    def test_new_generation_gets_fresh_state(self):
        self.add(0)
        self.book.apply(block(Kind.OPEN, 4, 3, b'atlas:tile-3:2'))
        state = self.book.inspect(4, 1)
        self.assertEqual(state['generation'], 3)
        self.assertEqual(state['layout']['revision'], 'tile-3')
        self.assertEqual(state['missing'], [0])
        with self.assertRaisesRegex(ValueError, 'invalid page dimensions'):
            self.add(0)
        self.assertEqual(self.book.inspect(4, 1)['unique'], 0)
