from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from prefixdock.packet.contracts import CHECKSUM, HEADER, Kind, SYNC
from prefixdock.packet.decode import Decoder
from prefixdock.packet.service import encode, frame_index, frames, inspect_range, read_blocks


class TestPacket(TestCase):
    def test_fragmented_header_body_and_crc(self):
        first = encode(Kind.OPEN, 9, 0x1023, b'g:r:8')
        second = encode(Kind.PAGE, 9, 0, b'12345678')
        payload = first + second
        for cut in range(len(payload)):
            with self.subTest(cut=cut):
                result = list(frames([payload[:cut], b'', payload[cut:]]))
                self.assertEqual([x.kind for x in result], [Kind.OPEN, Kind.PAGE])
                self.assertEqual([x.number for x in result], [0x1023, 0])
                self.assertEqual(result[1].start, len(first))
                self.assertEqual(result[1].stop, len(payload))

    def test_crc_fault_skips_exactly_one_valid_header_frame(self):
        raw = encode(Kind.PAGE, 1, 0, b'12345678')
        bad = raw[:-1] + bytes([raw[-1] ^ 1])
        results = list(frames([bad[:15], bad[15:] + raw]))
        self.assertEqual(results[0].reason, 'crc')
        self.assertEqual(results[0].skipped, len(raw))
        self.assertEqual(results[1].number, 0)
        self.assertEqual(results[1].payload, b'12345678')

    def test_truncation_has_full_absolute_span(self):
        head = encode(Kind.CLOSE, 1, 1)
        tail = encode(Kind.PAGE, 1, 2, b'12345678')
        for leftover in (1, HEADER.size, len(tail) - 1):
            results = list(frames([head, tail[:leftover]]))
            self.assertEqual(len(results), 2)
            self.assertEqual(results[1].reason, 'truncated')
            self.assertEqual((results[1].start, results[1].stop), (len(head), len(head) + leftover))

    def test_header_budget_aborts_before_reading_body(self):
        header = HEADER.pack(SYNC, 17, Kind.PAGE, 1, 0)
        decoder = Decoder(max_body=16)
        with self.assertRaisesRegex(ValueError, 'header at 0'):
            list(decoder.read(memoryview(header + b'x' * 5000)))
        self.assertEqual(decoder.offset, HEADER.size)
        self.assertEqual(decoder.peak_bytes, HEADER.size)
        self.assertIsNone(decoder.finish())

    def test_no_body_requires_checksum(self):
        close = encode(Kind.CLOSE, 2, 4)
        self.assertEqual(len(close), HEADER.size + CHECKSUM.size)
        decoder = Decoder()
        partial = list(decoder.read(memoryview(close[:-1])))
        self.assertEqual(partial, [])
        [complete] = list(decoder.read(memoryview(close[-1:])))
        self.assertEqual(complete.payload, b'')
        self.assertEqual(complete.kind, Kind.CLOSE)
        self.assertIsNone(decoder.finish())

    def test_range_keeps_boundary_straddling_frames(self):
        source = encode(Kind.PAGE, 1, 1, b'first') + encode(Kind.CLOSE, 1, 3)
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'stream'
            path.write_bytes(source)
            summary = inspect_range(path, 2, len(source), width=3)
            self.assertEqual([entry['inside'] for entry in summary['frames']], [False, True])
            self.assertEqual([entry['type'] for entry in summary['frames']], ['PAGE', 'CLOSE'])
            self.assertEqual(b''.join(read_blocks(path, 3)), source)
            self.assertEqual(frame_index([source])[0]['payload_bytes'], 5)
