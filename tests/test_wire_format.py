"""Unit tests for binary framing and StreamParser."""

import unittest
from common.wire_format import (
    ACK_SIZE,
    FRAME_HEADER_SIZE,
    MAGIC_BYTES,
    MSG_TYPE_ACK,
    MSG_TYPE_ALERT,
    MSG_TYPE_BULK,
    MSG_TYPE_TELEMETRY,
    TIER_CRITICAL,
    TIER_WARNING,
    StreamParser,
    pack_ack,
    pack_frame,
    unpack_ack,
    unpack_header,
)


class TestWireFormat(unittest.TestCase):
    def test_header_sizes(self):
        self.assertEqual(FRAME_HEADER_SIZE, 28)
        self.assertEqual(ACK_SIZE, 16)

    def test_frame_header_pack_unpack(self):
        raw = pack_frame(MSG_TYPE_ALERT, 42, 1000500, b"A" * 512, TIER_CRITICAL, 100, 0)
        self.assertEqual(len(raw), 28 + 512)
        hdr = unpack_header(raw)
        self.assertEqual(hdr.magic_bytes, MAGIC_BYTES)
        self.assertEqual(hdr.msg_type, MSG_TYPE_ALERT)
        self.assertEqual(hdr.severity_tier, TIER_CRITICAL)
        self.assertEqual(hdr.msg_id, 42)
        self.assertEqual(hdr.ttl_ms, 100)
        self.assertEqual(hdr.payload_len, 512)

    def test_large_monotonic_timestamp_no_32bit_overflow(self):
        # > 49.7 days uptime (2**32 ms = 4,294,967,296 ms) must pack/unpack cleanly with relative ttl_ms
        ts_ms = (1 << 32) + 987654
        raw = pack_frame(MSG_TYPE_ALERT, 99, ts_ms, b"Alert", TIER_CRITICAL, 100, 0)
        hdr = unpack_header(raw)
        self.assertEqual(hdr.timestamp_ms, ts_ms)
        self.assertEqual(hdr.ttl_ms, 100)

    def test_ack_packet_pack_unpack(self):
        raw = pack_ack(101, 987654321, MSG_TYPE_BULK)
        self.assertEqual(len(raw), 16)
        ack = unpack_ack(raw)
        self.assertEqual(ack.magic_bytes, MAGIC_BYTES)
        self.assertEqual(ack.msg_type, MSG_TYPE_ACK)
        self.assertEqual(ack.ack_seq, 101)
        self.assertEqual(ack.recv_timestamp_ms, 987654321)

    def test_stream_parser_fragmentation(self):
        parser = StreamParser()
        frame = pack_frame(MSG_TYPE_TELEMETRY, 1, 2000, b"Telemetry payload")
        frames = []
        for i in range(0, len(frame), 3):
            frames.extend(parser.feed(frame[i : i + 3]))
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0][0].msg_id, 1)
        self.assertEqual(frames[0][1], b"Telemetry payload")

    def test_stream_parser_sync_recovery(self):
        parser = StreamParser()
        valid = pack_frame(MSG_TYPE_ALERT, 7, 3000, b"ValidAlert", TIER_WARNING, 3500)
        frames = parser.feed(b"\x00\xFFGarbageNoise" + valid)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0][0].msg_id, 7)
        self.assertGreater(parser.bytes_corrupted, 0)

    def test_multiple_consecutive_frames(self):
        parser = StreamParser()
        stream = (
            pack_frame(MSG_TYPE_ALERT, 1, 100, b"alert", TIER_CRITICAL, 200)
            + pack_frame(MSG_TYPE_TELEMETRY, 2, 101, b"telem")
            + pack_frame(MSG_TYPE_BULK, 3, 102, b"bulk", chunk_offset=8192)
        )
        frames = parser.feed(stream)
        self.assertEqual([f[0].msg_id for f in frames], [1, 2, 3])
        self.assertEqual(frames[2][0].chunk_offset, 8192)


if __name__ == "__main__":
    unittest.main()
