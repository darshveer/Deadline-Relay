"""Unit tests for 8 KB chunk slicing, offset bitmap, server file reassembly, and TTL overflow."""

import csv
import pathlib
import tempfile
import unittest
from client import DeadlineRelayClient
from common.wire_format import FrameHeader, MAGIC_BYTES, MSG_TYPE_ALERT, MSG_TYPE_BULK, TIER_CRITICAL
from server import DeadlineRelayServer


class TestResumption(unittest.TestCase):
    def test_chunk_slicing_and_bitmap(self):
        client = DeadlineRelayClient(chunk_size=8192)
        blob = b"X" * (8192 * 3)

        ids = client.enqueue_bulk_data(blob)
        self.assertEqual(len(ids), 3)
        self.assertEqual([c[2] for c in client.q3_bulk], [0, 8192, 16384])

        client.acknowledged_chunk_offsets.update([0, 8192])
        client.q3_bulk.clear()

        resumed = client.enqueue_bulk_data(blob)
        self.assertEqual(len(resumed), 1)
        self.assertEqual(client.q3_bulk[0][2], 16384)

        # New file transfer with resume=False clears bitmap and queues all 3 chunks
        client.q3_bulk.clear()
        fresh = client.enqueue_bulk_data(blob, resume=False)
        self.assertEqual(len(fresh), 3)
        self.assertEqual(len(client.acknowledged_chunk_offsets), 0)

    def test_server_resumable_reassembly(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = pathlib.Path(tmp)
            srv = DeadlineRelayServer(metrics_file=str(out_dir / "m.csv"), out_dir=str(out_dir))

            c1 = b"FIRST_PART_" * 32
            c2 = b"SECOND_PART" * 32
            h2 = FrameHeader(MAGIC_BYTES, MSG_TYPE_BULK, 0, 2, 1000, 0, len(c1), len(c2))
            h1 = FrameHeader(MAGIC_BYTES, MSG_TYPE_BULK, 0, 1, 900, 0, 0, len(c1))

            # Out-of-order chunk arrival must still reconstruct exact file
            try:
                srv.process_frame(None, h2, c2, recv_ts_ms=1020)
                srv.process_frame(None, h1, c1, recv_ts_ms=1030)
            finally:
                srv.stop()

            self.assertEqual((out_dir / "bulk_stream_0.bin").read_bytes(), c1 + c2)

    def test_server_32bit_overflow_ttl_evaluation(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            m_path = tmp_dir / "metrics.csv"
            srv = DeadlineRelayServer(metrics_file=str(m_path), out_dir=str(tmp_dir))
            srv.start()
            try:
                big_ts = (1 << 32) + 500_000  # >49.7 days uptime
                h_ok = FrameHeader(MAGIC_BYTES, MSG_TYPE_ALERT, TIER_CRITICAL, 1, big_ts, 100, 0, 5)
                h_late = FrameHeader(MAGIC_BYTES, MSG_TYPE_ALERT, TIER_CRITICAL, 2, big_ts, 100, 0, 5)
                srv.process_frame(None, h_ok, b"Alert", recv_ts_ms=big_ts + 80)
                srv.process_frame(None, h_late, b"Alert", recv_ts_ms=big_ts + 150)
            finally:
                srv.stop()

            with open(m_path, "r") as mf:
                rows = list(csv.DictReader(mf))
            self.assertEqual(len(rows), 2)
            self.assertEqual((int(rows[0]["latency_ms"]), int(rows[0]["ttl_ms"]), int(rows[0]["missed_deadline"])), (80, 100, 0))
            self.assertEqual((int(rows[1]["latency_ms"]), int(rows[1]["ttl_ms"]), int(rows[1]["missed_deadline"])), (150, 100, 1))


if __name__ == "__main__":
    unittest.main()
