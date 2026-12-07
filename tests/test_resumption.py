"""Unit tests for 8 KB chunk slicing, offset bitmap, and server file reassembly."""

import pathlib
import tempfile
import unittest
from client import DeadlineRelayClient
from common.wire_format import FrameHeader, MAGIC_BYTES, MSG_TYPE_BULK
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
            srv.process_frame(None, h2, c2, recv_ts_ms=1020)
            srv.process_frame(None, h1, c1, recv_ts_ms=1030)

            self.assertEqual((out_dir / "bulk_stream_0.bin").read_bytes(), c1 + c2)


if __name__ == "__main__":
    unittest.main()
