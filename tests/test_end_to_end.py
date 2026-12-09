"""End-to-end integration tests and gate checks on real & synthetic 5G traces."""

import csv
import hashlib
import os
import pathlib
import socket
import tempfile
import threading
import time
import unittest

from bench import run_single_benchmark_iteration
from client import DeadlineRelayClient, OutageState
from common.wire_format import MSG_TYPE_ALERT, TIER_CRITICAL, pack_frame, unpack_ack
from server import DeadlineRelayServer
from topo import UserSpaceLinkProxy, load_trace


class TestGateChecks(unittest.TestCase):
    TRACE = "data/traces/real/nuwins_uplink_walking.csv"

    def test_day15_sanity_gate_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            fifo = run_single_benchmark_iteration("fifo_default", self.TRACE, 6, 1, tmp_dir, "user", 9400)
            strict = run_single_benchmark_iteration("strict_prio", self.TRACE, 6, 1, tmp_dir, "user", 9420)

            print(f"\n[Day 15 Gate] FIFO p99: {fifo['p99_critical_latency_ms']} ms | Strict Prio p99: {strict['p99_critical_latency_ms']} ms")
            self.assertGreater(fifo["p99_critical_latency_ms"], strict["p99_critical_latency_ms"])

    def test_day30_feature_freeze_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            policies = ["deadline_relay", "strict_prio", "fifo_windowed", "fifo_default"]
            for i in range(1, 11):
                pol = policies[(i - 1) % len(policies)]
                res = run_single_benchmark_iteration(pol, self.TRACE, 2, i, tmp_dir, "user", 9500 + i * 20)
                self.assertIn("tier1_miss_rate", res)

    def test_live_outage_reconnect_and_bitexact_bulk_resumption(self):
        """Simulate blackout: client enters OUTAGE, closes stalled socket, reconnects on restore, and reassembles bit-exact bulk file."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            outage_csv = tmp_dir / "e2e_outage.csv"
            with open(outage_csv, "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["time_sec", "bitrate_kbps", "delay_ms", "loss_pct"])
                for t in range(10):
                    w.writerow([t, 0.0, 500.0, 1.0] if 2 <= t <= 4 else [t, 8000.0, 20.0, 0.0])

            files_dir = tmp_dir / "files"
            srv = DeadlineRelayServer("127.0.0.1", 9681, str(tmp_dir / "m.csv"), str(files_dir))
            srv.start()
            srv_thread = threading.Thread(target=lambda: [srv.step(0.005) for _ in iter(lambda: srv.running, False)], daemon=True)
            srv_thread.start()

            proxy = UserSpaceLinkProxy("127.0.0.1", 9680, "127.0.0.1", 9681, str(outage_csv))
            proxy.start()
            time.sleep(0.05)

            payload_blob = os.urandom(1024 * 1024)
            expected_sha = hashlib.sha256(payload_blob).hexdigest()

            client = DeadlineRelayClient("127.0.0.1", 9680, policy="deadline_relay")
            self.assertTrue(client.connect())
            client.enqueue_bulk_data(payload_blob)

            saw_outage = False
            restore_t = None
            acks_before = 0
            recovery_lag_ms = None
            t0 = time.monotonic()
            last_alert = t0

            try:
                while time.monotonic() - t0 < 8.5:
                    now = time.monotonic()
                    if now - last_alert >= 0.2:
                        last_alert = now
                        client.enqueue_alert(TIER_CRITICAL, b"AlertDuringOutage")
                    client.step(0.005)

                    if client.state == OutageState.OUTAGE:
                        saw_outage = True
                    if saw_outage and proxy.rate_bps > 0 and restore_t is None:
                        restore_t = now
                        acks_before = client.ack_parser.frames_parsed
                    if restore_t is not None and recovery_lag_ms is None and client.ack_parser.frames_parsed > acks_before:
                        recovery_lag_ms = (now - restore_t) * 1000.0

                    self.assertLessEqual(client.w_max, 500_000)
                    if recovery_lag_ms is not None and client.total_bulk_bytes_acked == len(payload_blob) and not client.in_flight:
                        break
            finally:
                client.close()
                srv.stop()
                srv_thread.join(timeout=1.0)
                proxy.stop()

            self.assertTrue(saw_outage)
            self.assertGreaterEqual(client.reconnect_count, 1)
            self.assertIsNotNone(recovery_lag_ms)
            self.assertLess(recovery_lag_ms, 500.0)
            self.assertEqual(client.total_bulk_bytes_acked, len(payload_blob))
            self.assertEqual(len(client.in_flight), 0)

            reassembled = (files_dir / "bulk_stream_0.bin").read_bytes()
            self.assertEqual(hashlib.sha256(reassembled).hexdigest(), expected_sha)

    def test_live_corrupt_stream_resync_over_socket(self):
        """Verify server recovers from corrupt stream bytes over a real TCP socket and ACKs."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            srv = DeadlineRelayServer("127.0.0.1", 9691, str(tmp_dir / "m.csv"), str(tmp_dir / "files"))
            srv.start()
            srv_thread = threading.Thread(target=lambda: [srv.step(0.01) for _ in iter(lambda: srv.running, False)], daemon=True)
            srv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2.0)
            try:
                sock.connect(("127.0.0.1", 9691))
                valid_frame = pack_frame(MSG_TYPE_ALERT, 77, int(time.monotonic_ns() // 1_000_000), b"ResyncOK", TIER_CRITICAL, 100)
                sock.sendall(b"\x12\x34BADBYTES" + valid_frame)
                ack_raw = sock.recv(16)
                self.assertEqual(len(ack_raw), 16)
                self.assertEqual(unpack_ack(ack_raw).ack_seq, 77)
            finally:
                sock.close()
                srv.stop()
                srv_thread.join(timeout=1.0)

    def test_all_real_and_synthetic_traces_valid(self):
        real_traces = [
            "ucc_static_5g.csv",
            "ucc_driving_5g.csv",
            "ucc_congested_5g.csv",
            "nuwins_uplink_walking.csv",
            "nuwins_uplink_driving.csv",
        ]
        synth_traces = [
            "outage_11s_synthetic.csv",
            "car_synthetic.csv",
            "pedestrian_synthetic.csv",
            "stationary_synthetic.csv",
            "congested_synthetic.csv",
        ]
        for name in real_traces:
            rows = load_trace(f"data/traces/real/{name}")
            self.assertGreaterEqual(len(rows), 100, f"Real trace missing or short: {name}")
        for name in synth_traces:
            rows = load_trace(f"data/traces/synthetic/{name}")
            self.assertGreaterEqual(len(rows), 100, f"Synthetic trace missing or short: {name}")


if __name__ == "__main__":
    unittest.main()
