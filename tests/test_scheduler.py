"""Unit tests for EDF queue, risk metric, slack stealing, and telemetry staleness."""

import time
import unittest
from client import DeadlineRelayClient
from common.wire_format import MSG_TYPE_ALERT, MSG_TYPE_BULK, TIER_CRITICAL, TIER_NOTICE, TIER_WARNING


class TestScheduler(unittest.TestCase):
    def setUp(self):
        self.client = DeadlineRelayClient(policy="deadline_relay", initial_rate_bps=10_000_000.0)

    def test_edf_ordering(self):
        id_notice = self.client.enqueue_alert(TIER_NOTICE, b"Notice")
        id_crit = self.client.enqueue_alert(TIER_CRITICAL, b"Critical")

        f1 = self.client.select_next_frame()
        f2 = self.client.select_next_frame()
        self.assertEqual((f1[0], f1[1], f1[3]), (MSG_TYPE_ALERT, id_crit, TIER_CRITICAL))
        self.assertEqual((f2[1], f2[3]), (id_notice, TIER_NOTICE))

    def test_alert_risk_metric(self):
        now = time.monotonic()
        self.client.enqueue_alert(TIER_CRITICAL, b"A" * 1000)
        item = self.client.q1_alerts[0]

        self.client.estimator.rate_bps = 10_000_000.0
        self.client.b_inflight = 0
        self.assertLess(self.client.compute_alert_risk(item, 0, now), 0.5)

        self.client.estimator.rate_bps = 100_000.0
        self.client.b_inflight = 5000
        self.assertGreaterEqual(self.client.compute_alert_risk(item, 0, now), 1.0)

    def test_slack_stealing_guardrail(self):
        self.client.estimator.rate_bps = 20_000_000.0
        self.client.b_inflight = 0
        for _ in range(5):
            self.client.enqueue_alert(TIER_NOTICE, b"Notice" * 10)
        self.client.enqueue_bulk_data(b"B" * 16384)

        for expected_count in (1, 2, 3):
            f = self.client.select_next_frame()
            self.assertEqual(f[0], MSG_TYPE_ALERT)
            self.assertEqual(self.client.bulk_starvation_counter, expected_count)

        # After 3 missed rounds with ample slack, next slot yields to bulk
        f4 = self.client.select_next_frame()
        self.assertEqual(f4[0], MSG_TYPE_BULK)
        self.assertEqual(self.client.bulk_starvation_counter, 0)
        self.assertEqual(self.client.slack_steals_count, 1)

    def test_telemetry_staleness_drop(self):
        self.client.enqueue_telemetry(b"SensorReading")
        msg_id, ts_ms, payload = self.client.q2_telemetry[0]
        self.client.q2_telemetry[0] = (msg_id, ts_ms - 300, payload)

        self.assertIsNone(self.client.select_next_frame())
        self.assertEqual(self.client.total_telemetry_dropped_stale, 1)

    def test_strict_priority_starvation(self):
        strict = DeadlineRelayClient(policy="strict_prio", initial_rate_bps=10_000_000.0)
        for _ in range(10):
            strict.enqueue_alert(TIER_WARNING, b"Warn")
        strict.enqueue_bulk_data(b"Bulk" * 1000)

        for _ in range(5):
            self.assertEqual(strict.select_next_frame()[0], MSG_TYPE_ALERT)


if __name__ == "__main__":
    unittest.main()
