"""Unit tests for PolicyConfig, EDF queue, propagation-aware risk, slack stealing, and 3-state FSM."""

import time
import unittest
from client import POLICY_PRESETS, DeadlineRelayClient, OutageState
from common.wire_format import (
    MSG_TYPE_ALERT,
    MSG_TYPE_BULK,
    TIER_CRITICAL,
    TIER_NOTICE,
    TIER_WARNING,
)


class TestScheduler(unittest.TestCase):
    def setUp(self):
        self.client = DeadlineRelayClient(policy="deadline_relay", initial_rate_bps=10_000_000.0)

    def test_policy_config_presets(self):
        self.assertEqual((POLICY_PRESETS["fifo_default"].clamp_window, POLICY_PRESETS["fifo_default"].priority_queues, POLICY_PRESETS["fifo_default"].risk_and_triage), (False, False, False))
        self.assertEqual((POLICY_PRESETS["fifo_windowed"].clamp_window, POLICY_PRESETS["fifo_windowed"].priority_queues, POLICY_PRESETS["fifo_windowed"].risk_and_triage), (True, False, False))
        self.assertEqual((POLICY_PRESETS["strict_prio"].clamp_window, POLICY_PRESETS["strict_prio"].priority_queues, POLICY_PRESETS["strict_prio"].risk_and_triage), (True, True, False))
        self.assertEqual((POLICY_PRESETS["deadline_relay"].clamp_window, POLICY_PRESETS["deadline_relay"].priority_queues, POLICY_PRESETS["deadline_relay"].risk_and_triage), (True, True, True))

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

    def test_propagation_aware_risk_prevents_unsafe_steal(self):
        now = time.monotonic()
        self.client.estimator.rate_bps = 10_000_000.0
        self.client.b_inflight = 0
        self.client.enqueue_alert(TIER_CRITICAL, b"A" * 1000)

        # Low RTT (20ms -> 10ms one-way prop): 90ms tx budget remains -> safe to steal
        self.client.smoothed_rtt_ms = 20.0
        self.assertTrue(self.client.can_steal_slack_for_bulk(8220, now))

        # High RTT (180ms -> 90ms one-way prop): only 10ms tx budget remains -> unsafe to steal
        self.client.smoothed_rtt_ms = 180.0
        self.assertFalse(self.client.can_steal_slack_for_bulk(8220, now))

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

    def test_transit_aware_telemetry_pruning(self):
        # 160 ms queued age + 110 ms estimated one-way transit (220 ms RTT / 2) = 270 ms > 250 ms
        self.client.smoothed_rtt_ms = 220.0
        self.client.enqueue_telemetry(b"HandoverTelemetry")
        msg_id, ts_ms, payload = self.client.q2_telemetry[0]
        self.client.q2_telemetry[0] = (msg_id, ts_ms - 160, payload)

        self.assertIsNone(self.client.select_next_frame())
        self.assertEqual(self.client.total_telemetry_dropped_stale, 1)

        # strict_prio only checks sender age (160 <= 250) and does not prune proactively
        strict = DeadlineRelayClient(policy="strict_prio", initial_rate_bps=10_000_000.0)
        strict.smoothed_rtt_ms = 220.0
        strict.enqueue_telemetry(b"HandoverTelemetry")
        s_id, s_ts, s_payload = strict.q2_telemetry[0]
        strict.q2_telemetry[0] = (s_id, s_ts - 160, s_payload)
        frame = strict.select_next_frame()
        self.assertIsNotNone(frame)
        self.assertEqual(strict.total_telemetry_dropped_stale, 0)

    def test_strict_priority_starvation(self):
        strict = DeadlineRelayClient(policy="strict_prio", initial_rate_bps=10_000_000.0)
        for _ in range(10):
            strict.enqueue_alert(TIER_WARNING, b"Warn")
        strict.enqueue_bulk_data(b"Bulk" * 1000)

        for _ in range(5):
            self.assertEqual(strict.select_next_frame()[0], MSG_TYPE_ALERT)

    def test_three_state_fsm_degraded_triage_and_outage(self):
        c = DeadlineRelayClient(policy="deadline_relay")
        now = time.monotonic()
        c.in_flight[1] = (MSG_TYPE_ALERT, 100, now - 0.6, 0, (0, 1, 0, TIER_CRITICAL, 100, b"x"))
        c.last_ack_time = now - 0.6
        c.smoothed_rtt_ms = 30.0
        c.update_outage_fsm(now)
        self.assertEqual(c.state, OutageState.DEGRADED)

        # In DEGRADED, telemetry is pruned and only TIER_CRITICAL alerts are emitted
        c.enqueue_telemetry(b"T")
        c.enqueue_alert(TIER_WARNING, b"W")
        id_crit = c.enqueue_alert(TIER_CRITICAL, b"C")
        f = c.select_next_frame()
        self.assertEqual(f[1], id_crit)
        self.assertEqual(c.total_telemetry_dropped_stale, 1)
        self.assertIsNone(c.select_next_frame())  # Warning alert held back during DEGRADED

        # 2.0s ACK silence enters OUTAGE and clears in_flight
        c.last_ack_time = now - 2.1
        c.update_outage_fsm(now)
        self.assertEqual(c.state, OutageState.OUTAGE)
        self.assertEqual(c.b_inflight, 0)
        self.assertEqual(len(c.in_flight), 0)


if __name__ == "__main__":
    unittest.main()
