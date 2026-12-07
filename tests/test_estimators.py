"""Unit tests for Adaptive EWMA and Online SGD throughput estimators."""

import unittest
from common.estimators import AdaptiveEWMA, LinkEstimator, OnlineSGD


class TestEstimators(unittest.TestCase):
    def test_ewma_steady_state(self):
        ewma = AdaptiveEWMA(10_000_000.0)
        rate = ewma.update(125_000, 0.1)
        self.assertAlmostEqual(rate, 10_000_000.0, places=1)
        self.assertEqual(ewma.last_alpha, 0.25)

    def test_ewma_dynamic_alpha_shift_on_rate_drop(self):
        ewma = AdaptiveEWMA(10_000_000.0)
        ewma.update(125_000, 0.1)
        # Drop from 10 Mbps to 1 Mbps (>40% drop -> alpha resets to 0.70)
        new_rate = ewma.update(12_500, 0.1)
        self.assertEqual(ewma.last_alpha, 0.70)
        self.assertAlmostEqual(new_rate, 3_700_000.0, places=1)

    def test_online_sgd_partial_fit(self):
        sgd = OnlineSGD()
        for _ in range(30):
            sgd.partial_fit([5e6, 0.5, 0.0, 5e6], 5e6)
        pred = sgd.predict([5e6, 0.5, 0.0, 5e6])
        self.assertGreater(pred, 1000.0)

    def test_link_estimator_blend(self):
        est = LinkEstimator(5_000_000.0)
        r1 = est.update_ack(62500, 0.1, 1.0, 25.0)
        r2 = est.update_ack(62500, 0.1, 1.1, 35.0)
        self.assertGreater(r1, 1000.0)
        self.assertGreater(r2, 1000.0)

    def test_online_sgd_stability_under_extreme_rtt_spike(self):
        est = LinkEstimator(8_000_000.0)
        est.update_ack(62500, 0.05, 1.0, 20.0)
        # Simulate sudden post-outage RTT spike (20ms -> 5000ms in 5ms)
        for i in range(1, 20):
            r = est.update_ack(65536, 0.005, 1.0 + i * 0.005, 5000.0)
            self.assertGreaterEqual(r, 1000.0)
            self.assertLessEqual(r, 50_000_000.0)


if __name__ == "__main__":
    unittest.main()
