"""Unit tests for AdaptiveEWMA link throughput estimator."""

import unittest
from common.estimators import AdaptiveEWMA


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

    def test_ewma_clamps_bounds(self):
        ewma = AdaptiveEWMA(1_000_000.0)
        r_low = ewma.update(0, 1.0)
        self.assertGreaterEqual(r_low, 1000.0)
        r_high = ewma.update(10_000_000, 0.001)
        self.assertLessEqual(r_high, 50_000_000.0)


if __name__ == "__main__":
    unittest.main()
