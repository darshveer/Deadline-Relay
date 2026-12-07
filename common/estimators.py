"""Online link throughput estimators: Adaptive EWMA and lightweight Online SGD."""

from collections import deque
import numpy as np


class AdaptiveEWMA:
    """EWMA link rate estimator that speeds up adaptation (alpha=0.70) on >40% drops."""

    def __init__(self, initial_rate_bps=10_000_000.0):
        self.rate_bps = float(initial_rate_bps)
        self.last_inst_rate = float(initial_rate_bps)
        self.last_alpha = 0.25

    def update(self, delta_bytes, dt_sec):
        safe_dt = max(dt_sec, 1e-4)
        inst_rate = min((8.0 * delta_bytes) / safe_dt, 50_000_000.0)
        self.last_inst_rate = inst_rate

        alpha = 0.70 if inst_rate < 0.60 * self.rate_bps else 0.25
        self.last_alpha = alpha
        self.rate_bps = max(1000.0, alpha * inst_rate + (1.0 - alpha) * self.rate_bps)
        return self.rate_bps


class OnlineSGD:
    """Simple online linear regressor trained via partial_fit per RTT window."""

    def __init__(self, lr=0.01):
        self.lr = lr
        self.w = np.array([0.9, 0.0, 0.0, 0.0], dtype=float)
        self.b = 0.0
        self.rtt_hist = deque(maxlen=5)
        self.last_pred = 10_000_000.0

    def rtt_gradient(self, now_sec, rtt_ms):
        self.rtt_hist.append((now_sec, rtt_ms))
        if len(self.rtt_hist) < 2:
            return 0.0
        t0, r0 = self.rtt_hist[0]
        t1, r1 = self.rtt_hist[-1]
        dt = t1 - t0
        return (r1 - r0) / dt if dt > 1e-4 else 0.0

    def _scale(self, x):
        # Bound each feature to keep online gradient descent numerically stable
        return np.array([
            np.clip(x[0] / 1e7, 0.0, 5.0),
            np.clip(x[1] / 1000.0, -5.0, 5.0),
            np.clip(x[2], 0.0, 1.0),
            np.clip(x[3] / 1e7, 0.0, 5.0),
        ], dtype=float)

    def partial_fit(self, x, y):
        x_scaled = self._scale(x)
        y_scaled = np.clip(y / 1e7, 0.0, 5.0)
        err = (np.dot(self.w, x_scaled) + self.b) - y_scaled
        # Normalized LMS step prevents weight explosion on sudden spikes
        step = self.lr / (1.0 + float(np.dot(x_scaled, x_scaled)))
        self.w -= step * err * x_scaled
        self.b -= step * err

    def predict(self, x):
        x_scaled = self._scale(x)
        pred_bps = (np.dot(self.w, x_scaled) + self.b) * 1e7
        self.last_pred = float(np.clip(pred_bps, 1000.0, 50_000_000.0))
        return self.last_pred


class LinkEstimator:
    """Blends primary Adaptive EWMA (80%) and secondary Online SGD (20%)."""

    def __init__(self, initial_rate_bps=10_000_000.0):
        self.ewma = AdaptiveEWMA(initial_rate_bps)
        self.sgd = OnlineSGD()
        self._rate_bps = float(initial_rate_bps)

    @property
    def rate_bps(self):
        return self._rate_bps

    @rate_bps.setter
    def rate_bps(self, val):
        self._rate_bps = float(val)
        self.ewma.rate_bps = float(val)

    def update_ack(self, delta_bytes, dt_sec, now_sec, rtt_ms, loss_flag=0.0):
        ewma_rate = self.ewma.update(delta_bytes, dt_sec)
        grad = self.sgd.rtt_gradient(now_sec, rtt_ms)
        drain_rate = (8.0 * delta_bytes) / max(dt_sec, 1e-4)

        feats = [self.ewma.last_inst_rate, grad, loss_flag, drain_rate]
        self.sgd.partial_fit(feats, ewma_rate)
        sgd_rate = self.sgd.predict(feats)

        self._rate_bps = float(np.clip(0.80 * ewma_rate + 0.20 * sgd_rate, 1000.0, 50_000_000.0))
        return self._rate_bps
