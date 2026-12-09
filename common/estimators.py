"""Online link throughput estimator: Adaptive EWMA (COM 508 Lect-13 & Lect-19)."""


class AdaptiveEWMA:
    """EWMA link rate estimator with fast-drop adaptation (alpha=0.70 on >40% drop).

    Implements Lect-13 EWMA rate tracking R(t) = (1 - beta) * r(t) + beta * R(t-1),
    where alpha = 1 - beta shifts from 0.25 (steady state) to 0.70 when the
    instantaneous ACK drain rate drops by more than 40%.
    """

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

    def update_ack(self, delta_bytes, dt_sec, now_sec=0.0, rtt_ms=0.0, loss_flag=0.0):
        """Alias matching closed-loop ACK update interface."""
        return self.update(delta_bytes, dt_sec)
