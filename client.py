#!/usr/bin/env python3
"""Edge sender daemon (client.py): 3-tier priority queues, risk scheduler, outage recovery."""

import argparse
import heapq
import select
import socket
import sys
import time
from collections import deque

from common.estimators import LinkEstimator
from common.wire_format import (
    FRAME_HEADER_SIZE,
    MSG_TYPE_ALERT,
    MSG_TYPE_BULK,
    MSG_TYPE_PROBE,
    MSG_TYPE_TELEMETRY,
    TIER_CRITICAL,
    TIER_DEADLINE_MS,
    TIER_NONE,
    StreamParser,
    pack_frame,
)

DEFAULT_CHUNK_SIZE = 8192
DEFAULT_TAU = 0.70
DEFAULT_K_STARVE = 3
EPSILON_SEC = 1e-3


class OutageState:
    NORMAL = "NORMAL"
    SEVERE_DEGRADATION = "SEVERE_DEGRADATION"
    COMPLETE_OUTAGE = "COMPLETE_OUTAGE"
    LINK_RECOVERY = "LINK_RECOVERY"


class DeadlineRelayClient:
    def __init__(
        self,
        server_host="127.0.0.1",
        server_port=9999,
        policy="deadline_relay",
        chunk_size=DEFAULT_CHUNK_SIZE,
        tau=DEFAULT_TAU,
        k_starve=DEFAULT_K_STARVE,
        initial_rate_bps=10_000_000.0,
    ):
        self.server_host = server_host
        self.server_port = server_port
        self.policy = policy.lower()
        self.chunk_size = chunk_size
        self.tau = tau
        self.k_starve = k_starve

        self.sock = None
        self.connected = False
        self.ack_parser = StreamParser(is_ack_stream=True)
        self.write_buffer = bytearray()

        # Q1: min-heap of (deadline_ms, msg_id, ts_ms, tier, payload)
        # Q2: deque of (msg_id, ts_ms, payload)
        # Q3: deque of (msg_id, ts_ms, chunk_offset, payload)
        self.q1_alerts = []
        self.q2_telemetry = deque()
        self.q3_bulk = deque()
        self.fifo_queue = deque()

        self.b_inflight = 0
        self.in_flight = {}  # msg_id -> (msg_type, size, sent_mono, chunk_offset)
        self.w_max = 65536
        self.estimator = LinkEstimator(initial_rate_bps)

        self.bulk_starvation_counter = 0
        self.acknowledged_chunk_offsets = set()
        self.seq_counter = 1

        self.state = OutageState.NORMAL
        self.last_ack_time = time.monotonic()
        self.last_ack_arrival_time = 0.0
        self._ack_bytes_acc = 0
        self.last_probe_time = 0.0
        self.smoothed_rtt_ms = 30.0

        self.total_alerts_queued = 0
        self.total_alerts_sent = 0
        self.total_alerts_dropped = 0
        self.total_telemetry_queued = 0
        self.total_telemetry_sent = 0
        self.total_telemetry_dropped_stale = 0
        self.total_bulk_bytes_sent = 0
        self.total_bulk_bytes_acked = 0
        self.slack_steals_count = 0

    def connect(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.setblocking(False)
            if self.policy != "fifo_default":
                # Disable Nagle and clamp OS send buffer to avoid kernel bufferbloat
                self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
            self.sock.connect_ex((self.server_host, self.server_port))
            self.connected = True
            self.last_ack_time = time.monotonic()
            return True
        except OSError:
            self.connected = False
            return False

    def close(self):
        self.connected = False
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def enqueue_alert(self, severity_tier, payload):
        now_ms = int(time.monotonic_ns() // 1_000_000)
        deadline_ms = now_ms + TIER_DEADLINE_MS.get(severity_tier, 1000)
        msg_id = self.seq_counter
        self.seq_counter += 1
        self.total_alerts_queued += 1

        if self.policy in ("fifo_default", "fifo_windowed"):
            self.fifo_queue.append((MSG_TYPE_ALERT, msg_id, now_ms, severity_tier, deadline_ms, 0, payload))
            return msg_id

        if len(self.q1_alerts) >= 10000:
            heapq.heappop(self.q1_alerts)
            self.total_alerts_dropped += 1

        heapq.heappush(self.q1_alerts, (deadline_ms, msg_id, now_ms, severity_tier, payload))
        return msg_id

    def enqueue_telemetry(self, payload):
        now_ms = int(time.monotonic_ns() // 1_000_000)
        msg_id = self.seq_counter
        self.seq_counter += 1
        self.total_telemetry_queued += 1

        if self.policy in ("fifo_default", "fifo_windowed"):
            self.fifo_queue.append((MSG_TYPE_TELEMETRY, msg_id, now_ms, TIER_NONE, 0, 0, payload))
        else:
            self.q2_telemetry.append((msg_id, now_ms, payload))
        return msg_id

    def enqueue_bulk_data(self, data, severity_tier=TIER_NONE, resume=True):
        if not resume:
            self.acknowledged_chunk_offsets.clear()
        now_ms = int(time.monotonic_ns() // 1_000_000)
        ids = []
        for offset in range(0, len(data), self.chunk_size):
            if resume and offset in self.acknowledged_chunk_offsets:
                continue
            chunk = data[offset : offset + self.chunk_size]
            msg_id = self.seq_counter
            self.seq_counter += 1
            ids.append(msg_id)

            if self.policy in ("fifo_default", "fifo_windowed"):
                self.fifo_queue.append((MSG_TYPE_BULK, msg_id, now_ms, severity_tier, 0, offset, chunk))
            else:
                self.q3_bulk.append((msg_id, now_ms, offset, chunk))
        return ids

    def compute_alert_risk(self, alert_tuple, bytes_ahead_in_q, now_sec):
        deadline_ms, _, _, _, payload = alert_tuple
        size = len(payload) + FRAME_HEADER_SIZE
        r_hat = max(self.estimator.rate_bps, 1000.0)
        d_sec = max(EPSILON_SEC, (deadline_ms / 1000.0) - now_sec)
        return (8.0 * (self.b_inflight + bytes_ahead_in_q + size)) / (r_hat * d_sec)

    def can_steal_slack_for_bulk(self, bulk_frame_size, now_sec):
        if not self.q1_alerts:
            return True
        r_hat = max(self.estimator.rate_bps, 1000.0)
        bytes_ahead = 0
        for deadline_ms, _, _, _, payload in sorted(self.q1_alerts):
            alert_size = len(payload) + FRAME_HEADER_SIZE
            d_sec = max(EPSILON_SEC, (deadline_ms / 1000.0) - now_sec)
            risk = (8.0 * (self.b_inflight + bulk_frame_size + bytes_ahead + alert_size)) / (r_hat * d_sec)
            if risk > self.tau:
                return False
            bytes_ahead += alert_size
        return True

    def _fits_window(self, frame_size):
        return self.b_inflight == 0 or (self.b_inflight + frame_size <= self.w_max)

    def _pop_fresh_telemetry(self, now_ms):
        while self.q2_telemetry:
            msg_id, ts_ms, payload = self.q2_telemetry[0]
            if (now_ms - ts_ms) > 250:
                self.q2_telemetry.popleft()
                self.total_telemetry_dropped_stale += 1
                continue
            if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                self.q2_telemetry.popleft()
                return (MSG_TYPE_TELEMETRY, msg_id, ts_ms, TIER_NONE, 0, 0, payload)
            return None
        return None

    def _pop_bulk_chunk(self):
        if not self.q3_bulk:
            return None
        msg_id, ts_ms, offset, payload = self.q3_bulk[0]
        if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
            self.q3_bulk.popleft()
            self.bulk_starvation_counter = 0
            return (MSG_TYPE_BULK, msg_id, ts_ms, TIER_NONE, 0, offset, payload)
        return None

    def update_outage_fsm(self, now_mono):
        if not self.in_flight:
            self.last_ack_time = now_mono
            if self.state in (OutageState.SEVERE_DEGRADATION, OutageState.LINK_RECOVERY):
                self.state = OutageState.NORMAL
            return

        elapsed = now_mono - self.last_ack_time
        if elapsed >= 2.0:
            self.state = OutageState.COMPLETE_OUTAGE
        elif (self.estimator.ewma.last_alpha == 0.70 and self.smoothed_rtt_ms > 300.0) or (
            elapsed > 1.5 * (self.smoothed_rtt_ms / 1000.0) and elapsed > 0.400
        ):
            if self.state == OutageState.NORMAL:
                self.state = OutageState.SEVERE_DEGRADATION
        elif elapsed < 0.200 and self.state in (OutageState.SEVERE_DEGRADATION, OutageState.LINK_RECOVERY):
            self.state = OutageState.NORMAL

    def select_next_frame(self):
        now_mono = time.monotonic()
        now_ms = int(time.monotonic_ns() // 1_000_000)
        self.update_outage_fsm(now_mono)

        if self.policy == "fifo_default":
            self.w_max = 1_048_576
        elif self.state == OutageState.SEVERE_DEGRADATION:
            self.w_max = 4096
        else:
            # Keep at least 16 KB (2 chunks, matching SO_SNDBUF) in NORMAL mode to prevent stop-and-wait collapse
            self.w_max = max(16384, int((self.estimator.rate_bps * 0.050) / 8.0))

        if self.state == OutageState.COMPLETE_OUTAGE:
            if now_mono - self.last_probe_time >= 0.500:
                self.last_probe_time = now_mono
                msg_id = self.seq_counter
                self.seq_counter += 1
                return (MSG_TYPE_PROBE, msg_id, now_ms, TIER_NONE, 0, 0, b"PROBE")
            return None

        if self.policy in ("fifo_default", "fifo_windowed"):
            if not self.fifo_queue:
                return None
            frame_size = len(self.fifo_queue[0][6]) + FRAME_HEADER_SIZE
            if self.policy == "fifo_windowed" and not self._fits_window(frame_size):
                return None
            return self.fifo_queue.popleft()

        if self.policy == "strict_prio":
            if self.q1_alerts:
                d_ms, msg_id, ts_ms, tier, payload = self.q1_alerts[0]
                if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                    heapq.heappop(self.q1_alerts)
                    return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, d_ms, 0, payload)
                return None
            return self._pop_fresh_telemetry(now_ms) or self._pop_bulk_chunk()

        # DeadlineRelay policy
        if self.state == OutageState.SEVERE_DEGRADATION:
            while self.q2_telemetry:
                self.q2_telemetry.popleft()
                self.total_telemetry_dropped_stale += 1
            for item in sorted(self.q1_alerts):
                d_ms, msg_id, ts_ms, tier, payload = item
                if tier == TIER_CRITICAL and self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                    self.q1_alerts.remove(item)
                    heapq.heapify(self.q1_alerts)
                    return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, d_ms, 0, payload)
            return None

        if self.q1_alerts:
            if self.q3_bulk and self.bulk_starvation_counter >= self.k_starve:
                bulk_size = len(self.q3_bulk[0][3]) + FRAME_HEADER_SIZE
                if self._fits_window(bulk_size) and self.can_steal_slack_for_bulk(bulk_size, now_mono):
                    msg_id, ts_ms, offset, payload = self.q3_bulk.popleft()
                    self.bulk_starvation_counter = 0
                    self.slack_steals_count += 1
                    return (MSG_TYPE_BULK, msg_id, ts_ms, TIER_NONE, 0, offset, payload)

            d_ms, msg_id, ts_ms, tier, payload = self.q1_alerts[0]
            if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                heapq.heappop(self.q1_alerts)
                if self.q3_bulk:
                    self.bulk_starvation_counter += 1
                return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, d_ms, 0, payload)
            return None

        return self._pop_fresh_telemetry(now_ms) or self._pop_bulk_chunk()

    def _read_acks(self):
        try:
            data = self.sock.recv(16384)
        except BlockingIOError:
            return
        except OSError:
            self.state = OutageState.COMPLETE_OUTAGE
            return

        if not data:
            return

        now_mono = time.monotonic()
        self.last_ack_time = now_mono
        batch_bytes = 0
        last_rtt_ms = self.smoothed_rtt_ms

        for ack in self.ack_parser.feed(data):
            if ack.ack_seq not in self.in_flight:
                continue
            m_type, pkt_size, sent_mono, offset = self.in_flight.pop(ack.ack_seq)
            self.b_inflight = max(0, self.b_inflight - pkt_size)
            batch_bytes += pkt_size

            rtt_sec = max(1e-4, now_mono - sent_mono)
            last_rtt_ms = rtt_sec * 1000.0
            self.smoothed_rtt_ms = 0.8 * self.smoothed_rtt_ms + 0.2 * last_rtt_ms

            if m_type == MSG_TYPE_BULK:
                self.acknowledged_chunk_offsets.add(offset)
                self.total_bulk_bytes_acked += pkt_size - FRAME_HEADER_SIZE

            if self.state == OutageState.COMPLETE_OUTAGE:
                self.state = OutageState.LINK_RECOVERY

        if batch_bytes > 0:
            self._ack_bytes_acc += batch_bytes
            if self.last_ack_arrival_time == 0.0:
                self.last_ack_arrival_time = now_mono - (last_rtt_ms / 1000.0)
            dt = now_mono - self.last_ack_arrival_time
            # Only update link rate once >=8 KB is ACKed so tiny alert ACKs don't bias throughput down
            if dt >= 0.020 and self._ack_bytes_acc >= 8192:
                if dt < 0.500:
                    self.estimator.update_ack(self._ack_bytes_acc, dt, now_mono, last_rtt_ms)
                self._ack_bytes_acc = 0
                self.last_ack_arrival_time = now_mono

    def step(self, timeout=0.01):
        if not self.connected or not self.sock:
            return False

        wlist = [self.sock] if self.write_buffer or self.q1_alerts or self.q2_telemetry or self.q3_bulk or self.fifo_queue else []
        try:
            readable, writable, _ = select.select([self.sock], wlist, [], timeout)
        except OSError:
            return False

        work = False
        if readable:
            self._read_acks()
            work = True

        can_write = bool(writable)
        if can_write and self.write_buffer:
            try:
                sent = self.sock.send(self.write_buffer)
                del self.write_buffer[:sent]
                work = True
            except BlockingIOError:
                pass
            except OSError:
                self.state = OutageState.COMPLETE_OUTAGE
                return False

        if len(self.write_buffer) < 32768:
            item = self.select_next_frame()
            if item is not None:
                m_type, m_id, ts_ms, tier, d_line, off, payload = item
                frame = pack_frame(m_type, m_id, ts_ms, payload, tier, d_line, off)
                now_mono = time.monotonic()

                self.b_inflight += len(frame)
                self.in_flight[m_id] = (m_type, len(frame), now_mono, off)

                if m_type == MSG_TYPE_ALERT:
                    self.total_alerts_sent += 1
                elif m_type == MSG_TYPE_TELEMETRY:
                    self.total_telemetry_sent += 1
                elif m_type == MSG_TYPE_BULK:
                    self.total_bulk_bytes_sent += len(payload)

                if can_write and not self.write_buffer:
                    try:
                        sent = self.sock.send(frame)
                        if sent < len(frame):
                            self.write_buffer.extend(frame[sent:])
                    except BlockingIOError:
                        self.write_buffer.extend(frame)
                    except OSError:
                        self.state = OutageState.COMPLETE_OUTAGE
                else:
                    self.write_buffer.extend(frame)
                work = True

        return work


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Edge Sender")
    p.add_argument("--server", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9999)
    p.add_argument("--policy", default="deadline_relay",
                   choices=["fifo_default", "fifo_windowed", "strict_prio", "deadline_relay"])
    p.add_argument("--duration", type=int, default=10)
    args = p.parse_args()

    client = DeadlineRelayClient(args.server, args.port, args.policy)
    if not client.connect():
        print(f"Failed to connect to {args.server}:{args.port}")
        sys.exit(1)

    print(f"[DeadlineRelay Client] Connected to {args.server}:{args.port} ({args.policy})")
    start = time.monotonic()
    try:
        while time.monotonic() - start < args.duration:
            client.step(0.01)
    finally:
        client.close()
        print(f"[DeadlineRelay Client] Alerts sent: {client.total_alerts_sent}, Bulk sent: {client.total_bulk_bytes_sent} B")


if __name__ == "__main__":
    main()
