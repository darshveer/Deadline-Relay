#!/usr/bin/env python3
"""Edge sender daemon (client.py): 3-tier priority queues, risk scheduler, outage recovery."""

import argparse
import errno
import heapq
import select
import socket
import sys
import time
from collections import deque
from dataclasses import dataclass

from common.estimators import AdaptiveEWMA
from common.wire_format import (
    FRAME_HEADER_SIZE,
    MSG_TYPE_ALERT,
    MSG_TYPE_BULK,
    MSG_TYPE_PROBE,
    MSG_TYPE_TELEMETRY,
    TIER_CRITICAL,
    TIER_NONE,
    TIER_TTL_MS,
    StreamParser,
    pack_frame,
)

DEFAULT_CHUNK_SIZE = 8192
DEFAULT_TAU = 0.70
DEFAULT_K_STARVE = 3
EPSILON_SEC = 1e-3
DEFAULT_PROBE_INTERVAL_SEC = 0.25


class OutageState:
    NORMAL = "NORMAL"
    DEGRADED = "DEGRADED"
    OUTAGE = "OUTAGE"


@dataclass(frozen=True)
class PolicyConfig:
    clamp_window: bool
    priority_queues: bool
    risk_and_triage: bool


POLICY_PRESETS = {
    "fifo_default": PolicyConfig(clamp_window=False, priority_queues=False, risk_and_triage=False),
    "fifo_windowed": PolicyConfig(clamp_window=True, priority_queues=False, risk_and_triage=False),
    "strict_prio": PolicyConfig(clamp_window=True, priority_queues=True, risk_and_triage=False),
    "deadline_relay": PolicyConfig(clamp_window=True, priority_queues=True, risk_and_triage=True),
}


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
        probe_interval_sec=DEFAULT_PROBE_INTERVAL_SEC,
        config=None,
    ):
        self.server_host = server_host
        self.server_port = server_port
        self.policy = policy.lower()
        if config is not None:
            self.config = config
        else:
            if self.policy not in POLICY_PRESETS:
                raise ValueError(f"Unknown policy '{policy}'. Expected one of {list(POLICY_PRESETS)}")
            self.config = POLICY_PRESETS[self.policy]

        self.chunk_size = chunk_size
        self.tau = tau
        self.k_starve = k_starve
        self.probe_interval_sec = probe_interval_sec

        self.sock = None
        self._connecting = False
        self._probe_sock = None
        self._probe_connecting = False
        self._active_probe_id = None
        self._probe_sent_mono = 0.0
        self.connected = False
        self.ack_parser = StreamParser(is_ack_stream=True)
        self.write_buffer = bytearray()

        # Q1: min-heap of (deadline_ms, msg_id, ts_ms, tier, ttl_ms, payload)
        # Q2: deque of (msg_id, ts_ms, payload)
        # Q3: deque of (msg_id, ts_ms, chunk_offset, payload)
        self.q1_alerts = []
        self.q2_telemetry = deque()
        self.q3_bulk = deque()
        self.fifo_queue = deque()

        self.b_inflight = 0
        # msg_id -> (msg_type, frame_len, sent_mono, chunk_offset, item_tuple)
        self.in_flight = {}
        self.w_max = 65536
        self.estimator = AdaptiveEWMA(initial_rate_bps)

        self.bulk_starvation_counter = 0
        self.acknowledged_chunk_offsets = set()
        self.seq_counter = 1

        self.state = OutageState.NORMAL
        self.last_ack_time = time.monotonic()
        self.last_ack_arrival_time = 0.0
        self._ack_bytes_acc = 0
        self.last_probe_time = 0.0
        self.smoothed_rtt_ms = 30.0
        self.rtt_samples_ms = []

        self.total_alerts_queued = 0
        self.total_alerts_sent = 0
        self.total_alerts_dropped = 0
        self.total_telemetry_queued = 0
        self.total_telemetry_sent = 0
        self.total_telemetry_dropped_stale = 0
        self.total_bulk_bytes_sent = 0
        self.total_bulk_bytes_acked = 0
        self.slack_steals_count = 0
        self.reconnect_count = 0

    def _configure_socket(self, sock):
        sock.setblocking(False)
        if self.config.clamp_window:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
            if hasattr(socket, "TCP_NOTSENT_LOWAT"):
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT, 16384)
                except OSError:
                    pass

    def _open_nonblocking_socket(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._configure_socket(sock)
        err = sock.connect_ex((self.server_host, self.server_port))
        if err not in (0, errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EALREADY):
            sock.close()
            raise OSError(err, errno.errorcode.get(err, "Connect failed"))
        return sock, (err != 0)

    def connect(self):
        self._close_sockets_only()
        try:
            self.sock, self._connecting = self._open_nonblocking_socket()
            self.connected = True
            self.last_ack_time = time.monotonic()
            return True
        except OSError:
            self.connected = False
            self._connecting = False
            return False

    def _close_sockets_only(self):
        for s_attr in ("sock", "_probe_sock"):
            s = getattr(self, s_attr)
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
                setattr(self, s_attr, None)
        self._connecting = False
        self._probe_connecting = False

    def close(self):
        self.connected = False
        self._close_sockets_only()

    def enqueue_alert(self, severity_tier, payload):
        now_ms = int(time.monotonic_ns() // 1_000_000)
        ttl_ms = TIER_TTL_MS.get(severity_tier, 1000)
        deadline_ms = now_ms + ttl_ms  # Kept in Python arbitrary-precision int; ttl_ms goes on wire
        msg_id = self.seq_counter
        self.seq_counter += 1
        self.total_alerts_queued += 1

        if not self.config.priority_queues:
            self.fifo_queue.append((MSG_TYPE_ALERT, msg_id, now_ms, severity_tier, ttl_ms, 0, payload))
            return msg_id

        if len(self.q1_alerts) >= 10000:
            heapq.heappop(self.q1_alerts)
            self.total_alerts_dropped += 1

        heapq.heappush(self.q1_alerts, (deadline_ms, msg_id, now_ms, severity_tier, ttl_ms, payload))
        return msg_id

    def enqueue_telemetry(self, payload):
        now_ms = int(time.monotonic_ns() // 1_000_000)
        msg_id = self.seq_counter
        self.seq_counter += 1
        self.total_telemetry_queued += 1

        if not self.config.priority_queues:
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

            if not self.config.priority_queues:
                self.fifo_queue.append((MSG_TYPE_BULK, msg_id, now_ms, severity_tier, 0, offset, chunk))
            else:
                self.q3_bulk.append((msg_id, now_ms, offset, chunk))
        return ids

    def compute_alert_risk(self, alert_tuple, bytes_ahead_in_q, now_sec):
        deadline_ms, _, _, _, _, payload = alert_tuple
        size = len(payload) + FRAME_HEADER_SIZE
        r_hat = max(self.estimator.rate_bps, 1000.0)
        d_sec = max(EPSILON_SEC, (deadline_ms / 1000.0) - now_sec)
        one_way_prop_sec = (self.smoothed_rtt_ms / 1000.0) * 0.5
        d_tx_sec = max(EPSILON_SEC, d_sec - one_way_prop_sec)
        return (8.0 * (self.b_inflight + bytes_ahead_in_q + size)) / (r_hat * d_tx_sec)

    def can_steal_slack_for_bulk(self, bulk_frame_size, now_sec):
        if not self.q1_alerts:
            return True
        r_hat = max(self.estimator.rate_bps, 1000.0)
        one_way_prop_sec = (self.smoothed_rtt_ms / 1000.0) * 0.5
        bytes_ahead = 0
        for deadline_ms, _, _, _, _, payload in sorted(self.q1_alerts):
            alert_size = len(payload) + FRAME_HEADER_SIZE
            d_sec = max(EPSILON_SEC, (deadline_ms / 1000.0) - now_sec)
            d_tx_sec = max(EPSILON_SEC, d_sec - one_way_prop_sec)
            risk = (8.0 * (self.b_inflight + bulk_frame_size + bytes_ahead + alert_size)) / (r_hat * d_tx_sec)
            if risk > self.tau:
                return False
            bytes_ahead += alert_size
        return True

    def _fits_window(self, frame_size):
        if not self.config.clamp_window:
            return True
        return self.b_inflight == 0 or (self.b_inflight + frame_size <= self.w_max)

    def _pop_fresh_telemetry(self, now_ms):
        est_one_way_ms = (self.smoothed_rtt_ms * 0.5) if self.config.risk_and_triage else 0.0
        while self.q2_telemetry:
            msg_id, ts_ms, payload = self.q2_telemetry[0]
            if (now_ms - ts_ms) + est_one_way_ms > 250.0:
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

    def _enter_outage(self, now_mono):
        """Close stalled TCP socket to clear kernel RTO backoff and reclaim un-ACKed frames."""
        if self.state != OutageState.OUTAGE:
            self.state = OutageState.OUTAGE
            self.last_probe_time = now_mono

        self._close_sockets_only()
        self.write_buffer.clear()
        self.ack_parser = StreamParser(is_ack_stream=True)
        self._active_probe_id = None

        requeue_bulk = []
        existing_bulk_offsets = {item[2] for item in self.q3_bulk}
        for m_id, (m_type, _, _, off, item) in self.in_flight.items():
            if m_type == MSG_TYPE_BULK:
                if off not in self.acknowledged_chunk_offsets and off not in existing_bulk_offsets:
                    requeue_bulk.append((off, item))
                    existing_bulk_offsets.add(off)
            elif m_type == MSG_TYPE_ALERT:
                heapq.heappush(self.q1_alerts, item)
            elif m_type == MSG_TYPE_TELEMETRY:
                self.total_telemetry_dropped_stale += 1

        # Re-prepend un-ACKed bulk chunks in ascending offset order so transfer resumes cleanly
        for _, item in sorted(requeue_bulk, key=lambda x: x[0], reverse=True):
            self.q3_bulk.appendleft(item)

        self.in_flight.clear()
        self.b_inflight = 0

        now_ms = int(time.monotonic_ns() // 1_000_000)
        while self.q2_telemetry and (now_ms - self.q2_telemetry[0][1]) > 250:
            self.q2_telemetry.popleft()
            self.total_telemetry_dropped_stale += 1

    def update_outage_fsm(self, now_mono):
        if not self.config.risk_and_triage:
            self.state = OutageState.NORMAL
            return

        if self.state == OutageState.OUTAGE:
            return

        if not self.in_flight:
            self.last_ack_time = now_mono
            if self.state == OutageState.DEGRADED:
                self.state = OutageState.NORMAL
            return

        elapsed = now_mono - self.last_ack_time
        if elapsed >= 2.0:
            self._enter_outage(now_mono)
        elif (self.estimator.last_alpha == 0.70 and self.smoothed_rtt_ms > 300.0) or (
            elapsed > max(0.400, 1.5 * (self.smoothed_rtt_ms / 1000.0))
        ):
            self.state = OutageState.DEGRADED
        elif elapsed < 0.200 and self.state == OutageState.DEGRADED:
            self.state = OutageState.NORMAL

    def select_next_frame(self):
        now_mono = time.monotonic()
        now_ms = int(time.monotonic_ns() // 1_000_000)
        self.update_outage_fsm(now_mono)

        if not self.config.clamp_window:
            self.w_max = 1_048_576
        elif self.config.risk_and_triage and self.state == OutageState.DEGRADED:
            self.w_max = 4096
        else:
            # BDP-aware credit window: >= 3 chunks (24 KB) to avoid stop-and-wait, capped at 64 KB to keep queueing <50 ms
            min_win = max(24576, 3 * (self.chunk_size + FRAME_HEADER_SIZE))
            win_sec = max(0.050, min(0.080, (self.smoothed_rtt_ms / 1000.0) * 1.15))
            self.w_max = max(min_win, min(65536, int((self.estimator.rate_bps * win_sec) / 8.0)))

        if self.state == OutageState.OUTAGE:
            return None

        if not self.config.priority_queues:
            if not self.fifo_queue:
                return None
            frame_size = len(self.fifo_queue[0][6]) + FRAME_HEADER_SIZE
            if not self._fits_window(frame_size):
                return None
            return self.fifo_queue.popleft()

        if not self.config.risk_and_triage:
            if self.q1_alerts:
                _, msg_id, ts_ms, tier, ttl_ms, payload = self.q1_alerts[0]
                if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                    heapq.heappop(self.q1_alerts)
                    return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, ttl_ms, 0, payload)
                return None
            return self._pop_fresh_telemetry(now_ms) or self._pop_bulk_chunk()

        # DeadlineRelay policy (risk_and_triage=True)
        if self.state == OutageState.DEGRADED:
            while self.q2_telemetry:
                self.q2_telemetry.popleft()
                self.total_telemetry_dropped_stale += 1
            for item in sorted(self.q1_alerts):
                _, msg_id, ts_ms, tier, ttl_ms, payload = item
                if tier == TIER_CRITICAL and self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                    self.q1_alerts.remove(item)
                    heapq.heapify(self.q1_alerts)
                    return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, ttl_ms, 0, payload)
            return None

        if self.q1_alerts:
            if self.q3_bulk and self.bulk_starvation_counter >= self.k_starve:
                bulk_size = len(self.q3_bulk[0][3]) + FRAME_HEADER_SIZE
                if self._fits_window(bulk_size) and self.can_steal_slack_for_bulk(bulk_size, now_mono):
                    msg_id, ts_ms, offset, payload = self.q3_bulk.popleft()
                    self.bulk_starvation_counter = 0
                    self.slack_steals_count += 1
                    return (MSG_TYPE_BULK, msg_id, ts_ms, TIER_NONE, 0, offset, payload)

            _, msg_id, ts_ms, tier, ttl_ms, payload = self.q1_alerts[0]
            if self._fits_window(len(payload) + FRAME_HEADER_SIZE):
                heapq.heappop(self.q1_alerts)
                if self.q3_bulk:
                    self.bulk_starvation_counter += 1
                return (MSG_TYPE_ALERT, msg_id, ts_ms, tier, ttl_ms, 0, payload)
            return None

        return self._pop_fresh_telemetry(now_ms) or self._pop_bulk_chunk()

    def _read_acks(self):
        try:
            data = self.sock.recv(16384)
        except BlockingIOError:
            return
        except OSError:
            if self.config.risk_and_triage:
                self._enter_outage(time.monotonic())
            else:
                self.close()
            return

        if not data:
            if self.config.risk_and_triage:
                self._enter_outage(time.monotonic())
            else:
                self.close()
            return

        now_mono = time.monotonic()
        self.last_ack_time = now_mono
        batch_bytes = 0
        last_rtt_ms = self.smoothed_rtt_ms

        for ack in self.ack_parser.feed(data):
            if self._active_probe_id is not None and ack.ack_seq == self._active_probe_id:
                rtt_ms = max(0.1, (now_mono - self._probe_sent_mono) * 1000.0)
                self.smoothed_rtt_ms = 0.8 * self.smoothed_rtt_ms + 0.2 * rtt_ms
                self.rtt_samples_ms.append(rtt_ms)
                self._active_probe_id = None
                if self.state == OutageState.OUTAGE:
                    self.state = OutageState.NORMAL
                    self.reconnect_count += 1
                continue

            if ack.ack_seq not in self.in_flight:
                continue
            m_type, pkt_size, sent_mono, offset, _ = self.in_flight.pop(ack.ack_seq)
            self.b_inflight = max(0, self.b_inflight - pkt_size)
            batch_bytes += pkt_size

            rtt_sec = max(1e-4, now_mono - sent_mono)
            last_rtt_ms = rtt_sec * 1000.0
            self.smoothed_rtt_ms = 0.8 * self.smoothed_rtt_ms + 0.2 * last_rtt_ms
            self.rtt_samples_ms.append(last_rtt_ms)

            if m_type == MSG_TYPE_BULK:
                self.acknowledged_chunk_offsets.add(offset)
                self.total_bulk_bytes_acked += pkt_size - FRAME_HEADER_SIZE

            if self.state == OutageState.OUTAGE:
                self.state = OutageState.NORMAL
                self.reconnect_count += 1

        if batch_bytes > 0:
            self._ack_bytes_acc += batch_bytes
            if self.last_ack_arrival_time == 0.0:
                self.last_ack_arrival_time = now_mono - (last_rtt_ms / 1000.0)
            dt = now_mono - self.last_ack_arrival_time
            # Only update link rate once >=8 KB is ACKed so tiny alert ACKs don't bias throughput down
            if dt >= 0.020 and self._ack_bytes_acc >= 8192:
                if dt < 0.500:
                    self.estimator.update(self._ack_bytes_acc, dt)
                self._ack_bytes_acc = 0
                self.last_ack_arrival_time = now_mono

    def _step_outage_reconnect(self, now_mono, timeout):
        """Manage fast non-blocking TCP reconnect + probe ACK during OUTAGE."""
        # If a probe socket is already promoted to self.sock, wait for its ACK or EOF
        if self.sock is not None:
            wlist = [self.sock] if self.write_buffer else []
            try:
                readable, writable, _ = select.select([self.sock], wlist, [], timeout)
            except OSError:
                self._enter_outage(now_mono)
                return True

            if readable:
                self._read_acks()
                if self.state != OutageState.OUTAGE:
                    return True
            if writable and self.write_buffer and self.sock is not None:
                try:
                    sent = self.sock.send(self.write_buffer)
                    del self.write_buffer[:sent]
                except BlockingIOError:
                    pass
                except OSError:
                    self._enter_outage(now_mono)
                    return True

            if self._active_probe_id is not None and (now_mono - self._probe_sent_mono) >= max(0.5, self.probe_interval_sec):
                # Probe got no ACK (stalled socket) -> drop and retry fresh TCP reconnect
                self._close_sockets_only()
                self._active_probe_id = None
                self.write_buffer.clear()
                self.last_probe_time = now_mono
            return True

        # Check pending non-blocking probe connect_ex
        if self._probe_sock is not None:
            try:
                _, writable, exceptional = select.select([], [self._probe_sock], [self._probe_sock], timeout)
            except OSError:
                self._close_sockets_only()
                return True

            if writable or exceptional:
                so_err = self._probe_sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if so_err == 0:
                    self.sock = self._probe_sock
                    self._probe_sock = None
                    self._probe_connecting = False
                    self.connected = True
                    self.ack_parser = StreamParser(is_ack_stream=True)
                    self._send_probe(now_mono)
                    return True
                self._close_sockets_only()
                return True

            if now_mono - self.last_probe_time >= max(0.5, self.probe_interval_sec):
                self._close_sockets_only()
            return True

        # Wait until next probe interval before opening a fresh TCP socket
        wait_rem = self.probe_interval_sec - (now_mono - self.last_probe_time)
        if wait_rem > 0:
            time.sleep(min(timeout, wait_rem))
            return True

        self.last_probe_time = now_mono
        try:
            sock, is_connecting = self._open_nonblocking_socket()
            if not is_connecting:
                self.sock = sock
                self.connected = True
                self.ack_parser = StreamParser(is_ack_stream=True)
                self._send_probe(now_mono)
            else:
                self._probe_sock = sock
                self._probe_connecting = True
        except OSError:
            self._close_sockets_only()
        return True

    def _send_probe(self, now_mono):
        now_ms = int(time.monotonic_ns() // 1_000_000)
        probe_id = self.seq_counter
        self.seq_counter += 1
        self._active_probe_id = probe_id
        self._probe_sent_mono = now_mono
        frame = pack_frame(MSG_TYPE_PROBE, probe_id, now_ms, b"PROBE", TIER_NONE, 0, 0)
        try:
            sent = self.sock.send(frame)
            if sent < len(frame):
                self.write_buffer.extend(frame[sent:])
        except BlockingIOError:
            self.write_buffer.extend(frame)
        except OSError:
            self._close_sockets_only()
            self._active_probe_id = None

    def _send_frame(self, item, now_mono):
        m_type, m_id, ts_ms, tier, ttl_ms, off, payload = item
        frame = pack_frame(m_type, m_id, ts_ms, payload, tier, ttl_ms, off)

        if m_type == MSG_TYPE_BULK:
            stored_item = (m_id, ts_ms, off, payload)
            self.total_bulk_bytes_sent += len(payload)
        elif m_type == MSG_TYPE_ALERT:
            stored_item = (ts_ms + ttl_ms, m_id, ts_ms, tier, ttl_ms, payload)
            self.total_alerts_sent += 1
        elif m_type == MSG_TYPE_TELEMETRY:
            stored_item = (m_id, ts_ms, payload)
            self.total_telemetry_sent += 1
        else:
            stored_item = item

        self.b_inflight += len(frame)
        self.in_flight[m_id] = (m_type, len(frame), now_mono, off, stored_item)

        if not self.write_buffer:
            try:
                sent = self.sock.send(frame)
                if sent < len(frame):
                    self.write_buffer.extend(frame[sent:])
            except BlockingIOError:
                self.write_buffer.extend(frame)
            except OSError:
                if self.config.risk_and_triage:
                    self._enter_outage(now_mono)
                else:
                    self.close()
        else:
            self.write_buffer.extend(frame)

    def step(self, timeout=0.01):
        now_mono = time.monotonic()
        if self.state == OutageState.OUTAGE and self.config.risk_and_triage:
            return self._step_outage_reconnect(now_mono, timeout)

        if not self.connected or not self.sock:
            return False

        # Complete non-blocking connect if still in EINPROGRESS
        if self._connecting:
            try:
                _, writable, exceptional = select.select([], [self.sock], [self.sock], timeout)
            except OSError:
                self.close()
                return False
            if writable or exceptional:
                so_err = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if so_err != 0:
                    if self.config.risk_and_triage:
                        self._enter_outage(now_mono)
                        return True
                    self.close()
                    return False
                self._connecting = False
            else:
                return False

        # Only watch writability when write_buffer has pending bytes (prevents 100% CPU busy-wait when window is full)
        wlist = [self.sock] if self.write_buffer else []
        try:
            readable, writable, _ = select.select([self.sock], wlist, [], timeout)
        except OSError:
            if self.config.risk_and_triage:
                self._enter_outage(now_mono)
                return True
            return False

        work = False
        if readable:
            self._read_acks()
            work = True
            if self.state == OutageState.OUTAGE or not self.connected or not self.sock:
                return True

        if writable and self.write_buffer:
            try:
                sent = self.sock.send(self.write_buffer)
                del self.write_buffer[:sent]
                work = True
            except BlockingIOError:
                pass
            except OSError:
                if self.config.risk_and_triage:
                    self._enter_outage(now_mono)
                    return True
                self.close()
                return False

        while len(self.write_buffer) < 32768:
            item = self.select_next_frame()
            if item is None:
                break
            self._send_frame(item, time.monotonic())
            work = True
            if self.state == OutageState.OUTAGE or not self.connected or not self.sock:
                break

        return work


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Edge Sender")
    p.add_argument("--server", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9999)
    p.add_argument("--policy", default="deadline_relay", choices=list(POLICY_PRESETS.keys()))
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
