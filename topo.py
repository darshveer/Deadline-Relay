#!/usr/bin/env python3
"""Network topology & trace replayer (user-space proxy + Mininet tc qdisc)."""

import argparse
import csv
import pathlib
import select
import socket
import subprocess
import sys
import threading
import time
from collections import deque


def load_trace(trace_file):
    """Load trace CSV into list of (time_sec, rate_bps, delay_ms, loss_pct)."""
    if not trace_file or not pathlib.Path(trace_file).exists():
        return []
    rows = []
    with open(trace_file, "r", encoding="utf-8-sig") as f:
        for i, r in enumerate(csv.DictReader(f)):
            t = float(r.get("time_sec", i))
            rate_bps = float(r.get("bitrate_kbps", 10000.0)) * 1000.0
            delay_ms = float(r.get("delay_ms", 25.0))
            loss_pct = float(r.get("loss_pct", 0.0))
            rows.append((t, rate_bps, delay_ms, loss_pct))
    return rows


def _step_duration(trace, idx):
    """Compute sleep duration for trace[idx] using actual time_sec deltas."""
    if len(trace) <= 1:
        return 1.0
    curr_t = trace[idx][0]
    next_idx = (idx + 1) % len(trace)
    if next_idx == 0:
        return 1.0
    return max(0.05, trace[next_idx][0] - curr_t)


class UserSpaceLinkProxy:
    """User-space bottleneck link emulator (L/R token bucket + propagation delay + 50 ms queue)."""

    def __init__(
        self,
        listen_host="127.0.0.1",
        listen_port=9998,
        target_host="127.0.0.1",
        target_port=9999,
        trace_file=None,
    ):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port
        self.trace = load_trace(trace_file)

        self.running = False
        if self.trace:
            _, self.rate_bps, self.delay_ms, self.loss_pct = self.trace[0]
        else:
            self.rate_bps = 10_000_000.0
            self.delay_ms = 25.0
            self.loss_pct = 0.0

        self._srv_sock = None
        self._serve_thread = None
        self._replay_thread = None
        self._forward_threads = []

    def _replay_trace(self):
        idx = 0
        while self.running and self.trace:
            _, self.rate_bps, self.delay_ms, self.loss_pct = self.trace[idx]
            dt = _step_duration(self.trace, idx)
            idx = (idx + 1) % len(self.trace)
            end_t = time.monotonic() + dt
            while self.running and time.monotonic() < end_t:
                time.sleep(min(0.05, max(0.005, end_t - time.monotonic())))

    def start(self):
        print(
            "[WARN] Running in --mode user (dev/CI proxy). "
            "Partial TCP packet loss and kernel RTO are NOT emulated; "
            "use --mode mininet for final benchmark evaluation.",
            file=sys.stderr,
        )
        self.running = True
        if self.trace:
            self._replay_thread = threading.Thread(target=self._replay_trace, daemon=True)
            self._replay_thread.start()
        self._serve_thread = threading.Thread(target=self._serve, daemon=True)
        self._serve_thread.start()

    def stop(self):
        self.running = False
        if self._srv_sock:
            try:
                self._srv_sock.close()
            except OSError:
                pass
        if self._serve_thread:
            self._serve_thread.join(timeout=1.0)
        if self._replay_thread:
            self._replay_thread.join(timeout=1.0)
        for t in list(self._forward_threads):
            t.join(timeout=0.5)
        self._forward_threads.clear()

    def _serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.listen_host, self.listen_port))
        srv.listen(32)
        srv.settimeout(0.2)
        self._srv_sock = srv

        try:
            while self.running:
                try:
                    client_sock, _ = srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break

                # Reject fresh connections while emulated channel is in full outage
                if self.rate_bps <= 0.0 or self.loss_pct >= 0.999:
                    try:
                        client_sock.close()
                    except OSError:
                        pass
                    continue

                try:
                    target_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    target_sock.connect((self.target_host, self.target_port))
                except OSError:
                    client_sock.close()
                    continue

                t = threading.Thread(target=self._forward, args=(client_sock, target_sock), daemon=True)
                t.start()
                self._forward_threads = [ft for ft in self._forward_threads if ft.is_alive()] + [t]
        finally:
            try:
                srv.close()
            except OSError:
                pass
            self._srv_sock = None

    def _forward(self, client_sock, target_sock):
        client_sock.setblocking(False)
        target_sock.setblocking(False)
        client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        target_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        uplink_q = deque()  # (release_time_mono, data)
        ack_buf = bytearray()
        tokens = 32768.0
        last_t = time.monotonic()

        poller = select.poll()
        rdhup = getattr(select, "POLLRDHUP", 0)
        c_fd = client_sock.fileno()
        t_fd = target_sock.fileno()

        try:
            while self.running:
                now = time.monotonic()
                dt = now - last_t
                last_t = now
                in_outage = self.rate_bps <= 0.0 or self.loss_pct >= 0.999
                tokens = min(32768.0, tokens + (self.rate_bps / 8.0) * dt) if not in_outage else 0.0

                max_q = max(16384, int((self.rate_bps / 8.0) * 0.050)) if not in_outage else 16384
                queued = sum(len(d) for _, d in uplink_q)

                c_events = select.POLLERR | select.POLLHUP | rdhup
                if not in_outage and queued < max_q:
                    c_events |= select.POLLIN
                if ack_buf:
                    c_events |= select.POLLOUT

                t_events = select.POLLIN | select.POLLERR | select.POLLHUP
                poller.register(c_fd, c_events)
                poller.register(t_fd, t_events)

                timeout_ms = 1 if (uplink_q or ack_buf) else 10
                try:
                    events = poller.poll(timeout_ms)
                except (OSError, ValueError):
                    break

                closed = False
                for fd, ev in events:
                    if fd == c_fd:
                        if ev & (select.POLLERR | select.POLLHUP | rdhup):
                            closed = True
                            break
                        if ev & select.POLLIN:
                            try:
                                data = client_sock.recv(65536)
                                if not data:
                                    closed = True
                                    break
                                uplink_q.append((now + self.delay_ms / 1000.0, data))
                            except BlockingIOError:
                                pass
                            except OSError:
                                closed = True
                                break
                        if ev & select.POLLOUT and ack_buf:
                            try:
                                sent = client_sock.send(ack_buf)
                                del ack_buf[:sent]
                            except BlockingIOError:
                                pass
                            except OSError:
                                closed = True
                                break
                    elif fd == t_fd:
                        if ev & (select.POLLERR | select.POLLHUP):
                            # Drain any remaining ACKs before closing
                            try:
                                tail = target_sock.recv(65536)
                                if tail:
                                    ack_buf.extend(tail)
                            except OSError:
                                pass
                            if not ack_buf:
                                closed = True
                                break
                        if ev & select.POLLIN:
                            try:
                                ack = target_sock.recv(65536)
                                if not ack:
                                    closed = True
                                    break
                                ack_buf.extend(ack)
                            except BlockingIOError:
                                pass
                            except OSError:
                                closed = True
                                break

                if closed:
                    break

                if ack_buf:
                    try:
                        sent = client_sock.send(ack_buf)
                        del ack_buf[:sent]
                    except BlockingIOError:
                        pass
                    except OSError:
                        break

                now = time.monotonic()
                while uplink_q and tokens > 0 and not in_outage:
                    rel_t, chunk = uplink_q[0]
                    if now < rel_t:
                        break
                    n = min(len(chunk), int(tokens))
                    if n <= 0:
                        break
                    try:
                        sent = target_sock.send(chunk[:n])
                        tokens -= sent
                        if sent < len(chunk):
                            uplink_q[0] = (rel_t, chunk[sent:])
                        else:
                            uplink_q.popleft()
                    except BlockingIOError:
                        break
                    except OSError:
                        closed = True
                        break

                if closed:
                    break
        finally:
            try:
                client_sock.close()
            except OSError:
                pass
            try:
                target_sock.close()
            except OSError:
                pass


class Mininet5GTopo:
    """Mininet 2-host single-switch topology (h1 --- s1 --- h2) with Linux tc netem + tbf."""

    def __init__(self, trace_file):
        self.trace = load_trace(trace_file)
        self.net = None
        self.running = False
        self.iface = "s1-eth2"
        self.tc_steps_applied = 0
        self.tc_errors = 0
        self._tc_thread = None

    @staticmethod
    def build_tc_commands(iface, rate_bps, delay_ms, loss_pct):
        """Return (tbf_cmd, netem_cmd) argument lists for Linux tc qdisc replace."""
        safe_delay = max(0.0, float(delay_ms))
        is_blackout = (rate_bps <= 0.0) or (loss_pct >= 0.999)
        if is_blackout:
            # tc tbf rejects 0kbit; use 100kbit root + netem loss 100% to drop all packets cleanly
            tbf_cmd = [
                "tc", "qdisc", "replace", "dev", iface,
                "root", "handle", "1:", "tbf",
                "rate", "100kbit", "burst", "16000", "latency", "50ms",
            ]
            netem_cmd = [
                "tc", "qdisc", "replace", "dev", iface,
                "parent", "1:1", "handle", "10:", "netem",
                "delay", f"{safe_delay:.1f}ms", "loss", "100%",
            ]
            return tbf_cmd, netem_cmd

        rate_kbit = max(1, int(rate_bps / 1000.0))
        burst_bytes = max(16000, int(rate_bps / 250.0))
        loss_val = min(100.0, max(0.0, float(loss_pct) * 100.0))
        tbf_cmd = [
            "tc", "qdisc", "replace", "dev", iface,
            "root", "handle", "1:", "tbf",
            "rate", f"{rate_kbit}kbit", "burst", str(burst_bytes), "latency", "50ms",
        ]
        netem_cmd = [
            "tc", "qdisc", "replace", "dev", iface,
            "parent", "1:1", "handle", "10:", "netem",
            "delay", f"{safe_delay:.1f}ms", "loss", f"{loss_val:.2f}%",
        ]
        return tbf_cmd, netem_cmd

    def build_and_run(self):
        try:
            from mininet.link import Link
            from mininet.net import Mininet
            from mininet.node import OVSSwitch
        except ImportError:
            print("[Mininet] Mininet not installed; use --mode user instead.", file=sys.stderr)
            return False

        # Use standalone OVSSwitch (no external controller binary required) + plain Link
        # so Mininet does not attach a conflicting htb root qdisc.
        self.net = Mininet(controller=None, switch=OVSSwitch, link=Link)
        h1 = self.net.addHost("h1", ip="10.0.0.1/24")
        h2 = self.net.addHost("h2", ip="10.0.0.2/24")
        s1 = self.net.addSwitch("s1", failMode="standalone")
        self.net.addLink(h1, s1)
        self.net.addLink(s1, h2)
        self.net.start()

        # Clear any default qdisc before attaching root tbf + child netem
        self._cleanup_tc(self.iface)
        self.running = True
        if self.trace:
            _, rate_bps, delay_ms, loss_pct = self.trace[0]
            self.apply_step(self.iface, rate_bps, delay_ms, loss_pct)

        self._tc_thread = threading.Thread(target=self._tc_loop, args=(self.iface,), daemon=True)
        self._tc_thread.start()
        return True

    def _run_tc(self, cmd):
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if res.returncode != 0:
            self.tc_errors += 1
            if self.tc_errors <= 5:
                cmd_str = " ".join(cmd) if isinstance(cmd, list) else str(cmd)
                print(f"[Mininet tc WARN] '{cmd_str}' failed: {res.stderr.strip()}", file=sys.stderr)
        return res.returncode == 0

    def apply_step(self, iface, rate_bps, delay_ms, loss_pct):
        tbf_cmd, netem_cmd = self.build_tc_commands(iface, rate_bps, delay_ms, loss_pct)
        ok_tbf = self._run_tc(tbf_cmd)
        ok_netem = self._run_tc(netem_cmd)
        if ok_tbf and ok_netem:
            self.tc_steps_applied += 1
        return ok_tbf and ok_netem

    def _tc_loop(self, iface):
        idx = 0
        skip_first = self.tc_steps_applied > 0
        try:
            while self.running and self.trace:
                if skip_first:
                    skip_first = False
                else:
                    _, rate_bps, delay_ms, loss_pct = self.trace[idx]
                    self.apply_step(iface, rate_bps, delay_ms, loss_pct)

                dt = _step_duration(self.trace, idx)
                idx = (idx + 1) % len(self.trace)
                end_t = time.monotonic() + dt
                while self.running and time.monotonic() < end_t:
                    time.sleep(min(0.05, max(0.005, end_t - time.monotonic())))
        finally:
            self._cleanup_tc(iface)

    def _cleanup_tc(self, iface):
        subprocess.run(["tc", "qdisc", "del", "dev", iface, "root"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop(self):
        self.running = False
        if self._tc_thread:
            self._tc_thread.join(timeout=1.5)
        self._cleanup_tc(self.iface)
        print(f"[Mininet tc] Applied {self.tc_steps_applied} steps on {self.iface} (errors={self.tc_errors})")
        if self.net:
            self.net.stop()


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Topology & Trace Replayer")
    p.add_argument("--mode", default="user", choices=["user", "mininet"])
    p.add_argument("--trace", default="data/traces/real/ucc_driving_5g.csv")
    p.add_argument("--port", type=int, default=9998)
    p.add_argument("--target-port", type=int, default=9999)
    args = p.parse_args()

    if args.mode == "mininet":
        topo = Mininet5GTopo(args.trace)
        if topo.build_and_run():
            try:
                while True:
                    time.sleep(1.0)
            except KeyboardInterrupt:
                topo.stop()
    else:
        print(f"[User-Space Proxy] 127.0.0.1:{args.port} -> 127.0.0.1:{args.target_port} (trace: {args.trace})")
        proxy = UserSpaceLinkProxy(listen_port=args.port, target_port=args.target_port, trace_file=args.trace)
        proxy.start()
        try:
            while True:
                time.sleep(1.0)
        except KeyboardInterrupt:
            proxy.stop()


if __name__ == "__main__":
    main()
