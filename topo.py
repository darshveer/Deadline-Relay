#!/usr/bin/env python3
"""Network topology & 1 Hz trace replayer (user-space proxy + Mininet tc qdisc)."""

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
    if not trace_file or not pathlib.Path(trace_file).exists():
        return []
    with open(trace_file, "r") as f:
        return [
            (
                float(r.get("bitrate_kbps", 10000.0)) * 1000.0,
                float(r.get("delay_ms", 25.0)),
                float(r.get("loss_pct", 0.0)),
            )
            for r in csv.DictReader(f)
        ]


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
        self.rate_bps = 10_000_000.0
        self.delay_ms = 25.0
        self.loss_pct = 0.0
        self._thread = None

    def _replay_trace(self):
        idx = 0
        while self.running and self.trace:
            self.rate_bps, self.delay_ms, self.loss_pct = self.trace[idx % len(self.trace)]
            idx += 1
            time.sleep(1.0)

    def start(self):
        self.running = True
        if self.trace:
            threading.Thread(target=self._replay_trace, daemon=True).start()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def stop(self):
        self.running = False
        if self._thread:
            self._thread.join(timeout=1.0)

    def _serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.listen_host, self.listen_port))
        srv.listen(5)
        srv.settimeout(0.5)

        while self.running:
            try:
                client_sock, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            try:
                target_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                target_sock.connect((self.target_host, self.target_port))
            except OSError:
                client_sock.close()
                continue

            self._forward(client_sock, target_sock)

        srv.close()

    def _forward(self, client_sock, target_sock):
        client_sock.setblocking(False)
        target_sock.setblocking(False)
        uplink_q = deque()  # (release_time_mono, data)
        tokens = 32768.0
        last_t = time.monotonic()

        while self.running:
            now = time.monotonic()
            dt = now - last_t
            last_t = now
            tokens = min(32768.0, tokens + (self.rate_bps / 8.0) * dt) if self.rate_bps > 0 else 0.0

            max_q = max(16384, int((self.rate_bps / 8.0) * 0.050))
            queued = sum(len(d) for _, d in uplink_q)

            # Exert TCP backpressure when bottleneck queue is full or link is in outage
            rlist = [target_sock]
            if self.rate_bps > 0 and self.loss_pct < 1.0 and queued < max_q:
                rlist.append(client_sock)

            sel_timeout = 0.001 if uplink_q else 0.01
            try:
                readable, _, _ = select.select(rlist, [], [], sel_timeout)
            except (OSError, select.error):
                break

            if client_sock in readable:
                try:
                    data = client_sock.recv(65536)
                    if not data:
                        break
                    uplink_q.append((now + self.delay_ms / 1000.0, data))
                except BlockingIOError:
                    pass
                except OSError:
                    break

            while uplink_q and tokens > 0 and self.rate_bps > 0:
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
                except (BlockingIOError, OSError):
                    break

            if target_sock in readable:
                try:
                    ack = target_sock.recv(65536)
                    if not ack:
                        break
                    client_sock.sendall(ack)
                except BlockingIOError:
                    pass
                except OSError:
                    break

        client_sock.close()
        target_sock.close()


class Mininet5GTopo:
    """Mininet 2-host single-switch topology (h1 --- s1 --- h2) with Linux tc netem + tbf."""

    def __init__(self, trace_file):
        self.trace = load_trace(trace_file)
        self.net = None
        self.running = False

    def build_and_run(self):
        try:
            from mininet.link import TCLink
            from mininet.net import Mininet
            from mininet.node import Controller, OVSSwitch
        except ImportError:
            print("[Mininet] Mininet not installed; use --mode user instead.", file=sys.stderr)
            return False

        self.net = Mininet(controller=Controller, switch=OVSSwitch, link=TCLink)
        self.net.addController("c0")
        h1 = self.net.addHost("h1", ip="10.0.0.1/24")
        h2 = self.net.addHost("h2", ip="10.0.0.2/24")
        s1 = self.net.addSwitch("s1")
        self.net.addLink(h1, s1, bw=100)
        self.net.addLink(s1, h2, bw=10, delay="25ms", max_queue_size=100)
        self.net.start()

        self.running = True
        threading.Thread(target=self._tc_loop, args=("s1-eth2",), daemon=True).start()
        return True

    def _tc_loop(self, iface):
        idx = 0
        while self.running and self.trace:
            rate_bps, delay_ms, loss_pct = self.trace[idx % len(self.trace)]
            rate_kbit = max(1, int(rate_bps / 1000.0))
            subprocess.run(
                f"tc qdisc replace dev {iface} root handle 1: tbf rate {rate_kbit}kbit burst 16kbit latency 50ms",
                shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            subprocess.run(
                f"tc qdisc replace dev {iface} parent 1:1 handle 10: netem delay {delay_ms}ms loss {loss_pct * 100:.1f}%",
                shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            idx += 1
            time.sleep(1.0)

    def stop(self):
        self.running = False
        if self.net:
            self.net.stop()


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Topology & Trace Replayer")
    p.add_argument("--mode", default="user", choices=["user", "mininet"])
    p.add_argument("--trace", default="data/traces/car_5g.csv")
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
