#!/usr/bin/env python3
"""Receiver daemon (server.py): deframes 28B headers, logs latency CSV, sends 16B ACKs."""

import argparse
import csv
import pathlib
import select
import socket
import threading
import time

from common.wire_format import MSG_TYPE_BULK, StreamParser, pack_ack


class DeadlineRelayServer:
    def __init__(
        self,
        host="0.0.0.0",
        port=9999,
        metrics_file="results/server_metrics.csv",
        out_dir="results/received_files",
    ):
        self.host = host
        self.port = port
        self.metrics_path = pathlib.Path(metrics_file)
        self.out_dir = pathlib.Path(out_dir)
        self.metrics_path.parent.mkdir(parents=True, exist_ok=True)
        self.out_dir.mkdir(parents=True, exist_ok=True)

        self.listen_sock = None
        self.running = False
        self.parsers = {}     # sock -> StreamParser
        self.out_bufs = {}    # sock -> bytearray of pending ACKs
        self.bulk_files = {}  # severity_tier -> open binary file handle
        self.frames_received = 0
        self._csv_file = None
        self._csv_writer = None
        self._lock = threading.Lock()

    def start(self):
        write_hdr = not self.metrics_path.exists() or self.metrics_path.stat().st_size == 0
        self._csv_file = open(self.metrics_path, "a", newline="", buffering=1)
        self._csv_writer = csv.writer(self._csv_file)
        if write_hdr:
            self._csv_writer.writerow([
                "timestamp_ms", "recv_timestamp_ms", "msg_type", "severity_tier",
                "msg_id", "payload_len", "latency_ms", "ttl_ms", "missed_deadline",
            ])

        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listen_sock.setblocking(False)
        self.listen_sock.bind((self.host, self.port))
        self.listen_sock.listen(128)
        self.port = self.listen_sock.getsockname()[1]
        self.running = True

    def _drop_client(self, sock):
        self.parsers.pop(sock, None)
        self.out_bufs.pop(sock, None)
        try:
            sock.close()
        except OSError:
            pass

    def _get_bulk_file(self, severity_tier):
        f = self.bulk_files.get(severity_tier)
        if f is None or f.closed:
            dest = self.out_dir / f"bulk_stream_{severity_tier}.bin"
            # Open r+b if file exists so client outage reconnects resume without truncating
            mode = "r+b" if dest.exists() else "w+b"
            f = open(dest, mode)
            self.bulk_files[severity_tier] = f
        return f

    def process_frame(self, conn, hdr, payload, recv_ts_ms):
        # Note: One-way latency (recv_ts_ms - hdr.timestamp_ms) assumes same-host
        # emulation (localhost or single-host Mininet sharing CLOCK_MONOTONIC).
        # Cross-host setups should rely on client-side ACK RTT logs as secondary metric.
        latency_ms = max(0, recv_ts_ms - hdr.timestamp_ms)
        missed = 1 if (hdr.ttl_ms > 0 and latency_ms > hdr.ttl_ms) else 0

        if self._csv_writer:
            self._csv_writer.writerow([
                hdr.timestamp_ms, recv_ts_ms, hdr.msg_type, hdr.severity_tier,
                hdr.msg_id, hdr.payload_len, latency_ms, hdr.ttl_ms, missed,
            ])

        if hdr.msg_type == MSG_TYPE_BULK:
            f = self._get_bulk_file(hdr.severity_tier)
            f.seek(hdr.chunk_offset)
            f.write(payload)
            f.flush()

        ack = pack_ack(hdr.msg_id, recv_ts_ms, hdr.msg_type)
        if conn is not None and conn in self.out_bufs:
            self.out_bufs[conn].extend(ack)

    def step(self, timeout=0.05):
        if not self.running or not self.listen_sock:
            return

        rlist = [self.listen_sock] + list(self.parsers.keys())
        wlist = [s for s, buf in self.out_bufs.items() if buf]
        try:
            readable, writable, _ = select.select(rlist, wlist, [], timeout)
        except (OSError, ValueError):
            return

        with self._lock:
            if not self.running:
                return
            for sock in readable:
                if sock is self.listen_sock:
                    try:
                        conn, _ = self.listen_sock.accept()
                        conn.setblocking(False)
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        self.parsers[conn] = StreamParser(is_ack_stream=False)
                        self.out_bufs[conn] = bytearray()
                    except OSError:
                        pass
                    continue

                try:
                    data = sock.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    self._drop_client(sock)
                    continue

                if not data:
                    self._drop_client(sock)
                    continue

                recv_ts_ms = int(time.monotonic_ns() // 1_000_000)
                for hdr, payload in self.parsers[sock].feed(data):
                    self.frames_received += 1
                    self.process_frame(sock, hdr, payload, recv_ts_ms)

            for sock in writable:
                buf = self.out_bufs.get(sock)
                if not buf:
                    continue
                try:
                    sent = sock.send(buf)
                    del buf[:sent]
                except BlockingIOError:
                    pass
                except OSError:
                    self._drop_client(sock)

    def serve_forever(self):
        self.start()
        print(f"[DeadlineRelay Server] Listening on {self.host}:{self.port}")
        try:
            while self.running:
                self.step(timeout=0.1)
        except KeyboardInterrupt:
            print("\n[DeadlineRelay Server] Shutting down...")
        finally:
            self.stop()

    def stop(self):
        self.running = False
        with self._lock:
            for sock in list(self.parsers.keys()):
                self._drop_client(sock)
            if self.listen_sock:
                try:
                    self.listen_sock.close()
                except OSError:
                    pass
                self.listen_sock = None
            for f in self.bulk_files.values():
                try:
                    f.close()
                except OSError:
                    pass
            self.bulk_files.clear()
            if self._csv_file:
                self._csv_file.close()
                self._csv_file = None
                self._csv_writer = None


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Receiver Daemon")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=9999)
    p.add_argument("--metrics-file", default="results/server_metrics.csv")
    p.add_argument("--out-dir", default="results/received_files")
    args = p.parse_args()

    DeadlineRelayServer(args.host, args.port, args.metrics_file, args.out_dir).serve_forever()


if __name__ == "__main__":
    main()
