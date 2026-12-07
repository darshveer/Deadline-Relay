#!/usr/bin/env python3
"""Benchmark runner (bench.py): sweeps policies over 5G traces and records metrics."""

import argparse
import csv
import json
import os
import pathlib
import random
import threading
import time
import numpy as np

from client import DeadlineRelayClient
from common.wire_format import (
    MSG_TYPE_ALERT,
    MSG_TYPE_TELEMETRY,
    TIER_CRITICAL,
    TIER_NOTICE,
    TIER_WARNING,
)
from server import DeadlineRelayServer
from topo import UserSpaceLinkProxy, load_trace


def avg_trace_capacity_kbps(trace_file, duration_sec):
    rows = load_trace(trace_file)
    if not rows:
        return 10000.0
    rates = [rows[i % len(rows)][0] / 1000.0 for i in range(max(1, duration_sec))]
    return sum(rates) / len(rates)


def run_single_benchmark_iteration(policy, trace_file, duration_sec, run_idx, results_dir, mode="user", port_base=9000):
    server_port = port_base + 99
    proxy_port = port_base + 98
    res_dir = pathlib.Path(results_dir)
    res_dir.mkdir(parents=True, exist_ok=True)
    metrics_csv = res_dir / f"metrics_{policy}_run{run_idx}.csv"
    if metrics_csv.exists():
        metrics_csv.unlink()

    server = DeadlineRelayServer("127.0.0.1", server_port, str(metrics_csv), str(res_dir / "received_files"))
    server.start()
    srv_thread = threading.Thread(target=lambda: [server.step(0.01) for _ in iter(lambda: server.running, False)], daemon=True)
    srv_thread.start()

    proxy = None
    target_port = server_port
    if mode == "user":
        proxy = UserSpaceLinkProxy("127.0.0.1", proxy_port, "127.0.0.1", server_port, trace_file)
        proxy.start()
        target_port = proxy_port
        time.sleep(0.05)

    client = DeadlineRelayClient("127.0.0.1", target_port, policy=policy, initial_rate_bps=10_000_000.0)
    if not client.connect():
        server.stop()
        if proxy:
            proxy.stop()
        raise RuntimeError(f"Client failed to connect to port {target_port}")

    # Continuous 5 MB bulk transfer (Blueprint Section 10)
    client.enqueue_bulk_data(os.urandom(5 * 1024 * 1024), resume=False)
    start = last_telem = last_alert = last_burst = last_bulk = last_sample = time.monotonic()

    in_outage = False
    restore_time = None
    acks_at_restore = 0
    recovery_lags_ms = []
    timeline_rows = []
    prev_acked_bytes = 0

    try:
        while time.monotonic() - start < duration_sec:
            now = time.monotonic()

            if now - last_bulk >= 0.200:
                last_bulk = now
                q = client.fifo_queue if client.policy in ("fifo_default", "fifo_windowed") else client.q3_bulk
                if len(q) < 30:
                    client.enqueue_bulk_data(os.urandom(1024 * 1024), resume=False)

            if now - last_telem >= 0.100:  # 10 Hz telemetry
                last_telem = now
                client.enqueue_telemetry(b"T" * random.randint(2048, 4096))

            if now - last_alert >= 0.050:  # 20 Hz steady alerts
                last_alert = now
                r = random.random()
                tier = TIER_CRITICAL if r < 0.60 else (TIER_WARNING if r < 0.90 else TIER_NOTICE)
                client.enqueue_alert(tier, b"A" * random.randint(256, 1024))

            if now - last_burst >= 1.5:  # Periodic alert bursts to exercise EDF & slack stealing
                last_burst = now
                for idx in range(10):
                    tier = TIER_CRITICAL if idx < 2 else (TIER_WARNING if idx < 6 else TIER_NOTICE)
                    client.enqueue_alert(tier, b"B" * 512)

            client.step(timeout=0.005)

            if proxy:
                if proxy.rate_bps <= 0.0:
                    in_outage = True
                    restore_time = None
                elif in_outage:
                    in_outage = False
                    restore_time = now
                    acks_at_restore = client.ack_parser.frames_parsed

                if restore_time is not None and client.ack_parser.frames_parsed > acks_at_restore:
                    recovery_lags_ms.append((now - restore_time) * 1000.0)
                    restore_time = None

            if now - last_sample >= 0.25:
                dt = now - last_sample
                last_sample = now
                acked_delta = client.total_bulk_bytes_acked - prev_acked_bytes
                prev_acked_bytes = client.total_bulk_bytes_acked
                inst_kbps = (acked_delta * 8.0) / dt / 1000.0
                ch_kbps = (proxy.rate_bps / 1000.0) if proxy else 10000.0
                timeline_rows.append((round(now - start, 2), round(ch_kbps, 1), round(inst_kbps, 1), client.state))
    finally:
        drain_end = time.monotonic() + 0.5
        while time.monotonic() < drain_end:
            client.step(timeout=0.005)
        client.close()
        server.stop()
        srv_thread.join(timeout=1.0)
        if proxy:
            proxy.stop()

    lat_crit, missed_t1, stale_telem_delivered = [], 0, 0
    if metrics_csv.exists():
        with open(metrics_csv, "r") as f:
            for row in csv.DictReader(f):
                m_type = int(row["msg_type"])
                lat = float(row["latency_ms"])
                if m_type == MSG_TYPE_ALERT and int(row["severity_tier"]) == TIER_CRITICAL:
                    lat_crit.append(lat)
                    if int(row["missed_deadline"]) or lat > 100.0:
                        missed_t1 += 1
                elif m_type == MSG_TYPE_TELEMETRY and lat > 250.0:
                    stale_telem_delivered += 1

    total_t1 = len(lat_crit)
    if total_t1 > 0:
        miss_rate = missed_t1 / total_t1
        p99_ms = float(np.percentile(lat_crit, 99))
        median_ms = float(np.median(lat_crit))
    else:
        miss_rate = 1.0 if client.total_alerts_queued > 0 else 0.0
        p99_ms = median_ms = float(duration_sec * 1000.0)

    goodput_kbps = (client.total_bulk_bytes_acked * 8.0) / max(1.0, duration_sec) / 1000.0
    cap_kbps = avg_trace_capacity_kbps(trace_file, duration_sec)
    goodput_ratio = goodput_kbps / max(1.0, cap_kbps)
    recovery_lag_ms = round(float(np.mean(recovery_lags_ms)), 2) if recovery_lags_ms else None

    if recovery_lags_ms and policy == "deadline_relay":
        tl_path = res_dir / "outage_timeline.csv"
        with open(tl_path, "w", newline="") as tf:
            tw = csv.writer(tf)
            tw.writerow(["time_sec", "channel_kbps", "goodput_kbps", "state"])
            tw.writerows(timeline_rows)

    return {
        "policy": policy,
        "run_idx": run_idx,
        "duration_sec": duration_sec,
        "total_tier1_alerts": total_t1,
        "missed_tier1_alerts": missed_t1,
        "tier1_miss_rate": round(miss_rate, 4),
        "median_critical_latency_ms": round(median_ms, 2),
        "p99_critical_latency_ms": round(p99_ms, 2),
        "bulk_bytes_acked": client.total_bulk_bytes_acked,
        "bulk_goodput_kbps": round(goodput_kbps, 2),
        "bulk_goodput_ratio": round(goodput_ratio, 3),
        "telemetry_queued": client.total_telemetry_queued,
        "telemetry_dropped_stale": client.total_telemetry_dropped_stale,
        "stale_telemetry_delivered": stale_telem_delivered,
        "outage_recovery_lag_ms": recovery_lag_ms,
        "slack_steals": client.slack_steals_count,
    }


def run_benchmark_suite(policies, trace_file, duration, runs, mode="user", results_dir="results"):
    res_dir = pathlib.Path(results_dir)
    res_dir.mkdir(parents=True, exist_ok=True)
    raw_csv = res_dir / "benchmark_raw.csv"
    fields = [
        "policy", "run_idx", "duration_sec", "total_tier1_alerts", "missed_tier1_alerts",
        "tier1_miss_rate", "median_critical_latency_ms", "p99_critical_latency_ms",
        "bulk_bytes_acked", "bulk_goodput_kbps", "bulk_goodput_ratio",
        "telemetry_queued", "telemetry_dropped_stale", "stale_telemetry_delivered",
        "outage_recovery_lag_ms", "slack_steals",
    ]

    print(f"\nDeadlineRelay Benchmark | Policies: {', '.join(policies)} | Trace: {trace_file} | {duration}s x {runs}")
    results = []
    write_hdr = not raw_csv.exists()
    with open(raw_csv, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if write_hdr:
            writer.writeheader()
        for pol in policies:
            print(f"--> Policy: {pol}")
            for r in range(1, runs + 1):
                port_base = 9100 + (r * 10) + len(pol)
                res = run_single_benchmark_iteration(pol, trace_file, duration, r, res_dir, mode, port_base)
                results.append(res)
                writer.writerow(res)
                f.flush()
                print(
                    f"    Run {r}/{runs} | Miss: {res['tier1_miss_rate']*100:.1f}% | "
                    f"p99: {res['p99_critical_latency_ms']:.1f}ms | "
                    f"Bulk: {res['bulk_goodput_kbps']:.1f} kbps ({res['bulk_goodput_ratio']*100:.0f}%) | "
                    f"SlackSteals: {res['slack_steals']} | StaleDeliv: {res['stale_telemetry_delivered']}"
                )

    summary_json = res_dir / "summary_metrics.json"
    with open(summary_json, "w") as jf:
        json.dump(results, jf, indent=2)
    print(f"Saved: {raw_csv} & {summary_json}")
    return results


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Benchmark Runner")
    p.add_argument("--trace", default="data/traces/car_5g.csv")
    p.add_argument("--duration", type=int, default=15)
    p.add_argument("--runs", type=int, default=2)
    p.add_argument("--policies", default="fifo_default,fifo_windowed,strict_prio,deadline_relay")
    p.add_argument("--mode", default="user", choices=["user", "mininet"])
    p.add_argument("--results-dir", default="results")
    args = p.parse_args()

    policies = [x.strip() for x in args.policies.split(",") if x.strip()]
    run_benchmark_suite(policies, args.trace, args.duration, args.runs, args.mode, args.results_dir)


if __name__ == "__main__":
    main()
