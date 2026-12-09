#!/usr/bin/env python3
"""Benchmark runner (bench.py): sweeps policies over real 5G traces with statistical aggregation."""

import argparse
import csv
import json
import os
import pathlib
import random
import subprocess
import sys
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
from topo import Mininet5GTopo, UserSpaceLinkProxy, _step_duration, load_trace


def infer_trace_type(trace_file):
    p = str(trace_file).lower()
    if "real" in p or "ucc" in p or "nuwins" in p or "berlin" in p:
        return "real"
    return "custom"


def avg_trace_capacity_kbps(trace_file, duration_sec):
    rows = load_trace(trace_file)
    if not rows:
        return 10000.0
    elapsed = 0.0
    weighted_kbps = 0.0
    idx = 0
    target = max(1.0, float(duration_sec))
    while elapsed < target:
        _, rate_bps, _, _ = rows[idx]
        dt = min(_step_duration(rows, idx), target - elapsed)
        weighted_kbps += (rate_bps / 1000.0) * dt
        elapsed += dt
        idx = (idx + 1) % len(rows)
    return weighted_kbps / elapsed


def _build_trace_schedule(trace_rows):
    """Precompute cumulative (t_start, t_end, rate_bps, loss_pct) intervals for one trace cycle."""
    schedule = []
    t = 0.0
    for idx, row in enumerate(trace_rows):
        dt = _step_duration(trace_rows, idx)
        schedule.append((t, t + dt, row[1], row[3]))
        t += dt
    return schedule, max(t, 1.0)


def _is_trace_outage_at(schedule, cycle_len, elapsed_sec):
    if not schedule:
        return False
    pos = elapsed_sec % cycle_len
    for t0, t1, rate_bps, loss_pct in schedule:
        if t0 <= pos < t1:
            return rate_bps <= 0.0 or loss_pct >= 0.999
    return False


def run_client_traffic_loop(server_host, server_port, policy, trace_file, duration_sec, proxy=None):
    client = DeadlineRelayClient(server_host, server_port, policy=policy, initial_rate_bps=10_000_000.0)
    if not client.connect():
        raise RuntimeError(f"Client failed to connect to {server_host}:{server_port}")

    trace_rows = load_trace(trace_file)
    schedule, cycle_len = _build_trace_schedule(trace_rows)

    # Continuous 5 MB bulk transfer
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
                q = client.q3_bulk if client.config.priority_queues else client.fifo_queue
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

            if proxy is not None:
                link_down = proxy.rate_bps <= 0.0 or proxy.loss_pct >= 0.999
                ch_kbps = proxy.rate_bps / 1000.0
            else:
                link_down = _is_trace_outage_at(schedule, cycle_len, now - start)
                ch_kbps = 0.0 if link_down else avg_trace_capacity_kbps(trace_file, 1)

            if link_down:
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
                timeline_rows.append((round(now - start, 2), round(ch_kbps, 1), round(inst_kbps, 1), client.state))
    finally:
        drain_end = time.monotonic() + 0.5
        while time.monotonic() < drain_end:
            client.step(timeout=0.005)
        client.close()

    return {
        "bulk_bytes_acked": client.total_bulk_bytes_acked,
        "total_alerts_queued": client.total_alerts_queued,
        "telemetry_queued": client.total_telemetry_queued,
        "telemetry_dropped_stale": client.total_telemetry_dropped_stale,
        "slack_steals": client.slack_steals_count,
        "reconnect_count": client.reconnect_count,
        "median_ack_rtt_ms": round(float(np.median(client.rtt_samples_ms)), 2) if client.rtt_samples_ms else None,
        "recovery_lags_ms": recovery_lags_ms,
        "timeline_rows": timeline_rows,
    }


def _collect_iteration_metrics(policy, trace_file, duration_sec, run_idx, res_dir, metrics_csv, mode, client_stats):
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
        miss_rate = 1.0 if client_stats["total_alerts_queued"] > 0 else 0.0
        p99_ms = median_ms = float(duration_sec * 1000.0)

    goodput_kbps = (client_stats["bulk_bytes_acked"] * 8.0) / max(1.0, duration_sec) / 1000.0
    cap_kbps = avg_trace_capacity_kbps(trace_file, duration_sec)
    goodput_ratio = goodput_kbps / max(1.0, cap_kbps)
    lags = client_stats.get("recovery_lags_ms") or []
    recovery_lag_ms = round(float(np.mean(lags)), 2) if lags else None

    if lags and policy == "deadline_relay":
        tl_path = res_dir / "outage_timeline.csv"
        with open(tl_path, "w", newline="") as tf:
            tw = csv.writer(tf)
            tw.writerow(["time_sec", "channel_kbps", "goodput_kbps", "state"])
            tw.writerows(client_stats["timeline_rows"])

    return {
        "mode": mode,
        "trace_file": str(trace_file),
        "trace_type": infer_trace_type(trace_file),
        "policy": policy,
        "run_idx": run_idx,
        "duration_sec": duration_sec,
        "total_tier1_alerts": total_t1,
        "missed_tier1_alerts": missed_t1,
        "tier1_miss_rate": round(miss_rate, 4),
        "median_critical_latency_ms": round(median_ms, 2),
        "p99_critical_latency_ms": round(p99_ms, 2),
        "median_ack_rtt_ms": client_stats.get("median_ack_rtt_ms"),
        "bulk_bytes_acked": client_stats["bulk_bytes_acked"],
        "bulk_goodput_kbps": round(goodput_kbps, 2),
        "bulk_goodput_ratio": round(goodput_ratio, 3),
        "telemetry_queued": client_stats["telemetry_queued"],
        "telemetry_dropped_stale": client_stats["telemetry_dropped_stale"],
        "stale_telemetry_delivered": stale_telem_delivered,
        "outage_recovery_lag_ms": recovery_lag_ms,
        "slack_steals": client_stats["slack_steals"],
        "reconnect_count": client_stats["reconnect_count"],
    }


def _run_mininet_iteration(policy, trace_file, duration_sec, run_idx, res_dir, metrics_csv, server_port):
    project_root = pathlib.Path(__file__).resolve().parent
    sub_env = {
        **os.environ,
        "PYTHONPATH": str(project_root),
        "PYTHONUNBUFFERED": "1",
    }
    server_script = str(project_root / "server.py")
    worker_script = str(pathlib.Path(__file__).resolve())
    abs_trace = str(pathlib.Path(trace_file).resolve())
    abs_metrics = str(metrics_csv.resolve())
    abs_out_dir = str((res_dir / "received_files").resolve())
    worker_json = (res_dir / f"worker_{policy}_run{run_idx}.json").resolve()
    if worker_json.exists():
        worker_json.unlink()

    topo = Mininet5GTopo(abs_trace)
    if not topo.build_and_run():
        raise RuntimeError("Mininet mode requested, but Mininet could not start (requires root + Mininet installed).")

    h1 = topo.net.get("h1")
    h2 = topo.net.get("h2")
    h1_proc = None
    h2_proc = h2.popen(
        [
            sys.executable, server_script,
            "--host", "10.0.0.2",
            "--port", str(server_port),
            "--metrics-file", abs_metrics,
            "--out-dir", abs_out_dir,
        ],
        cwd=str(project_root),
        env=sub_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    try:
        time.sleep(0.5)
        if h2_proc.poll() is not None:
            _, err = h2_proc.communicate(timeout=2)
            raise RuntimeError(f"Mininet server exited prematurely (rc={h2_proc.returncode}): {err.strip()}")

        h1_proc = h1.popen(
            [
                sys.executable, worker_script,
                "--_worker",
                "--server-host", "10.0.0.2",
                "--port", str(server_port),
                "--policy", policy,
                "--trace", abs_trace,
                "--duration", str(duration_sec),
                "--worker-out", str(worker_json),
            ],
            cwd=str(project_root),
            env=sub_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        rc = h1_proc.wait(timeout=duration_sec + 30)
        if rc != 0:
            _, h1_err = h1_proc.communicate(timeout=2)
            raise RuntimeError(f"Mininet client worker exited with code {rc}: {h1_err.strip()}")
    finally:
        if h1_proc is not None and h1_proc.poll() is None:
            h1_proc.terminate()
            try:
                h1_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                h1_proc.kill()
        if h2_proc.poll() is None:
            h2_proc.terminate()
            try:
                h2_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                h2_proc.kill()
        topo.stop()

    with open(worker_json, "r") as wf:
        client_stats = json.load(wf)
    worker_json.unlink(missing_ok=True)
    return _collect_iteration_metrics(policy, trace_file, duration_sec, run_idx, res_dir, metrics_csv, "mininet", client_stats)


def run_single_benchmark_iteration(policy, trace_file, duration_sec, run_idx, results_dir, mode="user", port_base=9000):
    server_port = port_base + 99
    proxy_port = port_base + 98
    res_dir = pathlib.Path(results_dir)
    res_dir.mkdir(parents=True, exist_ok=True)
    metrics_csv = res_dir / f"metrics_{policy}_run{run_idx}.csv"
    if metrics_csv.exists():
        metrics_csv.unlink()

    if mode == "mininet":
        return _run_mininet_iteration(policy, trace_file, duration_sec, run_idx, res_dir, metrics_csv, server_port)

    server = DeadlineRelayServer("127.0.0.1", server_port, str(metrics_csv), str(res_dir / "received_files"))
    server.start()
    srv_thread = threading.Thread(target=lambda: [server.step(0.01) for _ in iter(lambda: server.running, False)], daemon=True)
    srv_thread.start()

    proxy = UserSpaceLinkProxy("127.0.0.1", proxy_port, "127.0.0.1", server_port, trace_file)
    proxy.start()
    time.sleep(0.05)

    try:
        client_stats = run_client_traffic_loop("127.0.0.1", proxy_port, policy, trace_file, duration_sec, proxy=proxy)
    finally:
        server.stop()
        srv_thread.join(timeout=1.0)
        proxy.stop()

    return _collect_iteration_metrics(policy, trace_file, duration_sec, run_idx, res_dir, metrics_csv, mode, client_stats)


def _summarize_metric(values):
    clean = [float(v) for v in values if v is not None]
    if not clean:
        return None
    q25, med, q75, p95, p99 = np.percentile(clean, [25, 50, 75, 95, 99])
    return {
        "n": len(clean),
        "median": round(float(med), 4),
        "q25": round(float(q25), 4),
        "q75": round(float(q75), 4),
        "iqr": round(float(q75 - q25), 4),
        "p95": round(float(p95), 4),
        "p99": round(float(p99), 4),
    }


def aggregate_results(results):
    metric_keys = [
        "tier1_miss_rate",
        "median_critical_latency_ms",
        "p99_critical_latency_ms",
        "median_ack_rtt_ms",
        "bulk_goodput_kbps",
        "bulk_goodput_ratio",
        "telemetry_dropped_stale",
        "stale_telemetry_delivered",
        "outage_recovery_lag_ms",
        "slack_steals",
        "reconnect_count",
    ]
    by_pol = {}
    for r in results:
        by_pol.setdefault(r["policy"], []).append(r)

    agg = {}
    for pol, rows in by_pol.items():
        agg[pol] = {k: _summarize_metric([row.get(k) for row in rows]) for k in metric_keys}
    return agg


def run_benchmark_suite(policies, trace_file, duration, runs, mode="user", results_dir="results"):
    res_dir = pathlib.Path(results_dir)
    res_dir.mkdir(parents=True, exist_ok=True)
    raw_csv = res_dir / "benchmark_raw.csv"
    fields = [
        "mode", "trace_file", "trace_type", "policy", "run_idx", "duration_sec",
        "total_tier1_alerts", "missed_tier1_alerts", "tier1_miss_rate",
        "median_critical_latency_ms", "p99_critical_latency_ms", "median_ack_rtt_ms",
        "bulk_bytes_acked", "bulk_goodput_kbps", "bulk_goodput_ratio",
        "telemetry_queued", "telemetry_dropped_stale", "stale_telemetry_delivered",
        "outage_recovery_lag_ms", "slack_steals", "reconnect_count",
    ]

    trace_type = infer_trace_type(trace_file)
    print(f"\nDeadlineRelay Benchmark | Mode: {mode} | Policies: {', '.join(policies)} | Trace ({trace_type}): {trace_file} | {duration}s x {runs}")
    results = []
    with open(raw_csv, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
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
                    f"SlackSteals: {res['slack_steals']} | Reconnects: {res['reconnect_count']} | "
                    f"StaleDeliv: {res['stale_telemetry_delivered']}"
                )

    summary = {
        "metadata": {
            "mode": mode,
            "trace_file": str(trace_file),
            "trace_type": trace_type,
            "duration_sec": duration,
            "runs": runs,
            "policies": policies,
        },
        "aggregated": aggregate_results(results),
        "runs": results,
    }
    summary_json = res_dir / "summary_metrics.json"
    with open(summary_json, "w") as jf:
        json.dump(summary, jf, indent=2)
    print(f"Saved: {raw_csv} & {summary_json}")
    return results


def main():
    p = argparse.ArgumentParser(description="DeadlineRelay Benchmark Runner")
    p.add_argument("--trace", default="data/traces/real/ucc_driving_5g.csv")
    p.add_argument("--duration", type=int, default=15)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--policies", default="fifo_default,fifo_windowed,strict_prio,deadline_relay")
    p.add_argument(
        "--mode",
        default="user",
        choices=["user", "mininet"],
        help=(
            "mininet: Ground-truth evaluation using real Linux kernel TCP + tc (tbf + netem). "
            "Use for all final benchmarks. | "
            "user: Dev/CI pure-Python proxy fallback (no root required; does NOT emulate "
            "partial IP packet loss or kernel TCP RTO)."
        ),
    )
    p.add_argument("--results-dir", default="results")
    # Internal Mininet worker flags
    p.add_argument("--_worker", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--server-host", default="10.0.0.2", help=argparse.SUPPRESS)
    p.add_argument("--port", type=int, default=9999, help=argparse.SUPPRESS)
    p.add_argument("--policy", default="deadline_relay", help=argparse.SUPPRESS)
    p.add_argument("--worker-out", default="worker.json", help=argparse.SUPPRESS)
    args = p.parse_args()

    if args._worker:
        stats = run_client_traffic_loop(args.server_host, args.port, args.policy, args.trace, args.duration, proxy=None)
        with open(args.worker_out, "w") as wf:
            json.dump(stats, wf)
        return

    policies = [x.strip() for x in args.policies.split(",") if x.strip()]
    run_benchmark_suite(policies, args.trace, args.duration, args.runs, args.mode, args.results_dir)


if __name__ == "__main__":
    main()
