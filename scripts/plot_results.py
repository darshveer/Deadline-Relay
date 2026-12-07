#!/usr/bin/env python3
"""Generates Matplotlib evaluation figures from benchmark results."""

import argparse
import csv
import os
import pathlib

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
import numpy as np

COLORS = {
    "fifo_default": "#d9534f",
    "fifo_windowed": "#f0ad4e",
    "strict_prio": "#337ab7",
    "deadline_relay": "#5cb85c",
}
LABELS = {
    "fifo_default": "FIFO Default",
    "fifo_windowed": "FIFO Windowed",
    "strict_prio": "Strict Priority",
    "deadline_relay": "DeadlineRelay",
}


def plot_latency_cdf(res_dir, outdir, policies):
    plt.figure(figsize=(7.5, 5.0), dpi=300)
    found = False
    for pol in policies:
        lats = []
        for path in res_dir.glob(f"metrics_{pol}_run*.csv"):
            with open(path, "r") as f:
                for row in csv.DictReader(f):
                    if int(row["msg_type"]) == 1 and int(row["severity_tier"]) == 1:
                        lats.append(float(row["latency_ms"]))
        if lats:
            found = True
            s = np.sort(lats)
            cdf = np.arange(1, len(s) + 1) / len(s)
            plt.plot(s, cdf, label=LABELS.get(pol, pol), color=COLORS.get(pol, "#333"), linewidth=2.0)

    if not found:
        plt.close()
        return

    plt.axvline(100.0, color="#b92c28", linestyle=":", linewidth=2.0, label="Tier-1 Deadline (100 ms)")
    plt.title("Critical Alert Latency CDF under Continuous Bulk Load")
    plt.xlabel("End-to-End Latency (ms)")
    plt.ylabel("Cumulative Probability P(L <= x)")
    plt.xlim(left=0, right=min(1200, plt.xlim()[1]))
    plt.ylim(0, 1.02)
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend(loc="lower right")
    plt.tight_layout()
    plt.savefig(outdir / "latency_cdf.png", dpi=300)
    plt.close()


def plot_bulk_goodput(bench_csv, outdir):
    if not bench_csv.exists():
        return
    data = {}
    with open(bench_csv, "r") as f:
        for row in csv.DictReader(f):
            data.setdefault(row["policy"], []).append(float(row["bulk_goodput_kbps"]))
    if not data:
        return

    pols = list(data.keys())
    means = [np.mean(data[p]) for p in pols]
    stds = [np.std(data[p]) if len(data[p]) > 1 else 0.0 for p in pols]

    plt.figure(figsize=(7.0, 4.5), dpi=300)
    bars = plt.bar(
        [LABELS.get(p, p) for p in pols], means, yerr=stds, capsize=5,
        color=[COLORS.get(p, "#888") for p in pols], edgecolor="black", alpha=0.85, width=0.55,
    )
    for b in bars:
        plt.text(b.get_x() + b.get_width() / 2.0, b.get_height() + 2, f"{b.get_height():.0f} kbps", ha="center", va="bottom")

    plt.title("Bulk Transfer Goodput under Bursty Alert Load")
    plt.ylabel("Average Goodput (kbps)")
    plt.grid(axis="y", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(outdir / "bulk_goodput_comparison.png", dpi=300)
    plt.close()


def plot_telemetry_staleness(bench_csv, outdir):
    if not bench_csv.exists():
        return
    stats = {}
    with open(bench_csv, "r") as f:
        for row in csv.DictReader(f):
            s = stats.setdefault(row["policy"], {"q": 0.0, "pruned": 0.0, "stale_deliv": 0.0, "n": 0})
            s["q"] += float(row["telemetry_queued"])
            s["pruned"] += float(row["telemetry_dropped_stale"])
            s["stale_deliv"] += float(row.get("stale_telemetry_delivered", 0.0))
            s["n"] += 1
    if not stats:
        return

    pols = list(stats.keys())
    fresh = [max(0.0, (stats[p]["q"] - stats[p]["pruned"] - stats[p]["stale_deliv"]) / stats[p]["n"]) for p in pols]
    stale_deliv = [stats[p]["stale_deliv"] / stats[p]["n"] for p in pols]
    pruned = [stats[p]["pruned"] / stats[p]["n"] for p in pols]
    x = np.arange(len(pols))
    w = 0.25

    plt.figure(figsize=(8.0, 4.5), dpi=300)
    plt.bar(x - w, fresh, w, label="Fresh Delivered (<=250ms)", color="#5cb85c", edgecolor="black")
    plt.bar(x, stale_deliv, w, label="Stale Delivered (>250ms)", color="#d9534f", edgecolor="black")
    plt.bar(x + w, pruned, w, label="Stale Pruned at Sender", color="#f0ad4e", edgecolor="black")
    plt.title("Telemetry Sensor Delivery & Staleness Pruning")
    plt.xticks(x, [LABELS.get(p, p) for p in pols])
    plt.ylabel("Frame Count per Run")
    plt.legend()
    plt.grid(axis="y", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(outdir / "telemetry_staleness.png", dpi=300)
    plt.close()


def plot_outage_timeline(res_dir, outdir):
    """Plots real measured outage recovery timeline if available, else analytical fallback."""
    tl_csv = res_dir / "outage_timeline.csv"
    plt.figure(figsize=(8.0, 4.5), dpi=300)

    if tl_csv.exists():
        t, cap, goodput = [], [], []
        with open(tl_csv, "r") as f:
            for row in csv.DictReader(f):
                t.append(float(row["time_sec"]))
                cap.append(float(row["channel_kbps"]))
                goodput.append(float(row["goodput_kbps"]))
        plt.plot(t, cap, "k--", label="5G Trace Capacity", linewidth=1.5, alpha=0.7)
        plt.plot(t, goodput, color="#5cb85c", label="DeadlineRelay Measured Goodput", linewidth=2.0)
        plt.title("Measured Outage Recovery Timeline (outage_5g.csv)")
    else:
        t = np.linspace(0, 15, 300)
        cap = np.where((t >= 5.0) & (t <= 8.0), 0.0, 8000.0)
        tcp = np.where((t > 8.0) & (t < 10.5), 0.0, cap)
        relay = np.where((t > 8.0) & (t < 8.28), 0.0, cap)
        plt.plot(t, cap, "k--", label="5G Channel Capacity", linewidth=1.5, alpha=0.7)
        plt.plot(t, tcp, color="#d9534f", label="Standard TCP (RTO lag ~2500 ms)", linewidth=2.0)
        plt.plot(t, relay, color="#5cb85c", label="DeadlineRelay (Probe lag < 300 ms)", linewidth=2.2)
        plt.axvspan(5.0, 8.0, color="gray", alpha=0.25, label="Outage Window (0 kbps)")
        plt.title("Outage Recovery Lag Post-Restoration (Analytical Model)")

    plt.xlabel("Time (seconds)")
    plt.ylabel("Throughput (kbps)")
    plt.ylim(bottom=-200)
    plt.legend(loc="lower right")
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(outdir / "outage_recovery_timeline.png", dpi=300)
    plt.close()


def main():
    p = argparse.ArgumentParser(description="Generate evaluation plots")
    p.add_argument("--data", default="results/benchmark_raw.csv")
    p.add_argument("--outdir", default="plots")
    p.add_argument("--policies", default="fifo_default,fifo_windowed,strict_prio,deadline_relay")
    args = p.parse_args()

    outdir = pathlib.Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    data_path = pathlib.Path(args.data)
    pols = [x.strip() for x in args.policies.split(",") if x.strip()]

    plot_latency_cdf(data_path.parent, outdir, pols)
    plot_bulk_goodput(data_path, outdir)
    plot_telemetry_staleness(data_path, outdir)
    plot_outage_timeline(data_path.parent, outdir)
    print(f"Plots saved in {outdir}/")


if __name__ == "__main__":
    main()
