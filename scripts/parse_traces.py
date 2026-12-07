#!/usr/bin/env python3
"""5G trace parser and synthetic 5G profile generator (car, pedestrian, stationary, outage)."""

import argparse
import csv
import math
import pathlib
import random


def parse_rate_kbps(s):
    s = s.strip().lower()
    for suffix, mult in [("gbit", 1e6), ("gbps", 1e6), ("mbit", 1e3), ("mbps", 1e3), ("kbit", 1.0), ("kbps", 1.0)]:
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * mult
    return float(s) / 1000.0


def generate_trace(profile, duration=120, max_kbps=10000.0, seed=42):
    random.seed(seed)
    rows = []
    for t in range(duration):
        delay, loss = 12.0, 0.0
        if profile == "stationary":
            pct = max(0.6, min(1.0, 0.85 + 0.08 * math.sin(2 * math.pi * t / 30) + random.gauss(0, 0.03)))
            delay += random.uniform(0, 4)
        elif profile == "pedestrian":
            pct = max(0.25, min(0.95, 0.65 + 0.20 * math.sin(2 * math.pi * t / 20) + random.gauss(0, 0.08)))
            delay += 3.0 + random.uniform(0, 8)
            loss = 0.01 if random.random() < 0.05 else 0.0
        elif profile in ("car", "vehicular"):
            if 45 <= t <= 49:
                pct, delay, loss = 0.0, 300.0, 1.0
            elif 50 <= t <= 53:
                pct, delay, loss = 0.30 * (t - 49), 30.0, 0.05
            else:
                fade = 0.25 * math.sin(2 * math.pi * t / 40) + 0.15 * math.cos(2 * math.pi * t / 6)
                pct = max(0.10, min(1.0, 0.60 + fade + random.gauss(0, 0.06)))
                delay += 5.0 + random.uniform(0, 12)
                loss = 0.02 if random.random() < 0.08 else 0.0
        elif profile == "outage":
            pct, delay, loss = (0.0, 500.0, 1.0) if 15 <= t <= 25 else (0.80, 15.0, 0.0)
        elif profile == "congested":
            # Heavy congestion: 15-35% capacity with high jitter and periodic micro-fades
            pct = max(0.10, min(0.40, 0.25 + 0.10 * math.sin(2 * math.pi * t / 12) + random.gauss(0, 0.05)))
            delay += 10.0 + random.uniform(0, 15)
            loss = 0.03 if random.random() < 0.15 else 0.0
        else:
            pct = 0.70

        rows.append({
            "time_sec": t,
            "bitrate_kbps": round(max(0.0, pct * max_kbps), 1),
            "delay_ms": round(delay, 1),
            "loss_pct": round(loss, 3),
        })
    return rows


def parse_csv_trace(path, max_kbps):
    with open(path, "r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        hdrs = [h.strip() for h in (reader.fieldnames or [])]
        rate_col = next((h for k in ["dl_bitrate", "bitrate", "throughput", "rate", "ul_bitrate", "bytes"] for h in hdrs if k in h.lower()), None)
        time_col = next((h for k in ["time_sec", "timestamp", "time", "sec"] for h in hdrs if k in h.lower()), None)
        raw = [(float(r[time_col]) if time_col else i, float(r[rate_col]) if rate_col else 1000.0) for i, r in enumerate(reader)]

    if not raw:
        raise ValueError(f"Empty trace file: {path}")
    scale = max_kbps / (max(v for _, v in raw) or 1.0)
    return [{"time_sec": int(t), "bitrate_kbps": round(v * scale, 1), "delay_ms": 25.0, "loss_pct": 0.0} for t, v in raw]


def write_trace(rows, out_path):
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["time_sec", "bitrate_kbps", "delay_ms", "loss_pct"])
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser(description="5G Trace Parser & Generator")
    p.add_argument("--input")
    p.add_argument("--scale-max", default="10mbit")
    p.add_argument("--out", default="trace.csv")
    p.add_argument("--generate-all", action="store_true")
    p.add_argument("--outdir", default="data/traces")
    p.add_argument("--duration", type=int, default=120)
    args = p.parse_args()

    max_kbps = parse_rate_kbps(args.scale_max)
    if args.generate_all:
        for prof in ["car", "pedestrian", "stationary", "outage", "congested"]:
            target = pathlib.Path(args.outdir) / f"{prof}_5g.csv"
            write_trace(generate_trace(prof, args.duration, max_kbps), target)
            print(f"Generated {target}")
        return

    rows = parse_csv_trace(args.input, max_kbps) if args.input and pathlib.Path(args.input).exists() else generate_trace("car", args.duration, max_kbps)
    write_trace(rows, pathlib.Path(args.out))
    print(f"Saved {len(rows)} rows to {args.out}")


if __name__ == "__main__":
    main()
