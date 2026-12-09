#!/usr/bin/env python3
"""5G trace parser & normalizer for real public datasets (UCC, NUWiNS, Berlin V2X, NS-3) + synthetic profiles."""

import argparse
import csv
import io
import math
import pathlib
import random
import statistics
from datetime import datetime


def parse_rate_kbps(s):
    s = str(s).strip().lower()
    for suffix, mult in [("gbit", 1e6), ("gbps", 1e6), ("mbit", 1e3), ("mbps", 1e3), ("kbit", 1.0), ("kbps", 1.0)]:
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * mult
    return float(s)


def parse_timestamp_sec(val):
    """Parse numeric seconds, UCC 'YYYY.MM.DD_HH.MM.SS', or ISO-8601 into float seconds."""
    s = str(val).strip()
    try:
        return float(s)
    except ValueError:
        pass
    for fmt in ("%Y.%m.%d_%H.%M.%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s, fmt).timestamp()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except ValueError as exc:
        raise ValueError(f"Unrecognized timestamp format: {val!r}") from exc


def percentile(values, q):
    """Compute q-th percentile (0..100) using linear interpolation without NumPy."""
    if not values:
        return 0.0
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    pos = (q / 100.0) * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = min(len(s) - 1, lo + 1)
    frac = pos - lo
    return float(s[lo] * (1.0 - frac) + s[hi] * frac)


def normalize_p95(rows, scale_p95_kbps=10000.0, no_scale=False):
    """Scale trace bitrates by 95th percentile (capped at 1.5x) so outliers don't squash baseline."""
    if no_scale or not rows or scale_p95_kbps <= 0:
        return rows
    positives = [r["bitrate_kbps"] for r in rows if r["bitrate_kbps"] > 0]
    p95 = percentile(positives if positives else [r["bitrate_kbps"] for r in rows], 95.0)
    if p95 <= 0:
        return rows
    scale = scale_p95_kbps / p95
    cap = 1.5 * scale_p95_kbps
    out = []
    for r in rows:
        scaled = min(cap, max(0.0, r["bitrate_kbps"] * scale))
        out.append({
            "time_sec": r["time_sec"],
            "bitrate_kbps": round(scaled, 1),
            "delay_ms": round(r["delay_ms"], 1),
            "loss_pct": round(min(1.0, max(0.0, r["loss_pct"])), 4),
        })
    return out


def _slice_window(rows, start_sec=0.0, duration_sec=None, max_rows=None):
    if not rows:
        return []
    sliced = [r for r in rows if r["time_sec"] >= start_sec and (duration_sec is None or r["time_sec"] < start_sec + duration_sec)]
    if max_rows is not None:
        sliced = sliced[:max_rows]
    if not sliced:
        return []
    t0 = sliced[0]["time_sec"]
    for r in sliced:
        r["time_sec"] = round(r["time_sec"] - t0, 3)
    return sliced


def _to_float_or_none(val):
    if val is None:
        return None
    s = str(val).strip()
    if s in ("", "-", "NA", "nan", "NaN", "None"):
        return None
    try:
        v = float(s)
        return None if math.isnan(v) else v
    except ValueError:
        return None


def _read_text_or_handle(source):
    if isinstance(source, (str, pathlib.Path)):
        return pathlib.Path(source).read_text(encoding="utf-8-sig", errors="replace")
    return source.read()


def parse_ucc_csv(source, direction="dl", start_sec=0.0, duration_sec=None, scale_p95_kbps=10000.0, no_scale=False, max_rows=None):
    """Parse UCC 5G Production Dataset CSV (Timestamp, DL_bitrate, UL_bitrate, PINGAVG, PINGLOSS)."""
    txt = _read_text_or_handle(source)
    reader = csv.DictReader(io.StringIO(txt))
    raw_rows = list(reader)
    if not raw_rows:
        raise ValueError("Empty UCC trace")

    valid_pings = [v for r in raw_rows if (v := _to_float_or_none(r.get("PINGAVG"))) is not None and v > 0]
    fallback_ping = statistics.median(valid_pings) if valid_pings else 20.0

    # Aggregate rows sharing the same timestamp second so time_sec is strictly monotonic
    buckets = {}
    t_origin = None
    last_ping = fallback_ping
    for idx, r in enumerate(raw_rows):
        ts_raw = r.get("Timestamp")
        t_val = parse_timestamp_sec(ts_raw) if ts_raw else float(idx)
        if t_origin is None:
            t_origin = t_val
        t_rel = round(max(0.0, t_val - t_origin), 3)

        dl = _to_float_or_none(r.get("DL_bitrate"))
        ul = _to_float_or_none(r.get("UL_bitrate"))
        if direction == "ul":
            rate = ul if (ul is not None and ul > 0) else (dl if dl is not None else 0.0)
        else:
            rate = dl if dl is not None else (ul if ul is not None else 0.0)

        ping = _to_float_or_none(r.get("PINGAVG"))
        if ping is not None and ping > 0:
            last_ping = ping
        delay_ms = last_ping

        loss_raw = _to_float_or_none(r.get("PINGLOSS"))
        loss_pct = min(1.0, max(0.0, loss_raw / 100.0)) if loss_raw is not None else 0.0

        b = buckets.setdefault(t_rel, {"rates": [], "delays": [], "losses": []})
        b["rates"].append(max(0.0, rate))
        b["delays"].append(delay_ms)
        b["losses"].append(loss_pct)

    rows = []
    for t_rel in sorted(buckets.keys()):
        b = buckets[t_rel]
        rows.append({
            "time_sec": t_rel,
            "bitrate_kbps": round(sum(b["rates"]) / len(b["rates"]), 1),
            "delay_ms": round(sum(b["delays"]) / len(b["delays"]), 1),
            "loss_pct": round(max(b["losses"]), 4),
        })

    rows = _slice_window(rows, start_sec=start_sec, duration_sec=duration_sec, max_rows=max_rows)
    return normalize_p95(rows, scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)


def _parse_nuwins_blocks(txt):
    """Parse NUWiNS .list format into list of runs, each a list of float arrays."""
    runs = []
    current = []
    for line in txt.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            if current:
                runs.append(current)
                current = []
            continue
        if s.lower().startswith("run "):
            if current:
                runs.append(current)
                current = []
            continue
        vals = [float(x) for x in s.split(",") if x.strip()]
        if vals:
            current.append(vals)
    if current:
        runs.append(current)
    return runs


def _is_monotonic_time_series(vals):
    if len(vals) < 10:
        return False
    diffs = [vals[i + 1] - vals[i] for i in range(min(50, len(vals) - 1))]
    return all(d >= 0.0 for d in diffs) and any(0.01 <= d <= 2.0 for d in diffs)


def parse_nuwins_list(
    tput_source,
    ping_source=None,
    run_index=0,
    bin_sec=1.0,
    start_sec=0.0,
    duration_sec=None,
    scale_p95_kbps=10000.0,
    no_scale=False,
    max_rows=None,
):
    """Parse NUWiNS ACM SIGCOMM 5G-MeMU uplink throughput & ping .list files."""
    tput_runs = _parse_nuwins_blocks(_read_text_or_handle(tput_source))
    if not tput_runs:
        raise ValueError("Empty NUWiNS throughput file")
    run_lines = tput_runs[min(run_index, len(tput_runs) - 1)]

    if len(run_lines) >= 2 and _is_monotonic_time_series(run_lines[0]):
        raw_t = run_lines[0]
        raw_mbps = run_lines[1]
        n = min(len(raw_t), len(raw_mbps))
        t0 = raw_t[0]
        samples = [(raw_t[i] - t0, max(0.0, raw_mbps[i]) * 1000.0) for i in range(n)]
    else:
        raw_mbps = run_lines[0]
        samples = [(float(i), max(0.0, v) * 1000.0) for i, v in enumerate(raw_mbps)]

    pings = []
    if ping_source is not None:
        ping_runs = _parse_nuwins_blocks(_read_text_or_handle(ping_source))
        if ping_runs:
            p_block = ping_runs[min(run_index, len(ping_runs) - 1)]
            pings = p_block[0] if p_block else []
    fallback_ping = statistics.median(pings) if pings else 20.0

    # Aggregate into clean bin_sec buckets (default 1.0s)
    buckets = {}
    for t_s, kbps in samples:
        b_idx = int(t_s // bin_sec)
        buckets.setdefault(b_idx, []).append(kbps)

    rows = []
    for b_idx in sorted(buckets.keys()):
        vals = buckets[b_idx]
        p_val = pings[b_idx % len(pings)] if pings else fallback_ping
        rows.append({
            "time_sec": round(b_idx * bin_sec, 3),
            "bitrate_kbps": round(sum(vals) / len(vals), 1),
            "delay_ms": round(float(p_val), 1),
            "loss_pct": 0.0,
        })

    rows = _slice_window(rows, start_sec=start_sec, duration_sec=duration_sec, max_rows=max_rows)
    return normalize_p95(rows, scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)


def parse_berlin_v2x(path, start_sec=0.0, duration_sec=None, scale_p95_kbps=10000.0, no_scale=False):
    """Parse Berlin V2X cellular_dataframe.parquet (or CSV) into DeadlineRelay trace format."""
    p = pathlib.Path(path)
    if p.suffix.lower() == ".parquet":
        try:
            import pandas as pd
        except ImportError as exc:
            raise ImportError("pandas + pyarrow are required to read Berlin V2X .parquet files") from exc
        df = pd.read_parquet(p)
        records = df.to_dict(orient="records")
    else:
        with open(p, "r", encoding="utf-8-sig") as f:
            records = list(csv.DictReader(f))

    if not records:
        raise ValueError(f"Empty Berlin V2X file: {path}")

    cols = list(records[0].keys())
    rate_col = next((c for k in ["datarate", "throughput", "ul_bitrate", "dl_bitrate", "bitrate"] for c in cols if k in c.lower()), None)
    delay_col = next((c for k in ["ping_ms", "ping", "delay_ms", "rtt"] for c in cols if k in c.lower()), None)
    loss_col = next((c for k in ["loss", "per", "error_rate"] for c in cols if k in c.lower()), None)
    time_col = next((c for k in ["time_sec", "timestamp", "time"] for c in cols if k in c.lower()), None)

    rows = []
    t0 = None
    for i, r in enumerate(records):
        t_val = parse_timestamp_sec(r[time_col]) if (time_col and _to_float_or_none(r[time_col]) is not None or (time_col and isinstance(r[time_col], str))) else float(i)
        if t0 is None:
            t0 = t_val
        rate = _to_float_or_none(r.get(rate_col)) if rate_col else 5000.0
        if rate is not None and rate > 1e6:
            rate = rate / 1000.0  # Convert bps -> kbps if raw bits/sec
        delay = _to_float_or_none(r.get(delay_col)) if delay_col else 20.0
        loss = _to_float_or_none(r.get(loss_col)) if loss_col else 0.0
        if loss is not None and loss > 1.0:
            loss = loss / 100.0
        rows.append({
            "time_sec": round(max(0.0, t_val - t0), 3),
            "bitrate_kbps": round(max(0.0, rate or 0.0), 1),
            "delay_ms": round(max(1.0, delay or 20.0), 1),
            "loss_pct": round(min(1.0, max(0.0, loss or 0.0)), 4),
        })

    rows = _slice_window(rows, start_sec=start_sec, duration_sec=duration_sec)
    return normalize_p95(rows, scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)


def parse_ns3_csv(path, scale_p95_kbps=10000.0, no_scale=False):
    """Convert 1 Hz NS-3 / 5G-LENA FlowMonitor CSV logs into DeadlineRelay trace format."""
    return parse_generic_csv(path, scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)


def parse_generic_csv(path, scale_p95_kbps=10000.0, no_scale=False):
    """Parse generic CSV preserving real time_sec, bitrate_kbps, delay_ms, and loss_pct."""
    txt = _read_text_or_handle(path)
    reader = csv.DictReader(io.StringIO(txt))
    hdrs = [h.strip() for h in (reader.fieldnames or [])]
    if "Timestamp" in hdrs and ("DL_bitrate" in hdrs or "UL_bitrate" in hdrs):
        return parse_ucc_csv(io.StringIO(txt), scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)

    rate_col = next((h for k in ["bitrate_kbps", "throughput_kbps", "rx_bitrate_kbps", "dl_bitrate", "ul_bitrate", "bitrate", "throughput", "rate"] for h in hdrs if k in h.lower()), None)
    time_col = next((h for k in ["time_sec", "timestamp", "time", "sec"] for h in hdrs if k in h.lower()), None)
    delay_col = next((h for k in ["delay_ms", "mean_delay_ms", "pingavg", "rtt_ms", "delay", "rtt"] for h in hdrs if k in h.lower()), None)
    loss_col = next((h for k in ["loss_pct", "packet_loss_ratio", "pingloss", "loss"] for h in hdrs if k in h.lower()), None)

    raw_rows = list(reader)
    if not raw_rows:
        raise ValueError(f"Empty trace file: {path}")

    t0 = None
    rows = []
    for i, r in enumerate(raw_rows):
        t_val = parse_timestamp_sec(r[time_col]) if (time_col and r.get(time_col)) else float(i)
        if t0 is None:
            t0 = t_val
        rate = _to_float_or_none(r.get(rate_col)) if rate_col else 1000.0
        delay = _to_float_or_none(r.get(delay_col)) if delay_col else 20.0
        loss = _to_float_or_none(r.get(loss_col)) if loss_col else 0.0
        if loss is not None and loss > 1.0:
            loss = loss / 100.0
        rows.append({
            "time_sec": round(max(0.0, t_val - t0), 3),
            "bitrate_kbps": round(max(0.0, rate if rate is not None else 0.0), 1),
            "delay_ms": round(max(0.0, delay if delay is not None else 20.0), 1),
            "loss_pct": round(min(1.0, max(0.0, loss if loss is not None else 0.0)), 4),
        })
    return normalize_p95(rows, scale_p95_kbps=scale_p95_kbps, no_scale=no_scale)


def generate_synthetic_trace(profile, duration=120, max_kbps=10000.0, seed=42):
    """Deterministic synthetic stress profiles (labeled clearly as synthetic)."""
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
        elif profile in ("outage", "outage_11s"):
            pct, delay, loss = (0.0, 500.0, 1.0) if 15 <= t <= 25 else (0.80, 15.0, 0.0)
        elif profile == "congested":
            pct = max(0.10, min(0.40, 0.25 + 0.10 * math.sin(2 * math.pi * t / 12) + random.gauss(0, 0.05)))
            delay += 10.0 + random.uniform(0, 15)
            loss = 0.03 if random.random() < 0.15 else 0.0
        else:
            pct = 0.70

        rows.append({
            "time_sec": t,
            "bitrate_kbps": round(max(0.0, pct * max_kbps), 1),
            "delay_ms": round(delay, 1),
            "loss_pct": round(loss, 4),
        })
    return rows


def write_trace(rows, out_path):
    out_path = pathlib.Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["time_sec", "bitrate_kbps", "delay_ms", "loss_pct"])
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser(description="5G Trace Parser & Normalizer")
    p.add_argument("--input", help="Input raw trace file")
    p.add_argument("--ping-file", help="Optional NUWiNS ping .list file")
    p.add_argument("--format", default="auto", choices=["auto", "ucc", "nuwins", "berlin_v2x", "ns3", "generic"])
    p.add_argument("--direction", default="dl", choices=["dl", "ul"], help="UCC bitrate column preference")
    p.add_argument("--scale-p95", default="10000", help="Target 95th-percentile bitrate (kbps or e.g. '10mbit')")
    p.add_argument("--no-scale", action="store_true", help="Disable p95 bitrate scaling")
    p.add_argument("--start-sec", type=float, default=0.0)
    p.add_argument("--duration", type=int, default=120)
    p.add_argument("--run-index", type=int, default=0)
    p.add_argument("--out", default="trace.csv")
    p.add_argument("--generate-synthetic", action="store_true", help="Write synthetic stress profiles to --outdir")
    p.add_argument("--outdir", default="data/traces/synthetic")
    args = p.parse_args()

    scale_kbps = parse_rate_kbps(args.scale_p95)
    if args.generate_synthetic:
        profiles = {
            "outage_11s_synthetic.csv": "outage_11s",
            "car_synthetic.csv": "car",
            "pedestrian_synthetic.csv": "pedestrian",
            "stationary_synthetic.csv": "stationary",
            "congested_synthetic.csv": "congested",
        }
        for fname, prof in profiles.items():
            target = pathlib.Path(args.outdir) / fname
            write_trace(generate_synthetic_trace(prof, args.duration, scale_kbps), target)
            print(f"Generated synthetic trace: {target}")
        return

    if not args.input or not pathlib.Path(args.input).exists():
        p.error("--input must point to an existing trace file (or pass --generate-synthetic)")

    fmt = args.format
    if fmt == "auto":
        suf = pathlib.Path(args.input).suffix.lower()
        if suf == ".list":
            fmt = "nuwins"
        elif suf == ".parquet":
            fmt = "berlin_v2x"
        else:
            fmt = "generic"

    if fmt == "ucc":
        rows = parse_ucc_csv(args.input, args.direction, args.start_sec, args.duration, scale_kbps, args.no_scale)
    elif fmt == "nuwins":
        rows = parse_nuwins_list(args.input, args.ping_file, args.run_index, 1.0, args.start_sec, args.duration, scale_kbps, args.no_scale)
    elif fmt == "berlin_v2x":
        rows = parse_berlin_v2x(args.input, args.start_sec, args.duration, scale_kbps, args.no_scale)
    elif fmt == "ns3":
        rows = parse_ns3_csv(args.input, scale_kbps, args.no_scale)
    else:
        rows = parse_generic_csv(args.input, scale_kbps, args.no_scale)

    write_trace(rows, pathlib.Path(args.out))
    print(f"Saved {len(rows)} rows to {args.out}")


if __name__ == "__main__":
    main()
