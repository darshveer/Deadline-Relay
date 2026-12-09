#!/usr/bin/env python3
"""Download and normalize real public 5G traces (UCC 5Gdataset + NUWiNS 5G mmWave Uplink)."""

import argparse
import io
import pathlib
import sys
import urllib.request
import zipfile

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.parse_traces import generate_synthetic_trace, parse_nuwins_list, parse_ucc_csv, write_trace

UCC_ZIP_URL = "https://raw.githubusercontent.com/uccmisl/5Gdataset/master/5G-production-dataset.zip"
NUWINS_BASE = "https://raw.githubusercontent.com/NUWiNS/sigcomm-5gmemu-5g-mmWave-uplink-data/main"


def download_file(url, dest):
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    print(f"[Fetch] Downloading {url} -> {dest}")
    urllib.request.urlretrieve(url, dest)
    return dest


def fetch_and_build(raw_dir, real_dir, synth_dir, scale_p95_kbps=10000.0):
    raw_dir = pathlib.Path(raw_dir)
    real_dir = pathlib.Path(real_dir)
    synth_dir = pathlib.Path(synth_dir)
    real_dir.mkdir(parents=True, exist_ok=True)
    synth_dir.mkdir(parents=True, exist_ok=True)

    manifest_entries = []

    # 1. Source A: UCC 5G Production Dataset (Raca et al., ACM MMSys 2020)
    ucc_zip = download_file(UCC_ZIP_URL, raw_dir / "5G-production-dataset.zip")
    ucc_specs = [
        (
            "ucc_static_5g.csv",
            "5G-production-dataset/Download/Static/B_2020.02.27_18.39.27.csv",
            300.0,
            120,
            "Static 5G commercial trace (active download + measured PINGAVG/PINGLOSS)",
        ),
        (
            "ucc_driving_5g.csv",
            "5G-production-dataset/Download/Driving/B_2019.12.16_14.23.32.csv",
            400.0,
            120,
            "Driving 5G commercial trace with mobility fades & 5G/4G handovers",
        ),
        (
            "ucc_congested_5g.csv",
            "5G-production-dataset/Download/Driving/B_2020.02.27_17.30.15.csv",
            120.0,
            120,
            "Low-capacity congested driving cellular trace",
        ),
    ]

    with zipfile.ZipFile(ucc_zip) as zf:
        for out_name, member, start_s, dur_s, desc in ucc_specs:
            txt = zf.read(member).decode("utf-8-sig", errors="replace")
            rows = parse_ucc_csv(
                io.StringIO(txt),
                direction="dl",
                start_sec=start_s,
                duration_sec=200,
                scale_p95_kbps=scale_p95_kbps,
                max_rows=dur_s,
            )
            out_path = real_dir / out_name
            write_trace(rows, out_path)
            manifest_entries.append((out_name, "UCC 5Gdataset", member, start_s, start_s + dur_s, scale_p95_kbps, len(rows), desc))
            print(f"[Real Trace] Wrote {out_path} ({len(rows)} rows)")

    # 2. Source B: NUWiNS 5G mmWave Uplink Dataset (Ghoshal et al., ACM SIGCOMM 5G-MeMU 2022)
    nuwins_specs = [
        (
            "nuwins_uplink_walking.csv",
            "throughput/walking/5g/away.list",
            "ping/walking/5g/away.list",
            1,
            0.0,
            120,
            "Real 5G mmWave uplink walking trace (with handover latency spikes)",
        ),
        (
            "nuwins_uplink_driving.csv",
            "throughput/driving/5g/throughput.list",
            "ping/driving/5g/ping.list",
            1,
            0.0,
            120,
            "Real 5G mmWave uplink driving trace (with 11s & 13s real signal blockages)",
        ),
    ]

    nuwins_raw = raw_dir / "nuwins"
    for out_name, t_rel, p_rel, run_idx, start_s, dur_s, desc in nuwins_specs:
        t_dest = download_file(f"{NUWINS_BASE}/{t_rel}", nuwins_raw / t_rel)
        p_dest = download_file(f"{NUWINS_BASE}/{p_rel}", nuwins_raw / p_rel)
        rows = parse_nuwins_list(
            t_dest,
            p_dest,
            run_index=run_idx,
            bin_sec=1.0,
            start_sec=start_s,
            duration_sec=dur_s + 20,
            scale_p95_kbps=scale_p95_kbps,
            max_rows=dur_s,
        )
        out_path = real_dir / out_name
        write_trace(rows, out_path)
        manifest_entries.append((out_name, "NUWiNS 5G-MeMU 2022", f"{t_rel} + {p_rel} (Run {run_idx + 1})", start_s, start_s + dur_s, scale_p95_kbps, len(rows), desc))
        print(f"[Real Trace] Wrote {out_path} ({len(rows)} rows)")

    # 3. Synthetic stress traces in data/traces/synthetic/
    for fname, prof in [
        ("outage_11s_synthetic.csv", "outage_11s"),
        ("car_synthetic.csv", "car"),
        ("pedestrian_synthetic.csv", "pedestrian"),
        ("stationary_synthetic.csv", "stationary"),
        ("congested_synthetic.csv", "congested"),
    ]:
        write_trace(generate_synthetic_trace(prof, duration=120, max_kbps=scale_p95_kbps), synth_dir / fname)

    # 4. Write MANIFEST.md
    manifest_lines = [
        "# Real 5G Trace Manifest",
        "",
        "All traces in `data/traces/real/` are extracted from public empirical 5G measurement datasets and normalized to `time_sec,bitrate_kbps,delay_ms,loss_pct` using 95th-percentile scaling (`--scale-p95 10000`, capped at `1.5x = 15000 kbps`) to fit Mininet/tbf emulation while preserving natural rate variance, fades, real `PINGAVG`/`ping` delay, and `PINGLOSS`.",
        "",
        "| Output Trace | Dataset Source | Source File | Window (s) | p95 Scale (kbps) | Rows | Description |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
    ]
    for out_name, src, member, s0, s1, sc, nrows, desc in manifest_entries:
        manifest_lines.append(
            f"| `{out_name}` | {src} | `{member}` | {s0:.0f}–{s1:.0f}s | {sc:.0f} | {nrows} | {desc} |"
        )
    manifest_lines.extend([
        "",
        "## Citations",
        "- **UCC 5Gdataset**: D. Raca, D. Leahy, C. J. Sreenan, J. J. Quinlan, *Beyond Throughput, The Next Generation: A 5G Dataset with Channel and Context Metrics*, ACM MMSys 2020 (`https://github.com/uccmisl/5Gdataset`). Note: `DL_bitrate` is used with p95 scaling because `UL_bitrate` in download sessions reflects TCP ACKs only.",
        "- **NUWiNS 5G-MeMU**: M. Ghoshal et al., *An In-Depth Study of Uplink Performance of 5G mmWave Networks*, ACM SIGCOMM 5G-MeMU 2022 (`https://github.com/NUWiNS/sigcomm-5gmemu-5g-mmWave-uplink-data`). Genuine 5G mmWave uplink throughput + ping measurements.",
    ])
    (real_dir / "MANIFEST.md").write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
    print(f"[Manifest] Wrote {real_dir / 'MANIFEST.md'}")


def main():
    p = argparse.ArgumentParser(description="Fetch and normalize real 5G traces")
    p.add_argument("--raw-dir", default="data/raw")
    p.add_argument("--real-dir", default="data/traces/real")
    p.add_argument("--synth-dir", default="data/traces/synthetic")
    p.add_argument("--scale-p95", type=float, default=10000.0)
    args = p.parse_args()
    fetch_and_build(args.raw_dir, args.real_dir, args.synth_dir, args.scale_p95)


if __name__ == "__main__":
    main()
