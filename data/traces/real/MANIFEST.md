# Real 5G Trace Manifest

All traces in `data/traces/real/` are extracted from public empirical 5G measurement datasets and normalized to `time_sec,bitrate_kbps,delay_ms,loss_pct` using 95th-percentile scaling (`--scale-p95 10000`, capped at `1.5x = 15000 kbps`) to fit Mininet/tbf emulation while preserving natural rate variance, fades, real `PINGAVG`/`ping` delay, and `PINGLOSS`.

| Output Trace | Dataset Source | Source File | Window (s) | p95 Scale (kbps) | Rows | Description |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `ucc_static_5g.csv` | UCC 5Gdataset | `5G-production-dataset/Download/Static/B_2020.02.27_18.39.27.csv` | 300–420s | 10000 | 120 | Static 5G commercial trace (active download + measured PINGAVG/PINGLOSS) |
| `ucc_driving_5g.csv` | UCC 5Gdataset | `5G-production-dataset/Download/Driving/B_2019.12.16_14.23.32.csv` | 400–520s | 10000 | 120 | Driving 5G commercial trace with mobility fades & 5G/4G handovers |
| `ucc_congested_5g.csv` | UCC 5Gdataset | `5G-production-dataset/Download/Driving/B_2020.02.27_17.30.15.csv` | 120–240s | 10000 | 120 | Low-capacity congested driving cellular trace |
| `nuwins_uplink_walking.csv` | NUWiNS 5G-MeMU 2022 | `throughput/walking/5g/away.list + ping/walking/5g/away.list (Run 2)` | 0–120s | 10000 | 120 | Real 5G mmWave uplink walking trace (with handover latency spikes) |
| `nuwins_uplink_driving.csv` | NUWiNS 5G-MeMU 2022 | `throughput/driving/5g/throughput.list + ping/driving/5g/ping.list (Run 2)` | 0–120s | 10000 | 120 | Real 5G mmWave uplink driving trace (with 11s & 13s real signal blockages) |

## Citations
- **UCC 5Gdataset**: D. Raca, D. Leahy, C. J. Sreenan, J. J. Quinlan, *Beyond Throughput, The Next Generation: A 5G Dataset with Channel and Context Metrics*, ACM MMSys 2020 (`https://github.com/uccmisl/5Gdataset`). Note: `DL_bitrate` is used with p95 scaling because `UL_bitrate` in download sessions reflects TCP ACKs only.
- **NUWiNS 5G-MeMU**: M. Ghoshal et al., *An In-Depth Study of Uplink Performance of 5G mmWave Networks*, ACM SIGCOMM 5G-MeMU 2022 (`https://github.com/NUWiNS/sigcomm-5gmemu-5g-mmWave-uplink-data`). Genuine 5G mmWave uplink throughput + ping measurements.
