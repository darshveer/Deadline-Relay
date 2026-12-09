# DeadlineRelay: Trace-Driven Autonomous Deadline Delivery Transport System

**Course Project**: COM 508 Advanced Computer Networks  
**Target**: Autonomous Edge-to-Cloud Deadline Delivery over Fluctuating 5G Links  
**Scope**: Python 3.10+ / Linux Sockets / Mininet `tc` (`tbf` + `netem`) / Real Commercial 5G Traces

> **Architecture Note:** `DeadlineRelay System Implementation Blueprint.pdf` captures the initial project proposal; this repository and README reflect the final simplified, Mininet-verified architecture (pure-Python `AdaptiveEWMA`, 3-state FSM, relative `ttl_ms`, empirical UCC/NUWiNS 5G traces, and real-TCP outage reconnect).

---

## 1. System Overview & Problem Statement

DeadlineRelay addresses the **transport-inversion and kernel bufferbloat problem** in edge-to-cloud wireless links:
when continuous bulk transfers (e.g., sensor logs, video chunks) and 10 Hz telemetry share a fluctuating 5G uplink, deep kernel TCP send buffers (`SO_SNDBUF`) delay urgent edge alerts behind megabytes of queued bulk data, while real link blackouts trigger multi-second Linux TCP Retransmission Timeout (RTO) stalls.

DeadlineRelay decouples application-layer scheduling from kernel queueing using five clean mechanisms:

1. **Socket Buffer Clamping & BDP Credit Window (`clamp_window`)**:
   - Sets `TCP_NODELAY = 1`, clamps `SO_SNDBUF = 16384`, and sets `TCP_NOTSENT_LOWAT = 16384` (where supported by Linux) to prevent unsent kernel queueing.
   - Bounds unacknowledged in-flight bytes to a BDP-aware credit window $W_{\max}$ (floor `max(24576, 3 * frame_size)` to prevent stop-and-wait collapse, capped at `65536` bytes in `NORMAL` mode and `4096` bytes in `DEGRADED` mode).
2. **Three-Tier Priority Queue Engine (`priority_queues`)**:
   - **Q1 (Urgent Alerts)**: Earliest Deadline First (EDF) min-heap prioritizing Critical (`ttl=100 ms`), Warning (`ttl=500 ms`), and Notice (`ttl=2000 ms`) alerts.
   - **Q2 (Telemetry)**: FIFO queue with transit-aware `250 ms` staleness pruning (`deadline_relay` proactively drops frames where `queued_age_ms + RTT/2 > 250 ms` so predictably stale frames do not waste airtime).
   - **Q3 (Bulk Blobs)**: Sliced into discrete `8192`-byte chunks indexed by `chunk_offset` with persistent chunk-level ACK tracking (`acknowledged_chunk_offsets`).
3. **Propagation-Aware Alert Risk & Slack Stealing (`risk_and_triage`)**:
   - Deducts estimated one-way propagation delay ($d_{\text{prop}} \approx \text{smoothed\_rtt\_ms} / 2$) before computing serialization risk:
     $$d_{\text{tx}} = \max(\varepsilon,\; d_i - d_{\text{prop}}), \qquad \text{Risk}_i = \frac{8 \times (B_{\text{inflight}} + B_{\text{ahead}, i} + S_i)}{\hat{r} \times d_{\text{tx}}}$$
   - Admits one bulk chunk ahead of alerts only when `bulk_starvation_counter >= k_starve` (`3`) **and** all queued alerts remain within $\text{Risk}_i \le \tau$ ($\tau = 0.70$).
4. **Adaptive EWMA Link Capacity Estimator (`common/estimators.py`)**:
   - Dependency-free online throughput tracker (`AdaptiveEWMA`): $R(t) = (1 - \beta)r(t) + \beta R(t-1)$ with $\alpha = 1 - \beta = 0.25$ in steady state and fast-drop shift $\alpha = 0.70$ when instantaneous ACK drain rate drops by $> 40\%$.
5. **3-State Outage FSM & Fast TCP Reconnect (`client.py`)**:
   ```
   NORMAL <---> DEGRADED ---> OUTAGE ---> NORMAL
   ```
   - `NORMAL -> DEGRADED`: ACK silence $> \max(0.4\text{s}, 1.5 \times \text{RTT})$ or sharp $>40\%$ EWMA drop with high RTT (`>300 ms`). Prunes Q2 telemetry, clamps `w_max = 4096`, and admits only `TIER_CRITICAL` alerts.
   - `NORMAL / DEGRADED -> OUTAGE`: `in_flight` non-empty with ACK silence $\ge 2.0\text{s}$ or socket error/EOF. **Closes the stalled TCP socket** (clearing Linux kernel RTO backoff), reclaims un-ACKed Q1/Q3 frames, and probes via fresh non-blocking TCP `connect_ex()` + `MSG_TYPE_PROBE` every `250 ms`.
   - `OUTAGE -> NORMAL`: Probe ACK confirmed; Q3 resumes seamlessly without retransmitting `acknowledged_chunk_offsets`.

---

## 2. Ablation Policies (`PolicyConfig`)

All 4 evaluated policies are driven by a frozen `PolicyConfig(clamp_window, priority_queues, risk_and_triage)` dataclass:

| Policy | `clamp_window` | `priority_queues` | `risk_and_triage` | Behavior |
| :--- | :---: | :---: | :---: | :--- |
| `fifo_default` | `False` | `False` | `False` | Unbounded kernel `SO_SNDBUF` + single FIFO queue (baseline TCP bufferbloat) |
| `fifo_windowed` | `True` | `False` | `False` | Clamped socket + credit window $W_{\max}$, single FIFO queue |
| `strict_prio` | `True` | `True` | `False` | Clamped socket + Q1 EDF / Q2 stale-pruned / Q3 bulk (no slack stealing or outage triage) |
| `deadline_relay` | `True` | `True` | `True` | Full system: clamped socket + priority queues + propagation-aware risk slack stealing + 3-state outage recovery |

---

## 3. Binary Wire Framing Protocol (`common/wire_format.py`)

All frames share a **28-byte big-endian header** (`>HBBIQIII`), storing a 64-bit monotonic send timestamp (`timestamp_ms`) and a **relative 32-bit `ttl_ms`** budget (`100`, `500`, `2000`, or `0` for non-deadline traffic) to eliminate 32-bit uptime overflow after 49.7 days (`2^32 ms`).

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       magic_bytes (0xD058)    |   msg_type    | severity_tier |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          msg_id / seq                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                     timestamp_ms (uint64)                     +
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        ttl_ms (uint32)                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      chunk_offset (uint32)                    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      payload_len (uint32)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        variable payload                       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Immediate **16-byte binary ACK** (`>HBBIQ`): `magic_bytes (2B) | msg_type (1B) | traffic_class (1B) | ack_seq (4B) | recv_timestamp_ms (8B)`.

---

## 4. Codebase Organization

```
Project/
├── common/
│   ├── wire_format.py          # 28B frame header (relative ttl_ms), 16B ACK, StreamParser
│   └── estimators.py           # Dependency-free AdaptiveEWMA throughput estimator
├── client.py                   # PolicyConfig, Q1/Q2/Q3 queues, propagation-aware Risk, 3-state FSM
├── server.py                   # Non-blocking receiver, cached bulk handles, ttl_ms evaluator, ACKs
├── topo.py                     # Mininet5GTopo (tc tbf+netem with 100% loss blackouts) + UserSpaceLinkProxy
├── bench.py                    # Multi-run benchmark orchestrator (median, IQR, p95, p99 aggregation)
├── scripts/
│   ├── fetch_real_traces.py    # Automated downloader & normalizer for UCC & NUWiNS 5G datasets
│   ├── parse_traces.py         # Parsers for UCC, NUWiNS, Berlin V2X, and NS-3 CSV traces
│   ├── plot_results.py         # Matplotlib figures with IQR error bars & trace provenance titles
│   └── run_mininet_suite.sh    # One-click Ubuntu Mininet + tc ground-truth benchmark suite
├── data/traces/
│   └── real/                   # Normalized public 5G traces + MANIFEST.md
├── plots/                      # Generated evaluation figures
├── results/                    # Benchmark CSVs & aggregated summary_metrics.json
└── tests/                      # Unit, Mininet tc, regression, and end-to-end tests
```

---

## 5. Real 5G Trace Provenance & Reproduction

Evaluation uses empirical commercial 5G traces in `data/traces/real/` (documented in [MANIFEST.md](data/traces/real/MANIFEST.md)):

- **UCC 5G Production Dataset** (Raca et al., ACM MMSys 2020 — `https://github.com/uccmisl/5Gdataset`):
  - `ucc_static_5g.csv`, `ucc_driving_5g.csv`, `ucc_congested_5g.csv`
  - Parses `YYYY.MM.DD_HH.MM.SS` timestamps, preserves real `PINGAVG` (ms) and `PINGLOSS` (`[0.0, 1.0]`), and scales throughput via **95th-percentile normalization** (`--scale-p95 10000`, capped at `1.5x`) so single spikes do not crush the trace.
- **NUWiNS 5G mmWave Uplink Dataset** (Ghoshal et al., ACM SIGCOMM 5G-MeMU 2022 — `https://github.com/NUWiNS/sigcomm-5gmemu-5g-mmWave-uplink-data`):
  - `nuwins_uplink_walking.csv`: real 5G mmWave uplink walking throughput + ping (including 104–314 ms handover RTT spikes).
  - `nuwins_uplink_driving.csv`: real 5G mmWave uplink driving throughput + ping (including genuine 11s & 13s 0 kbps signal blockages).
- **Additional Importers (`scripts/parse_traces.py`)**: `--format berlin_v2x` (Berlin V2X Parquet/CSV) and `--format ns3` (NS-3 / 5G-LENA FlowMonitor 1 Hz CSV).

### Why Mininet + `tc` Instead of NS-3?
DeadlineRelay evaluates real Python sockets and Linux kernel TCP bufferbloat (`SO_SNDBUF`, `TCP_NOTSENT_LOWAT`, and kernel RTO backoff), which requires real-kernel emulation (`Mininet` + Linux `tc tbf/netem`) rather than a C++ discrete-event simulator (`NS-3`). We still retain `scripts/parse_traces.py --format ns3` so 1 Hz traces exported from `NS-3 5G-LENA` can be replayed inside Mininet.

### Reproduction Commands

```bash
# 1. Run full unit & regression test suite
python3 -m unittest discover -s tests -v

# 2. (Optional) Re-fetch & normalize real 5G traces
python3 scripts/fetch_real_traces.py

# 3. Dev/CI user-space fallback (no root required; does NOT emulate partial IP loss or kernel RTO)
python3 bench.py --trace data/traces/real/nuwins_uplink_walking.csv --duration 15 --runs 5 \
  --policies fifo_default,fifo_windowed,strict_prio,deadline_relay --mode user

# 4. Ground-truth Linux kernel TCP + Mininet tc evaluation (Ubuntu VM with root + Mininet)
sudo ./scripts/run_mininet_suite.sh

# 5. Generate plots with IQR error bars and trace provenance titles
python3 scripts/plot_results.py --data results/benchmark_raw.csv --outdir plots
```

---

## 6. Empirical Evaluation Results (`--mode mininet`, Real 5G Traces + Linux `tc`)

Executed on Ubuntu Linux (`Mininet 2.3.0` + `OVSSwitch` standalone + `tc tbf` + `netem`, `26s × 3 runs` per policy):

### 6.1 NUWiNS Real 5G mmWave Uplink Walking (`nuwins_uplink_walking.csv`, Median [IQR])
*(Empirical trace begins with 104–314 ms handover RTT spikes in t=0–3s, causing ~13–15% baseline Tier-1 misses even with zero queueing.)*

| Policy | Tier-1 Miss Rate (Med [IQR]) | Median Crit. Latency | p99 Crit. Latency | Bulk Goodput (Ratio) | Stale Telem. Pruned / Deliv. | Slack Steals |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `fifo_default` | `100.0% [0.0%]` | `2671.0 ms` | `5041.9 ms` | `8234.9 kbps (94.6%)` | `0` / `221` | `0` |
| `fifo_windowed` | `93.1% [0.6%]` | `809.0 ms` | `8843.7 ms` | `6452.8 kbps (74.1%)` | `0` / `216` | `0` |
| `strict_prio` | `14.7% [1.1%]` | `56.0 ms` | `427.3 ms` | `6563.7 kbps (75.4%)` | `1` / `17` | `0` |
| `deadline_relay` | `13.7% [0.3%]` | `56.0 ms` | `504.8 ms` | `6578.8 kbps (75.6%)` | `14` / `7` | `21` |

### 6.2 NUWiNS Real 5G mmWave Uplink Driving Outage (`nuwins_uplink_driving.csv`, real 11s 0-kbps blockage at t=9–19s, Median [IQR])

| Policy | Tier-1 Miss Rate | Median Crit. Latency | Bulk Goodput (Ratio) | Outage Recovery Lag | Stale Telem. Pruned / Deliv. | Reconnects |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `fifo_default` | `100.0%` | `5167.0 ms` | `1935.8 kbps (50.6%)` | `5641.3 ms` (kernel RTO) | `0` / `87` | `0` |
| `strict_prio` | `63.6%` | `3142.5 ms` | `1603.1 kbps (41.9%)` | `4558.8 ms` (kernel RTO) | `158` / `3` | `0` |
| `deadline_relay` | `47.1%` | `73.0 ms` | `2503.0 kbps (65.4%)` | **`6.4 ms`** (fast probe) | `114` / `1` | `1` |

### 6.3 UCC Commercial 5G Driving & Congested (`ucc_driving_5g.csv` & `ucc_congested_5g.csv`, Median)
*(Note: UCC empirical traces carry 74–82 ms `PINGAVG` propagation + serialization ~110–168 ms RTT, exceeding the 100 ms Tier-1 budget for all policies while still showing 100× lower median latency and lower stale telemetry under `deadline_relay`.)*

| Trace | Policy | Tier-1 Miss Rate | Median Crit. Latency | p99 Crit. Latency | Bulk Goodput (Ratio) | Stale Telem. Pruned / Deliv. |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| `ucc_driving_5g` | `fifo_default` | `100.0%` | `26000.0 ms` | `26000.0 ms` | `1010.8 kbps (111.7%)` | `0` / `0` (all bulk-stalled) |
| `ucc_driving_5g` | `strict_prio` | `80.7%` | `164.0 ms` | `2523.6 ms` | `625.1 kbps (69.1%)` | `48` / `21` |
| `ucc_driving_5g` | `deadline_relay` | `81.5%` | `168.5 ms` | `2732.2 ms` | `625.1 kbps (69.1%)` | `57` / `13` |
| `ucc_congested_5g` | `fifo_default` | `100.0%` | `11204.0 ms` | `18094.2 ms` | `1973.6 kbps (88.5%)` | `0` / `157` |
| `ucc_congested_5g` | `strict_prio` | `83.3%` | `110.0 ms` | `1220.7 ms` | `957.8 kbps (43.0%)` | `10` / `37` |
| `ucc_congested_5g` | `deadline_relay` | `83.1%` | `110.0 ms` | `827.6 ms` | `978.0 kbps (43.9%)` | `29` / `22` |

---

## 7. COM 508 Course Slide-to-Code Mapping

| COM 508 Lecture | Course Concept | Implementation Location |
| :--- | :--- | :--- |
| **Lect-2** (*Packet Switching*) | Store-and-forward $L/R$ transmission delay, propagation delay, finite buffer drops | `topo.py` (`UserSpaceLinkProxy` & `Mininet5GTopo`), `client.py` (`one_way_prop_sec` in Risk) |
| **Lect-13** (*Wireless MAC Scheduling*) | Priority queues, QoS delay targets, EWMA throughput tracking $R(t)=(1-\beta)r(t)+\beta R(t-1)$ | `client.py` (Q1/Q2/Q3) & `common/estimators.py` (`AdaptiveEWMA`) |
| **Lect-14 & 15** (*Performance Measurement*) | `tc qdisc ... tbf` + `netem delay ... loss 100%`, BDP socket buffer sizing | `topo.py` (`Mininet5GTopo`), `client.py` (`SO_SNDBUF`, `TCP_NODELAY`, `TCP_NOTSENT_LOWAT`) |
| **Lect-16** (*Web/HTTP & HOL Blocking*) | Framing objects to mitigate application-level HOL blocking | `common/wire_format.py` (28-byte binary frames & 8 KB bulk chunks) |
| **Lect-17** (*Multimedia / Real-Time*) | Timestamps + relative TTLs in headers, sender-side stale dropping | `server.py` (`latency_ms > ttl_ms`) & `client.py` (250 ms telemetry drop) |
| **Lect-19** (*Control Loops in 5G*) | Closed-loop **Monitor -> Estimate -> Decide -> Act** rate & outage FSM | `client.py` (ACK feedback -> `AdaptiveEWMA` -> Risk/FSM -> `w_max`/reconnect) |
| **Lect-21** (*Network Simulation*) | Reproducible trace -> traffic -> measure -> statistical aggregation (median/IQR) | `bench.py` & `scripts/` |

---

## 8. Known Caveats & Engineering Trade-offs

1. **Single-TCP Loss-Induced HOL Blocking**: DeadlineRelay multiplexes Q1/Q2/Q3 over a single TCP socket to avoid connection-management complexity. While application-layer scheduling prevents *sender-side* HOL blocking and bufferbloat, real packet loss on a single TCP stream still stalls all classes behind TCP's byte-stream retransmission. Moving Tier-1 alerts to a separate UDP/DTLS channel or QUIC multi-streaming is the natural next architectural step.
2. **1 Hz Trace Granularity vs. Sub-Millisecond 5G NR Slots**: Public UCC and NUWiNS datasets are logged at 1 Hz (or 10 Hz binned to 1 Hz), which captures macro mobility, handovers, and blockages but smooths sub-millisecond 5G NR MAC scheduling jitter.
3. **Single-Flow Isolation**: Current benchmarks evaluate one edge-to-cloud flow in isolation without competing TCP Cubic/BBR cross-traffic sharing the bottleneck `tc` queue.
4. **Same-Host Monotonic Clock Assumption**: `server.py` computes one-way latency via `recv_ts_ms - hdr.timestamp_ms` using `CLOCK_MONOTONIC`, which is exact for localhost and single-host Mininet namespaces. For multi-host physical deployments, `client.py` also records cross-host-safe `rtt_samples_ms` (`median_ack_rtt_ms` in `summary_metrics.json`).

---

## 9. Scope for Future Work

- **QUIC / HTTP/3 Multi-Streaming**: Move Q1/Q2/Q3 onto independent QUIC streams (or UDP/DTLS for Tier-1 alerts) to eliminate single-TCP loss-induced HOL blocking under packet drops.
- **Loss-Aware BBR / Window Tuning**: Incorporate packet-loss signals into $W_{\max}$ and pacing for high-loss congested links (such as `ucc_congested_5g.csv` with up to 40% loss).
- **Sub-Second 5G NR / Mahimahi Traces**: Replay millisecond-granularity 5G NR / Mahimahi packet-delivery traces to stress sub-frame scheduling and micro-fades.
- **Multi-Flow Fairness Testing**: Evaluate DeadlineRelay alongside competing TCP Cubic/BBR background flows sharing the bottleneck `tc` queue.
