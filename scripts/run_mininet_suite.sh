#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

DURATION="${DURATION:-60}"
OUTAGE_DURATION="${OUTAGE_DURATION:-${DURATION}}"
RUNS="${RUNS:-5}"
PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python3}"

if [ ! -x "${PYTHON_BIN}" ]; then
    PYTHON_BIN="$(command -v python3)"
fi

if [ -d "/usr/lib/python3/dist-packages" ]; then
    export PYTHONPATH="/usr/lib/python3/dist-packages${PYTHONPATH:+:${PYTHONPATH}}"
fi

echo "=== DeadlineRelay Mininet + tc Ground-Truth Evaluation Suite ==="

# 1. Pre-flight checks
if [ "$(id -u)" -ne 0 ]; then
    echo "[ERROR] Must run as root (e.g., sudo ./scripts/run_mininet_suite.sh)" >&2
    exit 1
fi

for cmd in mn tc ovs-vsctl; do
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        echo "[ERROR] Required command '${cmd}' not found in PATH." >&2
        exit 1
    fi
done

if ! ovs-vsctl show >/dev/null 2>&1; then
    echo "[Pre-flight] Starting openvswitch-switch..."
    service openvswitch-switch start
fi

if ! "${PYTHON_BIN}" -c "import mininet" >/dev/null 2>&1; then
    echo "[ERROR] '${PYTHON_BIN}' cannot import mininet." >&2
    exit 1
fi

echo "[Pre-flight] mn: $(mn --version 2>&1 | head -n 1)"
echo "[Pre-flight] tc: $(tc -V 2>&1 | head -n 1)"
echo "[Pre-flight] python: ${PYTHON_BIN} ($("${PYTHON_BIN}" --version 2>&1))"
echo "[Pre-flight] Config: DURATION=${DURATION}s OUTAGE_DURATION=${OUTAGE_DURATION}s RUNS=${RUNS}"

echo "[Pre-flight] Cleaning any stale Mininet namespaces/qdiscs (mn -c)..."
mn -c >/dev/null 2>&1 || true

# 2. Ground-truth Mininet sweeps on real public 5G traces
echo "[1/4] Running NUWiNS 5G Walking sweep -> results/mininet_walking/"
"${PYTHON_BIN}" -B bench.py \
    --trace data/traces/real/nuwins_uplink_walking.csv \
    --duration "${DURATION}" --runs "${RUNS}" \
    --policies fifo_default,fifo_windowed,strict_prio,deadline_relay \
    --mode mininet --results-dir results/mininet_walking

echo "[2/4] Running NUWiNS 5G Driving (Outage) sweep -> results/mininet_outage/"
"${PYTHON_BIN}" -B bench.py \
    --trace data/traces/real/nuwins_uplink_driving.csv \
    --duration "${OUTAGE_DURATION}" --runs "${RUNS}" \
    --policies fifo_default,strict_prio,deadline_relay \
    --mode mininet --results-dir results/mininet_outage

echo "[3/4] Running UCC 5G Driving sweep -> results/mininet_ucc_driving/"
"${PYTHON_BIN}" -B bench.py \
    --trace data/traces/real/ucc_driving_5g.csv \
    --duration "${DURATION}" --runs "${RUNS}" \
    --policies fifo_default,fifo_windowed,strict_prio,deadline_relay \
    --mode mininet --results-dir results/mininet_ucc_driving

echo "[4/4] Running UCC 5G Congested sweep -> results/mininet_ucc_congested/"
"${PYTHON_BIN}" -B bench.py \
    --trace data/traces/real/ucc_congested_5g.csv \
    --duration "${DURATION}" --runs "${RUNS}" \
    --policies fifo_default,fifo_windowed,strict_prio,deadline_relay \
    --mode mininet --results-dir results/mininet_ucc_congested

# 3. Regenerate plots with explicit Mininet tc provenance titles
"${PYTHON_BIN}" -B scripts/plot_results.py \
    --data results/mininet_walking/benchmark_raw.csv \
    --outdir plots/mininet_walking \
    --trace-label "NUWiNS Real 5G Uplink Walking — Mininet tc (tbf + netem)"

"${PYTHON_BIN}" -B scripts/plot_results.py \
    --data results/mininet_outage/benchmark_raw.csv \
    --outdir plots/mininet_outage \
    --policies fifo_default,strict_prio,deadline_relay \
    --trace-label "NUWiNS Real 5G Driving Outage — Mininet tc (tbf + netem)"

"${PYTHON_BIN}" -B scripts/plot_results.py \
    --data results/mininet_ucc_driving/benchmark_raw.csv \
    --outdir plots/mininet_ucc_driving \
    --trace-label "UCC Real 5G Driving — Mininet tc (tbf + netem)"

"${PYTHON_BIN}" -B scripts/plot_results.py \
    --data results/mininet_ucc_congested/benchmark_raw.csv \
    --outdir plots/mininet_ucc_congested \
    --trace-label "UCC Real 5G Congested — Mininet tc (tbf + netem)"

# Update primary plots/ & results/ with ground-truth Mininet walking + outage timeline
rm -f results/metrics_*.csv
cp results/mininet_walking/metrics_*.csv results/
cp results/mininet_walking/benchmark_raw.csv results/benchmark_raw.csv
cp results/mininet_walking/summary_metrics.json results/summary_metrics.json
cp plots/mininet_walking/*.png plots/
if [ -f plots/mininet_outage/outage_recovery_timeline.png ]; then
    cp plots/mininet_outage/outage_recovery_timeline.png plots/outage_recovery_timeline.png
fi
if [ -f results/mininet_outage/outage_timeline.csv ]; then
    cp results/mininet_outage/outage_timeline.csv results/outage_timeline.csv
fi

# Clean any binary payload dumps generated during transfer tests
find results -name '*.bin' -delete

# 4. Final summary
echo ""
echo "=== Mininet Suite Complete ==="
echo "Artifacts saved:"
echo "  - Primary:       results/{benchmark_raw.csv,summary_metrics.json} | plots/*.png"
echo "  - Walking:       results/mininet_walking/ | plots/mininet_walking/"
echo "  - Outage:        results/mininet_outage/ | plots/mininet_outage/"
echo "  - UCC Driving:   results/mininet_ucc_driving/ | plots/mininet_ucc_driving/"
echo "  - UCC Congested: results/mininet_ucc_congested/ | plots/mininet_ucc_congested/"
