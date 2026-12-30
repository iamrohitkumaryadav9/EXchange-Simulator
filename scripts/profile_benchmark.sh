#!/usr/bin/env bash
# ============================================================================
#  profile_benchmark.sh — perf + Flamegraph for E2E Benchmark
# ============================================================================
#
#  Profiles the bench_e2e benchmark to identify hot spots.
#  This is the most useful profiling target since it exercises the full
#  pipeline (SPSC + order book matching) under load.
#
#  Usage:
#    ./scripts/profile_benchmark.sh [num_orders]
#
#  Output:
#    profiles/bench_flamegraph.svg
#    profiles/bench_perf.data
#    profiles/bench_perf_report.txt
#    profiles/bench_stat.txt          (hardware counter summary)
#
# ============================================================================

set -euo pipefail

ORDERS=${1:-1000000}
PROFILE_DIR="profiles"
FLAMEGRAPH_DIR="${FLAMEGRAPH_DIR:-/opt/FlameGraph}"
BENCH_BIN="./build/benchmarks/bench_e2e"

mkdir -p "$PROFILE_DIR"

echo "════════════════════════════════════════════════════════════════"
echo "  E2E Benchmark Profiler"
echo "  Orders: $ORDERS"
echo "════════════════════════════════════════════════════════════════"

# ─── Check prerequisites ────────────────────────────────────────────────────
if ! command -v perf &>/dev/null; then
    echo "ERROR: 'perf' not found. Install:"
    echo "  sudo apt install linux-tools-\$(uname -r) linux-tools-generic"
    exit 1
fi

if [[ ! -x "$BENCH_BIN" ]]; then
    echo "ERROR: bench_e2e not found. Build with:"
    echo "  cd build && cmake .. -DCMAKE_BUILD_TYPE=Release && make -j\$(nproc)"
    exit 1
fi

GENERATE_SVG=true
if [[ ! -d "$FLAMEGRAPH_DIR" ]]; then
    echo "WARN: FlameGraph not found at $FLAMEGRAPH_DIR"
    GENERATE_SVG=false
fi

# ─── 1. Hardware counter summary (perf stat) ────────────────────────────────
echo ""
echo "[1/4] Running perf stat (hardware counters)..."
sudo perf stat \
    -e cache-misses,cache-references,instructions,cycles,branches,branch-misses \
    -e dTLB-load-misses,iTLB-load-misses \
    -e L1-dcache-load-misses,LLC-load-misses \
    "$BENCH_BIN" --orders "$ORDERS" \
    2>"$PROFILE_DIR/bench_stat.txt" || true

echo "  Hardware counters: $PROFILE_DIR/bench_stat.txt"

# ─── 2. perf record with call graph ─────────────────────────────────────────
echo ""
echo "[2/4] Recording perf data (CPU sampling at 999Hz)..."
sudo perf record \
    -F 999 \
    -g \
    --call-graph dwarf \
    -o "$PROFILE_DIR/bench_perf.data" \
    -- "$BENCH_BIN" --orders "$ORDERS" || true

# ─── 3. Generate perf report ────────────────────────────────────────────────
echo ""
echo "[3/4] Generating perf report..."
sudo perf report \
    -i "$PROFILE_DIR/bench_perf.data" \
    --stdio \
    --no-children \
    --percent-limit 0.5 \
    > "$PROFILE_DIR/bench_perf_report.txt" 2>/dev/null || true

echo "  Report: $PROFILE_DIR/bench_perf_report.txt"

# ─── 4. Generate flamegraph ─────────────────────────────────────────────────
if [[ "$GENERATE_SVG" == "true" ]]; then
    echo ""
    echo "[4/4] Generating flamegraph..."
    sudo perf script \
        -i "$PROFILE_DIR/bench_perf.data" \
        | "$FLAMEGRAPH_DIR/stackcollapse-perf.pl" \
        | "$FLAMEGRAPH_DIR/flamegraph.pl" \
            --title "E2E Benchmark — CPU Flamegraph ($ORDERS orders)" \
            --width 1600 \
            --colors hot \
        > "$PROFILE_DIR/bench_flamegraph.svg" 2>/dev/null

    echo "  Flamegraph: $PROFILE_DIR/bench_flamegraph.svg"
else
    echo "[4/4] Skipped (FlameGraph not installed)"
fi

echo ""
echo "════════════════════════════════════════════════════════════════"
echo "  Profiling complete!"
echo ""
cat "$PROFILE_DIR/bench_stat.txt" | head -20
echo "════════════════════════════════════════════════════════════════"
