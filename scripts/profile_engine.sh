#!/usr/bin/env bash
# ============================================================================
#  profile_engine.sh — perf + Flamegraph for Matching Engine
# ============================================================================
#
#  Usage:
#    ./scripts/profile_engine.sh [duration_seconds]
#
#  Prerequisites:
#    sudo apt install linux-tools-$(uname -r) linux-tools-generic
#    git clone https://github.com/brendangregg/FlameGraph.git /opt/FlameGraph
#
#  Output:
#    profiles/engine_flamegraph.svg
#    profiles/engine_perf.data
#
# ============================================================================

set -euo pipefail

DURATION=${1:-10}
PROFILE_DIR="profiles"
FLAMEGRAPH_DIR="${FLAMEGRAPH_DIR:-/opt/FlameGraph}"
ENGINE_BIN="./build/matching_engine/matching_engine"

mkdir -p "$PROFILE_DIR"

echo "════════════════════════════════════════════════════════════════"
echo "  Matching Engine Profiler"
echo "  Duration: ${DURATION}s"
echo "════════════════════════════════════════════════════════════════"

# ─── 1. Check prerequisites ─────────────────────────────────────────────────
if ! command -v perf &>/dev/null; then
    echo "ERROR: 'perf' not found. Install with:"
    echo "  sudo apt install linux-tools-\$(uname -r) linux-tools-generic"
    exit 1
fi

if [[ ! -d "$FLAMEGRAPH_DIR" ]]; then
    echo "WARN: FlameGraph not found at $FLAMEGRAPH_DIR"
    echo "  Clone with: git clone https://github.com/brendangregg/FlameGraph.git $FLAMEGRAPH_DIR"
    echo "  Or set FLAMEGRAPH_DIR env variable"
    GENERATE_SVG=false
else
    GENERATE_SVG=true
fi

if [[ ! -x "$ENGINE_BIN" ]]; then
    echo "ERROR: Engine binary not found at '$ENGINE_BIN'"
    echo "  Build with: cd build && cmake .. -DCMAKE_BUILD_TYPE=Release && make -j\$(nproc)"
    exit 1
fi

# ─── 2. Start engine in background ──────────────────────────────────────────
echo "[1/5] Starting matching engine..."
$ENGINE_BIN &
ENGINE_PID=$!
sleep 1  # Let it initialize

if ! kill -0 "$ENGINE_PID" 2>/dev/null; then
    echo "ERROR: Engine failed to start"
    exit 1
fi

echo "[2/5] Engine running (PID=$ENGINE_PID)"

# ─── 3. Record with perf ────────────────────────────────────────────────────
echo "[3/5] Recording perf data for ${DURATION}s..."
sudo perf record \
    -F 99 \
    -p "$ENGINE_PID" \
    -g \
    --call-graph dwarf \
    -o "$PROFILE_DIR/engine_perf.data" \
    -- sleep "$DURATION" || true

# ─── 4. Generate perf report ────────────────────────────────────────────────
echo "[4/5] Generating perf report..."
sudo perf report \
    -i "$PROFILE_DIR/engine_perf.data" \
    --stdio \
    --no-children \
    --percent-limit 1.0 \
    > "$PROFILE_DIR/engine_perf_report.txt" 2>/dev/null || true

echo "  Perf report: $PROFILE_DIR/engine_perf_report.txt"

# ─── 5. Generate flamegraph SVG ─────────────────────────────────────────────
if [[ "$GENERATE_SVG" == "true" ]]; then
    echo "[5/5] Generating flamegraph SVG..."
    sudo perf script \
        -i "$PROFILE_DIR/engine_perf.data" \
        | "$FLAMEGRAPH_DIR/stackcollapse-perf.pl" \
        | "$FLAMEGRAPH_DIR/flamegraph.pl" \
            --title "Matching Engine — CPU Flamegraph" \
            --width 1600 \
            --colors hot \
        > "$PROFILE_DIR/engine_flamegraph.svg" 2>/dev/null

    echo "  Flamegraph: $PROFILE_DIR/engine_flamegraph.svg"
else
    echo "[5/5] Skipped flamegraph SVG (FlameGraph tools not found)"
fi

# ─── Cleanup ────────────────────────────────────────────────────────────────
kill "$ENGINE_PID" 2>/dev/null || true
wait "$ENGINE_PID" 2>/dev/null || true

echo ""
echo "════════════════════════════════════════════════════════════════"
echo "  Profiling complete!"
echo ""
echo "  Files:"
echo "    $PROFILE_DIR/engine_perf.data"
echo "    $PROFILE_DIR/engine_perf_report.txt"
if [[ "$GENERATE_SVG" == "true" ]]; then
    echo "    $PROFILE_DIR/engine_flamegraph.svg"
fi
echo "════════════════════════════════════════════════════════════════"
