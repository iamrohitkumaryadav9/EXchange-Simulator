#!/usr/bin/env bash
# ============================================================================
#  run_benchmark.sh — Full exchange benchmark orchestrator
# ============================================================================
#
#  Runs three benchmark tiers:
#    Tier 1: Isolated order book micro-benchmark (no network)
#    Tier 2: End-to-end system benchmark (all components)
#    Tier 3: Stress test (saturate with max load)
#
#  Usage:
#    ./benchmarks/run_benchmark.sh [--tier 1|2|3|all] [--orders N] [--traders T]
#
# ============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
BUILD_DIR="${PROJECT_DIR}/build"

# ─── Defaults ────────────────────────────────────────────────────────────────
TIER="all"
ORDERS=100000
TRADERS=32
GATEWAY_PORT=9001
ENGINE_SOCK="/tmp/exchange_engine.sock"

# ─── Parse arguments ────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --tier)    TIER="$2"; shift 2 ;;
        --orders)  ORDERS="$2"; shift 2 ;;
        --traders) TRADERS="$2"; shift 2 ;;
        --port)    GATEWAY_PORT="$2"; shift 2 ;;
        *)         echo "Unknown: $1"; exit 1 ;;
    esac
done

# ─── Build ───────────────────────────────────────────────────────────────────
echo "═══════════════════════════════════════════════════════════════════"
echo "  Building Release binaries..."
echo "═══════════════════════════════════════════════════════════════════"
cd "$BUILD_DIR"
cmake -DCMAKE_BUILD_TYPE=Release .. > /dev/null 2>&1
make -j"$(nproc)" bench_orderbook matching_engine order_gateway trader_client market_data_publisher 2>&1 | tail -5

# ─── Cleanup function ───────────────────────────────────────────────────────
ENGINE_PID=""
GATEWAY_PID=""
MDP_PID=""

# Kill any orphaned processes from previous runs
pkill -9 -f "matching_engine" 2>/dev/null || true
pkill -9 -f "order_gateway" 2>/dev/null || true
pkill -9 -f "market_data_publisher" 2>/dev/null || true
sleep 0.5

cleanup() {
    echo ""
    echo "[CLEANUP] Stopping all exchange processes..."
    [[ -n "$ENGINE_PID"  ]] && kill "$ENGINE_PID"  2>/dev/null || true
    [[ -n "$GATEWAY_PID" ]] && kill "$GATEWAY_PID" 2>/dev/null || true
    [[ -n "$MDP_PID"     ]] && kill "$MDP_PID"     2>/dev/null || true
    rm -f "$ENGINE_SOCK"
    wait 2>/dev/null || true
    ENGINE_PID=""
    GATEWAY_PID=""
    MDP_PID=""
}

# ─── Wait for engine socket to appear ────────────────────────────────────────
wait_for_engine() {
    local max_wait=10
    local waited=0
    echo "  Waiting for engine socket..."
    while [[ ! -S "$ENGINE_SOCK" ]]; do
        sleep 0.2
        waited=$((waited + 1))
        if [[ $waited -ge $((max_wait * 5)) ]]; then
            echo "  ERROR: Engine failed to create socket after ${max_wait}s"
            return 1
        fi
    done
    echo "  Engine ready."
}

# ─── Wait for gateway TCP port ──────────────────────────────────────────────
wait_for_gateway() {
    local max_wait=10
    local waited=0
    echo "  Waiting for gateway port ${GATEWAY_PORT}..."
    while ! ss -tln 2>/dev/null | grep -q ":${GATEWAY_PORT} "; do
        sleep 0.2
        waited=$((waited + 1))
        if [[ $waited -ge $((max_wait * 5)) ]]; then
            echo "  ERROR: Gateway failed to listen after ${max_wait}s"
            return 1
        fi
    done
    echo "  Gateway ready."
}

# ═════════════════════════════════════════════════════════════════════════════
#  TIER 1: Isolated Order Book Micro-Benchmark
# ═════════════════════════════════════════════════════════════════════════════
run_tier1() {
    echo ""
    echo "═══════════════════════════════════════════════════════════════════"
    echo "  TIER 1: Order Book Micro-Benchmark (no network)"
    echo "═══════════════════════════════════════════════════════════════════"
    "${BUILD_DIR}/benchmarks/bench_orderbook" --orders "$ORDERS"
}

# ═════════════════════════════════════════════════════════════════════════════
#  Helper: Start exchange infrastructure
# ═════════════════════════════════════════════════════════════════════════════
start_exchange() {
    local use_perf="${1:-false}"

    # Clean stale socket
    rm -f "$ENGINE_SOCK"

    PERF_DATA="${BUILD_DIR}/perf_engine.data"

    # Start matching engine
    if $use_perf; then
        echo "  [PERF] Recording matching engine CPU profile..."
        perf record -g -o "$PERF_DATA" -- \
            "${BUILD_DIR}/matching_engine/matching_engine" &
        ENGINE_PID=$!
    else
        "${BUILD_DIR}/matching_engine/matching_engine" &
        ENGINE_PID=$!
    fi

    # Wait until engine socket exists
    wait_for_engine || { cleanup; return 1; }

    # Start order gateway
    "${BUILD_DIR}/order_gateway/order_gateway" &
    GATEWAY_PID=$!

    # Wait until gateway is listening
    wait_for_gateway || { cleanup; return 1; }

    # Start market data publisher
    "${BUILD_DIR}/market_data_publisher/market_data_publisher" &
    MDP_PID=$!
    sleep 0.3
}

# ═════════════════════════════════════════════════════════════════════════════
#  TIER 2: End-to-End System Benchmark
# ═════════════════════════════════════════════════════════════════════════════
run_tier2() {
    echo ""
    echo "═══════════════════════════════════════════════════════════════════"
    echo "  TIER 2: End-to-End Benchmark (${TRADERS} traders × ${ORDERS} orders)"
    echo "═══════════════════════════════════════════════════════════════════"

    PERF_AVAILABLE=false
    PERF_DATA="${BUILD_DIR}/perf_engine.data"

    # Check if perf is available AND has permission
    if command -v perf &>/dev/null; then
        if perf stat -- true 2>/dev/null; then
            PERF_AVAILABLE=true
        else
            echo "  [NOTE] 'perf' lacks permission (paranoid=$(cat /proc/sys/kernel/perf_event_paranoid))."
            echo "         To enable: sudo sysctl -w kernel.perf_event_paranoid=-1"
        fi
    else
        echo "  [NOTE] 'perf' not found. Install: sudo apt install linux-tools-$(uname -r)"
    fi

    trap cleanup EXIT

    start_exchange "$PERF_AVAILABLE" || return 1

    # Run trader client
    "${BUILD_DIR}/trader_client/trader_client" \
        --gateway-ip 127.0.0.1 \
        --gateway-port "$GATEWAY_PORT" \
        --traders "$TRADERS" \
        --orders "$ORDERS"

    cleanup
    trap - EXIT

    # Generate perf report if profiling was active
    if $PERF_AVAILABLE && [[ -f "$PERF_DATA" ]]; then
        echo ""
        echo "═══════════════════════════════════════════════════════════════════"
        echo "  PERF REPORT: Matching Engine CPU Hot Functions"
        echo "═══════════════════════════════════════════════════════════════════"
        perf report -i "$PERF_DATA" --stdio --no-children \
            --sort=overhead,sym --percent-limit=1.0 2>/dev/null | head -40
        echo ""
        echo "  Full report: perf report -i ${PERF_DATA}"
    fi
}

# ═════════════════════════════════════════════════════════════════════════════
#  TIER 3: Stress Test (escalating load)
# ═════════════════════════════════════════════════════════════════════════════
run_tier3() {
    echo ""
    echo "═══════════════════════════════════════════════════════════════════"
    echo "  TIER 3: Stress Test (escalating trader count)"
    echo "═══════════════════════════════════════════════════════════════════"
    echo ""

    for T in 1 4 16 32 64 128; do
        echo "--- ${T} traders × ${ORDERS} orders ---"

        trap cleanup EXIT
        start_exchange false || continue

        "${BUILD_DIR}/trader_client/trader_client" \
            --gateway-ip 127.0.0.1 \
            --gateway-port "$GATEWAY_PORT" \
            --traders "$T" \
            --orders "$ORDERS" 2>/dev/null

        cleanup
        trap - EXIT
        sleep 0.5
    done
}

# ─── Dispatch ────────────────────────────────────────────────────────────────
case "$TIER" in
    1)   run_tier1 ;;
    2)   run_tier2 ;;
    3)   run_tier3 ;;
    all) run_tier1; run_tier2; run_tier3 ;;
    *)   echo "Unknown tier: $TIER"; exit 1 ;;
esac

echo ""
echo "═══════════════════════════════════════════════════════════════════"
echo "  Benchmark complete."
echo "═══════════════════════════════════════════════════════════════════"
