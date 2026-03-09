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
ORDERS=1000000
TRADERS=32
GATEWAY_PORT=9001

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
cleanup() {
    echo ""
    echo "[CLEANUP] Stopping all exchange processes..."
    kill "$ENGINE_PID" "$GATEWAY_PID" "$MDP_PID" 2>/dev/null || true
    rm -f /tmp/exchange_engine.sock
    wait 2>/dev/null || true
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
#  TIER 2: End-to-End System Benchmark
# ═════════════════════════════════════════════════════════════════════════════
run_tier2() {
    echo ""
    echo "═══════════════════════════════════════════════════════════════════"
    echo "  TIER 2: End-to-End Benchmark (${TRADERS} traders × ${ORDERS} orders)"
    echo "═══════════════════════════════════════════════════════════════════"

    PERF_DATA="${BUILD_DIR}/perf_engine.data"
    PERF_AVAILABLE=false

    # Check if perf is available
    if command -v perf &>/dev/null; then
        PERF_AVAILABLE=true
    else
        echo "  [NOTE] 'perf' not found. Skipping CPU profiling."
        echo "         Install with: sudo apt install linux-tools-$(uname -r)"
    fi

    # Start matching engine (with perf if available)
    if $PERF_AVAILABLE; then
        echo "  [PERF] Recording matching engine CPU profile..."
        perf record -g -o "$PERF_DATA" -- \
            "${BUILD_DIR}/matching_engine/matching_engine" &
        ENGINE_PID=$!
    else
        "${BUILD_DIR}/matching_engine/matching_engine" &
        ENGINE_PID=$!
    fi
    sleep 0.5

    # Start order gateway
    "${BUILD_DIR}/order_gateway/order_gateway" &
    GATEWAY_PID=$!
    sleep 0.3

    # Start market data publisher
    "${BUILD_DIR}/market_data_publisher/market_data_publisher" &
    MDP_PID=$!
    sleep 0.3

    trap cleanup EXIT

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

        "${BUILD_DIR}/matching_engine/matching_engine" &
        ENGINE_PID=$!
        sleep 0.3

        "${BUILD_DIR}/order_gateway/order_gateway" &
        GATEWAY_PID=$!
        sleep 0.3

        "${BUILD_DIR}/market_data_publisher/market_data_publisher" &
        MDP_PID=$!
        sleep 0.3

        trap cleanup EXIT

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
