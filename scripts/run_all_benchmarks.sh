#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
#  run_all_benchmarks.sh — Build (if needed) and run every benchmark
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="$PROJECT_DIR/build"
BENCH_DIR="$BUILD_DIR/benchmarks"

# ── Colors ───────────────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
BOLD='\033[1m'
RESET='\033[0m'

banner() {
    echo ""
    echo -e "${CYAN}═══════════════════════════════════════════════════════════════${RESET}"
    echo -e "${BOLD}  $1${RESET}"
    echo -e "${CYAN}═══════════════════════════════════════════════════════════════${RESET}"
}

# ── Build ────────────────────────────────────────────────────────────────────
banner "Building Release binaries..."
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"
cmake -DCMAKE_BUILD_TYPE=Release .. 2>&1 | tail -3
cmake --build . -j"$(nproc)" 2>&1 | tail -5
cd "$PROJECT_DIR"

# ── Benchmark list ───────────────────────────────────────────────────────────
BENCHMARKS=(
    "bench_orderbook:Order Book Micro-Latency"
    "bench_spsc_ipc:SPSC Queue Throughput"
    "bench_disruptor:Disruptor Pipeline Latency"
    "bench_event_batching:Event Batching Throughput"
    "bench_shard_scaling:Multi-Shard Scaling"
    "bench_sharding:Basic Sharding Correctness"
    "bench_journal:Write-Ahead Journal Latency"
    "bench_replay_validation:Deterministic Replay Validation"
    "bench_numa_locality:NUMA Locality Impact"
)

PASSED=0
FAILED=0
SKIPPED=0

for entry in "${BENCHMARKS[@]}"; do
    IFS=':' read -r bench_name bench_desc <<< "$entry"
    bench_path="$BENCH_DIR/$bench_name"

    banner "$bench_desc ($bench_name)"

    if [[ ! -x "$bench_path" ]]; then
        echo -e "${RED}  SKIPPED: $bench_path not found${RESET}"
        ((SKIPPED++))
        continue
    fi

    if "$bench_path"; then
        echo -e "${GREEN}  ✓ $bench_name completed${RESET}"
        ((PASSED++))
    else
        echo -e "${RED}  ✗ $bench_name failed (exit code $?)${RESET}"
        ((FAILED++))
    fi
done

# ── Summary ──────────────────────────────────────────────────────────────────
banner "Benchmark Summary"
echo -e "  ${GREEN}Passed:  $PASSED${RESET}"
echo -e "  ${RED}Failed:  $FAILED${RESET}"
echo -e "  Skipped: $SKIPPED"
echo ""

if [[ $FAILED -gt 0 ]]; then
    exit 1
fi
