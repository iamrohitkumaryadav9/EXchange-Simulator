#!/usr/bin/env bash
# Measures order-to-answer latency at several fixed rates and prints a table that
# says where it was measured.
# Usage: scripts/latency_sweep.sh BUILD_DIR [engine options...]
# Example with free cores: scripts/latency_sweep.sh build --spin --first-core 2
# GATEWAY_ARGS="--spin --core 1" sets options for the gateway.
# JOURNAL_DIR=/path puts the journal on the disk that you want to test.
set -euo pipefail
build=$(cd "$1" && pwd)
shift
dir=$(mktemp -d "${JOURNAL_DIR:-/tmp}/exsim-sweep.XXXX")
cd "$dir"
trap 'kill $(jobs -p) 2>/dev/null || true; wait; rm -rf "$dir" /dev/shm/exsim-sweep' EXIT
wait_for() { until grep -q "$1" "$2" 2>/dev/null; do sleep 0.05; done; }

echo "CPU:      $(sed -n 's/^model name.*: //p' /proc/cpuinfo | head -1), $(nproc) logical cores"
echo "Kernel:   $(uname -r)"
echo "Engine:   ${*:-(default options)}"
echo "Gateway:  ${GATEWAY_ARGS:-(default options)}"
echo "Each row: ${SECONDS_PER_RATE:-5} s, median of ${RUNS:-3} runs. Times in microseconds."
echo
echo "| Offered/s | Answered/s | p50 | p90 | p99 | p99.9 | Max |"
echo "|--:|--:|--:|--:|--:|--:|--:|"
for rate in ${RATES:-1000 5000 10000 20000 50000 100000 200000}; do
    for _ in $(seq "${RUNS:-3}"); do
        rm -rf journal engine.log gateway.log
        "$build/matching_engine" --instance exsim-sweep --max-orders 1000000 "$@" >engine.log 2>&1 &
        engine=$!
        wait_for ready: engine.log
        # shellcheck disable=SC2086
        "$build/order_gateway" --instance exsim-sweep --rate-limit 0 ${GATEWAY_ARGS:-} \
            >gateway.log 2>&1 &
        gateway=$!
        wait_for connected gateway.log
        "$build/load_gen" --rate "$rate" --seconds "${SECONDS_PER_RATE:-5}" --csv || true
        kill $gateway $engine
        wait $gateway $engine || true
    done | sort -t, -k5 -n | awk -F, -v n="${RUNS:-3}" \
        'NR == int((n + 1) / 2) { print "| " $1 " | " $2 " | " $3 " | " $4 " | " $5 " | " $6 " | " $7 " |" }'
done
