#!/usr/bin/env bash
# Starts the engine and the gateway, sends some orders, and follows the feed.
# Usage: scripts/run_all.sh [BUILD_DIR]
set -euo pipefail
build=$(cd "${1:-$(dirname "$0")/../build}" && pwd)
dir=$(mktemp -d)
cd "$dir"
trap 'kill $(jobs -p) 2>/dev/null || true; wait; rm -rf "$dir" /dev/shm/exsim-demo' EXIT

wait_for() { until grep -q "$1" "$2" 2>/dev/null; do sleep 0.05; done; }

"$build/matching_engine" --instance exsim-demo --shards 2 --symbols 4 >engine.log 2>&1 &
engine=$!
wait_for ready: engine.log
"$build/order_gateway" --instance exsim-demo >gateway.log 2>&1 &
wait_for connected gateway.log
"$build/md_client" --shards 2 --drop 5 --quiet-ms 1000 >feed.log 2>&1 &
feed=$!
wait_for listening feed.log

echo "== orders"
"$build/load_gen" --rate 10000 --seconds 3 --symbols 4
wait $feed
kill $engine
wait $engine || true
echo "== the engine's books"
grep ^book engine.log
echo "== the same books, rebuilt by a client that lost 5% of the packets"
cat feed.log
