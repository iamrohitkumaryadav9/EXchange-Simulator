#!/usr/bin/env bash
# ============================================================================
#  run_all.sh — Launch all exchange simulator components
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${SCRIPT_DIR}/../build"

ENGINE_SOCK="/tmp/exchange_engine.sock"
GATEWAY_PORT=9001
MCAST_GROUP="239.1.1.1"
MCAST_PORT=9002

# Colors
RED='\033[0;31m'
GRN='\033[0;32m'
YLW='\033[0;33m'
CYN='\033[0;36m'
RST='\033[0m'

cleanup() {
    echo -e "\n${YLW}Shutting down all components...${RST}"
    kill $ENGINE_PID $GATEWAY_PID $MDP_PID $CLIENT_PID 2>/dev/null || true
    rm -f "$ENGINE_SOCK"
    echo -e "${GRN}Done.${RST}"
}
trap cleanup EXIT

echo -e "${CYN}=== Exchange Simulator ===${RST}"

# Check binaries exist
for bin in matching_engine order_gateway market_data_publisher trader_client; do
    if [ ! -f "${BUILD_DIR}/${bin}/${bin}" ]; then
        echo -e "${RED}Error: ${bin} not found. Run 'cmake --build build' first.${RST}"
        exit 1
    fi
done

# 1. Start Matching Engine
echo -e "${GRN}[1/4] Starting Matching Engine...${RST}"
"${BUILD_DIR}/matching_engine/matching_engine" "$ENGINE_SOCK" &
ENGINE_PID=$!
sleep 0.5

# 2. Start Order Gateway
echo -e "${GRN}[2/4] Starting Order Gateway on port ${GATEWAY_PORT}...${RST}"
"${BUILD_DIR}/order_gateway/order_gateway" "$GATEWAY_PORT" "$ENGINE_SOCK" &
GATEWAY_PID=$!
sleep 0.3

# 3. Start Market Data Publisher
echo -e "${GRN}[3/4] Starting Market Data Publisher on ${MCAST_GROUP}:${MCAST_PORT}...${RST}"
"${BUILD_DIR}/market_data_publisher/market_data_publisher" "$MCAST_GROUP" "$MCAST_PORT" &
MDP_PID=$!
sleep 0.2

# 4. Start Trader Client
echo -e "${GRN}[4/4] Starting Trader Client (1000 orders)...${RST}"
"${BUILD_DIR}/trader_client/trader_client" 1 127.0.0.1 "$GATEWAY_PORT" 1000 1 &
CLIENT_PID=$!

echo -e "${CYN}All components running. Press Ctrl+C to stop.${RST}"
wait $CLIENT_PID 2>/dev/null || true
