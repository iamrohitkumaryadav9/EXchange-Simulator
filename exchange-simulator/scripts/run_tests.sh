#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
#  run_tests.sh — Build and run all unit tests via CTest
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="$PROJECT_DIR/build"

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
banner "Building (Release)..."
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"
cmake -DCMAKE_BUILD_TYPE=Release .. 2>&1 | tail -3
cmake --build . -j"$(nproc)" 2>&1 | tail -5

# ── Run Tests ────────────────────────────────────────────────────────────────
banner "Running Unit Tests"

if ctest --output-on-failure --test-dir "$BUILD_DIR"; then
    echo ""
    echo -e "${GREEN}  ✓ All tests passed${RESET}"
else
    echo ""
    echo -e "${RED}  ✗ Some tests failed${RESET}"
    exit 1
fi
