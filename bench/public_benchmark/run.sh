#!/usr/bin/env bash
# Runs our order book in the public matching engine benchmark, at a fixed commit.
# Needs: git, make, cmake, a C++ compiler, Boost headers (libboost-dev), Python 3.
# Usage: bench/public_benchmark/run.sh WORK_DIR [SEEDS]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=${1:?usage: run.sh WORK_DIR [SEEDS]}
seeds=${2:-10}
commit=424e4e5
mkdir -p "$work" && cd "$work"
[ -d mebench ] || git clone https://github.com/flash1-dev/matching-engine-benchmark mebench
cd mebench
git checkout -q $commit
make
g++ -std=c++20 -O3 -march=native -fPIC -shared -I api -I "$here/../../src" "$here/adapter.cpp" \
    -o exsim_adapter.so
scripts/build_baselines.sh liquibook quantcup  # the audit compares with one of these
for scenario in static normal swing-25 swing-40 flash-crash; do
    for mode in audit perf; do
        ./harness --engine ./exsim_adapter.so --scenario $scenario --mode $mode \
            --matcher-core "${MATCHER_CORE:-0}" --drainer-core "${DRAINER_CORE:-1}"
    done
done
python3 scripts/validate_seeds.py --engine ./exsim_adapter.so --seeds "$seeds"
