# Exchange Simulator

[![CI](https://github.com/iamrohitkumaryadav9/EXchange-Simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/iamrohitkumaryadav9/EXchange-Simulator/actions/workflows/ci.yml)

A small electronic exchange in C++20 for Linux. Traders send orders over TCP. The
exchange matches them by price and then time, survives being killed at any moment,
and publishes a market data feed from which a client can rebuild the exact book, even
when packets get lost.

It was first built as a Real-Time Systems project at IIIT Delhi.

## What it can prove

| Claim | How it is checked |
|---|---|
| The matching is correct | Same output as a second, simple exchange on random orders, compared after every message. Same output as the [public matching engine benchmark](https://github.com/flash1-dev/matching-engine-benchmark) on 150 random runs of about 2 million messages, and on all 34 of its edge cases. |
| An accepted order survives a crash | The engine is killed with `kill -9` again and again under load. Every order a client was told about is still there. |
| The feed can be trusted | A client that loses 20% of the packets ends with the same books as the engine. |
| Nothing is dropped quietly | A full queue or a dead engine is a clear reject to the client. |

All of these run in `ctest`, except the public benchmark, which has
[its own script](bench/public_benchmark/run.sh).

## How it works

```mermaid
flowchart LR
    T[Traders] <-->|TCP| G[Gateway]
    G -->|commands| S
    S -->|reports| G
    subgraph Engine process
        S["Shard thread<br/>journal, then match"] --> P[Publisher thread]
        S --- J[(Journal)]
    end
    P -->|UDP multicast| C[Market data clients]
    C <-->|missed messages, snapshots| P
```

The gateway and the engine are separate processes that share lock-free queues in shared
memory. Each shard is one thread that owns some symbols. It writes a batch of commands to
its journal, flushes it to disk, and only then matches the batch and sends the results.

Everything that decides about an order is in one class with no I/O,
[`ShardCore`](src/core/shard_core.h). Live trading, crash recovery and the tests all run
the same code. [docs/DESIGN.md](docs/DESIGN.md) explains the decisions and the limits.

## Build and run

Needs Linux, CMake 3.20+, and GCC 13+ or Clang 18+. Python 3 is used for the end-to-end tests.

```bash
git clone https://github.com/iamrohitkumaryadav9/EXchange-Simulator.git
cd EXchange-Simulator
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
scripts/run_all.sh        # starts everything, trades, and rebuilds the book from the feed
```

To start the parts by hand (each one has `--help`):

```bash
build/matching_engine --shards 2 --symbols 8
build/order_gateway
build/md_client --shards 2 --drop 5
build/load_gen --rate 20000 --seconds 10 --symbols 8
```

With sanitizers: `cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DEXSIM_SANITIZE=thread`
(or `address,undefined`).

## Speed

Measured on a small cloud machine with 2 virtual cores. The full tables, the commands, and
what these numbers do not show are in [docs/RESULTS.md](docs/RESULTS.md).

| What | Result |
|---|---|
| Order book in the public benchmark, slowest of 5 scenarios | 11.1 million messages/s |
| Add an order, 1 million already open | 33 ns median, 112 ns p99 |
| Match one order against another | 59 ns median, 263 ns p99 |
| All processes, with an `fdatasync` for every batch | 598,683 answered requests/s at 600,000/s offered |

## Where things are

| Folder | What |
|---|---|
| `src/core` | Order book and all exchange rules, no I/O |
| `src/journal` | Crash-safe command log |
| `src/ipc` | Lock-free queue and shared memory |
| `src/engine`, `src/gateway` | The two server processes |
| `src/marketdata` | Feed format, publisher, and the client that repairs gaps |
| `src/client` | Load generator with a fixed send rate |
| `tests` | Rules, random comparison, crash, packet loss, end to end |
| `bench` | Benchmarks and the public benchmark adapter |
