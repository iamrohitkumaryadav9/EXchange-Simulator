<p align="center">
  <h1 align="center">⚡ Exchange Simulator</h1>
  <p align="center">
    A high-performance, low-latency electronic exchange simulator written in <strong>C++20</strong> for Linux.<br/>
    Models the full order lifecycle: entry → risk → matching → market data distribution.
  </p>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/C%2B%2B-20-blue?style=flat-square&logo=cplusplus" alt="C++20"/>
  <img src="https://img.shields.io/badge/Platform-Linux-lightgrey?style=flat-square&logo=linux" alt="Linux"/>
  <img src="https://img.shields.io/badge/Build-CMake_3.16%2B-green?style=flat-square&logo=cmake" alt="CMake"/>
  <img src="https://img.shields.io/badge/License-Academic-orange?style=flat-square" alt="License"/>
</p>

---

## Architecture

```
                     ┌──────────────────┐
                     │  Trader Clients   │
                     │  (N instances)    │
                     └────────┬─────────┘
                              │ TCP
                     ┌────────▼─────────┐
                     │  Order Gateway    │──── Rate Limiter
                     │  (epoll + SHM)   │──── Session Mgmt
                     └────────┬─────────┘
                              │ IPC Queue
                 ┌────────────▼────────────┐
                 │  Gateway Producer        │
                 │  (writes to ring buffer) │
                 └────────────┬────────────┘
                              │
              ╔═══════════════▼═══════════════╗
              ║   Disruptor Event Ring        ║
              ║   (lock-free, cache-aligned)  ║
              ╚═══════════════╤═══════════════╝
                              │
          ┌───────────────────┼───────────────────┐
          ▼                   ▼                   ▼
    ┌───────────┐     ┌──────────────┐     ┌───────────┐
    │ Risk Stage│     │Journal Stage │     │Route Stage│
    │ (pre-trade│     │(write-ahead  │     │(symbol →  │
    │  checks)  │     │ logging)     │     │ shard)    │
    └─────┬─────┘     └──────────────┘     └─────┬─────┘
          └──────────────────┬───────────────────┘
                             │
          ┌──────────────────▼──────────────────┐
          │    Matching Engine Shards (1–8)      │
          │  ┌────────┬────────┬────────┐       │
          │  │Shard 0 │Shard 1 │Shard N │       │
          │  │(Book A)│(Book B)│(Book N)│       │
          │  └────────┴────────┴────────┘       │
          └──────────────────┬──────────────────┘
                             │ SPSC Queue
                    ┌────────▼─────────┐
                    │  Market Data     │
                    │  Publisher       │
                    │  (UDP Multicast) │
                    └──────────────────┘
```

## Key Design Ideas

| Concept | Detail |
|---|---|
| **LMAX Disruptor Pipeline** | Single-writer event ring buffer with sequence barriers; stages (risk, journal, route, match) process events without locks |
| **Symbol Sharding** | Orders are routed to per-symbol matching engine shards via hash-based routing — enables linear throughput scaling |
| **Cache-Optimized Order Book** | Pool-allocated orders, intrusive linked lists per price level, `std::map` for price-time priority — zero `malloc` on hot path |
| **Zero-Copy Protocol** | `#pragma pack(1)` flat binary structs with compile-time `static_assert` on sizes; `reinterpret_cast` views directly into receive buffers |
| **Lock-Free SPSC Queues** | Cache-line-padded, power-of-2 ring buffers with `std::atomic` acquire/release for engine→publisher IPC |
| **Write-Ahead Journal** | Crash-recoverable event log with `O_DIRECT` + `fdatasync`; supports deterministic replay |
| **Pre-Trade Risk Engine** | Lock-free per-account position/exposure tracking with configurable limits |
| **NUMA-Aware Allocation** | Memory allocation pinned to the local NUMA node via `mbind()` for data-locality on multi-socket systems |
| **Kernel Bypass (optional)** | io_uring / DPDK support for bypassing kernel network stack |

## Performance Highlights

| Benchmark | Metric | Result |
|---|---|---|
| Order Book (add+match) | Median latency | **~350 ns** |
| SPSC Queue | Throughput | **25M+ msg/s** |
| Disruptor Pipeline | End-to-end per-event | **< 1 µs** |
| Shard Scaling (8 shards) | Aggregate throughput | **6.67M orders/s** |
| End-to-End (32 traders) | Throughput | **634K orders/s** |
| Journal (write + fsync) | Per-entry | **< 2 µs** |

> See [PERFORMANCE.md](docs/PERFORMANCE.md) for full latency distributions and scaling analysis.

## Build

### Requirements

- **Compiler**: GCC 10+ or Clang 12+ with C++20 support
- **Build System**: CMake 3.16+
- **OS**: Linux (kernel 5.x+ recommended)
- **Optional**: `liburing` (io_uring support), `DPDK` (kernel bypass networking)

### Quick Start

```bash
# Clone
git clone https://github.com/iamrohitkumaryadav9/EXchange-Simulator.git
cd EXchange-Simulator/exchange-simulator

# Build (Release)
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
cmake --build . -j$(nproc)

# Run tests
ctest --output-on-failure

# Run all benchmarks
../scripts/run_all_benchmarks.sh
```

### Build Options

```bash
# Debug build (with AddressSanitizer + UndefinedBehaviorSanitizer)
cmake -DCMAKE_BUILD_TYPE=Debug ..

# Enable io_uring support
cmake -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_USE_IOURING=ON ..

# Enable DPDK support
cmake -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_USE_DPDK=ON ..
```

## Run the Exchange

```bash
# Terminal 1: Matching Engine
./build/matching_engine/matching_engine

# Terminal 2: Order Gateway (port 9001)
./build/order_gateway/order_gateway 9001 /tmp/exchange_engine.sock

# Terminal 3: Market Data Publisher
./build/market_data_publisher/market_data_publisher 239.1.1.1 9002

# Terminal 4: Trader Client (client_id=1, 1000 orders, symbol=1)
./build/trader_client/trader_client 1 127.0.0.1 9001 1000 1
```

Or launch everything with:
```bash
./scripts/run_all.sh
```

## Benchmarks

```bash
# Run individual benchmarks
./build/benchmarks/bench_orderbook
./build/benchmarks/bench_spsc_ipc
./build/benchmarks/bench_disruptor
./build/benchmarks/bench_shard_scaling

# Run the full benchmark suite
./scripts/run_all_benchmarks.sh
```

> See [BENCHMARKS.md](docs/BENCHMARKS.md) for full benchmark descriptions and example output.

## Tests

```bash
# Run all tests
cd build && ctest --output-on-failure

# Or use the helper script
./scripts/run_tests.sh
```

**10 test suites** covering:

| Test | What it validates |
|---|---|
| `test_order_book` | Add, cancel, modify, partial fill, IOC, multi-level sweep, stress insert/cancel |
| `test_messages` | Struct sizes, alignment, serialize/parse round-trip, zero-copy views, in-place writes |
| `test_spsc_queue` | Single-threaded correctness, multi-threaded producer/consumer |
| `test_event_ring_buffer` | Ring buffer publish/consume, wrap-around, sequence barriers |
| `test_disruptor_pipeline` | Full pipeline integration (risk → journal → route → match → MD) |
| `test_journal` | Write, read-back, crash recovery simulation |
| `test_risk_engine` | Position limits, exposure tracking, order rejection |
| `test_kernel_bypass` | io_uring / DPDK abstraction layer |
| `test_shard_integration` | Multi-shard routing and execution |
| `test_symbol_router` | Symbol → shard mapping consistency |

## Project Structure

```
exchange-simulator/
├── CMakeLists.txt                     # Top-level build
├── README.md                          # This file
│
├── shared_protocol/                   # Core library (compiled)
│   ├── include/
│   │   ├── messages.h                 # Binary message structs (#pragma pack)
│   │   ├── serialization.h           # Serialize / parse / zero-copy views
│   │   ├── spsc_queue.h              # Lock-free SPSC ring buffer
│   │   ├── ipc_queue.h               # IPC message queue
│   │   ├── event_ring_buffer.h       # Disruptor-style ring buffer
│   │   ├── sequence_barrier.h        # Sequence barriers for pipeline stages
│   │   ├── disruptor_pipeline.h      # LMAX Disruptor pipeline orchestrator
│   │   ├── pipeline_stage.h          # Base stage abstraction
│   │   ├── journal.h                 # Write-ahead journal
│   │   ├── risk_engine.h             # Pre-trade risk engine
│   │   ├── shard_config.h            # Shard routing config
│   │   ├── numa_allocator.h          # NUMA-aware memory allocator
│   │   ├── replay_pipeline.h         # Deterministic replay
│   │   ├── kernel_bypass.h           # io_uring / DPDK abstraction
│   │   └── ...                       # (32 headers total)
│   └── src/                           # Compiled sources
│
├── matching_engine/                   # Core matching engine
│   ├── include/
│   │   ├── order_book.h              # Cache-optimized order book
│   │   ├── matching_engine.h         # Engine main loop
│   │   ├── matching_engine_shard.h   # Per-shard engine
│   │   └── shard_manager.h           # Shard lifecycle manager
│   └── src/
│
├── order_gateway/                     # TCP order gateway
│   ├── include/gateway.h
│   └── src/
│
├── market_data_publisher/             # UDP multicast publisher
│   ├── include/
│   └── src/
│
├── trader_client/                     # Simulated trader
│   └── src/
│
├── benchmarks/                        # Performance benchmarks
│   ├── bench_orderbook.cpp           # Order book latency
│   ├── bench_spsc_ipc.cpp            # SPSC queue throughput
│   ├── bench_disruptor.cpp           # Disruptor pipeline latency
│   ├── bench_shard_scaling.cpp       # Shard scaling analysis
│   ├── bench_event_batching.cpp      # Event batching throughput
│   ├── bench_replay_validation.cpp   # Replay correctness
│   ├── bench_journal.cpp             # Journal write latency
│   ├── bench_numa_locality.cpp       # NUMA locality impact
│   ├── bench_sharding.cpp            # Basic sharding test
│   ├── bench_e2e.cpp                 # Full end-to-end benchmark
│   └── bench_shard_scaling.cpp       # Multi-shard throughput
│
├── tests/unit/                        # Unit tests (10 suites)
├── scripts/                           # Helper scripts
│   ├── run_all.sh                    # Launch full exchange
│   ├── run_all_benchmarks.sh         # Run benchmark suite
│   ├── run_tests.sh                  # Build and run tests
│   ├── profile_engine.sh            # perf + flamegraph profiling
│   └── profile_benchmark.sh         # Benchmark profiling
│
└── docs/                              # Documentation
    ├── ARCHITECTURE.md               # System design deep-dive
    ├── PERFORMANCE.md                # Benchmark results & analysis
    └── BENCHMARKS.md                 # How to run benchmarks
```

## Documentation

| Document | Description |
|---|---|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | System design, pipeline stages, data structures, design tradeoffs |
| [PERFORMANCE.md](docs/PERFORMANCE.md) | Benchmark results, latency distributions, shard scaling analysis |
| [BENCHMARKS.md](docs/BENCHMARKS.md) | How to run each benchmark, expected output, tuning tips |

## Key Design Decisions

| Decision | Rationale |
|---|---|
| **Single-threaded matching engine** | Deterministic, zero-locking, mirrors LMAX/NASDAQ model |
| **Binary protocol (no Protobuf/JSON)** | Zero serialization cost; `memcpy` / `reinterpret_cast` I/O |
| **Fixed-point prices (`int64_t × 10⁸`)** | No floating-point rounding; deterministic across platforms |
| **UNIX domain sockets** for gateway↔engine | Bypasses TCP/IP stack (~300 ns faster than localhost TCP) |
| **Lock-free SPSC queue** for engine→MDP | Sub-microsecond shared memory transfer, zero syscalls |
| **UDP multicast** for market data | O(1) send regardless of subscriber count |
| **Object pools over malloc** | Eliminates allocator latency on hot path |

## License

Real Time Systems Project — IIIT Delhi
