# Exchange Simulator

A high-performance distributed electronic exchange simulator written in **C++20** for Linux. Simulates the core infrastructure of a real exchange: order entry, matching, and market data distribution.

## Architecture

```
Trader Clients ──TCP──► Order Gateway ──UNIX Socket──► Matching Engine
                                                           │
                                                    SPSC Ring Buffer
                                                           │
                                                           ▼
Trader Clients ◄──UDP Multicast──── Market Data Publisher
```

| Component | Binary | Role |
|---|---|---|
| **Matching Engine** | `matching_engine` | Price-time priority order book, fill generation |
| **Order Gateway** | `order_gateway` | TCP frontend, validation, rate limiting, protocol translation |
| **Market Data Publisher** | `market_data_publisher` | Aggregates book updates, UDP multicast to subscribers |
| **Trader Client** | `trader_client` | Simulated trader with configurable strategies |
| **Shared Protocol** | *(header-only lib)* | Binary message definitions, serialization, socket helpers |

## Build

```bash
# Requirements: GCC 10+ or Clang 12+ with C++20 support, CMake 3.16+

# Configure and build (Release)
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)

# Debug build (with ASan + UBSan)
cmake -DCMAKE_BUILD_TYPE=Debug ..
make -j$(nproc)
```

## Run

```bash
# Terminal 1: Start matching engine
./build/matching_engine/matching_engine

# Terminal 2: Start order gateway (port 9001, connects to engine)
./build/order_gateway/order_gateway 9001 /tmp/exchange_engine.sock

# Terminal 3: Start market data publisher
./build/market_data_publisher/market_data_publisher 239.1.1.1 9002

# Terminal 4: Start trader client (client_id=1, 1000 orders, symbol=1)
./build/trader_client/trader_client 1 127.0.0.1 9001 1000 1
```

Or use the convenience script:
```bash
./scripts/run_all.sh
```

## Run Tests

```bash
cd build
ctest --output-on-failure
```

## Project Structure

```
exchange-simulator/
├── CMakeLists.txt              # Top-level build
├── shared_protocol/            # Header-only protocol library
│   ├── CMakeLists.txt
│   └── include/
│       ├── messages.h          # Binary message structs
│       ├── serialization.h     # Serialize / parse helpers
│       ├── socket_utils.h      # TCP, UNIX, UDP multicast helpers
│       ├── spsc_queue.h        # Lock-free ring buffer
│       └── timestamp.h         # Monotonic clock utilities
├── matching_engine/            # Core matching engine
│   ├── CMakeLists.txt
│   ├── include/
│   │   ├── matching_engine.h
│   │   └── order_book.h
│   └── src/
│       ├── main.cpp
│       ├── matching_engine.cpp
│       └── order_book.cpp
├── order_gateway/              # TCP order gateway
│   ├── CMakeLists.txt
│   ├── include/
│   │   └── gateway.h
│   └── src/
│       ├── main.cpp
│       └── gateway.cpp
├── market_data_publisher/      # UDP multicast publisher
│   ├── CMakeLists.txt
│   ├── include/
│   │   └── publisher.h
│   └── src/
│       ├── main.cpp
│       └── publisher.cpp
├── trader_client/              # Simulated trader
│   ├── CMakeLists.txt
│   ├── include/
│   │   └── client.h
│   └── src/
│       ├── main.cpp
│       └── client.cpp
├── tests/
│   ├── CMakeLists.txt
│   └── unit/
│       ├── test_messages.cpp
│       ├── test_spsc_queue.cpp
│       └── test_order_book.cpp
├── scripts/
│   └── run_all.sh
└── docs/
    └── architecture.md
```

## Key Design Decisions

- **Single-threaded matching engine** — deterministic, zero-locking, mirrors LMAX/NASDAQ model
- **Binary protocol** — flat packed structs, `memcpy` serialization, zero heap allocations
- **Fixed-point prices** — `int64_t × 10^8`, no floating-point rounding
- **UNIX domain sockets** for gateway↔engine IPC — bypasses TCP/IP stack
- **Lock-free SPSC queue** for engine→MDP — sub-microsecond shared memory transfer
- **UDP multicast** for market data — O(1) send regardless of subscriber count

## License
Real Time System Project @IIIT Delhi
