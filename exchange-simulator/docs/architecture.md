# Distributed Electronic Exchange Simulator — Architecture Design

## 1. System Architecture Overview

The exchange simulator is a distributed system of **four independent processes** communicating over the network, mirroring the topology of a production-grade electronic exchange. Every component is a standalone Linux process with its own event loop, memory space, and failure domain.

```mermaid
graph TB
    subgraph "Trader Clients (N instances)"
        TC1["Trader Client 1"]
        TC2["Trader Client 2"]
        TC3["Trader Client N"]
    end

    subgraph "Exchange Infrastructure"
        OGW["Order Gateway<br/>(FIX/Binary Protocol)"]
        ME["Matching Engine<br/>(Price-Time Priority)"]
        MDP["Market Data Publisher<br/>(UDP Multicast)"]
    end

    TC1 -- "TCP (New Order / Cancel)" --> OGW
    TC2 -- "TCP (New Order / Cancel)" --> OGW
    TC3 -- "TCP (New Order / Cancel)" --> OGW

    OGW -- "TCP (Ack / Reject / Fill)" --> TC1
    OGW -- "TCP (Ack / Reject / Fill)" --> TC2
    OGW -- "TCP (Ack / Reject / Fill)" --> TC3

    OGW -- "UNIX Domain Socket<br/>(validated orders)" --> ME
    ME  -- "UNIX Domain Socket<br/>(execution reports)" --> OGW

    ME  -- "Lock-Free SPSC Queue<br/>(via shared memory)" --> MDP

    MDP -- "UDP Multicast<br/>(L1/L2 + Trades)" --> TC1
    MDP -- "UDP Multicast<br/>(L1/L2 + Trades)" --> TC2
    MDP -- "UDP Multicast<br/>(L1/L2 + Trades)" --> TC3

    style ME fill:#1a1a2e,stroke:#e94560,stroke-width:3px,color:#fff
    style OGW fill:#16213e,stroke:#0f3460,stroke-width:2px,color:#fff
    style MDP fill:#0f3460,stroke:#533483,stroke-width:2px,color:#fff
```

### Component Responsibilities

| Component | Role | Process Model |
|---|---|---|
| **Trader Client Simulator** | Generates orders (limit, market, cancel), receives fills, consumes market data | Multi-instance, one per simulated trader |
| **Order Gateway** | Session management, message validation, sequencing, rate limiting, protocol translation | Single process, multi-threaded (1 acceptor + N I/O threads) |
| **Matching Engine** | Maintains order books per symbol, executes price-time priority matching, generates execution reports | Single process, **single-threaded** hot path (deterministic) |
| **Market Data Publisher** | Aggregates book updates, constructs L1/L2 snapshots and trade messages, multicasts to all subscribers | Single process, single-threaded publisher |

---

## 2. Data Flow Between Components

### 2.1 Order Lifecycle

```mermaid
sequenceDiagram
    participant TC as Trader Client
    participant OGW as Order Gateway
    participant ME as Matching Engine
    participant MDP as Market Data Publisher

    TC->>OGW: NewOrderSingle (TCP)
    OGW->>OGW: Validate (risk checks, field validation)
    OGW->>ME: InternalNewOrder (UNIX Domain Socket)
    ME->>ME: Insert into Order Book & Match
    ME->>OGW: ExecutionReport (Fill/Partial/Ack)
    ME->>MDP: BookUpdate + TradeEvent (Shared Memory SPSC)
    OGW->>TC: ExecutionReport (TCP)
    MDP->>TC: MarketDataUpdate (UDP Multicast)
```

### 2.2 Cancel Flow

```mermaid
sequenceDiagram
    participant TC as Trader Client
    participant OGW as Order Gateway
    participant ME as Matching Engine
    participant MDP as Market Data Publisher

    TC->>OGW: OrderCancelRequest (TCP)
    OGW->>OGW: Validate (order exists, ownership)
    OGW->>ME: InternalCancelRequest (UNIX Domain Socket)
    ME->>ME: Remove from Book
    ME->>OGW: CancelConfirm / CancelReject
    ME->>MDP: BookUpdate (Shared Memory SPSC)
    OGW->>TC: CancelAck / CancelReject (TCP)
    MDP->>TC: MarketDataUpdate (UDP Multicast)
```

### 2.3 Data Flow Summary Table

| From → To | Transport | Serialization | Direction | Latency Target |
|---|---|---|---|---|
| Trader → Gateway | TCP | Binary FIX-like | Bidirectional | < 10 µs wire |
| Gateway → Engine | UNIX Domain Socket | Flat binary struct | Bidirectional | < 1 µs |
| Engine → Market Data | SPSC ring buffer (shared mem) | Zero-copy struct | Unidirectional | < 500 ns |
| Market Data → Traders | UDP Multicast | Flat binary + seq no. | Unidirectional | < 5 µs |

---

## 3. Message Definitions

All messages use **fixed-size flat binary structs** — no heap allocation, no serialization overhead. Packed with `#pragma pack(push, 1)` and `static_assert` on sizes.

### 3.1 Core Message Header

```cpp
#pragma pack(push, 1)
struct MessageHeader {
    uint16_t msg_type;       // Message type enum
    uint16_t msg_len;        // Total message length including header
    uint64_t sequence_num;   // Per-session monotonic sequence number
    uint64_t timestamp_ns;   // CLOCK_MONOTONIC nanosecond timestamp
};
static_assert(sizeof(MessageHeader) == 20);
```

### 3.2 Key Message Types

```cpp
enum class MsgType : uint16_t {
    // Client → Gateway
    NewOrderSingle      = 0x0001,
    OrderCancelRequest  = 0x0002,
    Heartbeat           = 0x0003,
    Logon               = 0x0004,
    Logout              = 0x0005,

    // Gateway → Client
    ExecutionReport     = 0x0101,
    CancelAck           = 0x0102,
    CancelReject        = 0x0103,
    OrderReject         = 0x0104,

    // Gateway ↔ Engine (internal)
    InternalNewOrder    = 0x0201,
    InternalCancel      = 0x0202,
    InternalExecReport  = 0x0203,

    // Engine → Market Data (internal)
    BookUpdate          = 0x0301,
    TradeEvent          = 0x0302,

    // Market Data → Client
    L1Update            = 0x0401,
    L2Snapshot          = 0x0402,
    TradeMessage        = 0x0403,
};
```

### 3.3 Order Entry Message

```cpp
struct NewOrderSingle {
    MessageHeader header;
    uint64_t      client_order_id;
    uint32_t      symbol_id;       // Numeric symbol identifier
    int64_t       price;           // Fixed-point: price × 10^8
    uint32_t      quantity;
    uint8_t       side;            // 0 = Buy, 1 = Sell
    uint8_t       order_type;      // 0 = Limit, 1 = Market
    uint8_t       time_in_force;   // 0 = GTC, 1 = IOC, 2 = FOK
    uint8_t       padding;
};
static_assert(sizeof(NewOrderSingle) == 48);
```

### 3.4 Execution Report

```cpp
struct ExecutionReport {
    MessageHeader header;
    uint64_t      client_order_id;
    uint64_t      exchange_order_id;
    uint32_t      symbol_id;
    int64_t       exec_price;     // Fill price (fixed-point)
    uint32_t      exec_qty;       // Fill quantity
    uint32_t      leaves_qty;     // Remaining quantity
    uint8_t       exec_type;      // New / PartialFill / Fill / Canceled / Rejected
    uint8_t       side;
    uint16_t      reject_reason;  // 0 if accepted
};
static_assert(sizeof(ExecutionReport) == 58);
```

---

## 4. Component Deep Dives

### 4.1 Matching Engine (Latency-Critical Core)

The matching engine is the **hottest path** in the system. It must be deterministic and lock-free.

```mermaid
graph LR
    subgraph "Matching Engine Process"
        RX["Receive Loop<br/>(UNIX Socket)"] --> SEQ["Sequencer<br/>(assign exchange ID)"]
        SEQ --> OB["Order Book<br/>(per symbol)"]
        OB --> MATCH["Match Algorithm<br/>(price-time priority)"]
        MATCH --> ER["Execution Report<br/>Generator"]
        ER --> TX_GW["Send to Gateway<br/>(UNIX Socket)"]
        ER --> TX_MD["Publish to MDP<br/>(SPSC Ring Buffer)"]
    end

    style OB fill:#e94560,stroke:#1a1a2e,stroke-width:2px,color:#fff
    style MATCH fill:#e94560,stroke:#1a1a2e,stroke-width:2px,color:#fff
```

**Design decisions:**

- **Single-threaded hot path** — eliminates all locking and cache contention. Real exchanges (NASDAQ ITCH, CME Globex) use this model
- **Order book**: `std::map<int64_t, PriceLevel>` for price levels (ordered traversal), intrusive doubly-linked list of orders within each level for O(1) insert/cancel
- **Object pools**: Pre-allocated `Order` and `PriceLevel` pools — zero `malloc` on the critical path
- **CPU pinning**: `sched_setaffinity()` to pin the engine thread to an isolated core (`isolcpus` kernel boot param)
- **No syscalls on hot path**: `epoll_wait` with 0 timeout (busy-poll) for the receive socket

### 4.2 Order Gateway

```mermaid
graph TB
    subgraph "Order Gateway Process"
        ACC["TCP Acceptor<br/>(epoll)"] --> SESS["Session Manager<br/>(per-client state)"]
        SESS --> VAL["Validator<br/>(field checks, risk)"]
        VAL --> RL["Rate Limiter<br/>(token bucket)"]
        RL --> SEQ["Sequencer<br/>(gateway seq no.)"]
        SEQ --> TX_ME["Send to Engine<br/>(UNIX Socket)"]

        RX_ME["Receive from Engine"] --> ROUTE["Router<br/>(client_order_id → session)"]
        ROUTE --> TX_CL["Send to Client<br/>(TCP)"]
    end
```

**Design decisions:**

- **`epoll` level-triggered** with `EPOLL_EVENTS` for TCP connection management
- **Per-session state machine**: Logon → Active → Logout, with heartbeat-based keepalive
- **Two-phase validation**: syntactic (field ranges, required fields) → semantic (symbol exists, price within band)
- **Token bucket rate limiter**: configurable per-client order rate (e.g., 1000 orders/sec)
- **Thread model**: 1 acceptor thread + N I/O threads (one per client group), pinned to cores

### 4.3 Market Data Publisher

```mermaid
graph LR
    subgraph "Market Data Publisher Process"
        RX["SPSC Consumer<br/>(shared memory)"] --> AGG["Aggregator<br/>(per-symbol state)"]
        AGG --> L1["L1 Builder<br/>(BBO)"]
        AGG --> L2["L2 Builder<br/>(depth snapshot)"]
        AGG --> TR["Trade Builder"]
        L1 --> MC["UDP Multicast Sender"]
        L2 --> MC
        TR --> MC
    end
```

**Design decisions:**

- **SPSC lock-free ring buffer** (shared memory via `mmap` + `MAP_SHARED`): engine writes, MDP reads — zero-copy, sub-microsecond transfer
- **Incremental L2 updates** with periodic full snapshots (every N updates) for late joiners
- **UDP multicast** (`IP_ADD_MEMBERSHIP`, `SO_REUSEADDR`): one send reaches all subscribers
- **Sequence numbering**: monotonic per-channel sequence numbers for gap detection

### 4.4 Trader Client Simulator

```mermaid
graph TB
    subgraph "Trader Client Process"
        STRAT["Strategy Engine<br/>(configurable)"] --> OE["Order Entry<br/>(TCP to Gateway)"]
        OE --> PEND["Pending Orders<br/>(tracking map)"]

        RX_MD["Market Data Receiver<br/>(UDP Multicast)"] --> STRAT
        RX_ER["Execution Reports<br/>(TCP from Gateway)"] --> PEND
        PEND --> STRAT
    end
```

**Design decisions:**

- **Configurable strategies**: random noise, market-making (bid/ask spread), momentum-following, cancel-replace patterns
- **Deterministic replay**: seed-based PRNG for reproducible test runs
- **Latency measurement**: records `CLOCK_MONOTONIC` timestamps at send and receive for round-trip latency histograms

---

## 5. Network Protocols & Transport Design

### 5.1 Protocol Matrix

| Link | Transport | Why This Choice |
|---|---|---|
| Client ↔ Gateway | **TCP** (non-blocking, `SO_NODELAY`) | Reliable delivery required for orders. TCP guarantees ordering and retransmission. Nagle disabled for latency. |
| Gateway ↔ Engine | **UNIX Domain Socket** (`SOCK_STREAM`) | Same-host IPC, avoids IP stack overhead (~300 ns faster than localhost TCP). Kernel-bypasses network layer. |
| Engine → MDP | **Shared Memory SPSC** (`mmap` + `MAP_SHARED`) | Zero-copy, sub-µs latency. Lock-free ring buffer with `std::atomic` for producer/consumer coordination. |
| MDP → Clients | **UDP Multicast** | One-to-many delivery. No per-client TCP connection overhead. Sequence numbers enable gap detection. Separate recovery channel for retransmissions. |

### 5.2 Wire Protocol Design

```
┌────────────────────────────────────────────────────────────────┐
│  TCP Framing (Client ↔ Gateway)                                │
├──────────┬──────────┬──────────────────────────────────────────┤
│ msg_len  │ msg_type │ payload (fixed-size per msg_type)        │
│ (2 bytes)│ (2 bytes)│ (N bytes)                                │
└──────────┴──────────┴──────────────────────────────────────────┘

 • Length-prefixed framing for TCP stream reassembly
 • No delimiters, no JSON, no Protobuf — raw binary for speed
 • Big-endian (network byte order) for multi-arch compat
```

### 5.3 Shared Memory SPSC Ring Buffer

```
┌─────────────────────────────────────────────────────────┐
│  Shared Memory Region (mmap, hugepages)                 │
├──────────┬──────────┬───────────────────────────────────┤
│ head_idx │ tail_idx │ slots[0] │ slots[1] │ ... │ [N-1] │
│ (atomic) │ (atomic) │ (cache-line padded)               │
└──────────┴──────────┴───────────────────────────────────┘

 • Power-of-2 slot count for fast modulo (bitwise AND)
 • Each slot is cache-line (64B) aligned to prevent false sharing
 • Producer writes slot, then store-release on head_idx
 • Consumer load-acquires head_idx, reads slot
 • No locks, no syscalls, no kernel involvement
```

---

## 6. Latency-Critical Paths

### 6.1 Critical Path: Order-to-Ack

This is the **most latency-sensitive path** — the time from a trader sending an order to receiving an acknowledgment.

```mermaid
graph LR
    A["Client sends<br/>NewOrderSingle"] -->|"TCP write<br/>~1–3 µs"| B["Gateway receives"]
    B -->|"Validate + sequence<br/>~0.5–1 µs"| C["Gateway forwards<br/>to Engine"]
    C -->|"UNIX socket<br/>~0.3–0.8 µs"| D["Engine receives"]
    D -->|"Book insert + match<br/>~0.5–2 µs"| E["Engine generates<br/>ExecutionReport"]
    E -->|"UNIX socket<br/>~0.3–0.8 µs"| F["Gateway receives<br/>ExecReport"]
    F -->|"Route + TCP write<br/>~1–3 µs"| G["Client receives<br/>Ack/Fill"]

    style D fill:#e94560,stroke:#1a1a2e,stroke-width:3px,color:#fff
    style E fill:#e94560,stroke:#1a1a2e,stroke-width:3px,color:#fff
```

**Target total round-trip: < 10 µs (same host), < 50 µs (cross-host)**

### 6.2 Latency Optimization Techniques

| Technique | Where Applied | Benefit |
|---|---|---|
| **CPU pinning** (`isolcpus` + `sched_setaffinity`) | Engine, Gateway I/O threads | Eliminates context switch jitter |
| **Busy-polling** (`epoll_wait` timeout=0) | Engine receive loop | Avoids sleep/wake latency (~1–5 µs saved) |
| **Kernel bypass** (UNIX domain socket) | Gateway ↔ Engine | Skips IP/TCP stack (~300 ns saved) |
| **Lock-free SPSC** (shared memory) | Engine → MDP | Zero syscall overhead |
| **Huge pages** (`mmap` + `MAP_HUGETLB`) | Order book, ring buffers | Reduces TLB misses |
| **Object pools** (pre-allocated arenas) | Engine `Order`/`PriceLevel` objects | Zero `malloc` on hot path |
| **`SO_NODELAY`** (disable Nagle) | All TCP sockets | Sends immediately, no 40ms coalescing |
| **`SO_BUSY_POLL`** (socket option) | Gateway TCP sockets | Kernel busy-polls NIC before sleeping |
| **Cache-line alignment** (`alignas(64)`) | Hot data structures | Eliminates false sharing |
| **Branch prediction hints** (`[[likely]]`/`[[unlikely]]`) | Engine matching logic | Helps CPU pipeline |

### 6.3 Latency Measurement

```cpp
// Embedded in every message header
struct LatencyStamps {
    uint64_t client_send_ns;       // CLOCK_MONOTONIC at client send
    uint64_t gateway_recv_ns;      // Gateway receive timestamp
    uint64_t engine_recv_ns;       // Engine receive timestamp
    uint64_t engine_done_ns;       // Engine matching complete
    uint64_t gateway_send_ns;      // Gateway sends back to client
    uint64_t client_recv_ns;       // Client receives response
};
// Total RTT = client_recv_ns - client_send_ns
// Engine processing = engine_done_ns - engine_recv_ns
```

---

## 7. Scalability Considerations

### 7.1 Horizontal Scaling

```mermaid
graph TB
    subgraph "Scaled Deployment"
        TC1["Trader Clients<br/>(100+ instances)"]
        TC2["Trader Clients<br/>(100+ instances)"]

        LB["Gateway Load Balancer<br/>(symbol-based sharding)"]

        OGW1["Order Gateway 1<br/>(symbols A-M)"]
        OGW2["Order Gateway 2<br/>(symbols N-Z)"]

        ME1["Matching Engine 1<br/>(symbols A-M)"]
        ME2["Matching Engine 2<br/>(symbols N-Z)"]

        MDP1["Market Data Publisher 1"]
        MDP2["Market Data Publisher 2"]
    end

    TC1 --> LB
    TC2 --> LB
    LB --> OGW1
    LB --> OGW2
    OGW1 --> ME1
    OGW2 --> ME2
    ME1 --> MDP1
    ME2 --> MDP2

    MDP1 -. "UDP Multicast<br/>(channel 1)" .-> TC1
    MDP1 -. "UDP Multicast<br/>(channel 1)" .-> TC2
    MDP2 -. "UDP Multicast<br/>(channel 2)" .-> TC1
    MDP2 -. "UDP Multicast<br/>(channel 2)" .-> TC2
```

### 7.2 Scaling Strategy

| Dimension | Strategy | Notes |
|---|---|---|
| **Symbols** | Shard matching engines by symbol partition | Each engine owns a disjoint set of symbols → no cross-engine coordination |
| **Clients** | Multiple gateway instances behind symbol-based router | Client connects to the gateway that owns its traded symbols |
| **Market Data** | Per-partition multicast channels | Clients subscribe only to channels for symbols they trade |
| **Engine throughput** | Vertical (faster CPU, bigger cache) | Single-threaded engine scales vertically; horizontal via symbol sharding |

### 7.3 Capacity Targets

| Metric | Target |
|---|---|
| Orders per second (per engine) | 1M+ |
| Simultaneous clients | 1,000+ |
| Symbols per engine | 10,000 |
| Market data updates/sec | 5M+ |
| Order-to-ack (p99, same host) | < 20 µs |
| Order-to-ack (p99, cross-host) | < 100 µs |

---

## 8. Process Topology & Deployment

### 8.1 Single-Host Development Layout

```
Host Machine (Linux, isolcpus=2,3,4,5)
├── Core 0: OS + misc
├── Core 1: Trader Client Simulators (multiplexed)
├── Core 2: Order Gateway (acceptor thread)     [pinned]
├── Core 3: Order Gateway (I/O thread pool)      [pinned]
├── Core 4: Matching Engine (hot path)           [pinned, isolated]
├── Core 5: Market Data Publisher                [pinned]
└── Shared memory region: /dev/shm/exchange_spsc_ring
```

### 8.2 Multi-Host Production Layout

```
┌───────────────────────┐    ┌───────────────────────┐
│  Client Host(s)       │    │  Exchange Host         │
│                       │    │                        │
│  Trader Client 1..N   │◄──►│  Order Gateway         │
│  (TCP + UDP Multicast)│    │  Matching Engine        │
│                       │    │  Market Data Publisher  │
└───────────────────────┘    └───────────────────────┘
         │                            │
         └────── 10GbE / 25GbE ───────┘
              (DPDK optional)
```

---

## 9. Proposed Project Structure

```
ExchangeSimulator/
├── CMakeLists.txt                  # Top-level CMake build
├── common/                         # Shared headers & utilities
│   ├── include/
│   │   ├── messages.h              # All message structs
│   │   ├── protocol.h              # Wire protocol helpers
│   │   ├── spsc_queue.h            # Lock-free SPSC ring buffer
│   │   ├── socket_utils.h          # Socket helper functions
│   │   ├── timestamp.h             # CLOCK_MONOTONIC helpers
│   │   └── object_pool.h           # Pre-allocated memory pool
│   └── CMakeLists.txt
├── matching_engine/
│   ├── src/
│   │   ├── main.cpp
│   │   ├── matching_engine.cpp
│   │   ├── order_book.cpp
│   │   └── price_level.cpp
│   ├── include/
│   │   ├── matching_engine.h
│   │   ├── order_book.h
│   │   └── price_level.h
│   └── CMakeLists.txt
├── order_gateway/
│   ├── src/
│   │   ├── main.cpp
│   │   ├── gateway.cpp
│   │   ├── session_manager.cpp
│   │   └── validator.cpp
│   ├── include/
│   │   ├── gateway.h
│   │   ├── session_manager.h
│   │   └── validator.h
│   └── CMakeLists.txt
├── market_data_publisher/
│   ├── src/
│   │   ├── main.cpp
│   │   ├── publisher.cpp
│   │   └── aggregator.cpp
│   ├── include/
│   │   ├── publisher.h
│   │   └── aggregator.h
│   └── CMakeLists.txt
├── trader_client/
│   ├── src/
│   │   ├── main.cpp
│   │   ├── client.cpp
│   │   └── strategy.cpp
│   ├── include/
│   │   ├── client.h
│   │   └── strategy.h
│   └── CMakeLists.txt
├── config/
│   ├── exchange.yaml               # Global config
│   └── symbols.csv                 # Symbol reference data
├── scripts/
│   ├── run_all.sh                  # Launch all components
│   └── setup_cores.sh              # CPU isolation setup
└── tests/
    ├── unit/
    │   ├── test_order_book.cpp
    │   ├── test_spsc_queue.cpp
    │   └── test_messages.cpp
    └── integration/
        └── test_order_lifecycle.cpp
```

---

## 10. Key Design Decisions Summary

| Decision | Rationale |
|---|---|
| **Single-threaded matching engine** | Determinism, no locking overhead, mirrors production exchange design (LMAX, NASDAQ) |
| **Binary protocol (no Protobuf/JSON)** | Zero serialization cost; fixed-size structs enable `memcpy`-based I/O |
| **UNIX domain sockets for Gateway↔Engine** | Same-host optimization: bypasses TCP/IP stack, ~300ns faster |
| **Shared memory SPSC for Engine→MDP** | Zero-copy, zero-syscall communication; tightest possible coupling |
| **UDP multicast for market data** | O(1) sender cost regardless of subscriber count; mirrors real exchange feeds (OPRA, ITCH) |
| **Fixed-point pricing (`int64_t × 10^8`)** | No floating-point rounding errors; deterministic across platforms |
| **Object pools over `new`/`malloc`** | Eliminates allocator latency and fragmentation on hot paths |
| **`isolcpus` + CPU pinning** | Guarantees hot threads are never preempted by OS scheduling |
| **C++20** | `std::atomic` with memory order control, `[[likely]]`/`[[unlikely]]`, concepts for type safety, `std::span` for buffer views |
| **Length-prefixed binary framing** | Simple, fast TCP stream reassembly without scanning for delimiters |
