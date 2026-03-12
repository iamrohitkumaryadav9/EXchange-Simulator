# Architecture

This document explains the system design of the Exchange Simulator, focusing on the **why** behind each architectural decision.

---

## System Overview

The exchange simulator is a distributed system of four independent Linux processes that together model the core infrastructure of a production electronic exchange.

```
Trader Clients (N)  ──TCP──►  Order Gateway  ──IPC──►  Disruptor Ring
                                                            │
                              ┌──────────────────────────────┤
                              ▼              ▼               ▼
                         Risk Stage    Journal Stage    Routing Stage
                                                            │
                              ┌──────────────────────────────┤
                              ▼              ▼               ▼
                         Shard 0         Shard 1    ...  Shard N
                       (Matching)      (Matching)      (Matching)
                              │              │               │
                              └──────────────┼───────────────┘
                                             ▼
                                   Market Data Publisher
                                     (UDP Multicast)
```

---

## 1. Event-Driven Pipeline (LMAX Disruptor Pattern)

### The Problem

Traditional exchange architectures use thread-per-stage with shared queues. This causes:
- Lock contention on shared queues
- Cache invalidation from cross-thread communication
- Non-deterministic execution order

### Our Solution

We implement the **LMAX Disruptor pattern**: a single pre-allocated ring buffer where one producer publishes events and multiple consumers process them via **sequence barriers**.

```
Gateway Producer
      │
      ▼  (publishes to slot N)
╔═══════════════════════════════════════════╗
║  Event Ring Buffer (power-of-2 slots)     ║
║  [slot 0] [slot 1] [slot 2] ... [slot N]  ║
╚═══════════════════════════════════════════╝
      │                    │
      ▼                    ▼
 Risk Stage ──barrier──► Journal Stage ──barrier──► Routing Stage
 (seq <= N)               (seq <= N)                (seq <= N)
```

### Design Tradeoffs

| Choice | Alternative | Why we chose this |
|---|---|---|
| Single-writer ring buffer | Multi-producer queue (MPMC) | Eliminates CAS contention; single writer is the gateway |
| Sequence barriers | Condition variables | Busy-spin with `std::atomic` acquire/release is ~100x lower latency |
| Pre-allocated slots | Dynamic allocation | Zero `malloc` on the critical path; predictable cache behavior |
| Power-of-2 buffer size | Arbitrary size | Enables bitwise AND for index wrap-around (avoids modulo) |

### Key Files

- `shared_protocol/include/event_ring_buffer.h` — Ring buffer data structure
- `shared_protocol/include/sequence_barrier.h` — Sequence barrier implementation
- `shared_protocol/include/pipeline_stage.h` — Base stage abstraction
- `shared_protocol/include/disruptor_pipeline.h` — Pipeline orchestrator

---

## 2. Symbol Sharding

### The Problem

A single matching engine thread can process ~1M orders/sec. For higher throughput, we need parallelism — but matching engines must be single-threaded for determinism.

### Our Solution

**Shard by symbol**: each matching engine shard owns a disjoint set of symbols. Orders for symbol S always go to shard `hash(S) % N_SHARDS`. This gives us:

- Linear throughput scaling (1 shard = 1M/s, 8 shards = 6.67M/s)
- No cross-shard coordination (each shard is independently deterministic)
- No locks (each shard has its own thread)

```
Symbol Router (Routing Stage)
     │
     ├── symbol_id % N == 0 ──► Shard 0 (own thread, own order books)
     ├── symbol_id % N == 1 ──► Shard 1
     ├── symbol_id % N == 2 ──► Shard 2
     └── ...                 ──► Shard N-1
```

### Design Tradeoffs

| Choice | Alternative | Why we chose this |
|---|---|---|
| Hash-based routing | Range-based partitioning | Even distribution regardless of symbol activity patterns |
| Per-shard IPC queue | Shared queue with shard_id tag | No contention between shards on dequeue |
| Per-shard thread | Per-shard process | Lower IPC overhead; shared address space for ring buffer |

### Key Files

- `shared_protocol/include/shard_config.h` — Shard count and routing
- `shared_protocol/include/sharded_ipc.h` — Per-shard IPC queues
- `matching_engine/include/shard_manager.h` — Shard lifecycle management
- `matching_engine/include/matching_engine_shard.h` — Per-shard engine

---

## 3. Matching Engine Data Structures

### Order Book

The order book is the most latency-sensitive data structure. Every nanosecond matters.

```
Order Book (per symbol)
│
├── Bids: std::map<int64_t, PriceLevel, std::greater<>>
│         (sorted highest-first for best bid)
│
└── Asks: std::map<int64_t, PriceLevel, std::less<>>
          (sorted lowest-first for best ask)

PriceLevel
├── price: int64_t (fixed-point × 10^8)
├── total_qty: uint32_t
├── order_count: uint32_t
└── orders: intrusive doubly-linked list
            head ←→ [Order A] ←→ [Order B] ←→ [Order C] ←→ tail
```

### Design Tradeoffs

| Choice | Alternative | Why we chose this |
|---|---|---|
| `std::map` for price levels | Sorted array / skip list | O(log N) insert/delete with iterator stability; real-world books have ~20 active levels so log N is small |
| Intrusive linked list for orders | `std::deque` / `std::list` | O(1) cancel (pointer-based removal), no allocator calls, better cache locality |
| Pool allocator for orders | `new` / `malloc` | Zero allocation latency; pre-allocated slab avoids fragmentation |
| Fixed-point prices (`int64_t × 10^8`) | `double` / `decimal128` | No floating-point rounding; bitwise-exact matching across platforms |

### Key Files

- `matching_engine/include/order_book.h` — Order book with pool allocation
- `matching_engine/src/order_book.cpp` — Matching algorithm

---

## 4. Risk Engine

### Design

Pre-trade risk checks run **before** the order reaches the matching engine, inside the disruptor pipeline's Risk Stage.

```
Risk Check Pipeline:
  1. Account exists?
  2. Position limit check (long/short exposure per symbol)
  3. Notional limit check (price × quantity vs. account limit)
  4. Order rate check (orders/sec)

If any check fails → RiskRejectReason != NONE → order is dropped before matching
```

### Design Tradeoffs

| Choice | Alternative | Why we chose this |
|---|---|---|
| Lock-free per-account arrays | Shared hash map with mutex | No contention; accounts are pre-registered with known max |
| Check before matching | Check at gateway | Catches risk violations closer to the engine; gateway checks are coarser |
| Atomic position updates | Per-thread position copies | Consistent view even if risk stage runs on gateway thread |

### Key Files

- `shared_protocol/include/risk_engine.h` — Risk check logic
- `shared_protocol/include/risk_stage.h` — Pipeline stage wrapper

---

## 5. Write-Ahead Journal

### Design

Every order event is persisted to disk **before** it reaches the matching engine. This enables crash recovery and deterministic replay.

```
Event Flow:
  Gateway → Ring Buffer → Journal Stage (write to disk) → Matching Stage

Journal File Format:
  [JournalHeader][Entry 0][Entry 1]...[Entry N]

  JournalHeader:
    magic: 0x4A524E4C ("JRNL")
    version: 1
    created_ns: timestamp

  Entry:
    seq_num: uint64_t
    timestamp_ns: uint64_t
    msg_type: uint16_t
    shard_id: uint16_t
    payload_len: uint16_t
    payload: [bytes]
```

### Design Tradeoffs

| Choice | Alternative | Why we chose this |
|---|---|---|
| `O_DIRECT` + page-aligned writes | Buffered I/O (`fwrite`) | Bypasses page cache; predictable write latency |
| `fdatasync` (not `fsync`) | `fsync` | Skips metadata sync; ~30% faster on ext4 |
| Separate journal stage | Inline journaling in matching engine | Matching engine stays pure compute; journal I/O is decoupled |

### Key Files

- `shared_protocol/include/journal.h` — Journal writer/reader
- `shared_protocol/include/journal_stage.h` — Pipeline stage wrapper

---

## 6. Deterministic Replay

### Design

The replay pipeline reads a journal file and re-executes every event through the matching engine, in the exact same order. This is used for:

1. **Crash recovery** — replay from last checkpoint
2. **Debugging** — reproduce a specific sequence of events
3. **Compliance** — prove that the engine processed events correctly

### Replay Guarantee

If the matching engine is deterministic (same input → same output), then replaying the journal produces **bit-identical** execution reports. We verify this with `bench_replay_validation`.

```
Replay Pipeline:
  Journal File → Journal Reader → Event Ring → Matching Stages → Verify Output
```

### Key Files

- `shared_protocol/include/replay_pipeline.h` — Replay orchestrator
- `shared_protocol/include/replay_config.h` — Replay configuration
- `benchmarks/bench_replay_validation.cpp` — Correctness validation

---

## 7. Network Transport

### Transport Matrix

| Link | Transport | Latency Target | Why |
|---|---|---|---|
| Client ↔ Gateway | TCP (`SO_NODELAY`) | < 10 µs | Reliable delivery required for orders |
| Gateway ↔ Engine | UNIX domain socket / SHM | < 1 µs | Same-host; avoids TCP/IP stack overhead |
| Engine → MDP | SPSC ring buffer (shared memory) | < 500 ns | Zero-copy, zero-syscall |
| MDP → Clients | UDP multicast | < 5 µs | O(1) send to all subscribers |

### Wire Protocol

All messages are **flat binary structs** with `#pragma pack(1)`:
- No serialization overhead (zero-copy `reinterpret_cast`)
- Fixed sizes validated at compile time with `static_assert`
- 20-byte `MessageHeader` with type, length, sequence number, and nanosecond timestamp

### Optional Kernel Bypass

The system supports:
- **io_uring**: Batch submission of I/O operations; avoids syscall-per-operation overhead
- **DPDK**: User-space NIC driver; bypasses kernel entirely for network I/O

Enable with `-DEXCHANGE_USE_IOURING=ON` or `-DEXCHANGE_USE_DPDK=ON`.

---

## 8. Memory & CPU Optimization

| Technique | Where Applied | Benefit |
|---|---|---|
| CPU pinning (`sched_setaffinity`) | Engine, gateway I/O threads | Eliminates context switch jitter |
| `isolcpus` kernel parameter | Engine core | OS scheduler never runs on this core |
| Huge pages (`MAP_HUGETLB`) | Ring buffers, order book pools | Reduces TLB misses |
| NUMA-aware allocation (`mbind`) | Per-shard data | Ensures memory is on the local NUMA node |
| Cache-line alignment (`alignas(64)`) | Hot atomics, ring buffer slots | Eliminates false sharing |
| `[[likely]]` / `[[unlikely]]` | Matching loop branches | Helps CPU branch predictor |
| `SO_BUSY_POLL` | Gateway TCP sockets | Kernel busy-polls NIC before sleeping |

---

## 9. Component Summary

| Component | Binary | Thread Model | Critical Path Latency |
|---|---|---|---|
| Matching Engine | `matching_engine` | Single-threaded per shard (pinned) | **< 1 µs** per order |
| Order Gateway | `order_gateway` | 1 acceptor + N I/O threads (epoll) | **< 5 µs** validation |
| Market Data Publisher | `market_data_publisher` | Single-threaded consumer | **< 2 µs** aggregate + multicast |
| Trader Client | `trader_client` | Single-threaded per instance | N/A (not latency-critical) |
