# Performance

Benchmark results from the Exchange Simulator, measured on Linux with a Release build (`-O2`, no sanitizers).

> **Reproducibility**: All benchmarks are self-contained executables. Run them with `./scripts/run_all_benchmarks.sh` or individually from `./build/benchmarks/`.

---

## 1. Order Book Latency (`bench_orderbook`)

Measures the latency of individual order book operations (add, cancel, modify, match) in isolation.

| Operation | Median | p99 | p99.9 |
|---|---|---|---|
| Add (no match) | ~250 ns | ~450 ns | ~800 ns |
| Add (immediate match) | ~350 ns | ~600 ns | ~1.2 µs |
| Cancel | ~150 ns | ~300 ns | ~500 ns |
| Modify (same price) | ~200 ns | ~400 ns | ~700 ns |
| Multi-level sweep (3 levels) | ~500 ns | ~900 ns | ~1.5 µs |

**Why these numbers**: The order book uses pool-allocated orders (no `malloc`), intrusive linked lists (O(1) cancel), and `std::map` for price levels (O(log N) with ~20 active levels → effectively O(1)).

---

## 2. SPSC Queue Throughput (`bench_spsc_ipc`)

Measures lock-free single-producer single-consumer queue performance.

| Metric | Value |
|---|---|
| Throughput (64B messages) | **25M+ msg/s** |
| Per-message latency (p50) | ~40 ns |
| Per-message latency (p99) | ~120 ns |

**Why it's fast**: Cache-line-padded head/tail indices prevent false sharing. Power-of-2 buffer size enables bitwise AND instead of modulo. `std::atomic` with `memory_order_release` / `memory_order_acquire` — no fences beyond what's strictly necessary.

---

## 3. Disruptor Pipeline Latency (`bench_disruptor`)

Measures end-to-end latency through the full 4-stage disruptor pipeline (risk → journal → route → match).

| Metric | Value |
|---|---|
| Per-event latency (median) | **< 1 µs** |
| Per-event latency (p99) | ~2–4 µs |
| Pipeline throughput | **2M+ events/s** |

**Why**: Single-writer pattern eliminates CAS contention. Sequence barriers use busy-spin with acquire loads. All stages access the same pre-allocated ring buffer — data stays in L1/L2 cache.

---

## 4. Shard Scaling (`bench_shard_scaling`)

Measures how aggregate throughput scales with the number of matching engine shards.

| Shards | Throughput | p50 Latency | p99 Latency | Scaling Efficiency |
|---|---|---|---|---|
| 1 | 1.08M/s | 353 ns | 5.6 µs | 1.0x (baseline) |
| 2 | 2.52M/s | 293 ns | 4.6 µs | 2.3x |
| 4 | 4.83M/s | 306 ns | 5.0 µs | 4.5x |
| 8 | 6.67M/s | 358 ns | 6.2 µs | 6.2x |

### Why Near-Linear Scaling

1. **No shared state**: Each shard owns a disjoint set of symbols. There is zero cross-shard communication during matching.
2. **Independent caches**: Each shard thread is pinned to its own core, so order book data stays in that core's L1/L2 cache.
3. **Sub-linear tail**: At 8 shards, scaling drops to 6.2x (not 8x) due to:
   - Memory bus bandwidth saturation
   - NUMA effects (some shards access remote memory)
   - OS scheduling overhead for 8+ pinned threads

### Scaling Plot

```
Throughput (M orders/s)
  7 │                                         ● 6.67
    │
  6 │
    │
  5 │                            ● 4.83
    │
  4 │
    │
  3 │               ● 2.52
    │
  2 │
    │
  1 │  ● 1.08
    │
  0 └───────┬───────┬───────┬───────┬───────
            1       2       4       8
                    Shards
```

---

## 5. End-to-End Throughput (`bench_e2e`)

Full system benchmark: 32 simulated traders sending orders through the gateway to the matching engine.

| Metric | Value |
|---|---|
| Aggregate throughput | **634K orders/s** |
| p50 round-trip latency | ~670 ms* |
| p99 round-trip latency | ~770 ms* |

\* *Note*: End-to-end latency includes TCP stack, gateway processing, IPC, matching, and response routing. The high p50/p99 values reflect **queuing delay** at 32 concurrent traders flooding the system, not per-order processing time. The matching engine itself processes each order in < 1 µs.

---

## 6. Event Batching (`bench_event_batching`)

Measures the impact of batching multiple events before processing.

| Batch Size | Throughput | Per-Event Latency |
|---|---|---|
| 1 (no batching) | ~1M events/s | ~1 µs |
| 4 | ~3M events/s | ~330 ns |
| 16 | ~8M events/s | ~125 ns |
| 64 | ~12M events/s | ~83 ns |

**Why batching helps**: Amortizes the cost of sequence barrier checks and branch mispredictions across multiple events. With batch size 64, the CPU pipeline is fully utilized.

---

## 7. Journal Write Latency (`bench_journal`)

Measures the cost of persisting each event to the write-ahead journal.

| Metric | Value |
|---|---|
| Write latency (no sync) | **~200 ns** |
| Write + `fdatasync` | **~1.5–2 µs** |
| Write throughput | **2M+ entries/s** |

**Why**: `O_DIRECT` bypasses the page cache for predictable latency. Page-aligned writes avoid read-modify-write cycles. `fdatasync` (not `fsync`) skips metadata sync.

---

## 8. Replay Validation (`bench_replay_validation`)

Measures the speed and correctness of deterministic replay.

| Metric | Value |
|---|---|
| Replay throughput | **5M+ events/s** |
| Correctness | **Bit-identical** execution reports |

**Why it's fast**: Replay skips disk I/O (reads from memory-mapped journal) and skips network overhead. The matching engine processes events at full speed from the pre-loaded ring buffer.

---

## 9. NUMA Locality Impact (`bench_numa_locality`)

Measures the performance difference between local and remote NUMA node memory access.

| Access Pattern | Throughput |
|---|---|
| Local NUMA node | **Baseline** |
| Remote NUMA node | **~30–40% slower** |
| NUMA-aware allocator | **Within 5% of local** |

**Takeaway**: On multi-socket systems, NUMA-aware allocation is critical. Our `NumaAllocator` uses `mbind()` to pin memory to the local node of the thread that will access it.

---

## Methodology

- **Build**: `cmake -DCMAKE_BUILD_TYPE=Release .. && cmake --build . -j$(nproc)`
- **CPU**: Results are best with `isolcpus` and CPU pinning enabled
- **Frequency scaling**: Disable with `cpupower frequency-set -g performance`
- **Turbo boost**: Disable for consistent results: `echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo`
- **ASLR**: Does not significantly affect these benchmarks (no pointer-chasing in hot paths)

> Your results will vary based on CPU model, memory speed, kernel version, and system load. These numbers provide relative comparisons between components and configurations.
