# Benchmarks

How to build, run, and interpret each benchmark in the Exchange Simulator.

---

## Prerequisites

```bash
# Build in Release mode (benchmarks are meaningless in Debug)
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
cmake --build . -j$(nproc)
```

For best results:
```bash
# Disable frequency scaling
sudo cpupower frequency-set -g performance

# (Optional) Disable turbo boost for consistent results
echo 1 | sudo tee /sys/devices/system/cpu/intel_pstate/no_turbo
```

---

## Quick Start — Run All Benchmarks

```bash
./scripts/run_all_benchmarks.sh
```

This builds (if needed) and runs every benchmark sequentially, printing results to stdout.

---

## Individual Benchmarks

### 1. `bench_orderbook` — Order Book Micro-Latency

Measures add, cancel, modify, and match latency for the core order book.

```bash
./build/benchmarks/bench_orderbook
```

**What it does**:
- Inserts 100K+ orders at random prices
- Measures add latency (with and without matching)
- Measures cancel and modify latency
- Measures multi-level sweep latency
- Reports p50, p99, p99.9, min, max

**Example output**:
```
═══ Order Book Benchmark ═══
Add (no match):     p50=250ns  p99=450ns  p99.9=800ns
Add (with match):   p50=350ns  p99=600ns  p99.9=1.2µs
Cancel:            p50=150ns  p99=300ns  p99.9=500ns
```

---

### 2. `bench_spsc_ipc` — SPSC Queue Throughput

Measures lock-free single-producer single-consumer queue performance.

```bash
./build/benchmarks/bench_spsc_ipc
```

**What it does**:
- Producer thread writes N messages
- Consumer thread reads and timestamps each message
- Reports throughput (msg/s) and per-message latency

**Example output**:
```
═══ SPSC IPC Benchmark ═══
Messages: 10,000,000
Throughput: 25.3M msg/s
Latency:   p50=40ns  p99=120ns
```

---

### 3. `bench_disruptor` — Disruptor Pipeline Latency

Measures end-to-end latency through the full disruptor pipeline (risk → journal → route → match).

```bash
./build/benchmarks/bench_disruptor
```

**What it does**:
- Publishes events to the ring buffer
- Events flow through all pipeline stages
- Measures total pipeline traversal time per event

**Example output**:
```
═══ Disruptor Pipeline Benchmark ═══
Events: 1,000,000
Pipeline throughput: 2.1M events/s
Per-event:  p50=480ns  p99=2.1µs
```

---

### 4. `bench_event_batching` — Batched Event Processing

Measures the throughput impact of processing events in batches.

```bash
./build/benchmarks/bench_event_batching
```

**What it does**:
- Runs the pipeline with batch sizes 1, 4, 16, 64
- Reports throughput and per-event latency for each batch size

**Example output**:
```
═══ Event Batching Benchmark ═══
Batch  1:  1.0M events/s  (1000ns/event)
Batch  4:  3.0M events/s   (330ns/event)
Batch 16:  8.0M events/s   (125ns/event)
Batch 64: 12.0M events/s    (83ns/event)
```

---

### 5. `bench_shard_scaling` — Multi-Shard Throughput Scaling

Measures how throughput scales with the number of matching engine shards.

```bash
./build/benchmarks/bench_shard_scaling
```

**What it does**:
- Creates 1, 2, 4, 8 shards
- Sends orders distributed across all shards
- Measures aggregate throughput and per-shard latency

**Example output**:
```
═══ Shard Scaling Benchmark ═══
Shards  Throughput    p50      p99
  1     1.08M/s      353ns    5.6µs
  2     2.52M/s      293ns    4.6µs
  4     4.83M/s      306ns    5.0µs
  8     6.67M/s      358ns    6.2µs
```

---

### 6. `bench_sharding` — Basic Sharding Correctness

Verifies that symbol-based routing correctly distributes orders to shards.

```bash
./build/benchmarks/bench_sharding
```

---

### 7. `bench_journal` — Write-Ahead Journal Latency

Measures journal write latency with and without `fdatasync`.

```bash
./build/benchmarks/bench_journal
```

**Example output**:
```
═══ Journal Benchmark ═══
Write (no sync):    p50=200ns   p99=500ns
Write + fdatasync:  p50=1.5µs   p99=3.2µs
Throughput:         2.1M entries/s
```

---

### 8. `bench_replay_validation` — Deterministic Replay

Validates that replaying a journal produces bit-identical execution reports.

```bash
./build/benchmarks/bench_replay_validation
```

**What it does**:
- Runs a sequence of orders through the pipeline, recording to a journal
- Replays the journal and compares output
- Reports replay throughput and correctness

**Example output**:
```
═══ Replay Validation Benchmark ═══
Events recorded:   100,000
Events replayed:   100,000
Output match:      PASS (bit-identical)
Replay throughput: 5.2M events/s
```

---

### 9. `bench_numa_locality` — NUMA Memory Access Impact

Measures the performance impact of local vs. remote NUMA node memory access.

```bash
./build/benchmarks/bench_numa_locality
```

> **Note**: This benchmark is most meaningful on multi-socket NUMA systems. On single-socket machines it will show minimal difference.

---

### 10. `bench_e2e` — Full End-to-End System Benchmark

Runs the entire exchange (gateway + engine + publisher) with multiple simulated traders.

```bash
./build/benchmarks/bench_e2e
```

**What it does**:
- Launches N simulated traders over TCP
- Each trader sends M orders
- Measures aggregate throughput and round-trip latency

---

## Profiling

### CPU Profiling with `perf`

```bash
# Profile the matching engine
./scripts/profile_engine.sh

# Profile a specific benchmark
./scripts/profile_benchmark.sh
```

### Generate Flamegraphs

```bash
# Record
perf record -g -o perf.data ./build/benchmarks/bench_orderbook

# Generate flamegraph (requires FlameGraph tools)
perf script -i perf.data | stackcollapse-perf.pl | flamegraph.pl > flamegraph.svg
```

---

## Interpreting Results

### What Affects Benchmark Numbers

| Factor | Impact | Mitigation |
|---|---|---|
| CPU frequency scaling | Up to 2x variance | Use `cpupower frequency-set -g performance` |
| Turbo boost | 10–30% variance | Disable for consistent results |
| System load | Unpredictable jitter | Run on idle system |
| NUMA topology | 30–40% on remote node | Use NUMA-aware allocation |
| Kernel version | Minor variance | Use kernel 5.x+ |
| Compiler version | 5–15% variance | GCC 12+ or Clang 15+ recommended |

### Reading Latency Percentiles

- **p50 (median)**: The "typical" operation latency
- **p99**: 1 in 100 operations is slower than this — important for tail latency SLAs
- **p99.9**: 1 in 1000 — shows worst-case behavior from cache misses, TLB misses, or OS interrupts
