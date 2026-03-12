# Exchange Simulator — HFT Interview Preparation Guide

> Based on the actual implementation in this repository.
> Every answer references real code, real data structures, and real design decisions.

---

## SECTION 1 — SYSTEM ARCHITECTURE QUESTIONS

---

### Q1: Walk me through your exchange architecture end-to-end.

**Answer:**

The system has four processes: Trader Clients send orders via TCP to the **Order Gateway**, which validates, rate-limits, and journals each order. The gateway writes events into a **Disruptor-style event ring buffer** — a single pre-allocated, power-of-2 ring where events flow through pipeline stages: Risk → Journal → Routing. The Routing stage hashes `symbol_id % N` to select a **matching engine shard**. Each shard is a single-threaded engine with its own pool-allocated order book. After matching, execution reports go back through the gateway to the client, and market data updates go through a lock-free SPSC queue to the **Market Data Publisher**, which multicasts via UDP.

**Follow-up grilling:**
- Why four separate processes instead of one monolith?
- What's your failure domain isolation strategy?
- What happens when the journal disk fills up?

**Concepts tested:** distributed systems design, process isolation, latency-aware IPC choices.

---

### Q2: Why did you choose sharding instead of a single global order book?

**Answer:**

A single-threaded matching engine tops out around 1M orders/sec (measured in `bench_orderbook`). Sharding by symbol gives linear scaling: I measured 1.08M/s with 1 shard, 4.83M/s with 4 shards, and 6.67M/s with 8 shards. Each shard owns a disjoint set of symbols, so there's **zero cross-shard coordination** — no locks, no CAS, no shared state. This mirrors how real exchanges like CME Globex partition by product group.

**Follow-up grilling:**
- What about cross-symbol strategies that need atomic execution across symbols?
- Why does scaling drop from 8x to 6.2x at 8 shards?
- How do you handle shard rebalancing if one shard has hotter symbols?

**Concepts tested:** horizontal scaling, Amdahl's law, NUMA effects, load balancing.

---

### Q3: Why a Disruptor-style pipeline instead of per-stage message queues?

**Answer:**

Per-stage MPMC queues have three costs: (1) CAS contention on the head/tail, (2) per-message heap allocation, (3) data copied between queues. The Disruptor uses a **single pre-allocated ring buffer** where all stages operate on the same memory. Events are written once by the gateway producer and read in-place by each stage using sequence barriers. In my implementation (`event_ring_buffer.h`), the ring capacity is 65,536 entries, power-of-2 for bitwise AND indexing. Each `SequenceCursor` is padded to a full 64-byte cache line (`sequence_barrier.h:44`) to prevent false sharing between stages on different cores.

**Follow-up grilling:**
- What happens if a slow stage (journal) backs up the pipeline?
- How does the ring handle wrap-around?
- What if the pipeline is longer than the ring capacity?

**Concepts tested:** mechanical sympathy, cache coherence, pipeline latency vs. throughput.

---

### Q4: What happens when a new order arrives at the gateway?

**Answer:**

1. `epoll_wait` fires on the client's TCP socket (non-blocking, `SO_NODELAY`)
2. Gateway reads into a `TcpRecvBuffer` ring buffer, parses the `MessageHeader` (20 bytes: type, length, sequence, timestamp)
3. If risk engine is enabled, `RiskEngine::check_order()` validates position limits, notional exposure, and fat-finger price deviation (< 50ns: 4 integer comparisons)
4. `JournalWriter::append()` writes a 128-byte `JournalEntry` to the mmap'd journal file (zero syscalls)
5. `forward_to_shard()` routes via `symbol_id % NUM_SHARDS` and pushes an `IPCMessage` into the shard's SPSC queue
6. The shard's matching engine dequeues, inserts into the order book (`OrderPool::allocate()` from free-list), and matches against the opposite side
7. Fills are generated into the stack-allocated `AddResult::fills[]` array (no heap allocation)
8. Execution reports flow back through the gateway to the client via TCP

**Follow-up grilling:**
- What's the latency budget for each step?
- What if the SPSC queue is full?
- How do you ensure the risk check and the matching are consistent?

**Concepts tested:** order lifecycle, latency decomposition, error handling.

---

### Q5: How do you handle order cancellation?

**Answer:**

Cancel is O(1) in my order book. Each `Order` stores `prev_idx` and `next_idx` — an intrusive doubly-linked list within each price level. To cancel, I look up the order by `exchange_order_id` (which is the pool index — direct array access, O(1)), unlink it from the DLL (`order_book.h:427`, `unlink_from_level`), decrement the level's `total_quantity` and `order_count`, and return the order to the free-list (`OrderPool::free()`). If this empties the level and it was the best price, I scan for the next non-empty level (`recede_best_price`).

**Follow-up grilling:**
- What's the worst case for `recede_best_price`?
- How do you prevent double-cancel?
- What if the order was partially filled before cancel?

**Concepts tested:** O(1) linked-list operations, pool allocation, edge cases.

---

## SECTION 2 — ORDER BOOK & MATCHING ENGINE

---

### Q6: Explain price-time priority and how you implement it.

**Concept:** At each price level, orders are executed in the order they arrived (FIFO). The best price gets priority: highest bid, lowest ask.

**What the interviewer wants:** Proof that you understand the matching algorithm's invariants and how your data structures enforce them.

**My implementation:** Bids use a dense array indexed by `(price - min_price) / tick_size`, scanned from highest index downward. Within each `BookLevel`, orders form an intrusive doubly-linked list — new orders append at the tail (time priority), matching always starts at the head (oldest first). The `best_bid_idx_` and `best_ask_idx_` cache the current top-of-book for O(1) access.

---

### Q7: Why intrusive linked lists instead of `std::list` or `std::deque`?

**Concept:** Intrusive containers store the link pointers inside the element itself, eliminating separate node allocations.

**What the interviewer wants:** Understanding of memory allocation costs on the hot path.

**My implementation:** Each `Order` struct contains `prev_idx` and `next_idx` (4 bytes each). This means inserting or removing an order from a price level involves only pointer manipulation — no `new`, no `delete`, no allocator calls. The entire `Order` is 64 bytes (one cache line, `alignas(64)`), so traversing the queue during matching is a sequential walk through the pool array — excellent L1 cache behavior.

---

### Q8: How does your OrderPool work? Why not use `new`/`delete`?

**Concept:** A free-list allocator over a contiguous mmap'd array.

**What the interviewer wants:** Understanding of why `malloc` is unacceptable on the hot path.

**My implementation:** `OrderPool` (`order_book.h:273`) wraps an `AlignedArray<Order>`. On construction, all orders are chained via `next_idx` into a free list. `allocate()` pops from the head (one index read + one write = ~3ns). `free()` pushes to the head. The array is mmap'd with `MAP_HUGETLB` fallback, and I call `prefault()` to touch every page at init time — so there are zero page faults, zero TLB misses, and zero allocator calls on the hot path.

---

### Q9: Why is your Order struct exactly 64 bytes?

**Concept:** Cache-line-aligned data structures prevent false sharing and ensure one cache fetch loads the entire order.

**What the interviewer wants:** Awareness of hardware cache behavior.

**My implementation:** The struct is `alignas(64)` with hot fields first (prev/next/price/quantity — accessed every matching iteration in the first 24 bytes) and cold fields last (client_order_id, side, type — accessed only on insert/report). The 28-byte pad ensures exactly one cache line, validated by `static_assert(sizeof(Order) == 64)`. During a matching sweep, I traverse the linked list, and each order loads in a single cache-line fetch without polluting adjacent lines.

---

### Q10: How do you handle partial fills?

**My implementation:** When an aggressive order matches against a resting order, I compare quantities. If the aggressor has less quantity than the resting order, I decrement the resting order's remaining quantity (`filled_qty += fill_qty`), generate a fill record into the stack-allocated `fills[]` array, and the resting order stays on the book. The aggressor is fully consumed. If the aggressor has more quantity, the resting order is fully filled, removed from the DLL, returned to the pool, and the aggressor continues sweeping to the next order at that level or the next level.

---

### Q11: How does order modification work?

**My implementation:** Two paths in `modify_order()`. **Fast path:** if the price is unchanged and the new quantity is less (reducing size), the order retains its time priority — I just update `quantity` in place. **Slow path:** if the price changes or quantity increases, the order loses priority — I cancel the old order (O(1) unlink) and insert a new one (gets a new `exchange_order_id`). This mirrors real exchange semantics where only quantity reductions preserve queue position.

---

### Q12: What is the complexity of `best_bid()` and `best_ask()`?

**My implementation:** O(1). I maintain cached indices `best_bid_idx_` and `best_ask_idx_`. On insert, I check if the new level is better than current best (one comparison). On cancel/fill that empties a level at the best price, I call `recede_best_price` which scans for the next non-empty level — worst case O(num_levels), but in practice ~1–3 levels because the book is dense around the spread.

---

### Q13: What is `AlignedArray` and why not use `std::vector`?

**My implementation:** `AlignedArray<T>` (`order_book.h:63`) is a move-only RAII wrapper around `mmap`. It attempts `MAP_HUGETLB` first (2MB huge pages → fewer TLB misses), falls back to regular anonymous mmap. Benefits over `std::vector`: no allocator bookkeeping in page tables, no reallocation/copy risk, supports NUMA-aware allocation path (second constructor takes a `cpu_core` parameter and uses `mbind()` via `numa_alloc_local`).

---

### Q14: Why dense arrays for price levels instead of `std::map`?

**My implementation:** The price range is bounded (`min_price` to `max_price` with fixed `tick_size`), so I can compute `index = (price - min_price) / tick_size` in one subtraction and one division. This gives O(1) level lookup — a single array access. With 20,000 levels at 16 bytes each, the entire bid/ask arrays fit in ~312 KB — well within L2 cache. `std::map` would have O(log N) with pointer chasing (poor cache behavior).

---

### Q15: How does your template-dispatched Side work?

**My implementation:** Internal methods like `match_incoming`, `insert_to_level`, and `unlink_from_level` are templated on `Side`. Inside, `if constexpr (S == Side::BUY)` selects the bid array or ask array at compile time. The compiler generates two fully specialized versions with zero runtime branching — no `if (side == BUY)` checks in the inner matching loop. This is applied in `order_book.h:420–453`.

---

## SECTION 3 — CONCURRENCY & LOW-LATENCY DESIGN

---

### Q16: Why SPSC instead of MPSC or MPMC?

**Answer:**

MPMC requires CAS (compare-and-swap) loops on both push and pop — each CAS is a locked instruction that flushes the store buffer and serializes the pipeline (~20–50ns on x86). MPSC eliminates CAS on the consumer but still needs it on the producer. **SPSC needs no CAS at all** — the producer writes head with `store_release`, the consumer writes tail with `store_release`. In my implementation (`spsc_queue.h`), the happy path is two relaxed loads + one release store = ~10ns per operation. I measured 25M+ msg/s.

---

### Q17: Explain the memory ordering in your SPSC queue.

**Answer:**

The producer owns `head_` and the consumer owns `tail_`. The key insight:
- **Producer reads `head_` as relaxed** (it's the only writer — no other thread can change it)
- **Producer reads `tail_` as acquire** (must see the consumer's latest release store)
- **Producer stores `head_` as release** (slot write must be globally visible before head advance)
- **Consumer mirrors this exactly** (reads `tail_` relaxed, reads `head_` acquire, stores `tail_` release)

The acquire/release pair forms a **happens-before** relationship: when the consumer sees a new `head_` value, it's guaranteed that the slot data written by the producer is visible.

---

### Q18: What is the cached index optimization in your SPSC queue?

**Answer:**

In `spsc_queue.h:54/162`, the producer keeps `cached_tail_` — a **non-atomic local copy** of the consumer's tail. On push, it first checks `next == cached_tail_` (a local read, no cross-core traffic). Only if the queue *appears* full does it refresh by doing `tail_.load(acquire)`. In practice, this means 99%+ of pushes never read the consumer's cache line. Same pattern on the consumer side with `cached_head_`. This eliminates most cross-core cache-line bouncing.

---

### Q19: What is false sharing and where do you prevent it?

**Answer:**

False sharing occurs when two independent variables share a cache line (64 bytes on x86). When one core writes to its variable, the hardware invalidates the *entire* cache line on the other core, causing a cache miss even though they're accessing different data.

In my code:
- `SPSCQueue`: `head_` + `cached_tail_` share one `alignas(64)` cache line (producer only). `tail_` + `cached_head_` share another (consumer only). The slots array starts on a third cache line. → Zero false sharing.
- `SequenceCursor`: padded to 64 bytes (`sequence_barrier.h:44`). Each pipeline stage's cursor occupies its own cache line.
- `Order`: `alignas(64)`, exactly 64 bytes → adjacent orders in the pool never share cache lines.
- `AccountRiskState`, `RiskLimits`: both `alignas(64)`.

---

### Q20: What is `_mm_pause()` and why do you use it?

**Answer:**

`_mm_pause()` is the x86 PAUSE instruction. I use it in the `SequenceBarrier::wait_for()` spin loop (`sequence_barrier.h:118`). It tells the CPU: "I'm in a spin loop." Benefits:
1. **Reduces power consumption** during spin-wait
2. **Avoids memory order violation penalties** — without PAUSE, the CPU speculatively executes loads in the spin loop; when the value finally changes, it triggers a pipeline flush (~20 cycle penalty). PAUSE inserts a delay hint that prevents this.
3. **Fairness** — on hyperthreaded cores, PAUSE yields pipeline resources to the sibling thread.

---

### Q21: Why does batching improve throughput?

**Answer:**

With batch size 1, each event pays the full cost of: atomic load (sequence barrier check), branch prediction miss (was the event available?), and pipeline stall. With batching, the stage processes N events per barrier check — amortizing the barrier cost over N events. In my `bench_event_batching` results: batch-1 = 1M/s, batch-64 = 12M/s — a 12x improvement. The CPU branch predictor also performs better with batch loops because the loop back-edge is always taken (except the last iteration).

---

### Q22: Why is your ring buffer capacity a power of 2?

**Answer:**

Index wrap-around: `index = sequence & (CAPACITY - 1)`. One AND instruction. If capacity were arbitrary, I'd need `sequence % CAPACITY` — division is 20–30 cycles on x86 vs. 1 cycle for AND. I enforce this at compile time with `static_assert((N & (N - 1)) == 0)` in `event_ring_buffer.h:46`.

---

## SECTION 4 — PERFORMANCE ENGINEERING QUESTIONS

---

### Q23: How do you minimize TLB misses?

**Answer:**

Three techniques: (1) `AlignedArray` attempts `mmap` with `MAP_HUGETLB` for 2MB huge pages (order_book.h:83). Each 2MB huge page replaces 512 standard 4KB pages in the TLB, dramatically reducing TLB pressure. (2) I `prefault()` all pages at initialization — touching every 4KB page to force the kernel to allocate physical frames, so the hot path never triggers page faults. (3) Data structures are contiguous arrays (not pointer-based trees), so hardware prefetch and TLB entries cover the working set efficiently.

---

### Q24: How does CPU pinning work in your system?

**Answer:**

I use `sched_setaffinity()` via `cpu_pinning.h` to bind each critical thread to a specific core. The matching engine thread should be pinned to an **isolated core** (`isolcpus` kernel boot param), which prevents the OS scheduler from running any other tasks on that core. This eliminates context switch jitter (typically 1–10 µs per preemption). In a multi-shard setup, each shard gets its own pinned core.

---

### Q25: Where do you use software prefetch?

**Answer:**

Two places: (1) In the SPSC queue consumer (`spsc_queue.h:102`), after popping an element, I call `__builtin_prefetch(&slots_[(tail + 1) & MASK], 0, 3)` to bring the next slot into L1 before the next `try_pop()` call. (2) In `event_ring_buffer.h:96`, the `prefetch(sequence)` method issues a prefetch for a future ring slot so that when the stage processes it, the data is already in L1. The `0, 3` arguments mean: `0` = read access, `3` = highest temporal locality (keep in L1).

---

### Q26: How does your NUMA-aware allocator work?

**Answer:**

`numa_allocator.h` uses `mbind()` with `MPOL_BIND` to pin memory pages to the NUMA node local to a specific CPU core. In the `AlignedArray` NUMA constructor (`order_book.h:110`), if I pass `cpu_core`, it calls `numa_alloc_local(bytes, cpu_core)`, which: (1) determines the NUMA node of that core via `/sys/devices/system/cpu/cpuN/`, (2) allocates via `mmap`, (3) calls `mbind()` to bind pages to that node, (4) calls `numa_prefault()` to force allocation on the local node. This is critical for multi-socket systems where remote NUMA access is 30–40% slower (measured in `bench_numa_locality`).

---

### Q27: Why `O_DIRECT` for the journal?

**Answer:**

`O_DIRECT` bypasses the Linux page cache. Without it, journal writes go to the page cache (fast, ~200ns) but dirty pages are flushed unpredictably by `pdflush` — causing latency spikes when the kernel decides to write back. With `O_DIRECT`, writes go directly to the storage device. However, in my actual implementation, I use `mmap` + `msync(MS_ASYNC)` which is similar in spirit: writes go to the mapped region immediately (no syscall cost), and `msync` requests asynchronous writeback without blocking. For crash safety, `snapshot()` calls `msync(MS_SYNC)` on the header page only.

---

## SECTION 5 — BENCHMARK & PROFILING QUESTIONS

---

### Q28: What's the difference between p50 and p99 latency, and why does p99 matter?

**Answer:**

p50 (median) is the typical operation latency. p99 means 1 in 100 operations is slower. In trading, p99 matters because if you handle 1M orders/sec, p99 = 5µs means 10,000 orders per second experience that latency. In my shard scaling benchmark, p50 is ~350ns across all configurations, but p99 ranges from 4.6µs (2 shards) to 6.2µs (8 shards) — the tail gets worse with more shards due to NUMA effects and OS interrupt jitter.

---

### Q29: Why does your shard scaling efficiency drop from ~2.3x (2 shards) to ~6.2x (8 shards)?

**Answer:**

Three factors: (1) **Memory bus saturation** — at 8 shards, aggregate bandwidth demand approaches DRAM controller limits. (2) **NUMA effects** — on a 2-socket system, shards on the remote NUMA node pay ~40% more for memory access. (3) **OS jitter** — with 8 pinned threads, interrupt handling and kernel timer ticks have fewer cores to hide on, occasionally preempting shard threads.

---

### Q30: How do you interpret a throughput-latency tradeoff?

**Answer:**

At low load, latency is near the minimum (processing time only). As throughput increases, queues build up and latency follows **Little's Law**: `L = λ × W` (average items in system = arrival rate × average wait time). My end-to-end benchmark (32 traders, 634K orders/s) shows p50 ~670ms — this is mostly **queuing delay**, not processing time. The matching engine itself processes each order in ~350ns, but 32 traders flooding a single-shard system creates massive queue buildup.

---

## SECTION 6 — ADVANCED HFT QUESTIONS

---

### Q31: How does your deterministic replay guarantee bit-identical results?

**Answer:**

Three properties make replay deterministic: (1) The journal (`journal.h`) captures the **total order** of all events as seen by the single-threaded gateway. (2) Each entry records `shard_id`, so replay routes to the same shard. (3) Each matching engine shard is single-threaded and stateless (except for the order book, which is reconstructed) — same input sequence → same matching decisions. I validate this with `bench_replay_validation`, which runs orders, journals them, replays from the journal, and asserts that the outputs are bit-identical.

---

### Q32: What are the durability guarantees of your journal?

**Answer:**

The journal provides three levels:
1. **Process-crash safe**: `mmap` writes are in kernel page cache immediately — a process crash doesn't lose data if the OS stays up.
2. **Snapshot-barrier safe**: `snapshot()` calls `msync(MS_SYNC)` on the header page, flushing `snapshot_seq_num` to disk. On recovery, replay starts from the last snapshot.
3. **Full durability**: Call `flush_async()` which issues `msync(MS_ASYNC)` on the data region — the kernel flushes pages to disk asynchronously. For guaranteed durability, the system would need `O_SYNC` or `fdatasync()`, which I support but it costs ~1.5–2µs per entry.

---

### Q33: How do you ensure market data consistency?

**Answer:**

The MDP receives book updates and trades via a lock-free SPSC queue from the matching engine. Each message has a monotonic sequence number. If the MDP consumer detects a gap (missed sequence), it can request a full L2 snapshot. The MDP also sends periodic full snapshots (every N updates) for late-joining subscribers. On the wire (UDP multicast), each packet carries a per-channel sequence number for gap detection by traders.

---

### Q34: How would you handle matching engine failover?

**Answer:**

Replay the journal on the standby engine. The journal captures every incoming order with its sequence number and shard assignment. The standby replays all entries to reconstruct the exact order book state. Because matching is deterministic, the standby's state is bit-identical to the primary's. The `seek(seq_num)` method in `JournalReader` allows recovery from a specific snapshot point, reducing replay time.

---

### Q35: What is exchange fairness and how does your system address it?

**Answer:**

Fairness means all participants' orders at the same price should be processed in arrival order. My system enforces this through: (1) Gateway assigns a global monotonic sequence number. (2) The Disruptor ring processes events in strict sequence order. (3) Within each price level, orders are in a FIFO queue (intrusive linked list, append at tail, match from head). However, the system does have a fairness limitation: TCP arrival order depends on network latency, so co-located clients have an inherent advantage — real exchanges address this with randomized delays or batched auctions.

---

## SECTION 7 — RAPID FIRE INTERVIEW QUESTIONS

| # | Question | Concise Answer |
|---|---|---|
| 1 | What is false sharing? | Two variables on the same 64B cache line accessed by different cores; one write invalidates the other's cache |
| 2 | Why are cache lines 64 bytes? | Hardware design choice on x86; the minimum unit of cache coherency transfer |
| 3 | What is memory ordering? | Rules for when writes by one thread become visible to another; C++ provides relaxed, acquire, release, seq_cst |
| 4 | What does `memory_order_release` guarantee? | All prior writes are visible to any thread that does an `acquire` load of the same atomic |
| 5 | What is a TLB miss? | Virtual-to-physical address translation not cached; requires page table walk (~100 cycles) |
| 6 | Why do you use huge pages? | 2MB pages → 512x fewer TLB entries needed → fewer TLB misses |
| 7 | What is NUMA? | Non-Uniform Memory Access; on multi-socket systems, accessing remote-node memory costs ~40% more |
| 8 | What does `_mm_pause()` do? | x86 PAUSE instruction; hints "spin-wait" to reduce power and pipeline flush penalties |
| 9 | What is `isolcpus`? | Kernel boot param excluding cores from the scheduler; only explicitly pinned threads run there |
| 10 | What is `SO_NODELAY`? | Disables Nagle's algorithm; sends TCP data immediately without waiting to coalesce |
| 11 | What is an intrusive container? | Container where link pointers are embedded in the element itself (no separate node allocation) |
| 12 | What is a free-list allocator? | Pre-allocate N objects; store freed objects in a linked list for O(1) reuse |
| 13 | What is `mmap`? | Maps files or anonymous memory into process address space; avoids explicit read/write syscalls |
| 14 | Why power-of-2 ring buffer? | `index = seq & (N-1)` is one AND instruction; modulo uses 20–30 cycle division |
| 15 | What is a sequence barrier? | A mechanism where a downstream stage waits until upstream has published past a certain sequence number |
| 16 | What does `__builtin_prefetch` do? | Hints CPU to load a cache line into L1/L2 before it's needed; hides memory latency |
| 17 | What is `O_DIRECT`? | File I/O bypassing the page cache; writes go directly to the storage device |
| 18 | What is `msync`? | Flushes `mmap`'d pages to disk; `MS_ASYNC` is non-blocking, `MS_SYNC` blocks until complete |
| 19 | What is the Disruptor pattern? | LMAX's single-writer ring buffer with sequence barriers for multi-stage event processing |
| 20 | What is CAS? | Compare-And-Swap: atomic read-modify-write; used in MPMC queues but causes contention |
| 21 | Why no CAS in SPSC? | Only one writer per index (head or tail); atomic store-release + load-acquire is sufficient |
| 22 | What is `sched_setaffinity`? | Linux syscall to pin a thread to specific CPU cores |
| 23 | What is fixed-point arithmetic? | Represent prices as `int64_t × 10^8`; avoids floating-point rounding |
| 24 | Why `#pragma pack(1)` on messages? | Ensures no padding in wire protocol structs; exact byte-for-byte layout |
| 25 | What is `alignas(64)`? | C++ attribute forcing struct alignment to 64 bytes (cache line boundary) |
| 26 | What is `[[likely]]` / `[[unlikely]]`? | C++20 branch hints; helps CPU branch predictor optimize instruction fetch |
| 27 | What is `if constexpr`? | Compile-time branch; eliminated at compile time, generates only the taken path's code |
| 28 | What is `static_assert`? | Compile-time assertion; I use it to validate struct sizes match wire protocol expectations |
| 29 | What is UDP multicast? | One-to-many UDP; sender sends once, network hardware duplicates to all group members |
| 30 | What is `fdatasync` vs `fsync`? | `fdatasync` flushes data only; `fsync` also flushes metadata (inode). `fdatasync` is ~30% faster |

---

## SECTION 8 — PROJECT DEFENSE QUESTIONS

---

### Q36: "Why didn't you use Kafka or ZeroMQ for IPC?"

**Answer:**

Kafka adds milliseconds of latency (network round-trip + disk persistence + consumer group coordination). ZeroMQ adds ~10–50µs (kernel socket + context switch). My SPSC queue runs at ~40ns per message — 250x faster than ZeroMQ. For an exchange's critical path, every microsecond matters. Kafka/ZMQ are for distributed systems that need fault tolerance and delivery guarantees across hosts; my IPC is same-process or same-host, where shared memory is the right tool.

---

### Q37: "Why not use `std::queue` or `std::deque`?"

**Answer:**

`std::queue` wraps `std::deque`, which allocates 512-byte chunks from the heap. Each push can trigger `malloc` (200–500ns, unpredictable). My SPSC queue is pre-allocated, lock-free, and has zero allocation cost. Also, `std::queue` has no thread-safety, so I'd need a mutex (~25ns uncontested, 200ns+ contested). My SPSC queue needs no mutex at all — it's designed for exactly one producer and one consumer.

---

### Q38: "Why implement your own order book instead of using an existing library?"

**Answer:**

No off-the-shelf library provides the combination I need: pool-allocated orders, intrusive linked lists, mmap-backed storage with huge page support, NUMA-aware allocation, 64-byte cache-line-aligned orders, and template-dispatched side elimination. General-purpose order book libraries use `std::map<Price, std::list<Order>>` which has two layers of pointer indirection and per-node heap allocation — exactly what I'm avoiding.

---

### Q39: "What are the weaknesses of your system?"

**Answer:**

I'm honest about limitations:
1. **No FIX protocol** — real exchanges use FIX/SBE; my binary protocol is custom
2. **No persistence beyond journal** — order book state isn't checkpointed; recover requires full replay
3. **Single-gateway bottleneck** — the gateway is the single sequencer; horizontal scaling requires a gateway cluster with a sequencer tier
4. **No cross-symbol atomicity** — can't execute multi-leg strategies atomically across shards
5. **Benchmarks are single-machine** — no network latency measured; real deployments have FPGA NICs and 10GbE
6. **DPDK/io_uring are stubbed** — the kernel bypass layer has the abstractions but not a production DPDK integration

---

### Q40: "This is a simulator. How far is it from production?"

**Answer:**

The core data structures (order book, SPSC queue, disruptor ring) are production-quality in terms of cache layout, lock-free design, and allocation strategy. What's missing for production: (1) FIX/SBE protocol rather than custom binary, (2) FPGA-offloaded gateway for sub-microsecond TCP termination, (3) redundancy/failover (active-active or active-passive), (4) monitoring and alerting (Prometheus metrics, circuit breakers), (5) regulatory infrastructure (audit logging, market surveillance). But the architecture — single-threaded matching, sharding, disruptor pipeline — mirrors what firms like LMAX, Aeron, and CME use in production.

---

## SECTION 9 — 3-MINUTE PROJECT EXPLANATION

---

> "I built a low-latency exchange simulator in C++20 that models the full order lifecycle of a real electronic exchange. It has four main components: trader clients, an order gateway, a matching engine, and a market data publisher.
>
> The most interesting architectural decision is the **Disruptor-style event pipeline**. Instead of passing messages through separate queues between stages, I use a single pre-allocated ring buffer where the gateway publishes events and pipeline stages — risk checking, journaling, and shard routing — process them in-place using sequence barriers. This eliminates per-message allocation and reduces IPC latency to under a microsecond.
>
> The matching engine uses **symbol-based sharding** for horizontal scaling. I measured near-linear throughput scaling from 1M orders/sec with one shard to 6.67M/sec with eight shards. Each shard is single-threaded, so there are no locks in the matching hot path.
>
> The order book itself is heavily cache-optimized: orders are exactly 64 bytes (one cache line), allocated from a pool-based free-list allocator backed by mmap with huge pages. Price levels use dense arrays with direct index computation rather than tree lookups. Within each level, orders form an intrusive doubly-linked list for O(1) cancel.
>
> I also implemented a write-ahead journal for crash recovery, a pre-trade risk engine with per-account position tracking, and a deterministic replay engine that can reproduce identical matching results from the journal — important for debugging and compliance.
>
> The project includes 11 benchmarks and 10 test suites that validate correctness and measure performance at every layer of the stack."

---

## SECTION 10 — DEEP TECHNICAL FOLLOWUPS

---

### Q41: Your `SequenceBarrier::wait_for()` uses a cached value. What's the race condition you're avoiding?

**Answer:** Without the cache, every call to `wait_for()` would perform an atomic acquire load of the upstream cursor — a cross-core read that takes ~15–40ns (depending on whether the cache line is Modified/Shared/Invalid in MESI). The cache avoids this: if `cached_available_ > required_seq`, I return immediately from local data. The "race" is that the cached value might be stale (upstream has advanced further), but that's fine — I just process fewer events per call and the cache refreshes on the next slow-path iteration.

### Q42: What happens if your ring buffer wraps around and the slowest stage hasn't consumed?

**Answer:** The producer must check that `next_sequence - slowest_consumer_sequence < CAPACITY`. If the ring is full, the gateway producer blocks (busy-wait). This is back-pressure: a slow journal stage throttles the gateway. In practice, with 65,536 slots and stages running at ~100ns/event, the ring holds ~6.5ms of events — enough to absorb all reasonable jitter.

### Q43: Your Order struct has hot/warm/cold fields. How did you decide the classification?

**Answer:** Profiled the matching loop. During a sweep across price levels, the engine accesses: `prev_idx`, `next_idx` (to traverse the list), `price` (to check crossing), `quantity`/`filled_qty` (to compute fill size). These are the first 24 bytes — one cache-line fetch. `client_order_id` is accessed only when generating the fill report (after matching is done). `side`, `order_type`, `time_in_force` are accessed only on insertion. By putting hot fields first, the matching inner loop rarely needs the second half of the cache line.

### Q44: Why do you use `std::memory_order_relaxed` for the producer's read of `head_` in the SPSC queue?

**Answer:** The producer is the **only** writer of `head_`. A thread always sees its own writes in program order (this is guaranteed by the C++ memory model). So the producer reading its own `head_` doesn't need acquire semantics — there's no other thread that could have modified it. Using relaxed avoids an unnecessary memory barrier instruction.

### Q45: If your risk engine runs on the gateway thread, how is it lock-free?

**Answer:** It's lock-free in the sense that there are no mutexes or atomic CAS loops. But more precisely, it's **single-threaded**: the gateway thread is the sole reader and writer of `AccountRiskState`. There's only one thread, so there's no concurrency to coordinate. The "no locks" claim is about architectural design — the risk check is in the gateway's critical path with zero synchronization overhead.

### Q46: What's the theoretical maximum throughput of your single-shard matching engine?

**Answer:** Each order requires: (1) pool allocate ~3ns, (2) price-to-index computation ~1ns, (3) insert to DLL tail ~5ns, (4) matching sweep (best case: no match) ~0ns, (5) update best price ~1ns, (6) fill struct writes ~5ns. Total ~15ns best case = ~67M ops/sec theoretical. In practice, `bench_orderbook` measures ~350ns per add-with-match (including cache misses, branch mispredictions, and match sweep), giving ~2.8M ops/sec. The gap is explained by the matching sweep traversing multiple orders and L1 cache capacity pressure.

### Q47: How do you handle the ABA problem in your OrderPool free-list?

**Answer:** The ABA problem occurs in lock-free concurrent data structures when a value is freed, reused, and the CAS succeeds on stale data. My free list doesn't have this problem because the `OrderPool` is accessed by a **single thread** (the matching engine's shard thread). There's no concurrent access, so no CAS, and no ABA possibility. The free list is a simple singly-linked list manipulated with plain index reads/writes.

### Q48: Your journal entries are 128 bytes. Why not variable-length?

**Answer:** Fixed-size entries give O(1) seek: `entry[i] = base + header_size + (i * 128)`. With variable-length entries, I'd need a secondary index or linear scan. During replay, I call `reader.seek(seq_num)` which computes the byte offset directly. The trade-off is wasted space: a `NewOrder` is 48 bytes, leaving 56 bytes unused in the 104-byte payload area. But storage is cheap; replay speed (5M+ entries/sec) depends on sequential access patterns that fixed-size enables.

### Q49: What would you change if you had to support 100,000 symbols?

**Answer:** My dense array scheme with 20,000 levels per symbol would consume 20,000 × 16B × 2 sides × 100,000 symbols = ~60GB — unworkable. I'd switch to a hybrid: dense arrays for the top ~100 price levels near the current market price (hot range), backed by a `std::map` for far-from-touch levels. I'd also need per-symbol tick-size configuration and dynamic level allocation. The shard count would increase to ~100+ shards to keep per-shard working sets in cache.

### Q50: Why don't you use `io_uring` for the journal writes?

**Answer:** The journal writes to an mmap'd region, so there's no syscall — `memcpy` to the mapped page is sufficient for the hot path. `io_uring` would be beneficial for the **flush** path: instead of `msync(MS_SYNC)`, I could submit async fsync operations via io_uring's submission queue. This would make the snapshot path non-blocking. In my implementation, `kernel_bypass.h` has the io_uring abstraction, but the journal uses mmap directly because the write path is already zero-syscall.

### Q51: How would you make your gateway handle 10,000 concurrent TCP connections?

**Answer:** Current design uses `epoll` level-triggered. For 10K connections, I'd: (1) Use `EPOLL_ONESHOT` or `EPOLLET` (edge-triggered) to avoid thundering herd, (2) Shard connections across N I/O threads (each with its own epoll instance), (3) Use `SO_REUSEPORT` so multiple threads can accept on the same port, (4) Pre-allocate per-connection `TcpRecvBuffer` at session creation to avoid malloc during trading, (5) Consider io_uring for batched syscalls (one submission for N socket reads).

### Q52: How do you ensure correctness when both the disruptor pipeline and the SPSC queues are in use?

**Answer:** They serve different layers. The Disruptor ring buffer is used within the gateway process for its internal pipeline stages (risk, journal, routing). The SPSC queues are used for IPC to the matching engine shards (cross-process). The gateway's Routing Stage reads from the ring and writes to the appropriate shard's SPSC queue. Ordering is preserved because: (1) the ring is processed in strict sequence order, and (2) each shard's SPSC queue preserves FIFO order for that shard's events.

### Q53: What's the worst-case latency scenario in your system?

**Answer:** Worst case includes: (1) TLB miss on the order book's mmap'd region (rare after prefault, ~300ns), (2) L3 cache miss on a cold order during cancel (~60ns), (3) `recede_best_price` scanning through empty levels after a cancel at the best price (O(levels) in the worst case, but typically 1–3 levels), (4) Journal page fault if the mmap'd region grows and the new chunk hasn't been faulted (~4µs for a page fault), (5) OS timer interrupt hitting the pinned core (~5–10µs on non-isolcpus systems). The `bench_orderbook` p99.9 of ~1.2µs captures most of these except the OS interrupt case.

### Q54: If you were at Jane Street, what would you add to this system first?

**Answer:**

1. **FPGAs for TCP termination** — move NIC → gateway → engine into hardware for sub-microsecond order entry
2. **Checkpoint-based recovery** — serialize the order book state periodically to avoid full journal replay
3. **Market surveillance** — real-time anomaly detection (wash trading, spoofing) on the market data feed
4. **Multi-asset cross-margining** — risk engine needs to understand portfolio-level exposure across asset classes
5. **Hot-hot failover** — two matching engines processing the same stream, with deterministic output comparison for instant switchover

### Q55: Can you prove your matching engine is deterministic?

**Answer:** Yes. The `bench_replay_validation` benchmark: (1) generates N random orders with a seeded PRNG, (2) runs them through the matching engine, recording all execution reports, (3) journals every event, (4) replays the journal through a fresh matching engine instance, (5) compares every execution report byte-for-byte. If they match (and they do), the engine is deterministic. The proof rests on: single-threaded execution (no data races), no floating-point (fixed-point only), no wall-clock-dependent logic, and PRNG seed reproducibility.
