// ============================================================================
//  bench_numa_locality.cpp — NUMA Local vs Remote Memory Access Benchmark
// ============================================================================
//
//  Measures the latency difference between accessing memory on the local
//  NUMA node vs a remote NUMA node. This validates the NUMA-aware allocator
//  by demonstrating that local memory access is significantly faster.
//
//  On a multi-socket system:
//    • Local NUMA access:  ~70 ns (L3 cache miss → local DRAM)
//    • Remote NUMA access: ~120 ns (interconnect + remote DRAM)
//
//  On a single-socket system the benchmark gracefully reports that
//  both paths use the same node and skips the comparison.
//
//  Build:
//    cmake .. -DEXCHANGE_USE_NUMA=ON && make bench_numa_locality
//
//  Run:
//    ./bench_numa_locality
//
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <algorithm>
#include <vector>
#include <numeric>
#include <thread>

#include <numa_allocator.h>
#include <cpu_pinning.h>
#include <shard_config.h>

#include <sys/mman.h>
#include <sched.h>

namespace {

// ============================================================================
//  Benchmark Parameters
// ============================================================================
constexpr size_t ALLOC_SIZE    = 64UL * 1024 * 1024;  // 64 MB per buffer
constexpr size_t CACHE_LINE    = 64;
constexpr int    WARMUP_ITERS  = 1000;
constexpr int    BENCH_ITERS   = 100000;
constexpr int    STRIDE        = 4096;  // page stride to defeat prefetcher

// ============================================================================
//  rdtsc — cycle-accurate timing on x86-64
// ============================================================================
#if defined(__x86_64__) || defined(_M_X64)
inline uint64_t rdtsc() noexcept {
    uint32_t lo, hi;
    asm volatile("rdtsc" : "=a"(lo), "=d"(hi));
    return (static_cast<uint64_t>(hi) << 32) | lo;
}

inline void lfence() noexcept {
    asm volatile("lfence" ::: "memory");
}
#else
inline uint64_t rdtsc() noexcept {
    auto now = std::chrono::steady_clock::now();
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            now.time_since_epoch()).count());
}
inline void lfence() noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
}
#endif

// ============================================================================
//  Estimate TSC frequency for ns conversion
// ============================================================================
double estimate_tsc_ghz() {
    auto t0 = std::chrono::steady_clock::now();
    uint64_t c0 = rdtsc();

    // Spin for 100ms
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    uint64_t c1 = rdtsc();
    auto t1 = std::chrono::steady_clock::now();

    double elapsed_ns = static_cast<double>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    double cycles = static_cast<double>(c1 - c0);

    return cycles / elapsed_ns;  // GHz
}

// ============================================================================
//  Pointer-chasing benchmark to measure memory access latency
// ============================================================================
//
//  Creates a shuffled linked list through the buffer to prevent both
//  hardware prefetching and caching benefits. Each access is a dependent
//  load — the next address depends on the current load result.
//
struct BenchResult {
    double avg_ns;
    double p50_ns;
    double p99_ns;
    double min_ns;
    double max_ns;
};

BenchResult measure_access_latency(void* buffer, size_t buf_size,
                                   double tsc_ghz) {
    // Build a pointer-chasing chain through the buffer
    // Step through by STRIDE to cross page boundaries
    size_t num_steps = buf_size / STRIDE;
    if (num_steps < 2) num_steps = 2;

    // Create index array and shuffle for randomized access pattern
    std::vector<size_t> indices(num_steps);
    std::iota(indices.begin(), indices.end(), 0);

    // Fisher-Yates shuffle with a fixed seed for reproducibility
    std::srand(42);
    for (size_t i = num_steps - 1; i > 0; --i) {
        size_t j = static_cast<size_t>(std::rand()) % (i + 1);
        std::swap(indices[i], indices[j]);
    }

    // Build the pointer-chasing chain in memory
    void** chain = static_cast<void**>(buffer);
    for (size_t i = 0; i < num_steps - 1; ++i) {
        size_t curr_offset = indices[i] * (STRIDE / sizeof(void*));
        size_t next_offset = indices[i + 1] * (STRIDE / sizeof(void*));
        chain[curr_offset] = static_cast<void*>(&chain[next_offset]);
    }
    // Loop back to start
    size_t last_offset = indices[num_steps - 1] * (STRIDE / sizeof(void*));
    size_t first_offset = indices[0] * (STRIDE / sizeof(void*));
    chain[last_offset] = static_cast<void*>(&chain[first_offset]);

    // Start pointer from first element
    void** ptr = &chain[first_offset];

    // Warmup — lfence ensures loads are not optimized away
    for (int i = 0; i < WARMUP_ITERS; ++i) {
        ptr = static_cast<void**>(*ptr);
    }
    lfence();

    // Measure individual access latencies
    std::vector<double> latencies;
    latencies.reserve(BENCH_ITERS);

    for (int i = 0; i < BENCH_ITERS; ++i) {
        lfence();
        uint64_t start = rdtsc();
        lfence();

        // Chase N pointers per sample for better resolution
        constexpr int CHASE_DEPTH = 16;
        for (int d = 0; d < CHASE_DEPTH; ++d) {
            ptr = static_cast<void**>(*ptr);
        }

        lfence();
        uint64_t end = rdtsc();

        double cycles = static_cast<double>(end - start) / CHASE_DEPTH;
        double ns = cycles / tsc_ghz;
        latencies.push_back(ns);
    }

    std::sort(latencies.begin(), latencies.end());

    BenchResult result{};
    double sum = 0.0;
    for (auto v : latencies) sum += v;
    result.avg_ns = sum / static_cast<double>(latencies.size());
    result.p50_ns = latencies[latencies.size() / 2];
    result.p99_ns = latencies[static_cast<size_t>(
        static_cast<double>(latencies.size()) * 0.99)];
    result.min_ns = latencies.front();
    result.max_ns = latencies.back();

    return result;
}

void print_result(const char* label, const BenchResult& r) {
    std::printf("  %-20s  avg=%7.1f ns  p50=%7.1f ns  p99=%7.1f ns  "
                "min=%7.1f ns  max=%7.1f ns\n",
                label, r.avg_ns, r.p50_ns, r.p99_ns, r.min_ns, r.max_ns);
}

} // anonymous namespace


// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n");
    std::printf("╔════════════════════════════════════════════════════════╗\n");
    std::printf("║        NUMA Memory Locality Benchmark                 ║\n");
    std::printf("╠════════════════════════════════════════════════════════╣\n");

    // Pin this thread to a known core
    int test_core = exchange::SHARD_CORES.shard_core(0);  // core 4
    exchange::pin_to_core(test_core);

    int num_nodes = exchange::numa_get_num_nodes();
    int local_node = exchange::numa_node_for_cpu(test_core);

    std::printf("║  CPU cores:     %d\n", exchange::get_num_cores());
    std::printf("║  NUMA nodes:    %d\n", num_nodes);
    std::printf("║  Test core:     %d  (NUMA node %d)\n", test_core, local_node);
    std::printf("║  Buffer size:   %zu MB\n", ALLOC_SIZE / (1024 * 1024));
    std::printf("║  Iterations:    %d\n", BENCH_ITERS);
    std::printf("╚════════════════════════════════════════════════════════╝\n\n");

    // Estimate TSC frequency
    double tsc_ghz = estimate_tsc_ghz();
    std::printf("[BENCH] TSC frequency: %.3f GHz\n\n", tsc_ghz);

    // ─── Allocate local NUMA buffer ─────────────────────────────────
    std::printf("[BENCH] Allocating %zu MB on LOCAL NUMA node %d...\n",
                ALLOC_SIZE / (1024 * 1024), local_node);

    void* local_buf = exchange::numa_alloc_local(ALLOC_SIZE, test_core);
    if (!local_buf) {
        std::fprintf(stderr, "[ERROR] Failed to allocate local buffer\n");
        return 1;
    }
    exchange::numa_prefault(local_buf, ALLOC_SIZE);

    // ─── Allocate remote NUMA buffer ────────────────────────────────
    void* remote_buf = nullptr;
    int remote_node = -1;

    if (num_nodes > 1) {
        // Find a remote node (any node != local_node)
        for (int n = 0; n < num_nodes; ++n) {
            if (n != local_node) {
                remote_node = n;
                break;
            }
        }

        std::printf("[BENCH] Allocating %zu MB on REMOTE NUMA node %d...\n",
                    ALLOC_SIZE / (1024 * 1024), remote_node);

#ifdef EXCHANGE_USE_NUMA
        remote_buf = numa_alloc_onnode(ALLOC_SIZE,
                                       static_cast<unsigned>(remote_node));
#else
        // Without libnuma, we can't force remote node — use regular mmap
        remote_buf = ::mmap(nullptr, ALLOC_SIZE,
                            PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS,
                            -1, 0);
        if (remote_buf == MAP_FAILED) remote_buf = nullptr;
#endif

        if (remote_buf) {
            exchange::numa_prefault(remote_buf, ALLOC_SIZE);
        } else {
            std::fprintf(stderr,
                "[WARN] Failed to allocate remote buffer\n");
        }
    } else {
        std::printf("[INFO] Single NUMA node system — remote test skipped\n");
        std::printf("[INFO] Both allocations use the same node\n\n");
    }

    // ─── Benchmark: local NUMA access ───────────────────────────────
    std::printf("\n── Pointer-Chase Latency ──────────────────────────────\n\n");

    auto local_result = measure_access_latency(local_buf, ALLOC_SIZE, tsc_ghz);
    print_result("LOCAL  NUMA:", local_result);

    // ─── Benchmark: remote NUMA access ──────────────────────────────
    if (remote_buf) {
        auto remote_result = measure_access_latency(
            remote_buf, ALLOC_SIZE, tsc_ghz);
        print_result("REMOTE NUMA:", remote_result);

        double speedup = remote_result.avg_ns / local_result.avg_ns;
        std::printf("\n  Speedup:  %.2fx faster local access\n", speedup);
        std::printf("  Delta:    %.1f ns per access\n",
                    remote_result.avg_ns - local_result.avg_ns);
    }

    // ─── Benchmark: mmap fallback access (baseline) ─────────────────
    void* mmap_buf = ::mmap(nullptr, ALLOC_SIZE,
                            PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS,
                            -1, 0);
    if (mmap_buf != MAP_FAILED) {
        exchange::numa_prefault(mmap_buf, ALLOC_SIZE);
        auto mmap_result = measure_access_latency(mmap_buf, ALLOC_SIZE, tsc_ghz);
        print_result("MMAP  (base):", mmap_result);
        ::munmap(mmap_buf, ALLOC_SIZE);
    }

    // ─── Cleanup ────────────────────────────────────────────────────
    exchange::numa_free_local(local_buf, ALLOC_SIZE);
    if (remote_buf) {
#ifdef EXCHANGE_USE_NUMA
        numa_free(remote_buf, ALLOC_SIZE);
#else
        ::munmap(remote_buf, ALLOC_SIZE);
#endif
    }

    std::printf("\n── Summary ───────────────────────────────────────────\n");
    std::printf("  NUMA-aware allocation ensures hot-path data structures\n");
    std::printf("  (ring buffer, order pools, SPSC queues) reside on the\n");
    std::printf("  NUMA node local to the processing CPU core.\n");
    std::printf("  Expected improvement: 30-50 ns per memory access.\n\n");

    return 0;
}
