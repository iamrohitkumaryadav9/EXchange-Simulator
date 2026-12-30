// ============================================================================
//  bench_spsc_ipc.cpp — Isolated SPSC IPC Latency & Throughput Benchmark
// ============================================================================
//
//  Measures the raw latency and throughput of the SPSC queue used for
//  Gateway → Engine communication, independent of order book processing.
//
//  Tests:
//    1. One-way push/pop latency (producer → consumer)
//    2. Round-trip latency (producer → consumer → producer)
//    3. Sustained throughput (messages per second)
//    4. Percentile distribution (p50, p90, p99, p99.9, p99.99)
//
//  Uses RDTSC for sub-nanosecond timing precision where available.
//
// ============================================================================

#include <spsc_queue.h>
#include <ipc_queue.h>
#include <timestamp.h>
#include <cpu_pinning.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>
#include <numeric>

#if defined(__x86_64__) || defined(_M_X64)
#include <x86intrin.h>
#define HAS_RDTSC 1
#else
#define HAS_RDTSC 0
#endif

using namespace exchange;

// ─── RDTSC-based timing ─────────────────────────────────────────────────────

#if HAS_RDTSC
inline uint64_t rdtsc() noexcept {
    unsigned int aux;
    return __rdtscp(&aux);
}

// Calibrate TSC ticks per nanosecond
inline double calibrate_tsc() {
    auto t0 = std::chrono::steady_clock::now();
    uint64_t tsc0 = rdtsc();

    // Spin for ~50ms to get a good calibration
    while (true) {
        auto t1 = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        if (elapsed.count() >= 50) {
            uint64_t tsc1 = rdtsc();
            double ns = static_cast<double>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
            return static_cast<double>(tsc1 - tsc0) / ns;
        }
    }
}
#endif

// ─── Percentile helper ──────────────────────────────────────────────────────

struct LatencyStats {
    double min_ns;
    double max_ns;
    double mean_ns;
    double p50_ns;
    double p90_ns;
    double p99_ns;
    double p999_ns;
    double p9999_ns;
};

static LatencyStats compute_stats(std::vector<double>& samples) {
    std::sort(samples.begin(), samples.end());

    size_t n = samples.size();
    double sum = std::accumulate(samples.begin(), samples.end(), 0.0);

    return {
        .min_ns   = samples[0],
        .max_ns   = samples[n - 1],
        .mean_ns  = sum / static_cast<double>(n),
        .p50_ns   = samples[static_cast<size_t>(n * 0.50)],
        .p90_ns   = samples[static_cast<size_t>(n * 0.90)],
        .p99_ns   = samples[static_cast<size_t>(n * 0.99)],
        .p999_ns  = samples[static_cast<size_t>(n * 0.999)],
        .p9999_ns = samples[std::min(static_cast<size_t>(n * 0.9999), n - 1)],
    };
}

static void print_stats(const char* label, const LatencyStats& s) {
    std::printf("\n  %-30s\n", label);
    std::printf("  %-12s %10.1f ns\n", "Min:",   s.min_ns);
    std::printf("  %-12s %10.1f ns\n", "Mean:",  s.mean_ns);
    std::printf("  %-12s %10.1f ns\n", "p50:",   s.p50_ns);
    std::printf("  %-12s %10.1f ns\n", "p90:",   s.p90_ns);
    std::printf("  %-12s %10.1f ns\n", "p99:",   s.p99_ns);
    std::printf("  %-12s %10.1f ns\n", "p99.9:", s.p999_ns);
    std::printf("  %-12s %10.1f ns\n", "p99.99:", s.p9999_ns);
    std::printf("  %-12s %10.1f ns\n", "Max:",   s.max_ns);
}

// ============================================================================
//  Benchmark 1: One-Way Push/Pop Latency
// ============================================================================
//
//  Producer timestamps before push, consumer timestamps after pop.
//  Measures the SPSC queue transit latency in isolation.
//

static void bench_one_way_latency() {
    constexpr size_t WARMUP  = 10'000;
    constexpr size_t SAMPLES = 1'000'000;
    constexpr size_t QUEUE_CAP = 65536;

    using Queue = SPSCQueue<IPCMessage, QUEUE_CAP>;

    // Allocate queue on heap with cache-line alignment
    auto* q = new (std::aligned_alloc(2 * CACHE_LINE_SIZE, sizeof(Queue))) Queue();

    std::vector<double> latencies(SAMPLES);
    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};

#if HAS_RDTSC
    double tsc_per_ns = calibrate_tsc();
#endif

    // Consumer thread
    std::thread consumer([&]() {
        pin_to_core(3);  // Separate core from producer

        ready.store(true, std::memory_order_release);

        IPCMessage msg{};
        size_t idx = 0;
        size_t warmup_count = 0;

        while (!done.load(std::memory_order_relaxed)) {
            if (q->try_pop(&msg)) {
#if HAS_RDTSC
                uint64_t t_pop = rdtsc();
                uint64_t t_push;
                std::memcpy(&t_push, msg.payload, sizeof(uint64_t));
                double ns = static_cast<double>(t_pop - t_push) / tsc_per_ns;
#else
                uint64_t t_pop = clock_ns();
                uint64_t t_push;
                std::memcpy(&t_push, msg.payload, sizeof(uint64_t));
                double ns = static_cast<double>(t_pop - t_push);
#endif
                if (warmup_count < WARMUP) {
                    ++warmup_count;
                } else if (idx < SAMPLES) {
                    latencies[idx++] = ns;
                }
            }
        }
    });

    // Wait for consumer to be ready
    while (!ready.load(std::memory_order_acquire)) {}

    // Producer: push timestamped messages
    pin_to_core(2);

    for (size_t i = 0; i < WARMUP + SAMPLES; ++i) {
        IPCMessage msg{};
        msg.msg_type = 0x0001;
        msg.msg_len  = sizeof(uint64_t);

#if HAS_RDTSC
        uint64_t ts = rdtsc();
#else
        uint64_t ts = clock_ns();
#endif
        std::memcpy(msg.payload, &ts, sizeof(uint64_t));

        while (!q->try_push(msg)) {
#if defined(__x86_64__)
            _mm_pause();
#endif
        }
    }

    // Give consumer time to drain
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    done.store(true, std::memory_order_release);

    consumer.join();

    auto stats = compute_stats(latencies);
    print_stats("One-Way Push→Pop Latency", stats);

    std::free(q);
}

// ============================================================================
//  Benchmark 2: Round-Trip Latency
// ============================================================================
//
//  Producer pushes message to Q1, consumer pops and pushes to Q2,
//  producer pops from Q2 and measures RTT.
//

static void bench_round_trip_latency() {
    constexpr size_t WARMUP  = 10'000;
    constexpr size_t SAMPLES = 500'000;
    constexpr size_t QUEUE_CAP = 65536;

    using Queue = SPSCQueue<IPCMessage, QUEUE_CAP>;

    auto* q_fwd = new (std::aligned_alloc(2 * CACHE_LINE_SIZE, sizeof(Queue))) Queue();
    auto* q_ret = new (std::aligned_alloc(2 * CACHE_LINE_SIZE, sizeof(Queue))) Queue();

    std::vector<double> latencies(SAMPLES);
    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};

#if HAS_RDTSC
    double tsc_per_ns = calibrate_tsc();
#endif

    // Responder thread: pop from q_fwd, push to q_ret
    std::thread responder([&]() {
        pin_to_core(3);

        ready.store(true, std::memory_order_release);

        IPCMessage msg{};
        while (!done.load(std::memory_order_relaxed)) {
            if (q_fwd->try_pop(&msg)) {
                while (!q_ret->try_push(msg)) {
#if defined(__x86_64__)
                    _mm_pause();
#endif
                }
            }
        }
    });

    while (!ready.load(std::memory_order_acquire)) {}

    pin_to_core(2);

    // Measure round trips
    IPCMessage msg{};
    IPCMessage reply{};

    for (size_t i = 0; i < WARMUP + SAMPLES; ++i) {
        msg.msg_type = 0x0001;
        msg.msg_len  = 8;

#if HAS_RDTSC
        uint64_t t0 = rdtsc();
#else
        uint64_t t0 = clock_ns();
#endif
        std::memcpy(msg.payload, &t0, sizeof(uint64_t));

        while (!q_fwd->try_push(msg)) {
#if defined(__x86_64__)
            _mm_pause();
#endif
        }

        while (!q_ret->try_pop(&reply)) {
#if defined(__x86_64__)
            _mm_pause();
#endif
        }

#if HAS_RDTSC
        uint64_t t1 = rdtsc();
        double ns = static_cast<double>(t1 - t0) / tsc_per_ns;
#else
        uint64_t t1 = clock_ns();
        double ns = static_cast<double>(t1 - t0);
#endif

        if (i >= WARMUP) {
            latencies[i - WARMUP] = ns;
        }
    }

    done.store(true, std::memory_order_release);
    responder.join();

    auto stats = compute_stats(latencies);
    print_stats("Round-Trip Latency (Q1→Q2→Q1)", stats);

    std::free(q_fwd);
    std::free(q_ret);
}

// ============================================================================
//  Benchmark 3: Sustained Throughput
// ============================================================================
//
//  Producer pushes as fast as possible, consumer drains.
//  Measures messages/second over a fixed duration.
//

static void bench_throughput() {
    constexpr size_t QUEUE_CAP = 65536;
    constexpr int DURATION_SEC = 3;

    using Queue = SPSCQueue<IPCMessage, QUEUE_CAP>;

    auto* q = new (std::aligned_alloc(2 * CACHE_LINE_SIZE, sizeof(Queue))) Queue();

    std::atomic<bool> running{false};
    std::atomic<uint64_t> consumer_count{0};

    // Consumer
    std::thread consumer([&]() {
        pin_to_core(3);

        uint64_t count = 0;
        IPCMessage msg{};

        running.store(true, std::memory_order_release);

        auto start = std::chrono::steady_clock::now();
        while (true) {
            if (q->try_pop(&msg)) {
                ++count;
            }

            auto now = std::chrono::steady_clock::now();
            if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count()
                >= DURATION_SEC) {
                break;
            }
        }

        consumer_count.store(count, std::memory_order_release);
    });

    while (!running.load(std::memory_order_acquire)) {}

    // Producer: push as fast as possible
    pin_to_core(2);

    IPCMessage msg{};
    msg.msg_type = 0x0001;
    msg.msg_len  = 8;

    auto start = std::chrono::steady_clock::now();
    uint64_t pushed = 0;

    while (true) {
        if (q->try_push(msg)) {
            ++pushed;
        }

        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count()
            >= DURATION_SEC) {
            break;
        }
    }

    consumer.join();

    uint64_t consumed = consumer_count.load(std::memory_order_acquire);
    double mps = static_cast<double>(consumed) / static_cast<double>(DURATION_SEC);

    std::printf("\n  %-30s\n", "Sustained Throughput");
    std::printf("  %-18s %12lu msgs\n", "Pushed:",   pushed);
    std::printf("  %-18s %12lu msgs\n", "Consumed:", consumed);
    std::printf("  %-18s %10.2f M msg/s\n", "Throughput:",
                mps / 1'000'000.0);

    std::free(q);
}

// ============================================================================
//  Main
// ============================================================================

int main() {
    std::printf("============================================================\n");
    std::printf("  SPSC IPC Queue Benchmark (IPCMessage = 128B)\n");
    std::printf("  Queue capacity: %zu slots (%zu MB per queue)\n",
                IPC_QUEUE_CAPACITY,
                IPC_QUEUE_CAPACITY * sizeof(IPCMessage) / (1024 * 1024));
    std::printf("============================================================\n");

#if HAS_RDTSC
    double tsc_per_ns = calibrate_tsc();
    std::printf("  TSC frequency: %.2f GHz (%.3f ticks/ns)\n",
                tsc_per_ns, tsc_per_ns);
#else
    std::printf("  Timing: clock_gettime(CLOCK_MONOTONIC)\n");
#endif

    bench_one_way_latency();
    bench_round_trip_latency();
    bench_throughput();

    std::printf("\n============================================================\n");
    std::printf("  Benchmark complete.\n");
    std::printf("============================================================\n");

    return 0;
}
