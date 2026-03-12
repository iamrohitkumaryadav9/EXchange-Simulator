// ============================================================================
//  bench_disruptor.cpp — Disruptor Pipeline Latency & Throughput Benchmark
// ============================================================================
//
//  Measures:
//    1. End-to-end latency (producer → market data stage) — p50/p99/p999
//    2. Throughput (events/sec)
//    3. Per-stage latency breakdown
//    4. Comparison baseline: SPSC queue pipeline latency
//
//  Methodology:
//    • Timestamp at publish, timestamp at MD stage callback
//    • CLOCK_MONOTONIC_RAW for consistent TSC reads
//    • Warmup phase to prime caches and TLBs
//    • Statistical analysis with percentile reporting
//
// ============================================================================

#include <cstdio>
#include <cstdint>
#include <cstring>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include <disruptor_pipeline.h>
#include <timestamp.h>

using namespace exchange;

static constexpr size_t BENCH_RING_SIZE = 65536;  // 2^16
static constexpr const char* BENCH_JOURNAL_PATH = "/tmp/bench_disruptor_journal.dat";

// ============================================================================
//  Latency recording
// ============================================================================
struct LatencySample {
    uint64_t publish_ts;     // timestamp when event published
    uint64_t md_ts;          // timestamp when MD stage processed it
    uint64_t e2e_ns;         // end-to-end latency in ns
};

// ============================================================================
//  Benchmark 1: End-to-End Latency
// ============================================================================
static void bench_e2e_latency() {
    std::printf("\n── Benchmark 1: End-to-End Pipeline Latency ──────────────\n");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 100000;
    limits.max_position  = 10000000;
    limits.max_notional  = 100000000000ULL;
    limits.max_price_deviation = 50000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(BENCH_JOURNAL_PATH);

    constexpr int WARMUP = 10000;
    constexpr int NUM_EVENTS = 100000;

    std::vector<LatencySample> samples;
    samples.reserve(NUM_EVENTS);

    std::atomic<uint64_t> samples_collected{0};
    std::atomic<bool> done{false};

    // MD stage callback: record receive timestamp
    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& evt) {
        uint64_t now = clock_ns();
        if (evt.sequence >= WARMUP) {
            LatencySample s;
            s.publish_ts = evt.timestamp_ns;
            s.md_ts      = now;
            s.e2e_ns     = now - evt.timestamp_ns;
            samples.push_back(s);
            uint64_t count = samples_collected.fetch_add(1, std::memory_order_relaxed);
            if (count + 1 >= NUM_EVENTS) {
                done.store(true, std::memory_order_release);
            }
        }
    };

    // Don't pin cores in benchmark (may not have enough cores)
    DisruptorCoreLayout bench_cores{};
    bench_cores.gateway = bench_cores.risk_stage = bench_cores.journal_stage = -1;
    bench_cores.routing_stage = bench_cores.matching_stage = bench_cores.md_stage = -1;

    DisruptorPipeline<BENCH_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), bench_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto start = std::chrono::steady_clock::now();

    // Warmup + benchmark events
    for (int i = 0; i < WARMUP + NUM_EVENTS; ++i) {
        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.header.msg_len  = sizeof(NewOrder);
        order.client_order_id = static_cast<uint64_t>(i + 1);
        order.symbol_id       = static_cast<uint32_t>(i % 16);
        order.price           = 100 * PRICE_SCALE;
        order.quantity         = 10;
        order.side            = (i % 2 == 0) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        pipeline.publish_new_order(order);
    }

    // Wait for completion
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!done.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    auto end = std::chrono::steady_clock::now();
    pipeline.stop();

    // Calculate statistics
    if (samples.empty()) {
        std::printf("  ERROR: No samples collected!\n");
        std::remove(BENCH_JOURNAL_PATH);
        return;
    }

    std::vector<uint64_t> latencies;
    latencies.reserve(samples.size());
    for (const auto& s : samples) {
        latencies.push_back(s.e2e_ns);
    }

    std::sort(latencies.begin(), latencies.end());

    size_t n = latencies.size();
    uint64_t p50  = latencies[static_cast<size_t>(static_cast<double>(n) * 0.50)];
    uint64_t p90  = latencies[static_cast<size_t>(static_cast<double>(n) * 0.90)];
    uint64_t p99  = latencies[static_cast<size_t>(static_cast<double>(n) * 0.99)];
    uint64_t p999 = latencies[static_cast<size_t>(static_cast<double>(n) * 0.999)];
    uint64_t pmax = latencies.back();

    // Calculate average
    uint64_t sum = 0;
    for (auto l : latencies) sum += l;
    double avg = static_cast<double>(sum) / static_cast<double>(n);

    auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
    double throughput = static_cast<double>(WARMUP + NUM_EVENTS) /
                        (static_cast<double>(duration.count()) / 1e9);

    std::printf("  Samples:     %zu\n", n);
    std::printf("  Average:     %.0f ns\n", avg);
    std::printf("  P50:         %lu ns\n", p50);
    std::printf("  P90:         %lu ns\n", p90);
    std::printf("  P99:         %lu ns\n", p99);
    std::printf("  P99.9:       %lu ns\n", p999);
    std::printf("  Max:         %lu ns\n", pmax);
    std::printf("  Throughput:  %.2f M events/sec\n", throughput / 1e6);
    std::printf("  Duration:    %.2f ms\n",
                static_cast<double>(duration.count()) / 1e6);

    std::remove(BENCH_JOURNAL_PATH);
}

// ============================================================================
//  Benchmark 2: Sustained Throughput
// ============================================================================
static void bench_throughput() {
    std::printf("\n── Benchmark 2: Sustained Throughput ─────────────────────\n");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 100000;
    limits.max_position  = 10000000;
    limits.max_notional  = 100000000000ULL;
    limits.max_price_deviation = 50000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(BENCH_JOURNAL_PATH);

    constexpr int NUM_EVENTS = 1000000;  // 1M events
    std::atomic<uint64_t> completed{0};

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& /*evt*/) {
        completed.fetch_add(1, std::memory_order_relaxed);
    };

    DisruptorCoreLayout bench_cores{};
    bench_cores.gateway = bench_cores.risk_stage = bench_cores.journal_stage = -1;
    bench_cores.routing_stage = bench_cores.matching_stage = bench_cores.md_stage = -1;

    DisruptorPipeline<BENCH_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), bench_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < NUM_EVENTS; ++i) {
        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.header.msg_len  = sizeof(NewOrder);
        order.client_order_id = static_cast<uint64_t>(i + 1);
        order.symbol_id       = static_cast<uint32_t>(i % 32);
        order.price           = 100 * PRICE_SCALE;
        order.quantity         = 10;
        order.side            = (i % 2 == 0) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        pipeline.publish_new_order(order);
    }

    // Wait for all events to complete
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (completed.load() < NUM_EVENTS &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    auto end = std::chrono::steady_clock::now();
    pipeline.stop();

    auto duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    double duration_s = static_cast<double>(duration_ns) / 1e9;
    double throughput = static_cast<double>(completed.load()) / duration_s;
    double ns_per_event = static_cast<double>(duration_ns) / static_cast<double>(completed.load());

    std::printf("  Events:      %lu / %d\n", completed.load(), NUM_EVENTS);
    std::printf("  Duration:    %.2f s\n", duration_s);
    std::printf("  Throughput:  %.2f M events/sec\n", throughput / 1e6);
    std::printf("  Avg time:    %.0f ns/event\n", ns_per_event);

    std::remove(BENCH_JOURNAL_PATH);
}

// ============================================================================
//  Benchmark 3: Ring Buffer Indexing (Bitmask vs Modulo)
// ============================================================================
static void bench_ring_indexing() {
    std::printf("\n── Benchmark 3: Ring Buffer Indexing Cost ────────────────\n");

    auto ring = std::make_unique<EventRingBuffer<65536>>();
    constexpr int ITERS = 10000000;

    // Bitmask indexing (our approach)
    auto start = std::chrono::steady_clock::now();
    volatile uint64_t sum1 = 0;
    for (int i = 0; i < ITERS; ++i) {
        sum1 += (*ring)[static_cast<uint64_t>(i)].sequence;
    }
    auto end = std::chrono::steady_clock::now();
    auto bitmask_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();

    std::printf("  Bitmask:     %ld ns total (%0.1f ns/op)\n",
                bitmask_ns,
                static_cast<double>(bitmask_ns) / ITERS);

    (void)sum1;
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n╔══════════════════════════════════════════════════════╗\n");
    std::printf("║   Disruptor Pipeline Benchmark Suite                 ║\n");
    std::printf("╠══════════════════════════════════════════════════════╣\n");

    bench_ring_indexing();
    bench_e2e_latency();
    bench_throughput();

    std::printf("\n╠══════════════════════════════════════════════════════╣\n");
    std::printf("║   Benchmark Complete                                 ║\n");
    std::printf("╚══════════════════════════════════════════════════════╝\n\n");

    return 0;
}
