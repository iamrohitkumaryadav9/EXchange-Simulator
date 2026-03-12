// ============================================================================
//  bench_event_batching.cpp — Event Batching Throughput & Latency Benchmark
// ============================================================================
//
//  Compares pipeline performance with batching vs single-event mode.
//
//  Since the batch flag is compile-time, this benchmark runs the current
//  compiled mode and reports results. To compare, build once with
//  EXCHANGE_ENABLE_BATCHING defined and once without.
//
//  Metrics reported:
//    • Events/sec (throughput)
//    • P50, P99 latency (end-to-end)
//    • Average latency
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
#include <batch_config.h>

using namespace exchange;

static constexpr size_t BENCH_RING_SIZE = 65536;
static constexpr const char* BENCH_JOURNAL_PATH = "/tmp/bench_batching_journal.dat";

// ============================================================================
//  Create a pipeline with risk + journal + all stages
// ============================================================================
struct BenchContext {
    RiskEngine risk{64};
    RiskLimits limits{};
    JournalWriter* journal = nullptr;

    BenchContext() {
        limits.max_order_qty       = 100000;
        limits.max_position        = 10000000;
        limits.max_notional        = 100000000000ULL;
        limits.max_price_deviation = 50000 * PRICE_SCALE;
        limits.reference_price     = 100 * PRICE_SCALE;
        limits.enabled             = 1;
        risk.set_default_limits(limits);
        journal = new JournalWriter(BENCH_JOURNAL_PATH);
    }

    ~BenchContext() {
        delete journal;
        std::remove(BENCH_JOURNAL_PATH);
    }
};

// ============================================================================
//  Benchmark: End-to-End Latency
// ============================================================================
static void bench_latency(const char* label) {
    std::printf("\n── %s: End-to-End Latency ─────────────────────────\n", label);

    BenchContext ctx;

    constexpr int WARMUP     = 10000;
    constexpr int NUM_EVENTS = 200000;

    std::vector<uint64_t> latencies;
    latencies.reserve(NUM_EVENTS);

    std::atomic<uint64_t> collected{0};
    std::atomic<bool> done{false};

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& evt) {
        uint64_t now = clock_ns();
        if (evt.sequence >= WARMUP) {
            latencies.push_back(now - evt.timestamp_ns);
            uint64_t c = collected.fetch_add(1, std::memory_order_relaxed);
            if (c + 1 >= NUM_EVENTS) {
                done.store(true, std::memory_order_release);
            }
        }
    };

    // Don't pin cores in benchmark
    DisruptorCoreLayout cores{};
    cores.gateway = cores.risk_stage = cores.journal_stage = -1;
    cores.routing_stage = cores.matching_stage = cores.md_stage = -1;

    DisruptorPipeline<BENCH_RING_SIZE> pipeline(
        ctx.risk, *ctx.journal, std::move(md_output), cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto start = std::chrono::steady_clock::now();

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

    if (latencies.empty()) {
        std::printf("  ERROR: No samples collected!\n");
        return;
    }

    std::sort(latencies.begin(), latencies.end());

    size_t n = latencies.size();
    uint64_t sum = 0;
    for (auto l : latencies) sum += l;
    double avg = static_cast<double>(sum) / static_cast<double>(n);

    uint64_t p50  = latencies[static_cast<size_t>(static_cast<double>(n) * 0.50)];
    uint64_t p99  = latencies[static_cast<size_t>(static_cast<double>(n) * 0.99)];
    uint64_t p999 = latencies[static_cast<size_t>(static_cast<double>(n) * 0.999)];

    auto dur_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    double throughput = static_cast<double>(WARMUP + NUM_EVENTS) /
                        (static_cast<double>(dur_ns) / 1e9);

    std::printf("  Samples:     %zu\n", n);
    std::printf("  Average:     %.0f ns\n", avg);
    std::printf("  P50:         %lu ns\n", p50);
    std::printf("  P99:         %lu ns\n", p99);
    std::printf("  P99.9:       %lu ns\n", p999);
    std::printf("  Max:         %lu ns\n", latencies.back());
    std::printf("  Throughput:  %.2f M events/sec\n", throughput / 1e6);
}

// ============================================================================
//  Benchmark: Sustained Throughput
// ============================================================================
static void bench_throughput(const char* label) {
    std::printf("\n── %s: Sustained Throughput ───────────────────────\n", label);

    BenchContext ctx;

    constexpr int NUM_EVENTS = 1000000;
    std::atomic<uint64_t> completed{0};

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& /*evt*/) {
        completed.fetch_add(1, std::memory_order_relaxed);
    };

    DisruptorCoreLayout cores{};
    cores.gateway = cores.risk_stage = cores.journal_stage = -1;
    cores.routing_stage = cores.matching_stage = cores.md_stage = -1;

    DisruptorPipeline<BENCH_RING_SIZE> pipeline(
        ctx.risk, *ctx.journal, std::move(md_output), cores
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

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (completed.load() < NUM_EVENTS &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    auto end = std::chrono::steady_clock::now();
    pipeline.stop();

    auto dur_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    double dur_s = static_cast<double>(dur_ns) / 1e9;
    double throughput = static_cast<double>(completed.load()) / dur_s;
    double ns_per_evt = static_cast<double>(dur_ns) / static_cast<double>(completed.load());

    std::printf("  Events:      %lu / %d\n", completed.load(), NUM_EVENTS);
    std::printf("  Duration:    %.2f s\n", dur_s);
    std::printf("  Throughput:  %.2f M events/sec\n", throughput / 1e6);
    std::printf("  Avg time:    %.0f ns/event\n", ns_per_evt);
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n╔══════════════════════════════════════════════════════════╗\n");
    std::printf("║       Event Batching Pipeline Benchmark                 ║\n");
    std::printf("╠══════════════════════════════════════════════════════════╣\n");

#ifdef EXCHANGE_ENABLE_BATCHING
    const char* mode = "BATCHED";
    std::printf("║  Mode:          BATCHED (batch_size=%zu, prefetch=%zu)    \n",
                STAGE_BATCH_SIZE, BATCH_PREFETCH_AHEAD);
#else
    const char* mode = "SINGLE";
    std::printf("║  Mode:          SINGLE EVENT (per-event cursor publish)  \n");
#endif

    std::printf("║  Ring size:     %zu\n", BENCH_RING_SIZE);
    std::printf("╚══════════════════════════════════════════════════════════╝\n");

    bench_latency(mode);
    bench_throughput(mode);

    std::printf("\n╠══════════════════════════════════════════════════════════╣\n");
    std::printf("║  Benchmark Complete                                      ║\n");
    std::printf("╚══════════════════════════════════════════════════════════╝\n");

#ifdef EXCHANGE_ENABLE_BATCHING
    std::printf("\n  To compare, rebuild with EXCHANGE_ENABLE_BATCHING\n");
    std::printf("  commented out in batch_config.h and re-run.\n\n");
#else
    std::printf("\n  To compare, rebuild with EXCHANGE_ENABLE_BATCHING\n");
    std::printf("  defined in batch_config.h and re-run.\n\n");
#endif

    return 0;
}
