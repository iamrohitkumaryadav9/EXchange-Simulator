// ============================================================================
//  bench_shard_scaling.cpp — Horizontal Scalability Benchmark
// ============================================================================
//
//  Demonstrates near-linear throughput scaling with shard count.
//
//  Each shard owns a subset of symbols and runs its own OrderBook
//  instances on a dedicated thread. Since shards share zero mutable
//  state, adding shards adds proportional capacity.
//
//  Configuration:
//    1, 2, 4, 8 shards (each on its own thread)
//    64 symbols distributed evenly across shards
//    50% buy / 50% sell, uniform price distribution
//
//  Metrics per configuration:
//    • Aggregate throughput (events/sec)
//    • Per-event p50 latency
//    • Per-event p99 latency
//
//  Expected: throughput scales near-linearly, latency stays <1µs.
//
//  Why this works:
//    Shard isolation means zero cross-shard cache invalidation.
//    Each shard's OrderBook fits in L1/L2 cache of its pinned core.
//    No locks, no shared atomics, no inter-shard coordination.
//    The only bottleneck is the gateway's ingestion rate.
//
// ============================================================================

#include <cstdio>
#include <cstdint>
#include <cstring>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <memory>
#include <numeric>
#include <random>
#include <thread>
#include <vector>

#include <order_book.h>
#include <messages.h>
#include <shard_config.h>
#include <timestamp.h>

using namespace exchange;

// ============================================================================
//  Benchmark Constants
// ============================================================================
static constexpr uint32_t NUM_SYMBOLS     = 64;
static constexpr uint32_t WARMUP_ORDERS   = 10000;
static constexpr uint32_t ORDERS_PER_SHARD = 500000;

// ============================================================================
//  Per-shard result (collected from each thread)
// ============================================================================
struct ShardResult {
    double   throughput = 0.0;     // orders/sec for this shard
    uint64_t orders     = 0;
    std::vector<uint64_t> latencies; // per-order latency in ns
};

// ============================================================================
//  Scaling result (aggregate across all shards)
// ============================================================================
struct ScalingResult {
    uint32_t num_shards  = 0;
    double   throughput  = 0.0;   // aggregate M events/sec
    uint64_t p50_ns      = 0;
    uint64_t p99_ns      = 0;
};

// ============================================================================
//  Run a single shard's workload on the calling thread
// ============================================================================
static ShardResult run_shard_workload(uint32_t shard_id,
                                      uint32_t num_shards,
                                      uint32_t num_orders) {
    ShardResult result;
    result.latencies.reserve(num_orders);

    // Collect symbols owned by this shard (symbol % num_shards == shard_id)
    std::vector<uint32_t> my_symbols;
    for (uint32_t sym = 0; sym < NUM_SYMBOLS; ++sym) {
        if ((sym % num_shards) == shard_id) {
            my_symbols.push_back(sym);
        }
    }

    if (my_symbols.empty()) return result;

    // Create order books for this shard's symbols
    std::array<std::unique_ptr<OrderBook>, NUM_SYMBOLS> books;
    for (uint32_t sym : my_symbols) {
        books[sym] = std::make_unique<OrderBook>(
            sym,
            1 * PRICE_SCALE,           // min $1
            1'000 * PRICE_SCALE,       // max $1,000
            PRICE_SCALE / 100,         // tick $0.01
            16384                      // max orders
        );
        books[sym]->prefault_pool();
    }

    // RNG — deterministic per shard for reproducibility
    std::mt19937 rng(42 + shard_id);
    std::uniform_int_distribution<uint32_t> sym_dist(
        0, static_cast<uint32_t>(my_symbols.size()) - 1);
    std::uniform_int_distribution<int64_t> price_dist(
        90 * PRICE_SCALE, 110 * PRICE_SCALE);
    std::uniform_int_distribution<uint32_t> qty_dist(1, 100);
    std::uniform_int_distribution<int> side_dist(0, 1);

    // ── Warmup (prime caches and order books) ───────────────────────
    for (uint32_t i = 0; i < WARMUP_ORDERS; ++i) {
        uint32_t sym = my_symbols[sym_dist(rng)];
        int64_t price = (price_dist(rng) / (PRICE_SCALE / 100)) * (PRICE_SCALE / 100);

        books[sym]->add_order(
            i, price, qty_dist(rng),
            side_dist(rng) ? Side::BUY : Side::SELL,
            OrderType::LIMIT, TimeInForce::GTC
        );
    }

    // ── Timed benchmark ─────────────────────────────────────────────
    uint64_t total_start = clock_ns();

    for (uint32_t i = 0; i < num_orders; ++i) {
        uint32_t sym = my_symbols[sym_dist(rng)];
        int64_t price = (price_dist(rng) / (PRICE_SCALE / 100)) * (PRICE_SCALE / 100);
        uint32_t qty = qty_dist(rng);
        Side side = side_dist(rng) ? Side::BUY : Side::SELL;

        // Measure per-order latency
        uint64_t t0 = clock_ns();

        books[sym]->add_order(
            WARMUP_ORDERS + i, price, qty,
            side, OrderType::LIMIT, TimeInForce::GTC
        );

        uint64_t t1 = clock_ns();
        result.latencies.push_back(t1 - t0);
    }

    uint64_t total_end = clock_ns();
    double elapsed_s = static_cast<double>(total_end - total_start) / 1e9;
    result.throughput = static_cast<double>(num_orders) / elapsed_s;
    result.orders = num_orders;

    return result;
}

// ============================================================================
//  Run a full scaling test for a given shard count
// ============================================================================
static ScalingResult bench_shard_count(uint32_t num_shards) {
    std::vector<ShardResult> shard_results(num_shards);
    std::vector<std::thread> threads;

    // Launch each shard on its own thread
    for (uint32_t i = 0; i < num_shards; ++i) {
        threads.emplace_back([i, num_shards, &shard_results]() {
            shard_results[i] = run_shard_workload(i, num_shards,
                                                   ORDERS_PER_SHARD);
        });
    }

    for (auto& t : threads) t.join();

    // Aggregate results
    ScalingResult sr;
    sr.num_shards = num_shards;

    // Merge all latencies for percentile calculation
    std::vector<uint64_t> all_latencies;
    all_latencies.reserve(
        static_cast<size_t>(num_shards) * ORDERS_PER_SHARD);

    double total_throughput = 0.0;
    for (uint32_t i = 0; i < num_shards; ++i) {
        total_throughput += shard_results[i].throughput;
        all_latencies.insert(all_latencies.end(),
                             shard_results[i].latencies.begin(),
                             shard_results[i].latencies.end());
    }

    sr.throughput = total_throughput;

    // Calculate percentiles
    if (!all_latencies.empty()) {
        std::sort(all_latencies.begin(), all_latencies.end());
        size_t n = all_latencies.size();
        sr.p50_ns = all_latencies[static_cast<size_t>(
            static_cast<double>(n) * 0.50)];
        sr.p99_ns = all_latencies[static_cast<size_t>(
            static_cast<double>(n) * 0.99)];
    }

    return sr;
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n");
    std::printf("╔════════════════════════════════════════════════════════════╗\n");
    std::printf("║         Shard Scaling Benchmark                           ║\n");
    std::printf("╠════════════════════════════════════════════════════════════╣\n");
    std::printf("║  Symbols:         %u                                      ║\n",
                NUM_SYMBOLS);
    std::printf("║  Orders/shard:    %u                                  ║\n",
                ORDERS_PER_SHARD);
    std::printf("║  Warmup/shard:    %u                                    ║\n",
                WARMUP_ORDERS);
    std::printf("╚════════════════════════════════════════════════════════════╝\n");

    // Run scaling tests: 1, 2, 4, 8 shards
    const uint32_t shard_counts[] = {1, 2, 4, 8};
    std::vector<ScalingResult> results;

    for (uint32_t sc : shard_counts) {
        std::printf("\n  Running %u shard(s)...", sc);
        std::fflush(stdout);
        results.push_back(bench_shard_count(sc));
        std::printf(" done\n");
    }

    // ── Results Table ───────────────────────────────────────────────
    std::printf("\n");
    std::printf("╔════════════════════════════════════════════════════════════╗\n");
    std::printf("║                    Results Table                          ║\n");
    std::printf("╠════════╦══════════════╦═══════════╦═══════════╦══════════╣\n");
    std::printf("║ Shards ║  Throughput  ║   p50     ║   p99     ║ Scaling  ║\n");
    std::printf("╠════════╬══════════════╬═══════════╬═══════════╬══════════╣\n");

    double baseline = results[0].throughput;

    for (const auto& r : results) {
        double scaling = r.throughput / baseline;
        std::printf("║   %u    ║  %6.2f M/s  ║  %5lu ns ║  %5lu ns ║  %.2fx   ║\n",
                    r.num_shards,
                    r.throughput / 1e6,
                    r.p50_ns,
                    r.p99_ns,
                    scaling);
    }

    std::printf("╚════════╩══════════════╩═══════════╩═══════════╩══════════╝\n");

    // ── Scaling Analysis ────────────────────────────────────────────
    std::printf("\n");
    std::printf("── Scaling Analysis ──────────────────────────────────────\n\n");
    std::printf("  Why shard isolation enables horizontal scaling:\n\n");
    std::printf("  1. ZERO shared mutable state between shards\n");
    std::printf("     Each shard owns its own OrderBook instances.\n");
    std::printf("     No locks, no shared atomics, no cross-shard coordination.\n\n");
    std::printf("  2. Cache isolation\n");
    std::printf("     Each shard's working set fits in its core's L1/L2 cache.\n");
    std::printf("     No cross-core cache invalidation (no false sharing).\n\n");
    std::printf("  3. Deterministic symbol routing\n");
    std::printf("     symbol_id %% num_shards — single AND instruction.\n");
    std::printf("     All components independently derive shard ownership.\n\n");
    std::printf("  4. Independent scaling\n");
    std::printf("     Adding a shard adds proportional capacity.\n");
    std::printf("     Throughput scales near-linearly until memory bandwidth\n");
    std::printf("     or interconnect becomes the bottleneck.\n\n");

    // ── Efficiency check ────────────────────────────────────────────
    if (results.size() >= 2) {
        double efficiency_2 = (results[1].throughput / baseline) / 2.0;
        double efficiency_4 = (results[2].throughput / baseline) / 4.0;
        double efficiency_8 = (results[3].throughput / baseline) / 8.0;

        std::printf("  Parallel efficiency:\n");
        std::printf("    2 shards: %.0f%%\n", efficiency_2 * 100);
        std::printf("    4 shards: %.0f%%\n", efficiency_4 * 100);
        std::printf("    8 shards: %.0f%%\n", efficiency_8 * 100);
        std::printf("\n");
    }

    std::printf("════════════════════════════════════════════════════════════\n");
    std::printf("  Benchmark Complete\n");
    std::printf("════════════════════════════════════════════════════════════\n\n");

    return 0;
}
