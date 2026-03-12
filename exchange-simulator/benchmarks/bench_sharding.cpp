// ============================================================================
//  bench_sharding.cpp — Multi-Shard Throughput Benchmark
// ============================================================================
//
//  Creates N matching engine shards in-process (direct function calls,
//  no SHM IPC) and measures aggregate throughput across all shards.
//
//  The benchmark distributes random orders across shards using the
//  deterministic symbol_to_shard() routing, then measures how throughput
//  scales with shard count.
//
//  Expected results (linear scaling):
//    1 shard  → ~1M orders/sec
//    2 shards → ~2M orders/sec
//    4 shards → ~4M orders/sec
//    8 shards → ~8M orders/sec
//
// ============================================================================

#include "matching_engine_shard.h"
#include "order_book.h"
#include <shard_config.h>
#include <timestamp.h>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>
#include <thread>
#include <atomic>
#include <algorithm>
#include <numeric>
#include <random>

using namespace exchange;

// ============================================================================
//  Benchmark configuration
// ============================================================================
static constexpr uint32_t WARMUP_ORDERS   = 10000;
static constexpr uint32_t BENCH_ORDERS    = 500000;  // Per shard
static constexpr uint32_t NUM_SYMBOLS     = 32;

// ============================================================================
//  Single-shard benchmark (direct order book calls)
// ============================================================================
static double bench_single_shard(uint32_t shard_id, uint32_t num_shards,
                                  uint32_t num_orders) {
    // Create shard
    MatchingEngineShard shard(shard_id, num_shards);

    // Collect symbols owned by this shard
    std::vector<uint32_t> my_symbols;
    for (uint32_t sym = 1; sym < NUM_SYMBOLS; ++sym) {
        if (symbol_to_shard(sym) == shard_id) {
            my_symbols.push_back(sym);
        }
    }

    if (my_symbols.empty()) return 0.0;

    // Generate orders
    std::mt19937 rng(42 + shard_id);
    std::uniform_int_distribution<uint32_t> sym_dist(0, static_cast<uint32_t>(my_symbols.size()) - 1);
    std::uniform_int_distribution<int64_t>  price_dist(90'00000000LL, 110'00000000LL);
    std::uniform_int_distribution<uint32_t> qty_dist(1, 100);
    std::uniform_int_distribution<int>      side_dist(0, 1);

    // Warmup
    for (uint32_t i = 0; i < WARMUP_ORDERS; ++i) {
        NewOrder order{};
        order.client_order_id = i;
        order.symbol_id       = my_symbols[sym_dist(rng)];
        order.price           = (price_dist(rng) / 1'000000LL) * 1'000000LL;
        order.quantity         = qty_dist(rng);
        order.side            = side_dist(rng) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        shard.on_new_order(1, order);
    }

    // Timed benchmark
    uint64_t start = clock_ns();

    for (uint32_t i = 0; i < num_orders; ++i) {
        NewOrder order{};
        order.client_order_id = WARMUP_ORDERS + i;
        order.symbol_id       = my_symbols[sym_dist(rng)];
        order.price           = (price_dist(rng) / 1'000000LL) * 1'000000LL;
        order.quantity         = qty_dist(rng);
        order.side            = side_dist(rng) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        shard.on_new_order(1, order);
    }

    uint64_t end = clock_ns();
    double elapsed_s = static_cast<double>(end - start) / 1e9;
    double ops_sec = static_cast<double>(num_orders) / elapsed_s;

    return ops_sec;
}

// ============================================================================
//  Multi-shard parallel benchmark
// ============================================================================
static void bench_multi_shard(uint32_t num_shards) {
    std::printf("\n══════════════════════════════════════════════\n");
    std::printf("  Sharding Benchmark: %u shard(s)\n", num_shards);
    std::printf("  Orders per shard: %u\n", BENCH_ORDERS);
    std::printf("══════════════════════════════════════════════\n");

    std::vector<double> shard_ops(num_shards, 0.0);
    std::vector<std::thread> threads;

    for (uint32_t i = 0; i < num_shards; ++i) {
        threads.emplace_back([i, num_shards, &shard_ops]() {
            shard_ops[i] = bench_single_shard(i, num_shards, BENCH_ORDERS);
        });
    }

    for (auto& t : threads) t.join();

    // Report results
    double total_ops = 0.0;
    for (uint32_t i = 0; i < num_shards; ++i) {
        std::printf("  Shard %u: %12.0f orders/sec (%.2f M/s)\n",
                    i, shard_ops[i], shard_ops[i] / 1e6);
        total_ops += shard_ops[i];
    }

    std::printf("  ────────────────────────────────────────────\n");
    std::printf("  TOTAL:   %12.0f orders/sec (%.2f M/s)\n",
                total_ops, total_ops / 1e6);
    std::printf("  Total orders processed: %u\n",
                num_shards * BENCH_ORDERS);
}

// ============================================================================
//  Main: benchmark 1, 2, 4 shards
// ============================================================================
int main() {
    std::printf("╔══════════════════════════════════════════════╗\n");
    std::printf("║     Exchange Simulator — Sharding Benchmark ║\n");
    std::printf("║     Symbols: %u   Orders/shard: %u       ║\n",
                NUM_SYMBOLS, BENCH_ORDERS);
    std::printf("╚══════════════════════════════════════════════╝\n");

    bench_multi_shard(1);
    bench_multi_shard(2);
    bench_multi_shard(4);

    std::printf("\n══════════════════════════════════════════════\n");
    std::printf("  Benchmark complete.\n");
    std::printf("  Expected: near-linear scaling with shard count\n");
    std::printf("══════════════════════════════════════════════\n\n");

    return 0;
}
