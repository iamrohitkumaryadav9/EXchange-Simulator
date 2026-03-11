// ============================================================================
//  bench_orderbook.cpp — Isolated hot-path micro-benchmark for the order book
// ============================================================================
//
//  Measures raw matching engine throughput WITHOUT network overhead.
//  This isolates the pure algorithmic cost of:
//    1. Order insertion (resting, no match)
//    2. Aggressive matching (1-for-1 sweeps)
//    3. Cancel operations (O(1) unlink)
//    4. Modify operations (fast path + slow path)
//    5. Mixed workload (realistic distribution)
//
//  Usage: ./bench_orderbook [--orders N] [--warmup W]
//
// ============================================================================

#include "order_book.h"
#include <timestamp.h>
#include <cstdio>
#include <cstdint>
#include <random>
#include <vector>
#include <algorithm>
#include <numeric>
#include <string>

using namespace exchange;

struct BenchResult {
    double   throughput;   // ops/sec
    uint64_t p50_ns;
    uint64_t p90_ns;
    uint64_t p99_ns;
    uint64_t p999_ns;
    uint64_t max_ns;
    uint64_t mean_ns;
};

static BenchResult compute_stats(std::vector<uint64_t>& latencies) {
    std::sort(latencies.begin(), latencies.end());
    size_t n = latencies.size();
    BenchResult r{};
    r.p50_ns  = latencies[n * 50 / 100];
    r.p90_ns  = latencies[n * 90 / 100];
    r.p99_ns  = latencies[n * 99 / 100];
    r.p999_ns = latencies[n * 999 / 1000];
    r.max_ns  = latencies.back();

    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.mean_ns = total / n;
    r.throughput = static_cast<double>(n) / (static_cast<double>(total) / 1e9);
    return r;
}

static void print_result(const char* label, const BenchResult& r) {
    std::printf("  %-32s %12.0f ops/sec  mean=%5.2fµs  p50=%5.2fµs  p90=%5.2fµs  p99=%5.2fµs  p99.9=%5.2fµs  max=%6.2fµs\n",
                label, r.throughput,
                static_cast<double>(r.mean_ns) / 1000.0,
                static_cast<double>(r.p50_ns) / 1000.0,
                static_cast<double>(r.p90_ns) / 1000.0,
                static_cast<double>(r.p99_ns) / 1000.0,
                static_cast<double>(r.p999_ns) / 1000.0,
                static_cast<double>(r.max_ns) / 1000.0);
}

// ─── Benchmark 1: Pure insertion (resting limit orders) ─────────────────────
static BenchResult bench_insert(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N + 1024));
    book.prefault_pool();

    std::mt19937 rng(42);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 60'00000000LL);
    std::uniform_int_distribution<uint32_t> qty_dist(10, 500);
    std::vector<uint64_t> latencies(N);

    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        uint32_t qty = qty_dist(rng);
        uint64_t t0 = clock_ns();
        book.add_order(i, price, qty, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    return compute_stats(latencies);
}

// ─── Benchmark 2: Aggressive matching (crossing orders) ─────────────────────
static BenchResult bench_match(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N * 2 + 1024));
    book.prefault_pool();

    std::mt19937 rng(99);
    std::uniform_int_distribution<int64_t> price_dist(100'00000000LL, 100'10000000LL);
    std::vector<uint64_t> latencies(N);

    // Seed resting asks
    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        book.add_order(i, price, 10, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    }

    // Measure aggressive buys sweeping through
    for (size_t i = 0; i < N; ++i) {
        uint64_t t0 = clock_ns();
        book.add_order(N + i, 100'10000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    return compute_stats(latencies);
}

// ─── Benchmark 3: Cancel operations ─────────────────────────────────────────
static BenchResult bench_cancel(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N + 1024));
    book.prefault_pool();

    std::mt19937 rng(77);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 60'00000000LL);
    std::vector<uint32_t> ids(N);
    std::vector<uint64_t> latencies(N);

    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        auto res = book.add_order(i, price, 100, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        ids[i] = res.exchange_order_id;
    }

    for (size_t i = 0; i < N; ++i) {
        uint64_t t0 = clock_ns();
        book.cancel_order(ids[i]);
        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    return compute_stats(latencies);
}

// ─── Benchmark 4: Modify operations ─────────────────────────────────────────
static BenchResult bench_modify(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N + 1024));
    book.prefault_pool();

    std::mt19937 rng(55);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 60'00000000LL);
    std::vector<uint32_t> ids(N);
    std::vector<uint64_t> latencies(N);

    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        auto res = book.add_order(i, price, 100, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        ids[i] = res.exchange_order_id;
    }

    // Mix of modifications: random prices (mostly cancel/replace path)
    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        uint32_t qty = 80;

        uint64_t t0 = clock_ns();
        auto mod = book.modify_order(ids[i], price, qty);
        uint64_t t1 = clock_ns();

        // Update ID for future ops (cancel/replace returns new ID)
        if (mod.new_exchange_order_id != NULL_ORDER_IDX) {
            ids[i] = mod.new_exchange_order_id;
        }
        latencies[i] = t1 - t0;
    }

    return compute_stats(latencies);
}

// ─── Benchmark 5: Mixed workload (realistic distribution) ───────────────────
//  60% inserts, 25% cancels, 10% modifies, 5% aggressive matches
static BenchResult bench_mixed(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N * 2 + 1024));
    book.prefault_pool();

    std::mt19937 rng(123);
    std::uniform_int_distribution<int64_t> bid_price(99'50000000LL, 100'00000000LL);
    std::uniform_int_distribution<int64_t> ask_price(100'00000000LL, 100'50000000LL);
    std::uniform_int_distribution<uint32_t> qty_dist(1, 100);
    std::uniform_int_distribution<int> op_dist(0, 99);
    std::vector<uint64_t> latencies;
    latencies.reserve(N);

    std::vector<uint32_t> live_buy_ids;
    std::vector<uint32_t> live_sell_ids;
    live_buy_ids.reserve(N);
    live_sell_ids.reserve(N);

    uint64_t client_id = 0;

    for (size_t i = 0; i < N; ++i) {
        int op = op_dist(rng);
        uint64_t t0, t1;

        if (op < 30) {
            // 30% — Insert resting BUY
            int64_t p = (bid_price(rng) / 1'000'000LL) * 1'000'000LL;
            t0 = clock_ns();
            auto res = book.add_order(client_id++, p, qty_dist(rng),
                                      Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
            t1 = clock_ns();
            if (res.exchange_order_id != NULL_ORDER_IDX)
                live_buy_ids.push_back(res.exchange_order_id);
        }
        else if (op < 60) {
            // 30% — Insert resting SELL
            int64_t p = (ask_price(rng) / 1'000'000LL) * 1'000'000LL;
            t0 = clock_ns();
            auto res = book.add_order(client_id++, p, qty_dist(rng),
                                      Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
            t1 = clock_ns();
            if (res.exchange_order_id != NULL_ORDER_IDX)
                live_sell_ids.push_back(res.exchange_order_id);
        }
        else if (op < 85) {
            // 25% — Cancel
            if (!live_buy_ids.empty() || !live_sell_ids.empty()) {
                uint32_t id;
                if (!live_buy_ids.empty() && (live_sell_ids.empty() || rng() % 2 == 0)) {
                    id = live_buy_ids.back();
                    live_buy_ids.pop_back();
                } else {
                    id = live_sell_ids.back();
                    live_sell_ids.pop_back();
                }
                t0 = clock_ns();
                book.cancel_order(id);
                t1 = clock_ns();
            } else {
                // No orders to cancel — insert instead
                int64_t p = (bid_price(rng) / 1'000'000LL) * 1'000'000LL;
                t0 = clock_ns();
                auto res = book.add_order(client_id++, p, qty_dist(rng),
                                          Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
                t1 = clock_ns();
                if (res.exchange_order_id != NULL_ORDER_IDX)
                    live_buy_ids.push_back(res.exchange_order_id);
            }
        }
        else if (op < 95) {
            // 10% — Modify (fast path: shrink)
            if (!live_buy_ids.empty()) {
                uint32_t id = live_buy_ids.back();
                int64_t p = (bid_price(rng) / 1'000'000LL) * 1'000'000LL;
                t0 = clock_ns();
                auto mod = book.modify_order(id, p, qty_dist(rng));
                t1 = clock_ns();
                if (mod.new_exchange_order_id != NULL_ORDER_IDX &&
                    mod.new_exchange_order_id != id) {
                    live_buy_ids.back() = mod.new_exchange_order_id;
                }
            } else {
                int64_t p = (bid_price(rng) / 1'000'000LL) * 1'000'000LL;
                t0 = clock_ns();
                auto res = book.add_order(client_id++, p, qty_dist(rng),
                                          Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
                t1 = clock_ns();
                if (res.exchange_order_id != NULL_ORDER_IDX)
                    live_buy_ids.push_back(res.exchange_order_id);
            }
        }
        else {
            // 5% — Aggressive match (market-like sweep)
            t0 = clock_ns();
            book.add_order(client_id++, 110'00000000LL, qty_dist(rng),
                           Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
            t1 = clock_ns();
        }

        latencies.push_back(t1 - t0);
    }

    return compute_stats(latencies);
}


int main(int argc, char* argv[]) {
    size_t N = 1'000'000;
    size_t warmup = 10'000;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--orders" && i + 1 < argc) N = std::stoull(argv[++i]);
        if (arg == "--warmup" && i + 1 < argc) warmup = std::stoull(argv[++i]);
    }

    std::printf("═══════════════════════════════════════════════════════════════════════════════════════════════════════\n");
    std::printf("  Exchange Simulator — Order Book Micro-Benchmark (Production-Grade Engine)\n");
    std::printf("  Orders: %zu  |  Warmup: %zu\n", N, warmup);
    std::printf("═══════════════════════════════════════════════════════════════════════════════════════════════════════\n\n");

    // CPU warmup
    {
        OrderBook wb(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                     static_cast<uint32_t>(warmup + 64));
        wb.prefault_pool();
        for (size_t i = 0; i < warmup; ++i)
            wb.add_order(i, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    }

    std::printf("  %-32s %12s  %7s  %7s  %7s  %7s  %9s  %8s\n",
                "Operation", "Throughput", "Mean", "p50", "p90", "p99", "p99.9", "Max");
    std::printf("  ────────────────────────────────────────────────────────────────────────────────────────────────\n");

    print_result("Resting Insert (no match):", bench_insert(N));
    print_result("Aggressive Match (1-for-1):", bench_match(N));
    print_result("Cancel (O(1) unlink):", bench_cancel(N));
    print_result("Modify (mixed fast/slow):", bench_modify(N));
    print_result("Mixed Workload (realistic):", bench_mixed(N));

    std::printf("\n═══════════════════════════════════════════════════════════════════════════════════════════════════════\n");
    return 0;
}
