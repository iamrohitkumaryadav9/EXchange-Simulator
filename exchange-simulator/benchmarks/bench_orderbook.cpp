// ============================================================================
//  bench_orderbook.cpp — Isolated hot-path micro-benchmark for the order book
// ============================================================================
//
//  Measures raw matching engine throughput WITHOUT network overhead.
//  This isolates the pure algorithmic cost of:
//    1. Order insertion
//    2. Aggressive matching (sweeps)
//    3. Cancel / Modify operations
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
#include <string>

using namespace exchange;

struct BenchResult {
    double   throughput;   // ops/sec
    uint64_t p50_ns;
    uint64_t p90_ns;
    uint64_t p99_ns;
    uint64_t p999_ns;
    uint64_t max_ns;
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
    return r;
}

static void print_result(const char* label, const BenchResult& r) {
    std::printf("  %-28s %12.0f ops/sec | p50=%6.2fµs p90=%6.2fµs p99=%6.2fµs p99.9=%6.2fµs max=%6.2fµs\n",
                label, r.throughput,
                static_cast<double>(r.p50_ns) / 1000.0,
                static_cast<double>(r.p90_ns) / 1000.0,
                static_cast<double>(r.p99_ns) / 1000.0,
                static_cast<double>(r.p999_ns) / 1000.0,
                static_cast<double>(r.max_ns) / 1000.0);
}

// ─── Benchmark 1: Pure insertion (resting limit orders) ─────────────────────
static BenchResult bench_insert(size_t N) {
    // Wide price range to prevent crossing
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL, static_cast<uint32_t>(N + 1024));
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

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

// ─── Benchmark 2: Aggressive matching (crossing orders) ─────────────────────
static BenchResult bench_match(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL, static_cast<uint32_t>(N * 2 + 1024));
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

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

// ─── Benchmark 3: Cancel operations ─────────────────────────────────────────
static BenchResult bench_cancel(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL, static_cast<uint32_t>(N + 1024));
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

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

int main(int argc, char* argv[]) {
    size_t N = 1'000'000;
    size_t warmup = 10'000;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--orders" && i + 1 < argc) N = std::stoull(argv[++i]);
        if (arg == "--warmup" && i + 1 < argc) warmup = std::stoull(argv[++i]);
    }

    std::printf("═══════════════════════════════════════════════════════════════════════════════\n");
    std::printf("  Exchange Simulator — Order Book Micro-Benchmark\n");
    std::printf("  Orders: %zu  |  Warmup: %zu\n", N, warmup);
    std::printf("═══════════════════════════════════════════════════════════════════════════════\n\n");

    // Warmup
    {
        OrderBook wb(1, 1'00000000LL, 200'00000000LL, 1'000'000LL, static_cast<uint32_t>(warmup + 64));
        for (size_t i = 0; i < warmup; ++i)
            wb.add_order(i, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    }

    print_result("Resting Insert (no match):", bench_insert(N));
    print_result("Aggressive Match (1-for-1):", bench_match(N));
    print_result("Cancel (O(1) unlink):", bench_cancel(N));

    std::printf("\n═══════════════════════════════════════════════════════════════════════════════\n");
    return 0;
}
