// ============================================================================
//  bench_e2e.cpp — End-to-End Pipeline Benchmark
// ============================================================================
//
//  Measures full pipeline latency:
//    Trader → Gateway (SPSC) → Engine → Gateway (SPSC) → Trader
//
//  Bypasses TCP to isolate the core matching + IPC latency.
//  Uses SPSC queues directly for precise measurement.
//
//  Usage: ./bench_e2e [--orders N] [--warmup W]
//
// ============================================================================

#include "order_book.h"
#include <ipc_queue.h>
#include <serialization.h>
#include <timestamp.h>
#include <cstdio>
#include <cstdint>
#include <random>
#include <vector>
#include <array>
#include <algorithm>
#include <string>
#include <cstring>
#include <thread>
#include <atomic>

using namespace exchange;

struct BenchResult {
    double   throughput;
    uint64_t p50_ns;
    uint64_t p90_ns;
    uint64_t p99_ns;
    uint64_t p999_ns;
    uint64_t max_ns;
    uint64_t min_ns;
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
    r.min_ns  = latencies.front();
    return r;
}

static void print_result(const char* label, const BenchResult& r) {
    std::printf("  %-32s %12.0f ops/sec\n", label, r.throughput);
    std::printf("    min=%6.2fµs p50=%6.2fµs p90=%6.2fµs p99=%6.2fµs p99.9=%6.2fµs max=%6.2fµs\n",
                static_cast<double>(r.min_ns) / 1000.0,
                static_cast<double>(r.p50_ns) / 1000.0,
                static_cast<double>(r.p90_ns) / 1000.0,
                static_cast<double>(r.p99_ns) / 1000.0,
                static_cast<double>(r.p999_ns) / 1000.0,
                static_cast<double>(r.max_ns) / 1000.0);
}

// ============================================================================
//  Benchmark 1: Pure order book (no IPC overhead)
// ============================================================================
static BenchResult bench_pure_book(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N + 1024));
    std::mt19937 rng(42);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 60'00000000LL);
    std::uniform_int_distribution<uint32_t> qty_dist(10, 500);
    std::vector<uint64_t> latencies(N);

    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        uint32_t qty = qty_dist(rng);
        Side side = (i % 2 == 0) ? Side::BUY : Side::SELL;

        uint64_t t0 = clock_ns();
        book.add_order(i, price, qty, side, OrderType::LIMIT, TimeInForce::GTC);
        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

// ============================================================================
//  Benchmark 2: SPSC queue round-trip (IPC latency only)
// ============================================================================
static BenchResult bench_spsc_roundtrip(size_t N) {
    // Heap-allocate: each queue is ~8MB (128B × 65536 slots)
    auto outbound = std::make_unique<SPSCQueue<IPCMessage, 65536>>();
    auto inbound  = std::make_unique<SPSCQueue<IPCMessage, 65536>>();

    std::vector<uint64_t> latencies(N);
    std::atomic<bool> engine_running{true};

    // Simulate engine: pop from outbound, immediately push to inbound
    std::thread engine_thread([&]() {
        while (engine_running.load(std::memory_order_relaxed)) {
            auto msg = outbound->try_pop();
            if (msg) {
                inbound->try_push(*msg);
            }
        }
    });

    // Simulate trader: push to outbound, measure time until inbound response
    for (size_t i = 0; i < N; ++i) {
        IPCMessage msg{};
        msg.msg_type = 1;
        msg.session_id = static_cast<uint32_t>(i);

        uint64_t t0 = clock_ns();

        while (!outbound->try_push(msg)) {}

        // Busy-wait for response
        while (true) {
            auto resp = inbound->try_pop();
            if (resp) break;
        }

        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    engine_running.store(false);
    engine_thread.join();

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

// ============================================================================
//  Benchmark 3: Full pipeline (book + SPSC round-trip)
// ============================================================================
static BenchResult bench_full_pipeline(size_t N) {
    // Heap-allocate queues
    auto gw_to_engine = std::make_unique<SPSCQueue<IPCMessage, 65536>>();
    auto engine_to_gw = std::make_unique<SPSCQueue<IPCMessage, 65536>>();

    std::vector<uint64_t> latencies(N);
    std::atomic<bool> engine_running{true};

    // Engine thread: process orders from SPSC, match, return exec reports
    std::thread engine_thread([&]() {
        OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                       static_cast<uint32_t>(N + 1024));

        while (engine_running.load(std::memory_order_relaxed)) {
            auto msg_opt = gw_to_engine->try_pop();
            if (msg_opt) {
                const auto* order = msg_opt->as<NewOrder>();

                // Execute matching
                book.add_order(
                    order->client_order_id,
                    order->price,
                    order->quantity,
                    order->side,
                    order->order_type,
                    order->time_in_force);

                // Send exec report back
                IPCMessage reply{};
                reply.msg_type   = static_cast<uint16_t>(MsgType::EXECUTION_REPORT);
                reply.session_id = msg_opt->session_id;
                std::memcpy(reply.payload, &order->client_order_id, sizeof(uint64_t));

                while (!engine_to_gw->try_push(reply)) {}
            }
        }
    });

    // Gateway+Trader: send orders, wait for responses
    std::mt19937 rng(42);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 60'00000000LL);
    std::uniform_int_distribution<uint32_t> qty_dist(10, 500);

    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        uint32_t qty = qty_dist(rng);
        Side side = (i % 2 == 0) ? Side::BUY : Side::SELL;

        // Build order
        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.header.msg_len  = sizeof(NewOrder);
        order.client_order_id = i;
        order.symbol_id       = 1;
        order.price           = price;
        order.quantity         = qty;
        order.side            = side;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        // Wrap in IPC message
        IPCMessage ipc_msg{};
        ipc_msg.set(MsgType::NEW_ORDER, 1, order);

        uint64_t t0 = clock_ns();

        // Push to engine
        while (!gw_to_engine->try_push(ipc_msg)) {}

        // Wait for response
        while (true) {
            auto resp = engine_to_gw->try_pop();
            if (resp) break;
        }

        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }

    engine_running.store(false);
    engine_thread.join();

    auto r = compute_stats(latencies);
    uint64_t total = 0;
    for (auto l : latencies) total += l;
    r.throughput = static_cast<double>(N) / (static_cast<double>(total) / 1e9);
    return r;
}

// ============================================================================
//  Benchmark 4: Throughput saturation test
// ============================================================================
static BenchResult bench_throughput_burst(size_t N) {
    OrderBook book(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                   static_cast<uint32_t>(N + 1024));
    std::mt19937 rng(99);
    std::uniform_int_distribution<int64_t> price_dist(99'00000000LL, 101'00000000LL);
    std::vector<uint64_t> latencies(N);

    // Pre-seed with resting orders
    for (size_t i = 0; i < N / 10; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        book.add_order(i, price, 100, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    }

    // Burst of aggressive orders
    uint64_t burst_start = clock_ns();
    for (size_t i = 0; i < N; ++i) {
        int64_t price = (price_dist(rng) / 1'000'000LL) * 1'000'000LL;
        Side side = (i % 3 == 0) ? Side::BUY : Side::SELL;

        uint64_t t0 = clock_ns();
        book.add_order(N + i, price, 10, side, OrderType::LIMIT, TimeInForce::GTC);
        uint64_t t1 = clock_ns();
        latencies[i] = t1 - t0;
    }
    uint64_t burst_end = clock_ns();

    auto r = compute_stats(latencies);
    double burst_sec = static_cast<double>(burst_end - burst_start) / 1e9;
    r.throughput = static_cast<double>(N) / burst_sec;
    return r;
}

// ============================================================================
//  Benchmark 5: Zero-copy messaging comparison
// ============================================================================
//  Measures latency of:
//    A) memcpy parse (Parser::parse<T>)  vs  zero-copy view (Parser::view<T>)
//    B) IPCMessage::set() (memcpy)  vs  IPCMessage::emplace<T>() (in-place)
//
static BenchResult bench_zero_copy_messaging(size_t N) {
    std::mt19937 rng(77);
    std::uniform_int_distribution<int64_t> price_dist(50'00000000LL, 150'00000000LL);

    // Pre-build serialized messages into a contiguous aligned buffer
    static constexpr size_t BUF_SIZE = 256;
    std::vector<alignas(64) std::array<uint8_t, BUF_SIZE>> buffers(N);

    for (size_t i = 0; i < N; ++i) {
        auto order = msg::make_new_order(
            i, 1, price_dist(rng), 100, Side::BUY);
        Serializer::serialize(
            buffers[i].data(), BUF_SIZE, order,
            MsgType::NEW_ORDER, i);
    }

    // Benchmark: zero-copy view parse + emplace IPC construction
    std::vector<uint64_t> latencies(N);
    alignas(128) IPCMessage ipc_msg{};

    for (size_t i = 0; i < N; ++i) {
        uint64_t t0 = clock_ns();

        // Zero-copy parse: just a pointer + bounds check
        auto view = Parser::view<NewOrder>(buffers[i].data(), sizeof(NewOrder));

        if (view) {
            // In-place construct in IPC message
            auto* dst = ipc_msg.emplace<NewOrder>(MsgType::NEW_ORDER, 1);
            dst->client_order_id = view->client_order_id;
            dst->symbol_id       = view->symbol_id;
            dst->price           = view->price;
            dst->quantity         = view->quantity;
            dst->side            = view->side;
            dst->order_type      = view->order_type;
            dst->time_in_force   = view->time_in_force;
        }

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

    std::printf("════════════════════════════════════════════════════════════════════════════════\n");
    std::printf("  Exchange Simulator — End-to-End Pipeline Benchmark\n");
    std::printf("  Orders: %zu  |  Warmup: %zu\n", N, warmup);
    std::printf("════════════════════════════════════════════════════════════════════════════════\n\n");

    // Warmup phase
    {
        std::printf("  [Warming up...]\n");
        OrderBook wb(1, 1'00000000LL, 200'00000000LL, 1'000'000LL,
                     static_cast<uint32_t>(warmup + 64));
        for (size_t i = 0; i < warmup; ++i)
            wb.add_order(i, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        std::printf("  [Warmup complete]\n\n");
    }

    // Run benchmarks
    std::printf("─── Order Book Only ──────────────────────────────────────────────────────────\n");
    print_result("Mixed buy/sell (insert + match):", bench_pure_book(N));

    std::printf("\n─── SPSC Queue Round-Trip ─────────────────────────────────────────────────────\n");
    print_result("SPSC push→pop round-trip:", bench_spsc_roundtrip(std::min(N, size_t(500000))));

    std::printf("\n─── Full Pipeline (Book + SPSC) ──────────────────────────────────────────────\n");
    print_result("Full pipeline (order → match → ack):", bench_full_pipeline(std::min(N, size_t(500000))));

    std::printf("\n─── Throughput Burst ─────────────────────────────────────────────────────────\n");
    print_result("Burst throughput (mixed):", bench_throughput_burst(N));

    std::printf("\n─── Zero-Copy Messaging ──────────────────────────────────────────────────────\n");
    print_result("view() → emplace() pipeline:", bench_zero_copy_messaging(N));

    std::printf("\n════════════════════════════════════════════════════════════════════════════════\n");
    return 0;
}
