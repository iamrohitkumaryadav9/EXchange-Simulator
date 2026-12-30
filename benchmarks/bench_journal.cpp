// ============================================================================
//  bench_journal.cpp — Journal Append Throughput + Latency Benchmark
// ============================================================================

#include <journal.h>
#include <timestamp.h>
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <numeric>
#include <vector>
#include <unistd.h>

using namespace exchange;

int main() {
    const char* path = "/tmp/bench_journal.dat";
    ::unlink(path);

    std::printf("\n╔══════════════════════════════════════════════╗\n");
    std::printf("║   Journal Append Benchmark                    ║\n");
    std::printf("╠══════════════════════════════════════════════╣\n");

    JournalWriter writer(path);

    // Prepare a sample order
    NewOrder order{};
    order.client_order_id = 1;
    order.symbol_id = 1;
    order.price = 100'00000000LL;
    order.quantity = 100;
    order.side = Side::BUY;
    order.order_type = OrderType::LIMIT;
    order.time_in_force = TimeInForce::GTC;

    // ─── Warmup ─────────────────────────────────────────────────────
    for (int i = 0; i < 10000; ++i) {
        writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
    }

    // ─── Throughput benchmark ───────────────────────────────────────
    constexpr int N = 1'000'000;

    uint64_t start = clock_ns();
    for (int i = 0; i < N; ++i) {
        order.client_order_id = static_cast<uint64_t>(i);
        writer.append(MsgType::NEW_ORDER, static_cast<uint32_t>(i % 4),
                       &order, sizeof(NewOrder));
    }
    uint64_t elapsed = clock_ns() - start;

    double ops_per_sec = static_cast<double>(N) * 1e9 / static_cast<double>(elapsed);
    double ns_per_op   = static_cast<double>(elapsed) / static_cast<double>(N);

    std::printf("║  Throughput: %12.0f appends/sec             ║\n", ops_per_sec);
    std::printf("║  Latency:   %12.1f ns/append                ║\n", ns_per_op);

    // ─── Latency histogram ──────────────────────────────────────────
    constexpr int LAT_N = 100'000;
    std::vector<uint64_t> latencies(LAT_N);

    for (int i = 0; i < LAT_N; ++i) {
        uint64_t t0 = clock_ns();
        writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        latencies[static_cast<size_t>(i)] = clock_ns() - t0;
    }

    std::sort(latencies.begin(), latencies.end());

    double avg = static_cast<double>(
        std::accumulate(latencies.begin(), latencies.end(), 0ULL))
        / static_cast<double>(LAT_N);

    std::printf("║                                              ║\n");
    std::printf("║  Latency Distribution (%d samples):        ║\n", LAT_N);
    std::printf("║    Min:   %8lu ns                         ║\n", latencies[0]);
    std::printf("║    p50:   %8lu ns                         ║\n", latencies[LAT_N/2]);
    std::printf("║    p90:   %8lu ns                         ║\n", latencies[LAT_N*9/10]);
    std::printf("║    p99:   %8lu ns                         ║\n", latencies[LAT_N*99/100]);
    std::printf("║    p99.9: %8lu ns                         ║\n", latencies[LAT_N*999/1000]);
    std::printf("║    Max:   %8lu ns                         ║\n", latencies[LAT_N-1]);
    std::printf("║    Avg:   %8.1f ns                         ║\n", avg);

    std::printf("╚══════════════════════════════════════════════╝\n\n");

    ::unlink(path);
    return 0;
}
