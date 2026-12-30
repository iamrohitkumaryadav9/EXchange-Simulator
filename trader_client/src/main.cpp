// ============================================================================
//  main.cpp — Trader Client Simulator multi-threaded runner
// ============================================================================

#include "trader_session.h"
#include <timestamp.h>
#include <iostream>
#include <thread>
#include <vector>
#include <string>
#include <memory>

using namespace exchange;

int main(int argc, char* argv[]) {
    std::string gateway_ip = "127.0.0.1";
    uint16_t gateway_port = 9001;
    size_t traders = 32;
    size_t orders = 100000;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--gateway-ip" && i + 1 < argc) gateway_ip = argv[++i];
        else if (arg == "--gateway-port" && i + 1 < argc) gateway_port = std::stoi(argv[++i]);
        else if (arg == "--traders" && i + 1 < argc) traders = std::stoull(argv[++i]);
        else if (arg == "--orders" && i + 1 < argc) orders = std::stoull(argv[++i]);
    }

    size_t orders_per_trader = orders / traders;
    if (orders_per_trader == 0) orders_per_trader = 1;

    std::vector<std::unique_ptr<TraderSession>> sessions;
    for (size_t i = 0; i < traders; ++i) {
        sessions.push_back(std::make_unique<TraderSession>(
            static_cast<uint32_t>(i + 1), gateway_ip.c_str(), gateway_port, orders_per_trader));
    }

    std::printf("[TRADER] Starting %zu traders. Target %zu orders per trader.\n", traders, orders_per_trader);

    uint64_t start_ns = clock_ns();

    std::vector<std::thread> threads;
    for (size_t i = 0; i < traders; ++i) {
        threads.emplace_back([&sessions, i]() {
            sessions[i]->run();
        });
    }

    // Wait for all traders to finish load generation
    for (auto& t : threads) {
        t.join();
    }

    uint64_t end_ns = clock_ns();
    double duration_sec = static_cast<double>(end_ns - start_ns) / 1e9;

    size_t total_sent = 0;
    size_t total_recv = 0;
    LatencyStats global_stats;

    for (const auto& s : sessions) {
        total_sent += s->get_orders_sent();
        total_recv += s->get_reports_received();
        global_stats.merge(s->get_latency_stats());
    }

    // Sort block of multi-million latencies to compute exact percentiles
    global_stats.compute_and_print();

    std::printf("\nThroughput Stats:\n");
    std::printf("  Orders Sent: %zu\n", total_sent);
    std::printf("  Execution Reports Rcv: %zu\n", total_recv);
    std::printf("  Time Elapsed: %.2f sec\n", duration_sec);
    if (duration_sec > 0) {
        std::printf("  Throughput:  %.0f orders/sec\n", static_cast<double>(total_sent) / duration_sec);
    }

    return 0;
}
