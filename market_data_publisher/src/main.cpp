// ============================================================================
//  main.cpp — Market Data Publisher entry point (Sharded Mode)
// ============================================================================
//
//  Launches:
//    1. MDFanIn thread — merges all shard MDP queues into /mdp_queue
//    2. Publisher     — reads from /mdp_queue and multicasts
//
// ============================================================================

#include "publisher.h"
#include "md_fanin.h"
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <memory>
#include <thread>

static std::unique_ptr<exchange::Publisher> g_publisher;
static std::unique_ptr<exchange::MDFanIn>   g_fanin;

static void signal_handler(int sig) {
    std::printf("\n[MDP] Caught signal %d, shutting down...\n", sig);
    if (g_fanin)     g_fanin->stop();
    if (g_publisher) g_publisher->stop();
}

int main(int argc, char* argv[]) {
    const char* mcast_group = "239.1.1.1";
    uint16_t    mcast_port  = 9002;

    if (argc > 1) mcast_group = argv[1];
    if (argc > 2) mcast_port  = static_cast<uint16_t>(std::atoi(argv[2]));

    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    // ─── Launch MD Fan-In thread (merges shard outputs) ─────────────
    g_fanin = std::make_unique<exchange::MDFanIn>();
    std::thread fanin_thread([&]() {
        g_fanin->run();
    });

    // ─── Launch Publisher on main thread ─────────────────────────────
    g_publisher = std::make_unique<exchange::Publisher>();
    g_publisher->run(mcast_group, mcast_port);

    // Cleanup
    if (fanin_thread.joinable()) fanin_thread.join();

    return 0;
}
