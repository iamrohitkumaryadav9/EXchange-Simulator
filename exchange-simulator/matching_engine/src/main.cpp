// ============================================================================
//  main.cpp — Matching Engine entry point (Sharded Mode)
// ============================================================================
//
//  Launches a ShardManager that spawns N matching engine shard threads,
//  each pinned to a dedicated CPU core.
//
// ============================================================================

#include "shard_manager.h"
#include <shard_config.h>
#include <cstdio>
#include <csignal>
#include <memory>

static std::unique_ptr<exchange::ShardManager> g_manager;

static void signal_handler(int sig) {
    std::printf("\n[ENGINE] Caught signal %d, shutting down...\n", sig);
    if (g_manager) g_manager->stop();
}

int main(int argc, char* argv[]) {
    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    uint32_t num_shards = exchange::NUM_SHARDS;
    if (argc > 1) {
        num_shards = static_cast<uint32_t>(std::atoi(argv[1]));
        if (num_shards == 0 || (num_shards & (num_shards - 1)) != 0) {
            std::fprintf(stderr, "Usage: %s [num_shards]\n"
                                 "  num_shards must be a power of 2 (default: %u)\n",
                         argv[0], exchange::NUM_SHARDS);
            return 1;
        }
    }

    std::printf("[ENGINE] Starting with %u shards\n", num_shards);

    g_manager = std::make_unique<exchange::ShardManager>(num_shards);
    g_manager->start();

    // Block main thread until all shards exit
    // (shards run in their own threads; stop() is called from signal handler)
    std::printf("[ENGINE] Main thread waiting for shutdown signal...\n");
    pause();  // Wait for signal

    return 0;
}
