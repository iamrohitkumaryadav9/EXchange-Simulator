// ============================================================================
//  shard_manager.cpp — Shard Manager Implementation
// ============================================================================

#include "shard_manager.h"
#include <shard_config.h>
#include <cstdio>

namespace exchange {

ShardManager::ShardManager(uint32_t num_shards) {
    std::printf("[SHARD_MGR] Creating %u matching engine shards\n", num_shards);

    shards_.reserve(num_shards);
    for (uint32_t i = 0; i < num_shards; ++i) {
        shards_.push_back(
            std::make_unique<MatchingEngineShard>(i, num_shards));
    }

    // Print routing table for debugging
    print_shard_routing_table();
}

void ShardManager::start() {
    std::printf("[SHARD_MGR] Launching %zu shard threads...\n", shards_.size());

    threads_.reserve(shards_.size());
    for (auto& shard : shards_) {
        threads_.emplace_back([&shard]() {
            shard->run();
        });
    }

    std::printf("[SHARD_MGR] All %zu shards running\n", shards_.size());
}

void ShardManager::stop() {
    std::printf("[SHARD_MGR] Stopping all shards...\n");

    // Signal all shards to stop
    for (auto& shard : shards_) {
        shard->stop();
    }

    // Join all threads
    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    threads_.clear();
    std::printf("[SHARD_MGR] All shards stopped\n");
}

} // namespace exchange
