#pragma once
// ============================================================================
//  shard_manager.h — Orchestrator for N Matching Engine Shards
// ============================================================================
//
//  Spawns and manages N MatchingEngineShard instances, each on a dedicated
//  thread pinned to an isolated CPU core.
//
//  Lifecycle:
//    1. ShardManager(num_shards) — creates shard objects
//    2. start()                  — launches threads (one per shard)
//    3. stop()                   — signals all shards, joins threads
//
//  Thread pinning is done inside each shard's run() method using
//  pin_to_core(SHARD_CORES.shard_core(shard_id)).
//
// ============================================================================

#include <cstdint>
#include <vector>
#include <memory>
#include <thread>
#include "matching_engine_shard.h"

namespace exchange {

class ShardManager {
public:
    explicit ShardManager(uint32_t num_shards = NUM_SHARDS);

    // Launch all shard threads (non-blocking, returns immediately)
    void start();

    // Signal all shards to stop and join their threads
    void stop();

    // Get shard count
    [[nodiscard]] uint32_t num_shards() const noexcept {
        return static_cast<uint32_t>(shards_.size());
    }

private:
    std::vector<std::unique_ptr<MatchingEngineShard>> shards_;
    std::vector<std::thread> threads_;
};

} // namespace exchange
