#pragma once
// ============================================================================
//  sharded_ipc.h — Per-Shard Shared Memory IPC Queues
// ============================================================================
//
//  Extends the existing IPC queue design to support N independent shard
//  channels. Each shard gets its own pair of SPSC queues in a dedicated
//  shared memory segment:
//
//    Gateway → Shard[i]:  orders routed by symbol_to_shard()
//    Shard[i] → Gateway:  execution reports from shard i
//
//  Memory layout per shard (same 128-byte IPCMessage, same 64K capacity):
//
//    ┌─────────────────────────────┐
//    │  ShardIPCQueues (shard i)   │
//    │  ├─ gw_to_shard  (8 MB)    │  Gateway writes, Shard reads
//    │  └─ shard_to_gw  (8 MB)    │  Shard writes, Gateway reads
//    └─────────────────────────────┘
//
//  Each shard also gets its own MDP output queue:
//
//    ┌─────────────────────────────┐
//    │  ShardMDPQueue (shard i)    │
//    │  └─ SPSCQueue<MDMessage>    │  Shard writes, FanIn reads
//    └─────────────────────────────┘
//
//  Cache considerations:
//    - Each shard's queues are in SEPARATE shared memory segments
//    - No two shards share a cache line (different mmap regions)
//    - Producer/consumer cache-line isolation is inherited from SPSCQueue
//
// ============================================================================

#include <cstdint>
#include <array>
#include <messages.h>
#include <spsc_queue.h>
#include <ipc_queue.h>
#include <shm_utils.h>
#include <shard_config.h>
#include <numa_allocator.h>

namespace exchange {

// ============================================================================
//  ShardIPCQueues — Per-shard bidirectional IPC channels
// ============================================================================
//
//  Identical structure to IPCQueues but named for shard context.
//  Each instance lives in its own SHM segment (/exchange_shard_N_ipc).
//
struct alignas(CACHE_LINE_SIZE) ShardIPCQueues {
    SPSCQueue<IPCMessage, IPC_QUEUE_CAPACITY> gw_to_shard;   // Gateway → Shard
    SPSCQueue<IPCMessage, IPC_QUEUE_CAPACITY> shard_to_gw;   // Shard → Gateway
};

// ============================================================================
//  MDP Queue Capacity (per shard)
// ============================================================================
//
//  Smaller than IPC queue — market data events are less frequent than orders.
//  4096 slots × 360B ≈ 1.4 MB per shard. Fits in a single huge page.
//
inline constexpr size_t SHARD_MDP_QUEUE_CAPACITY = 4096;

// ============================================================================
//  ShardMDPQueue — Per-shard market data output queue
// ============================================================================
//
//  Each shard pushes trade events and book updates here.
//  The MDFanIn thread reads from all shard MDP queues.
//
using ShardMDPQueue = SPSCQueue<MDMessage, SHARD_MDP_QUEUE_CAPACITY>;

// ============================================================================
//  Initialization helpers
// ============================================================================

// Create or attach to per-shard IPC queues
inline ShardIPCQueues* init_shard_ipc(uint32_t shard_id, bool create) {
    std::string name = shm_name_shard_ipc(shard_id);
    return init_shm<ShardIPCQueues>(name.c_str(), create);
}

// ─── NUMA-aware variant: allocate IPC queues on shard's NUMA node ──────────
//
//  Falls back to standard init_shard_ipc() if NUMA allocation fails.
//  Call during shard startup after pin_to_core().
//
inline ShardIPCQueues* init_shard_ipc_numa(uint32_t shard_id, bool create,
                                            int cpu_core) {
    // Try NUMA-local allocation first
    void* mem = numa_alloc_local(sizeof(ShardIPCQueues), cpu_core);
    if (mem) {
        auto* queues = new (mem) ShardIPCQueues{};
        numa_prefault(queues, sizeof(ShardIPCQueues));
        return queues;
    }
    // Fallback to SHM-based allocation
    return init_shard_ipc(shard_id, create);
}

// Create or attach to per-shard MDP queue
inline ShardMDPQueue* init_shard_mdp(uint32_t shard_id, bool create) {
    std::string name = shm_name_shard_mdp(shard_id);
    return init_shm<ShardMDPQueue>(name.c_str(), create);
}

// ============================================================================
//  GatewayShardContext — All shard connections from the gateway's perspective
// ============================================================================
//
//  The gateway holds one of these, containing pointers to all shard IPC
//  segments. Initialized at startup by attaching to each shard's SHM.
//
struct GatewayShardContext {
    std::array<ShardIPCQueues*, NUM_SHARDS> shards{};

    // Attach to all shard IPC segments (gateway side = consumer for create)
    bool attach_all() {
        for (uint32_t i = 0; i < NUM_SHARDS; ++i) {
            shards[i] = init_shard_ipc(i, false);
            if (!shards[i]) return false;
        }
        return true;
    }

    // Get the gw→shard queue for a given symbol
    [[nodiscard]] auto& queue_for_symbol(uint32_t symbol_id) noexcept {
        return shards[symbol_to_shard(symbol_id)]->gw_to_shard;
    }

    // Get the shard→gw queue for a given shard
    [[nodiscard]] auto& response_queue(uint32_t shard_id) noexcept {
        return shards[shard_id]->shard_to_gw;
    }
};

} // namespace exchange
