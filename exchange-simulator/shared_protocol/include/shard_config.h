#pragma once
// ============================================================================
//  shard_config.h — Symbol Sharding Configuration & Routing
// ============================================================================
//
//  Deterministic symbol → shard routing used by all components:
//    - Gateway:           route incoming orders to correct shard queue
//    - MatchingEngineShard: verify symbol ownership on startup
//    - MarketDataFanIn:   attach to all shard MDP queues
//
//  Routing algorithm:
//    shard_id = symbol_id % NUM_SHARDS
//
//  This is the same approach used by CME Globex, Nasdaq ITCH, and most
//  production exchanges. Using modular arithmetic on the numeric symbol_id
//  (already an integer in our protocol) avoids hash function overhead.
//  The mapping is stateless — both gateway and any downstream consumer
//  can independently derive which shard owns a symbol.
//
//  NUM_SHARDS is constexpr power-of-2 so the modulo compiles to a
//  single AND instruction: symbol_id & (NUM_SHARDS - 1).
//
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <string>

namespace exchange {

// ============================================================================
//  Shard Constants
// ============================================================================

// Number of matching engine shards (must be power of 2 for bitmask routing)
inline constexpr uint32_t NUM_SHARDS = 4;
static_assert((NUM_SHARDS & (NUM_SHARDS - 1)) == 0,
              "NUM_SHARDS must be a power of 2");

// Maximum symbols supported across all shards
inline constexpr uint32_t MAX_SYMBOLS_TOTAL = 64;

// Maximum symbols per shard (ceil division)
inline constexpr uint32_t MAX_SYMBOLS_PER_SHARD =
    (MAX_SYMBOLS_TOTAL + NUM_SHARDS - 1) / NUM_SHARDS;

// ============================================================================
//  Symbol → Shard Router (compile-time evaluable, branchless)
// ============================================================================
//
//  Uses bitmask instead of modulo for single-instruction routing:
//    symbol_id & (NUM_SHARDS - 1)
//
//  This generates a single AND instruction on x86-64.
//
[[nodiscard]] inline constexpr uint32_t
symbol_to_shard(uint32_t symbol_id) noexcept {
    return symbol_id & (NUM_SHARDS - 1);
}

// Check if a symbol belongs to a specific shard
[[nodiscard]] inline constexpr bool
symbol_owned_by_shard(uint32_t symbol_id, uint32_t shard_id) noexcept {
    return symbol_to_shard(symbol_id) == shard_id;
}

// ============================================================================
//  Per-Shard Shared Memory Names
// ============================================================================
//
//  Each shard gets its own SHM segments for:
//    1. IPC queues (gateway ↔ shard)
//    2. MDP queue  (shard → market data fan-in)
//
//  Naming convention: /exchange_shard_<N>_<purpose>
//

inline std::string shm_name_shard_ipc(uint32_t shard_id) {
    return "/exchange_shard_" + std::to_string(shard_id) + "_ipc";
}

inline std::string shm_name_shard_mdp(uint32_t shard_id) {
    return "/exchange_shard_" + std::to_string(shard_id) + "_mdp";
}

// Legacy single-engine names (kept for backward compatibility)
inline constexpr const char* SHM_LEGACY_IPC = "/exchange_ipc_queues";
inline constexpr const char* SHM_LEGACY_MDP = "/mdp_queue";

// ============================================================================
//  CPU Core Layout for Sharded Architecture
// ============================================================================
//
//  Recommended core assignment (8+ core system):
//
//    Core 0:   OS + misc (never pin exchange threads here)
//    Core 1:   Trader Client Simulators
//    Core 2:   Order Gateway (TCP accept + I/O + routing)
//    Core 3:   Market Data Fan-In (merge shard outputs)
//    Core 4:   MatchingEngineShard[0]  ◄── ISOLATED (most critical)
//    Core 5:   MatchingEngineShard[1]  ◄── ISOLATED
//    Core 6:   MatchingEngineShard[2]  ◄── ISOLATED
//    Core 7:   MatchingEngineShard[3]  ◄── ISOLATED
//    Core 8:   Market Data Publisher (multicast send)
//
//  Kernel boot: isolcpus=2,3,4,5,6,7,8 nohz_full=4,5,6,7 rcu_nocbs=4,5,6,7
//
struct ShardedCoreLayout {
    int gateway         = 2;    // Gateway I/O + routing
    int md_fanin        = 3;    // Market data fan-in merger
    int shard_base      = 4;    // First shard core (shards use base..base+N-1)
    int md_publisher    = 8;    // Market data publisher (multicast)
    int trader_client   = 1;    // Trader client simulators

    // Get core for shard N
    [[nodiscard]] int shard_core(uint32_t shard_id) const noexcept {
        return shard_base + static_cast<int>(shard_id);
    }
};

inline constexpr ShardedCoreLayout SHARD_CORES{};

// ============================================================================
//  Debug: Print shard routing table
// ============================================================================
inline void print_shard_routing_table() {
    std::printf("\n╔══════════════════════════════════════╗\n");
    std::printf("║     Symbol → Shard Routing Table     ║\n");
    std::printf("╠══════════════════════════════════════╣\n");
    for (uint32_t sym = 0; sym < MAX_SYMBOLS_TOTAL; ++sym) {
        std::printf("║  Symbol %2u  →  Shard %u  (core %d)    ║\n",
                    sym, symbol_to_shard(sym),
                    SHARD_CORES.shard_core(symbol_to_shard(sym)));
    }
    std::printf("╚══════════════════════════════════════╝\n\n");
}

} // namespace exchange
