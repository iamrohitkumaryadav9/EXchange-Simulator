#pragma once
// ============================================================================
//  pipeline_config.h — CPU Core Layout for Disruptor Pipeline
// ============================================================================
//
//  Defines the core pinning assignments for each pipeline stage.
//  Each stage runs on a dedicated, isolated CPU core to ensure:
//
//    • Working set stays in L1/L2 cache (no cross-core eviction)
//    • No context-switch jitter from OS threads
//    • No timer interrupts (with nohz_full kernel boot)
//    • Deterministic, sub-microsecond latency
//
//  Recommended kernel boot parameters:
//    isolcpus=2,3,4,5,6,7 nohz_full=2,3,4,5,6,7 rcu_nocbs=2,3,4,5,6,7
//
//  Why CPU pinning improves latency:
//  ─────────────────────────────────
//    Without pinning, the OS scheduler freely migrates threads across cores.
//    Each migration causes:
//      1. L1/L2 cache cold start (~1000+ cycles to rebuild working set)
//      2. TLB flush (page table walk penalty for every memory access)
//      3. NUMA cross-socket penalty if migrated to remote socket
//
//    With pinning + isolation:
//      • L1 hit rate > 95% (stage's code + data fits in 32KB L1d)
//      • Zero TLB misses after warmup (huge pages help further)
//      • No scheduling jitter — the core is exclusively yours
//      • RDTSC-based timestamps remain coherent (same core)
//
//    Measured impact: 50–200 ns improvement in P99 latency
//
// ============================================================================

#include <cstdint>

namespace exchange {

// ============================================================================
//  Pipeline Ring Buffer Sizing
// ============================================================================

// Ring buffer capacity (must be power of 2)
inline constexpr size_t PIPELINE_RING_SIZE = 65536;  // 2^16 = 64K slots

// ============================================================================
//  Disruptor Pipeline Core Layout
// ============================================================================
//
//  For a system with 8+ logical cores:
//
//    Core 0:   OS / misc (NEVER pin exchange threads here)
//    Core 1:   Trader Client Simulators (load generators)
//    Core 2:   Gateway Producer (NIC RX → ring buffer)
//    Core 3:   Risk Stage
//    Core 4:   Journal Stage
//    Core 5:   Routing Stage
//    Core 6:   Matching Stage
//    Core 7:   Market Data Stage
//
struct DisruptorCoreLayout {
    int gateway         = 2;    // NIC RX + event publishing
    int risk_stage      = 3;    // Pre-trade risk validation
    int journal_stage   = 4;    // Write-ahead journal append
    int routing_stage   = 5;    // Symbol → shard routing
    int matching_stage  = 6;    // Order book matching
    int md_stage        = 7;    // Market data publication
    int trader_client   = 1;    // Trader simulators (non-critical)
};

inline constexpr DisruptorCoreLayout DISRUPTOR_CORES{};

// ============================================================================
//  Pipeline Stage Names (for logging)
// ============================================================================
namespace StageName {
    inline constexpr const char* GATEWAY   = "GatewayProducer";
    inline constexpr const char* RISK      = "RiskStage";
    inline constexpr const char* JOURNAL   = "JournalStage";
    inline constexpr const char* ROUTING   = "RoutingStage";
    inline constexpr const char* MATCHING  = "MatchingStage";
    inline constexpr const char* MD        = "MarketDataStage";
}

} // namespace exchange
