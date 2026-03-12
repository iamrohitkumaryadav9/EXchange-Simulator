#pragma once
// ============================================================================
//  replay_config.h — Deterministic Replay Mode Configuration
// ============================================================================
//
//  Controls whether the system runs in live trading mode or replay mode.
//
//  In REPLAY mode:
//    • NIC input is disabled — events come from journal only
//    • Event batching is disabled — single-event processing for determinism
//    • Async market data publishing is disabled — synchronous processing
//    • Events are injected strictly by journal sequence order
//
//  In LIVE mode:
//    • Normal operation — no replay-related behavior
//
// ============================================================================

#include <cstdint>
#include <cstddef>

namespace exchange {

// ============================================================================
//  Replay Mode
// ============================================================================
enum class ReplayMode : uint8_t {
    LIVE   = 0,   // Normal live trading
    REPLAY = 1    // Deterministic replay from journal
};

// ============================================================================
//  Replay Constants
// ============================================================================

// Maximum events replayed per run (0 = unlimited)
inline constexpr size_t REPLAY_MAX_EVENTS = 0;

// Hash seed for determinism verification (FNV-1a)
inline constexpr uint64_t REPLAY_HASH_SEED = 0xcbf29ce484222325ULL;
inline constexpr uint64_t REPLAY_HASH_PRIME = 0x100000001b3ULL;

// ============================================================================
//  ReplayResult — Collected output from a single replay run
// ============================================================================
//
//  Used to compare two replay runs for determinism verification.
//  Instead of storing every fill (potentially millions), we maintain
//  a running hash that captures the exact order and content of all
//  match results. Two identical hashes = identical replay.
//
struct ReplayResult {
    uint64_t events_processed   = 0;
    uint64_t total_fills        = 0;
    uint64_t total_orders_added = 0;
    uint64_t total_cancels      = 0;
    uint64_t total_modifies     = 0;
    uint64_t total_rejects      = 0;

    // Running hash of all match results (sequence-sensitive)
    uint64_t determinism_hash   = REPLAY_HASH_SEED;

    // Incorporate a value into the running hash (FNV-1a)
    void hash_value(uint64_t val) noexcept {
        determinism_hash ^= val;
        determinism_hash *= REPLAY_HASH_PRIME;
    }

    // Hash an arbitrary block of bytes
    void hash_bytes(const void* data, size_t len) noexcept {
        const auto* p = static_cast<const uint8_t*>(data);
        for (size_t i = 0; i < len; ++i) {
            determinism_hash ^= p[i];
            determinism_hash *= REPLAY_HASH_PRIME;
        }
    }

    bool operator==(const ReplayResult& o) const noexcept {
        return events_processed   == o.events_processed
            && total_fills        == o.total_fills
            && total_orders_added == o.total_orders_added
            && total_cancels      == o.total_cancels
            && total_modifies     == o.total_modifies
            && total_rejects      == o.total_rejects
            && determinism_hash   == o.determinism_hash;
    }

    bool operator!=(const ReplayResult& o) const noexcept {
        return !(*this == o);
    }
};

} // namespace exchange
