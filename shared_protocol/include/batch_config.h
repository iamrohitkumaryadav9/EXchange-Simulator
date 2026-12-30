#pragma once
// ============================================================================
//  batch_config.h — Compile-Time Event Batching Configuration
// ============================================================================
//
//  Controls whether pipeline stages process events in batches or one-at-a-time.
//
//  When batching is ENABLED:
//    • Each stage processes up to STAGE_BATCH_SIZE events before publishing
//      its cursor to downstream stages
//    • Reduces cross-core cache-line invalidation of cursor atomics from
//      once-per-event to once-per-batch
//    • Deeper prefetch (BATCH_PREFETCH_AHEAD) improves cache hit rate
//    • Expected throughput gain: 3–5x (from ~2M to ~8M events/sec)
//
//  When batching is DISABLED:
//    • Per-event cursor publishing (original behavior)
//    • Lowest possible per-event latency (no batching delay)
//
//  Ordering guarantee:
//    Batching NEVER changes event processing order. Events within a batch
//    are still processed in strict ascending sequence order. The only
//    difference is when the downstream stages see the cursor advance.
//
//  To disable batching, comment out EXCHANGE_ENABLE_BATCHING below.
//
// ============================================================================

#include <cstddef>
#include <algorithm>

namespace exchange {

// ─── Master switch: comment out to disable batching ─────────────────────────
#define EXCHANGE_ENABLE_BATCHING

// ─── Batch size: max events processed per cursor publish ────────────────────
//
//  32 is the sweet spot for most workloads:
//    • Large enough to amortize cursor publish cost (1 atomic store per 32)
//    • Small enough to keep downstream stages responsive
//    • Fits naturally in L1 cache (32 × sizeof(ExchangeEvent))
//
inline constexpr size_t STAGE_BATCH_SIZE = 32;

// ─── Prefetch distance: how many events ahead to prefetch ───────────────────
//
//  4 events ahead = 4 × 128 bytes = 512 bytes
//  This is 8 cache lines — enough to hide a ~100 cycle L2 miss
//  while keeping the prefetch close enough to be useful.
//
inline constexpr size_t BATCH_PREFETCH_AHEAD = 4;

} // namespace exchange
