#pragma once
// ============================================================================
//  sequence_barrier.h — Per-Stage Sequence Cursors & Barriers
// ============================================================================
//
//  Implements the Disruptor's coordination mechanism:
//    • Each stage has a SequenceCursor that tracks its progress
//    • Each stage has a SequenceBarrier that waits on the upstream cursor
//    • Deterministic ordering is guaranteed because:
//        1. Only ONE producer writes events (gateway)
//        2. Each stage processes events in strict ascending order
//        3. Each stage waits until upstream has advanced past the target seq
//
//  Cache-line isolation:
//    • Each SequenceCursor is padded to a full 64-byte cache line
//    • This prevents false sharing between stages running on different cores
//    • The cursor's atomic is the ONLY field in its cache line
//
//  Spin-wait strategy:
//    • _mm_pause() (x86 PAUSE instruction) on each retry
//    • Reduces pipeline stalls and power consumption during spin
//    • Alternative: yield() for non-latency-critical deployments
//
// ============================================================================

#include <atomic>
#include <cstdint>
#include <cstddef>
#include <immintrin.h>   // _mm_pause

namespace exchange {

// Forward declare cache line size (also in spsc_queue.h)
inline constexpr size_t DISRUPTOR_CACHE_LINE = 64;

// ============================================================================
//  SequenceCursor — Atomic counter padded to a full cache line
// ============================================================================
//
//  Each pipeline stage owns exactly one cursor, which it advances
//  monotonically after processing each event. Downstream stages
//  observe this cursor to know how far upstream has progressed.
//
struct alignas(DISRUPTOR_CACHE_LINE) SequenceCursor {
    std::atomic<uint64_t> value{0};

    // Padding ensures this cursor occupies an entire cache line,
    // preventing false sharing with adjacent cursors or other data.
    char _pad[DISRUPTOR_CACHE_LINE - sizeof(std::atomic<uint64_t>)];

    // ─── Publishing (release semantics) ─────────────────────────────
    //
    //  The owning stage calls publish() after processing an event.
    //  Release semantics ensure all writes to the event are visible
    //  before the cursor advance is visible to downstream stages.
    //
    void publish(uint64_t seq) noexcept {
        value.store(seq, std::memory_order_release);
    }

    // ─── Reading (acquire semantics) ────────────────────────────────
    //
    //  Downstream stages call load_acquire() to read this cursor.
    //  Acquire semantics ensure they see all writes made by the
    //  owning stage before this cursor value was published.
    //
    [[nodiscard]] uint64_t load_acquire() const noexcept {
        return value.load(std::memory_order_acquire);
    }

    // ─── Relaxed read (for the owning thread only) ──────────────────
    [[nodiscard]] uint64_t load_relaxed() const noexcept {
        return value.load(std::memory_order_relaxed);
    }
};
static_assert(sizeof(SequenceCursor) == DISRUPTOR_CACHE_LINE,
              "SequenceCursor must be exactly 1 cache line");

// ============================================================================
//  SequenceBarrier — Gating mechanism for downstream stages
// ============================================================================
//
//  A stage constructs a barrier with a reference to its upstream cursor.
//  The barrier provides a wait_for() method that spins until upstream
//  has advanced far enough.
//
//  Ordering guarantee:
//    If wait_for(k) returns v (where v > k), then all events with
//    sequence < v have been fully processed by the upstream stage.
//    This is guaranteed by the acquire/release semantics pairing.
//
class SequenceBarrier {
public:
    // Construct with a reference to the upstream stage's cursor
    explicit SequenceBarrier(const SequenceCursor& upstream) noexcept
        : upstream_(upstream)
        , cached_available_(0)
    {}

    // Wait until upstream has advanced past `required_seq`.
    //
    // Returns the highest available sequence.
    // This means all events with sequence < returned value are safe
    // to process.
    //
    // Uses cached value to avoid repeated atomic loads on each call.
    // Only refreshes from the atomic when the cached value is insufficient.
    //
    [[nodiscard]] uint64_t wait_for(uint64_t required_seq) noexcept {
        // Fast path: check cached value first (no atomic load)
        if (cached_available_ > required_seq) [[likely]] {
            return cached_available_;
        }

        // Slow path: spin on the upstream atomic
        uint64_t available;
        while ((available = upstream_.load_acquire()) <= required_seq) {
            _mm_pause();  // reduce power + pipeline stalls
        }

        cached_available_ = available;
        return available;
    }

    // Non-blocking check: returns current upstream position
    // without waiting. Returns 0 if upstream hasn't started.
    [[nodiscard]] uint64_t check() const noexcept {
        return upstream_.load_acquire();
    }

private:
    const SequenceCursor& upstream_;    // read-only reference
    uint64_t cached_available_;         // local cache of last known value
};

// ============================================================================
//  MultiSequenceBarrier — Wait on the SLOWEST of multiple upstream stages
// ============================================================================
//
//  Used when a stage depends on multiple upstream stages completing.
//  For example, if Matching depends on both Risk AND Journal completing
//  for a given event, it would use a MultiSequenceBarrier.
//
//  In our pipeline design, we use a linear chain, so this is provided
//  for extensibility but not currently used.
//
template <size_t N>
class MultiSequenceBarrier {
public:
    explicit MultiSequenceBarrier(
        const std::array<const SequenceCursor*, N>& upstreams) noexcept
        : upstreams_(upstreams)
        , cached_min_(0)
    {}

    [[nodiscard]] uint64_t wait_for(uint64_t required_seq) noexcept {
        if (cached_min_ > required_seq) [[likely]] {
            return cached_min_;
        }

        uint64_t min_val;
        do {
            min_val = UINT64_MAX;
            for (size_t i = 0; i < N; ++i) {
                uint64_t v = upstreams_[i]->load_acquire();
                if (v < min_val) min_val = v;
            }
            if (min_val <= required_seq) _mm_pause();
        } while (min_val <= required_seq);

        cached_min_ = min_val;
        return min_val;
    }

private:
    std::array<const SequenceCursor*, N> upstreams_;
    uint64_t cached_min_;
};

} // namespace exchange
