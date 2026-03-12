#pragma once
// ============================================================================
//  event_ring_buffer.h — Lock-Free Power-of-2 Ring Buffer (Disruptor Pattern)
// ============================================================================
//
//  Single shared ring buffer that replaces the per-shard SPSC queues.
//  All pipeline stages read/write events in-place using sequence barriers.
//
//  Key properties:
//    • Power-of-2 capacity enforced at compile time
//    • Bitmask indexing: index = sequence & (CAPACITY - 1)
//      → single AND instruction, no division/modulo
//    • Page-aligned backing array for TLB efficiency
//    • Pre-allocated — zero heap allocation during operation
//    • Events are 128-byte aligned for cache-line traversal
//
//  Concurrency model:
//    • Single producer (gateway) — no write contention
//    • Multiple consumers (stages) use SequenceBarrier to coordinate
//    • No locks, no CAS, no mutex anywhere
//
//  Memory sizing:
//    CAPACITY = 65536 → 65536 × sizeof(ExchangeEvent) per entry
//    With 128-byte alignment, memory is contiguous and prefetch-friendly.
//
// ============================================================================

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <exchange_event.h>

namespace exchange {

// ============================================================================
//  Default ring buffer size (adjustable at compile time)
// ============================================================================
inline constexpr size_t DEFAULT_RING_SIZE = 65536;  // 2^16

// ============================================================================
//  EventRingBuffer<N> — Cache-friendly pre-allocated event ring
// ============================================================================

template <size_t N = DEFAULT_RING_SIZE>
class EventRingBuffer {
    static_assert((N & (N - 1)) == 0,
                  "Ring buffer capacity must be a power of 2");
    static_assert(N >= 16,
                  "Ring buffer capacity must be at least 16");

public:
    static constexpr size_t CAPACITY = N;
    static constexpr size_t MASK     = N - 1;

    EventRingBuffer() noexcept {
        // Zero-initialize all events
        for (size_t i = 0; i < N; ++i) {
            events_[i].reset();
        }
    }

    // Non-copyable, non-movable (large pre-allocated array)
    EventRingBuffer(const EventRingBuffer&) = delete;
    EventRingBuffer& operator=(const EventRingBuffer&) = delete;
    EventRingBuffer(EventRingBuffer&&) = delete;
    EventRingBuffer& operator=(EventRingBuffer&&) = delete;

    // ─── Index into the ring by sequence number ─────────────────────
    //
    //  Single AND instruction — the core of the Disruptor pattern.
    //  No modulo, no division, no branch.
    //
    [[nodiscard]] ExchangeEvent& operator[](uint64_t sequence) noexcept {
        return events_[sequence & MASK];
    }

    [[nodiscard]] const ExchangeEvent& operator[](uint64_t sequence) const noexcept {
        return events_[sequence & MASK];
    }

    // ─── Direct pointer access for prefetch ─────────────────────────
    [[nodiscard]] ExchangeEvent* at(uint64_t sequence) noexcept {
        return &events_[sequence & MASK];
    }

    [[nodiscard]] const ExchangeEvent* at(uint64_t sequence) const noexcept {
        return &events_[sequence & MASK];
    }

    // ─── Metadata ───────────────────────────────────────────────────
    [[nodiscard]] static constexpr size_t capacity() noexcept { return N; }
    [[nodiscard]] static constexpr size_t mask()     noexcept { return MASK; }

    // ─── Prefetch a future slot into L1 cache ───────────────────────
    void prefetch(uint64_t sequence) const noexcept {
        __builtin_prefetch(&events_[sequence & MASK], 1, 3);
    }

    // ─── Touch all pages to prevent page faults on hot path ─────────
    void prefault() noexcept {
        volatile char* p = reinterpret_cast<volatile char*>(events_);
        size_t total = N * sizeof(ExchangeEvent);
        for (size_t off = 0; off < total; off += 4096) {
            p[off] = p[off];
        }
    }

private:
    // Page-aligned backing array
    // alignas ensures the first event starts on a page boundary
    alignas(4096) ExchangeEvent events_[N];
};

} // namespace exchange
