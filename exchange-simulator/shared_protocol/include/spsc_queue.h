#pragma once
// ============================================================================
//  spsc_queue.h — Production-Grade Lock-free SPSC Ring Buffer
// ============================================================================
//
//  High-performance single-producer single-consumer queue for shared memory
//  IPC between Gateway and Matching Engine.
//
//  Optimizations:
//    1. Cached remote indices — eliminates cross-core cache-line reads in the
//       common case (queue neither full nor empty). Producer caches tail,
//       consumer caches head. Only refreshed when the queue appears full/empty.
//
//    2. Cache-line isolation — head + cached_tail share the producer's cache
//       line; tail + cached_head share the consumer's. Zero false sharing.
//
//    3. Software prefetch — after a successful pop, prefetch the next slot
//       so it hits L1 on the next call.
//
//    4. Pointer-based try_pop — avoids std::optional construction overhead
//       on the hot path.
//
//    5. Relaxed sequencing — producer reads own head as relaxed (it's the
//       only writer); consumer reads own tail as relaxed (same reason).
//       Cross-core reads use acquire; stores use release.
//
//    6. 128-byte struct alignment — prevents the queue metadata from sharing
//       a (rare) 128-byte sector-boundary cache line with unrelated data.
//
// ============================================================================

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <optional>
#include <type_traits>

namespace exchange {

// ─── Cache line size (x86-64) ───────────────────────────────────────────────
inline constexpr size_t CACHE_LINE_SIZE = 64;

template <typename T, size_t Capacity>
class alignas(2 * CACHE_LINE_SIZE) SPSCQueue {
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of 2");
    static_assert(std::is_trivially_copyable_v<T>,
                  "Element type must be trivially copyable");

public:
    SPSCQueue() noexcept
        : head_(0), cached_tail_(0), tail_(0), cached_head_(0) {}

    // ─── Producer (single thread) ───────────────────────────────────────
    //
    // Memory ordering:
    //   - head_ load:  relaxed (only the producer writes head_)
    //   - tail_ load:  acquire (must see consumer's release store)
    //   - head_ store: release (slot write must be globally visible first)
    //
    [[nodiscard]] bool try_push(const T& item) noexcept {
        const size_t head = head_.load(std::memory_order_relaxed);
        const size_t next = (head + 1) & MASK;

        // Fast path: check cached tail (no cross-core read)
        if (next == cached_tail_) [[unlikely]] {
            // Slow path: refresh cached tail from the atomic
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (next == cached_tail_) [[unlikely]]
                return false;  // Queue truly full
        }

        slots_[head] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    // ─── Consumer (single thread) — std::optional version ───────────────
    //
    // Memory ordering:
    //   - tail_ load:  relaxed (only the consumer writes tail_)
    //   - head_ load:  acquire (must see producer's release store)
    //   - tail_ store: release (read must complete before tail advance)
    //
    [[nodiscard]] std::optional<T> try_pop() noexcept {
        const size_t tail = tail_.load(std::memory_order_relaxed);

        // Fast path: check cached head (no cross-core read)
        if (tail == cached_head_) [[unlikely]] {
            // Slow path: refresh cached head from the atomic
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail == cached_head_) [[unlikely]]
                return std::nullopt;  // Queue truly empty
        }

        T item = slots_[tail];
        tail_.store((tail + 1) & MASK, std::memory_order_release);

        // Prefetch next slot into L1 for the next pop call
        __builtin_prefetch(&slots_[(tail + 1) & MASK], 0, 3);

        return item;
    }

    // ─── Consumer (single thread) — pointer version (hot path) ──────────
    //
    // Avoids std::optional construction overhead. Returns true if a message
    // was dequeued into *out, false if the queue was empty.
    //
    [[nodiscard]] bool try_pop(T* out) noexcept {
        const size_t tail = tail_.load(std::memory_order_relaxed);

        if (tail == cached_head_) [[unlikely]] {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail == cached_head_) [[unlikely]]
                return false;
        }

        *out = slots_[tail];
        tail_.store((tail + 1) & MASK, std::memory_order_release);

        __builtin_prefetch(&slots_[(tail + 1) & MASK], 0, 3);

        return true;
    }

    // ─── Non-modifying queries ──────────────────────────────────────────
    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire)
            == tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] size_t size() const noexcept {
        const size_t h = head_.load(std::memory_order_acquire);
        const size_t t = tail_.load(std::memory_order_acquire);
        return (h - t) & MASK;
    }

    static constexpr size_t capacity() noexcept { return Capacity; }

private:
    static constexpr size_t MASK = Capacity - 1;

    // ─── Producer cache line ────────────────────────────────────────────
    //
    // head_ (atomic, written by producer) and cached_tail_ (plain, read/
    // written by producer only) share the same cache line. This means
    // the producer never causes a cross-core invalidation just to check
    // if the queue is full — it reads its local cached copy first.
    //
    alignas(CACHE_LINE_SIZE) std::atomic<size_t> head_;
    size_t cached_tail_;  // Producer's local cache of tail_

    // ─── Consumer cache line ────────────────────────────────────────────
    //
    // tail_ (atomic, written by consumer) and cached_head_ (plain, read/
    // written by consumer only) share the same cache line. Mirror of above.
    //
    alignas(CACHE_LINE_SIZE) std::atomic<size_t> tail_;
    size_t cached_head_;  // Consumer's local cache of head_

    // ─── Data slots ─────────────────────────────────────────────────────
    alignas(CACHE_LINE_SIZE) T slots_[Capacity];
};

} // namespace exchange
