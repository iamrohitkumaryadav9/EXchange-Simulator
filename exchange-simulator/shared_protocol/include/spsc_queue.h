#pragma once
// ============================================================================
//  spsc_queue.h — Lock-free Single-Producer Single-Consumer ring buffer
// ============================================================================
//
//  Used for Engine → Market Data Publisher communication via shared memory.
//  Zero-copy, zero-syscall, cache-line padded to prevent false sharing.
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
class SPSCQueue {
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of 2");
    static_assert(std::is_trivially_copyable_v<T>,
                  "Element type must be trivially copyable");

public:
    SPSCQueue() : head_(0), tail_(0) {}

    // ─── Producer (single thread) ───────────────────────────────────────
    [[nodiscard]] bool try_push(const T& item) noexcept {
        const size_t head = head_.load(std::memory_order_relaxed);
        const size_t next = (head + 1) & MASK;

        if (next == tail_.load(std::memory_order_acquire)) [[unlikely]]
            return false;  // Full

        slots_[head] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    // ─── Consumer (single thread) ───────────────────────────────────────
    [[nodiscard]] std::optional<T> try_pop() noexcept {
        const size_t tail = tail_.load(std::memory_order_relaxed);

        if (tail == head_.load(std::memory_order_acquire)) [[unlikely]]
            return std::nullopt;  // Empty

        T item = slots_[tail];
        tail_.store((tail + 1) & MASK, std::memory_order_release);
        return item;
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

    // ─── Cache-line padded to prevent false sharing ─────────────────────
    alignas(CACHE_LINE_SIZE) std::atomic<size_t> head_;
    char pad1_[CACHE_LINE_SIZE - sizeof(std::atomic<size_t>)];

    alignas(CACHE_LINE_SIZE) std::atomic<size_t> tail_;
    char pad2_[CACHE_LINE_SIZE - sizeof(std::atomic<size_t>)];

    alignas(CACHE_LINE_SIZE) T slots_[Capacity];
};

} // namespace exchange
