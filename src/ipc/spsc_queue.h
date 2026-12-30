#pragma once
// Lock-free queue for one producer and one consumer. They may be two threads, or
// two processes that share the memory.
//
// Memory order: the producer writes the slot and then stores head_ with release.
// The consumer loads head_ with acquire and then reads the slot, so when it sees
// the new head it also sees the data. tail_ does the same in the other direction,
// so the producer never overwrites a slot that is still being read.
//
// Each side keeps its own copy of the other side's index, and reads the shared
// one only when that copy says "full" or "empty". This saves most of the cache
// line transfers between the two cores.
//
// The indexes count up and never wrap, so all Capacity slots can be used.

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace exchange {

template <typename T, size_t Capacity>
class SpscQueue {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(std::atomic<uint64_t>::is_always_lock_free);

public:
    [[nodiscard]] bool try_push(const T& item) noexcept {
        const uint64_t head = head_.load(std::memory_order_relaxed);
        if (head - tail_seen_ == Capacity) {
            tail_seen_ = tail_.load(std::memory_order_acquire);
            if (head - tail_seen_ == Capacity) return false;
        }
        slot_[head & (Capacity - 1)] = item;
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    // Takes up to `max` items and returns how many. It returns 0 only when the queue
    // is empty, but it may return fewer than are waiting.
    size_t pop_batch(T* out, size_t max) noexcept {
        const uint64_t tail = tail_.load(std::memory_order_relaxed);
        if (head_seen_ == tail) {
            head_seen_ = head_.load(std::memory_order_acquire);
            if (head_seen_ == tail) return 0;
        }
        const size_t n = std::min<uint64_t>(max, head_seen_ - tail);
        for (size_t i = 0; i < n; ++i) out[i] = slot_[(tail + i) & (Capacity - 1)];
        tail_.store(tail + n, std::memory_order_release);
        return n;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
    }
    static constexpr size_t capacity() noexcept { return Capacity; }

private:
    // One cache line for each side, so they do not slow each other down.
    alignas(64) std::atomic<uint64_t> head_{0};
    uint64_t tail_seen_ = 0;
    alignas(64) std::atomic<uint64_t> tail_{0};
    uint64_t head_seen_ = 0;
    alignas(64) T slot_[Capacity];
};

}  // namespace exchange
