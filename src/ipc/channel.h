#pragma once
// The shared memory between the gateway and the engine.
//
// The engine creates it. It stays when either process dies, and the one that
// comes back carries on with the same queues. That is safe because each side
// moves its index only after it has finished with the slot.

#include <atomic>
#include <cstdint>
#include <string>
#include <utility>

#include "common/system.h"
#include "common/types.h"
#include "ipc/spsc_queue.h"

namespace exchange {

inline constexpr uint32_t kMaxShards = 64;

// "I am alive", written often by its owner. Uses the monotonic clock, which is
// the same in every process on the machine.
struct alignas(64) Heartbeat {
    std::atomic<uint64_t> last{0};

    void beat(uint64_t now) noexcept { last.store(now, std::memory_order_release); }
    [[nodiscard]] bool alive(uint64_t now) const noexcept {
        return now < last.load(std::memory_order_acquire) + 1'000'000'000;
    }
};

struct ShardChannel {
    SpscQueue<Command, 1 << 16> commands;    // gateway -> shard
    SpscQueue<ExecReport, 1 << 16> reports;  // shard -> gateway
    Heartbeat engine;
};

struct ChannelHeader {
    std::atomic<uint64_t> magic{0};  // written last, so a half-built segment is not used
    uint64_t instance = 0;           // which journal the engine is running on
    uint32_t num_shards = 0;
    uint32_t max_accounts = 0;
    Heartbeat gateway;
};

// Owns one mapping of the segment.
class ChannelMap {
public:
    ChannelMap() = default;
    ~ChannelMap();
    ChannelMap(ChannelMap&& o) noexcept
        : base_(std::exchange(o.base_, nullptr)), bytes_(std::exchange(o.bytes_, 0)) {}
    ChannelMap& operator=(ChannelMap&& o) noexcept {
        std::swap(base_, o.base_);
        std::swap(bytes_, o.bytes_);
        return *this;
    }

    // Engine: reuse the segment if it belongs to this journal, or make a new one.
    static ChannelMap create(const std::string& name, uint64_t instance, uint32_t num_shards,
                             uint32_t max_accounts);
    // Gateway: empty if the segment is not there or not ready.
    static ChannelMap attach(const std::string& name);

    explicit operator bool() const noexcept { return base_ != nullptr; }
    [[nodiscard]] ChannelHeader& header() const noexcept {
        return *static_cast<ChannelHeader*>(base_);
    }
    [[nodiscard]] ShardChannel& shard(uint32_t i) const noexcept {
        return reinterpret_cast<ShardChannel*>(static_cast<char*>(base_) +
                                               sizeof(ChannelHeader))[i];
    }

private:
    ChannelMap(void* base, size_t bytes) noexcept : base_(base), bytes_(bytes) {}

    void* base_ = nullptr;
    size_t bytes_ = 0;
};
static_assert(sizeof(ChannelHeader) % alignof(ShardChannel) == 0);

}  // namespace exchange
