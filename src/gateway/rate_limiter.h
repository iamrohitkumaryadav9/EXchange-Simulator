#pragma once
// Token bucket. One second of credit may be used as a burst.

#include <algorithm>
#include <cstdint>

namespace exchange {

class RateLimiter {
public:
    // per_second = 0 means no limit.
    explicit RateLimiter(uint32_t per_second)
        : cost_ns_(per_second ? 1'000'000'000 / per_second : 0), credit_ns_(kBurstNs) {}

    [[nodiscard]] bool allow(uint64_t now_ns) noexcept {
        if (cost_ns_ == 0) return true;
        if (last_ns_ != 0) credit_ns_ = std::min(kBurstNs, credit_ns_ + (now_ns - last_ns_));
        last_ns_ = now_ns;
        if (credit_ns_ < cost_ns_) return false;
        credit_ns_ -= cost_ns_;
        return true;
    }

private:
    static constexpr uint64_t kBurstNs = 1'000'000'000;
    uint64_t cost_ns_;
    uint64_t credit_ns_;
    uint64_t last_ns_ = 0;
};

}  // namespace exchange
