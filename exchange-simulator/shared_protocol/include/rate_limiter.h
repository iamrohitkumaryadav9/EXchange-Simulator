#pragma once
// ============================================================================
//  rate_limiter.h — Token Bucket Rate Limiter for Order Gateway
// ============================================================================
//
//  Limits order submission rate per client session.
//  Uses a simple token bucket algorithm:
//    - Tokens refill at a configurable rate (tokens per second)
//    - Each order consumes one token
//    - If no tokens available, the order is rejected
//
//  Zero heap allocation, zero syscalls.
//
// ============================================================================

#include <cstdint>
#include <timestamp.h>

namespace exchange {

class RateLimiter {
public:
    // max_tokens: burst capacity
    // refill_rate: tokens per second
    explicit RateLimiter(uint32_t max_tokens = 10000,
                         uint32_t refill_rate = 5000) noexcept
        : max_tokens_(max_tokens)
        , refill_rate_(refill_rate)
        , tokens_(max_tokens)
        , last_refill_ns_(clock_ns())
    {}

    // Returns true if an order is allowed, consuming one token.
    // Returns false if rate limit exceeded.
    [[nodiscard]] bool try_consume() noexcept {
        refill();
        if (tokens_ == 0) [[unlikely]]
            return false;
        --tokens_;
        return true;
    }

    // Reset the limiter (e.g., on session reconnect)
    void reset() noexcept {
        tokens_ = max_tokens_;
        last_refill_ns_ = clock_ns();
    }

private:
    uint32_t max_tokens_;
    uint32_t refill_rate_;   // tokens per second
    uint32_t tokens_;
    uint64_t last_refill_ns_;

    void refill() noexcept {
        uint64_t now = clock_ns();
        uint64_t elapsed_ns = now - last_refill_ns_;

        // Refill tokens based on elapsed time
        // tokens_to_add = elapsed_seconds × refill_rate
        uint64_t tokens_to_add =
            (elapsed_ns * refill_rate_) / 1'000'000'000ULL;

        if (tokens_to_add > 0) {
            tokens_ += static_cast<uint32_t>(
                (tokens_to_add > max_tokens_) ? max_tokens_ : tokens_to_add);
            if (tokens_ > max_tokens_)
                tokens_ = max_tokens_;
            last_refill_ns_ = now;
        }
    }
};

} // namespace exchange
