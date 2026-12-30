#pragma once
// Tells which price levels have orders, and finds the next one quickly.
//
// Bit i of tier 0 is set when level i has orders. Bit j of tier 1 is set when
// word j of tier 0 is not zero, and so on up to a single word. Finding the next
// active level reads at most two words per tier, however wide the gap is. The
// older book walked the gap one level at a time.

#include <array>
#include <bit>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace exchange {

class LevelBitmap {
public:
    static constexpr uint32_t kNone = UINT32_MAX;

    explicit LevelBitmap(uint32_t size) {
        uint32_t words = size;
        do {
            if (tiers_ == kMaxTiers) throw std::invalid_argument("LevelBitmap: too many levels");
            words = (words + 63) / 64;
            tier_[tiers_++].assign(words, 0);
        } while (words > 1);
    }

    void set(uint32_t i) noexcept {
        for (uint32_t t = 0; t < tiers_; ++t, i >>= 6) {
            uint64_t& w = tier_[t][i >> 6];
            const bool was_empty = w == 0;
            w |= uint64_t{1} << (i & 63);
            if (!was_empty) return;  // the tiers above already know
        }
    }

    void clear(uint32_t i) noexcept {
        for (uint32_t t = 0; t < tiers_; ++t, i >>= 6) {
            uint64_t& w = tier_[t][i >> 6];
            w &= ~(uint64_t{1} << (i & 63));
            if (w != 0) return;  // still occupied, so the tiers above stay set
        }
    }

    [[nodiscard]] bool test(uint32_t i) const noexcept {
        return (tier_[0][i >> 6] >> (i & 63)) & 1;
    }

    // Smallest active level above i, or kNone.
    [[nodiscard]] uint32_t next_above(uint32_t i) const noexcept {
        for (uint32_t t = 0; t < tiers_; ++t, i >>= 6) {
            const uint32_t bit = i & 63;
            const uint64_t above = bit == 63 ? 0 : tier_[t][i >> 6] >> (bit + 1) << (bit + 1);
            if (above) return descend_low(t, (i & ~63u) | low(above));
        }
        return kNone;
    }

    // Largest active level below i, or kNone.
    [[nodiscard]] uint32_t next_below(uint32_t i) const noexcept {
        for (uint32_t t = 0; t < tiers_; ++t, i >>= 6) {
            const uint64_t below = tier_[t][i >> 6] & ((uint64_t{1} << (i & 63)) - 1);
            if (below) return descend_high(t, (i & ~63u) | high(below));
        }
        return kNone;
    }

private:
    static constexpr uint32_t kMaxTiers = 5;

    static uint32_t low(uint64_t w) noexcept { return static_cast<uint32_t>(std::countr_zero(w)); }
    static uint32_t high(uint64_t w) noexcept {
        return 63 - static_cast<uint32_t>(std::countl_zero(w));
    }
    uint32_t descend_low(uint32_t t, uint32_t i) const noexcept {
        while (t-- > 0) i = (i << 6) | low(tier_[t][i]);
        return i;
    }
    uint32_t descend_high(uint32_t t, uint32_t i) const noexcept {
        while (t-- > 0) i = (i << 6) | high(tier_[t][i]);
        return i;
    }

    std::array<std::vector<uint64_t>, kMaxTiers> tier_;
    uint32_t tiers_ = 0;
};

}  // namespace exchange
