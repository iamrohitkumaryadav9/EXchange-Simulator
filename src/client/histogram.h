#pragma once
// Latency histogram with under 1% error at any size and no allocation while
// recording. The same idea as HdrHistogram: 128 linear steps per power of two.

#include <algorithm>
#include <bit>
#include <cstdint>
#include <vector>

namespace exchange {

class Histogram {
public:
    void record(uint64_t v) {
        ++count_[bucket(v)];
        ++total_;
        max_ = std::max(max_, v);
    }
    // Smallest recorded value that at least q (0..1) of all values do not exceed.
    // It never reports less than the true value.
    [[nodiscard]] uint64_t quantile(double q) const {
        if (total_ == 0) return 0;
        const auto want = std::max<uint64_t>(
            1, static_cast<uint64_t>(q * static_cast<double>(total_) + 0.999999));
        uint64_t seen = 0;
        for (size_t i = 0; i < count_.size(); ++i)
            if ((seen += count_[i]) >= want) return std::min(max_, upper(i));
        return max_;
    }
    [[nodiscard]] uint64_t max() const noexcept { return max_; }
    [[nodiscard]] uint64_t total() const noexcept { return total_; }

private:
    static constexpr int kBits = 7;
    static size_t bucket(uint64_t v) noexcept {
        const int shift = std::max(0, 64 - std::countl_zero(v | 1) - (kBits + 1));
        return (static_cast<size_t>(shift) << kBits) + static_cast<size_t>(v >> shift);
    }
    static uint64_t upper(size_t i) noexcept {
        const size_t shift = i < (2u << kBits) ? 0 : (i >> kBits) - 1;
        return ((static_cast<uint64_t>(i - (shift << kBits)) + 1) << shift) - 1;
    }
    std::vector<uint64_t> count_ = std::vector<uint64_t>(size_t{65} << kBits);
    uint64_t total_ = 0;
    uint64_t max_ = 0;
};

}  // namespace exchange
