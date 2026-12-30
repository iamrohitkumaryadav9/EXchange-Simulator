#pragma once
// ============================================================================
//  latency_stats.h — Latency tracking and percentile calculation
// ============================================================================

#include <vector>
#include <cstdint>
#include <algorithm>

namespace exchange {

class LatencyStats {
public:
    LatencyStats() {
        latencies_.reserve(1'000'000);
    }

    void record(uint64_t rtt_ns) {
        latencies_.push_back(rtt_ns);
    }

    const std::vector<uint64_t>& data() const { return latencies_; }

    void merge(const LatencyStats& other) {
        latencies_.insert(latencies_.end(),
                          other.latencies_.begin(),
                          other.latencies_.end());
    }

    void compute_and_print() {
        if (latencies_.empty()) {
            std::printf("No latency data collected.\n");
            return;
        }

        std::sort(latencies_.begin(), latencies_.end());

        size_t n = latencies_.size();
        uint64_t p50  = latencies_[n * 50 / 100];
        uint64_t p90  = latencies_[n * 90 / 100];
        uint64_t p99  = latencies_[n * 99 / 100];
        uint64_t p999 = latencies_[n * 999 / 1000];
        uint64_t max  = latencies_.back();

        std::printf("\nLatency Stats (Round Trip):\n");
        std::printf("  p50:   %.2f µs\n", static_cast<double>(p50) / 1000.0);
        std::printf("  p90:   %.2f µs\n", static_cast<double>(p90) / 1000.0);
        std::printf("  p99:   %.2f µs\n", static_cast<double>(p99) / 1000.0);
        std::printf("  p99.9: %.2f µs\n", static_cast<double>(p999) / 1000.0);
        std::printf("  MAX:   %.2f µs\n", static_cast<double>(max) / 1000.0);
    }

private:
    std::vector<uint64_t> latencies_;
};

} // namespace exchange
