#pragma once
// ============================================================================
//  trader_session.h — Individual algorithmic trader instance
// ============================================================================

#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>
#include "latency_stats.h"

namespace exchange {

class TraderSession {
public:
    TraderSession(uint32_t client_id, const char* gateway_ip, uint16_t gateway_port, size_t total_orders);

    // Executes the session on the calling thread
    void run();

    // Metrics for the multi-trader aggregator
    size_t get_orders_sent() const { return orders_sent_; }
    size_t get_reports_received() const { return reports_received_; }
    const LatencyStats& get_latency_stats() const { return latency_; }

private:
    uint32_t client_id_;
    std::string gateway_ip_;
    uint16_t gateway_port_;
    size_t   total_orders_;

    size_t orders_sent_ = 0;
    size_t reports_received_ = 0;

    LatencyStats latency_;

    // To measure RTT, we record the ns clock when sending a message associated with its ID
    std::unordered_map<uint64_t, uint64_t> in_flight_times_;

    // To send realistic cancels and modifies, we need to know what orders are resting
    std::vector<uint64_t> resting_orders_;
};

} // namespace exchange
