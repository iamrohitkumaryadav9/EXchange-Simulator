#pragma once
// ============================================================================
//  client.h — Trader Client Simulator
// ============================================================================

#include <cstdint>
#include <string>
#include <messages.h>
#include <serialization.h>

namespace exchange {

class TraderClient {
public:
    TraderClient(uint32_t client_id, const std::string& gateway_host,
                 uint16_t gateway_port);

    // Connect to gateway and start trading loop
    void run(uint32_t num_orders, uint32_t symbol_id);

    // Stop the client
    void stop() noexcept { running_ = false; }

private:
    uint32_t    client_id_;
    std::string gateway_host_;
    uint16_t    gateway_port_;
    bool        running_ = false;
    int         gw_fd_   = -1;
    uint64_t    next_order_id_ = 1;
    uint64_t    next_seq_      = 1;

    TcpRecvBuffer recv_buf_;

    // Send a new order to the gateway
    void send_new_order(uint32_t symbol_id, int64_t price,
                        uint32_t quantity, Side side);

    // Send a cancel request
    void send_cancel(uint64_t client_order_id,
                     uint64_t exchange_order_id,
                     uint32_t symbol_id);

    // Process incoming messages from gateway
    void process_responses();
};

} // namespace exchange
