#pragma once
// ============================================================================
//  matching_engine.h — Core matching engine orchestrator
// ============================================================================

#include <cstdint>
#include <unordered_map>
#include <memory>
#include <messages.h>
#include <serialization.h>
#include <spsc_queue.h>
#include "order_book.h"

namespace exchange {

class MatchingEngine {
public:
    MatchingEngine();

    // Process an incoming order message from the gateway
    void on_new_order(int gw_fd, const NewOrder& msg);
    void on_cancel_order(int gw_fd, const CancelOrder& msg);
    void on_modify_order(int gw_fd, const ModifyOrder& msg);

    // Run the engine event loop (blocking)
    void run(const char* gateway_socket_path);

    // Stop the engine
    void stop() noexcept { running_ = false; }

private:
    bool running_ = false;

    // Symbol ID → OrderBook
    std::unordered_map<uint32_t, std::unique_ptr<OrderBook>> books_;

    // Shared Memory queue to Market Data Publisher
    SPSCQueue<MDMessage, 1024>* mdp_queue_ = nullptr;

    // Gateway UNIX Socket Connections (FD -> RecvBuffer)
    std::unordered_map<int, TcpRecvBuffer> gateway_sessions_;

    // Get or create order book for a symbol
    OrderBook& get_book(uint32_t symbol_id);

    // Send execution report back to gateway
    void send_exec_report(int fd, ExecutionReport rpt);

    // Publish trade/book update to market data publisher
    void publish_trade(const TradeEvent& trade);
    void publish_book_update(const OrderBookUpdate& update);
};

} // namespace exchange
