#pragma once
// ============================================================================
//  matching_engine.h — Core matching engine orchestrator
// ============================================================================

#include <cstdint>
#include <array>
#include <memory>
#include <vector>
#include <messages.h>
#include <serialization.h>
#include <spsc_queue.h>
#include <ipc_queue.h>
#include "order_book.h"

namespace exchange {

class MatchingEngine {
public:
    MatchingEngine();

    // Process an incoming order message
    void on_new_order(uint32_t session_id, const NewOrder& msg);
    void on_cancel_order(uint32_t session_id, const CancelOrder& msg);
    void on_modify_order(uint32_t session_id, const ModifyOrder& msg);

    // Run the engine event loop (blocking, busy-poll on SPSC)
    void run();

    // Stop the engine
    void stop() noexcept { running_ = false; }

private:
    bool running_ = false;

    static constexpr uint32_t MAX_SYMBOLS = 16;

    // Symbol ID → OrderBook (flat array for O(1) lookup)
    std::array<std::unique_ptr<OrderBook>, MAX_SYMBOLS> books_{};

    // IPC queues (shared memory)
    IPCQueues* ipc_ = nullptr;

    // Shared Memory queue to Market Data Publisher
    SPSCQueue<MDMessage, 1024>* mdp_queue_ = nullptr;

    // Get or create order book for a symbol
    OrderBook& get_book(uint32_t symbol_id);

    // Send execution report back to gateway via SPSC
    void send_exec_report(uint32_t session_id, const ExecutionReport& rpt);

    // Publish trade/book update to market data publisher
    void publish_trade(const TradeEvent& trade);
    void publish_book_update(const OrderBookUpdate& update);
};

} // namespace exchange
