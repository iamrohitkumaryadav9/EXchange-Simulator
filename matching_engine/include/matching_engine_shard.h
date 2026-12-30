#pragma once
// ============================================================================
//  matching_engine_shard.h — Single Matching Engine Shard
// ============================================================================
//
//  A self-contained matching engine that handles a subset of symbols,
//  determined by:  symbol_id % num_shards == shard_id
//
//  Each shard:
//    • Owns its own OrderBook instances (no sharing between shards)
//    • Has its own SPSC queue pair for gateway communication
//    • Has its own MDP output queue
//    • Runs on a dedicated, pinned CPU core
//    • Is completely lock-free (no mutexes, no shared state)
//
//  Cache Isolation:
//    Each shard's working set (order books, queues, pools) resides in
//    separate mmap regions. Because the shard thread is pinned to a
//    dedicated core, the entire working set stays in that core's L1/L2
//    cache with zero cross-core invalidation.
//
// ============================================================================

#include <cstdint>
#include <array>
#include <memory>
#include <messages.h>
#include <spsc_queue.h>
#include <sharded_ipc.h>
#include <shard_config.h>
#include "order_book.h"

namespace exchange {

class MatchingEngineShard {
public:
    // Construct a shard that handles symbols where symbol_id % num_shards == shard_id
    MatchingEngineShard(uint32_t shard_id, uint32_t num_shards);

    // Process incoming order messages
    void on_new_order(uint32_t session_id, const NewOrder& msg);
    void on_cancel_order(uint32_t session_id, const CancelOrder& msg);
    void on_modify_order(uint32_t session_id, const ModifyOrder& msg);

    // Run the shard event loop (blocking, busy-poll on SPSC)
    // Pins to SHARD_CORES.shard_core(shard_id_) and busy-polls
    void run();

    // Stop the shard
    void stop() noexcept { running_ = false; }

    // Shard identity
    [[nodiscard]] uint32_t shard_id() const noexcept { return shard_id_; }
    [[nodiscard]] uint32_t num_shards() const noexcept { return num_shards_; }

private:
    uint32_t shard_id_;
    uint32_t num_shards_;
    bool running_ = false;

    // Symbol ID → OrderBook (flat array for O(1) lookup)
    // Only symbols owned by this shard will have books created
    std::array<std::unique_ptr<OrderBook>, MAX_SYMBOLS_TOTAL> books_{};

    // Per-shard IPC queues (shared memory)
    ShardIPCQueues* ipc_ = nullptr;

    // Per-shard market data output queue (shared memory)
    ShardMDPQueue* mdp_queue_ = nullptr;

    // Get or create order book for a symbol (must be owned by this shard)
    OrderBook& get_book(uint32_t symbol_id);

    // Send execution report back to gateway via shard→gw SPSC
    void send_exec_report(uint32_t session_id, const ExecutionReport& rpt);

    // Publish trade/book update to this shard's MDP queue
    void publish_trade(const TradeEvent& trade);
    void publish_book_update(const OrderBookUpdate& update);
};

} // namespace exchange
