// ============================================================================
//  matching_engine_shard.cpp — Single Matching Engine Shard Implementation
// ============================================================================
//
//  Functionally equivalent to the existing matching_engine.cpp, but:
//    • Only creates order books for symbols owned by this shard
//    • Uses per-shard IPC queues (ShardIPCQueues) instead of global IPCQueues
//    • Uses per-shard MDP queue instead of global mdp_queue
//    • Pins to a dedicated CPU core based on shard_id
//
//  Hot path is identical to the single-engine version:
//    Poll SPSC → dispatch → match → send exec report → publish MD
//
// ============================================================================

#include "matching_engine_shard.h"
#include <timestamp.h>
#include <cpu_pinning.h>
#include <numa_allocator.h>
#include <cstdio>
#include <cstring>

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#endif

namespace exchange {

// ============================================================================
//  Constructor — pre-create order books for owned symbols
// ============================================================================
MatchingEngineShard::MatchingEngineShard(uint32_t shard_id, uint32_t num_shards)
    : shard_id_(shard_id)
    , num_shards_(num_shards)
{
    std::printf("[SHARD-%u] Initializing (owns symbols where id %% %u == %u)\n",
                shard_id_, num_shards_, shard_id_);

    // Pre-create order books for symbols assigned to this shard
    // Uses runtime num_shards_ (not compile-time NUM_SHARDS) so the shard
    // works correctly when instantiated with any valid shard count.
    for (uint32_t sym = 1; sym < MAX_SYMBOLS_TOTAL; ++sym) {
        if ((sym % num_shards_) == shard_id_) {
            books_[sym] = std::make_unique<OrderBook>(
                sym,
                0,                    // min_price
                200'00000000LL,       // max_price ($200.00)
                1'000000LL,           // tick_size ($0.01)
                500000);              // max_orders per book

            std::printf("[SHARD-%u]   Created order book for symbol %u\n",
                        shard_id_, sym);
        }
    }
}

OrderBook& MatchingEngineShard::get_book(uint32_t symbol_id) {
    return *books_[symbol_id];
}

// ============================================================================
//  Order Handlers — identical logic to MatchingEngine
// ============================================================================

void MatchingEngineShard::on_new_order(uint32_t session_id, const NewOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    auto result =
        book.add_order(
            msg.client_order_id,
            msg.price,
            msg.quantity,
            msg.side,
            msg.order_type,
            msg.time_in_force);

    // Send NEW ack
    ExecutionReport rpt{};
    rpt.client_order_id   = msg.client_order_id;
    rpt.exchange_order_id = result.exchange_order_id;
    rpt.exec_type         = ExecType::NEW;
    rpt.symbol_id         = msg.symbol_id;
    rpt.side              = msg.side;

    send_exec_report(session_id, rpt);

    // Send fill reports
    for (uint32_t i = 0; i < result.num_fills; ++i) {
        const auto& fill = result.fills[i];

        ExecutionReport fill_rpt{};
        fill_rpt.client_order_id   = msg.client_order_id;
        fill_rpt.exchange_order_id = result.exchange_order_id;
        fill_rpt.exec_type         = ExecType::FILL;
        fill_rpt.symbol_id         = msg.symbol_id;
        fill_rpt.exec_price        = fill.price;
        fill_rpt.exec_qty          = fill.quantity;
        fill_rpt.side              = msg.side;

        send_exec_report(session_id, fill_rpt);

        // Publish trade to market data
        TradeEvent trade{};
        trade.header.msg_type     = static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len      = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();
        trade.trade_id       = fill.trade_id;
        trade.symbol_id      = msg.symbol_id;
        trade.price          = fill.price;
        trade.quantity       = fill.quantity;
        trade.buy_order_id   = fill.buy_order_id;
        trade.sell_order_id  = fill.sell_order_id;
        trade.aggressor_side = fill.aggressor_side;

        publish_trade(trade);
    }

    // Publish book update if there were fills
    if (result.num_fills > 0) {
        publish_book_update(book.build_snapshot());
    }
}

void MatchingEngineShard::on_cancel_order(uint32_t session_id, const CancelOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    bool ok = book.cancel_order(static_cast<uint32_t>(msg.exchange_order_id));

    ExecutionReport rpt{};
    rpt.client_order_id   = msg.client_order_id;
    rpt.exchange_order_id = msg.exchange_order_id;
    rpt.symbol_id         = msg.symbol_id;
    rpt.exec_type         = ok ? ExecType::CANCELED : ExecType::REJECTED;

    send_exec_report(session_id, rpt);

    if (ok) {
        publish_book_update(book.build_snapshot());
    }
}

void MatchingEngineShard::on_modify_order(uint32_t session_id, const ModifyOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    auto result = book.modify_order(
        static_cast<uint32_t>(msg.exchange_order_id),
        msg.new_price,
        msg.new_quantity);

    uint32_t new_oid = result.new_exchange_order_id;

    ExecutionReport rpt{};
    rpt.client_order_id   = msg.client_order_id;
    rpt.exchange_order_id = new_oid;
    rpt.symbol_id         = msg.symbol_id;
    rpt.exec_type         = (new_oid != NULL_ORDER_IDX)
                            ? ExecType::MODIFIED
                            : ExecType::REJECTED;
    rpt.side              = msg.side;

    send_exec_report(session_id, rpt);

    for (uint32_t i = 0; i < result.num_fills; ++i) {
        const auto& fill = result.fills[i];

        ExecutionReport fill_rpt{};
        fill_rpt.client_order_id   = msg.client_order_id;
        fill_rpt.exchange_order_id = new_oid;
        fill_rpt.exec_type         = ExecType::FILL;
        fill_rpt.symbol_id         = msg.symbol_id;
        fill_rpt.exec_price        = fill.price;
        fill_rpt.exec_qty          = fill.quantity;
        fill_rpt.side              = msg.side;

        send_exec_report(session_id, fill_rpt);

        TradeEvent trade{};
        trade.header.msg_type     = static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len      = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();
        trade.trade_id       = fill.trade_id;
        trade.symbol_id      = msg.symbol_id;
        trade.price          = fill.price;
        trade.quantity       = fill.quantity;
        trade.buy_order_id   = fill.buy_order_id;
        trade.sell_order_id  = fill.sell_order_id;
        trade.aggressor_side = fill.aggressor_side;

        publish_trade(trade);
    }

    if (result.num_fills > 0) {
        publish_book_update(book.build_snapshot());
    }
}

// ============================================================================
//  Send exec report via per-shard SPSC queue (zero syscalls)
// ============================================================================
void MatchingEngineShard::send_exec_report(uint32_t session_id,
                                            const ExecutionReport& rpt)
{
    if (!ipc_) [[unlikely]] return;

    IPCMessage ipc_msg{};
    ipc_msg.set(MsgType::EXECUTION_REPORT, session_id, rpt);

    auto* payload_rpt = ipc_msg.as_mut<ExecutionReport>();
    payload_rpt->header.msg_type     = static_cast<uint16_t>(MsgType::EXECUTION_REPORT);
    payload_rpt->header.msg_len      = sizeof(ExecutionReport);
    payload_rpt->header.timestamp_ns = clock_ns();

    ipc_->shard_to_gw.try_push(ipc_msg);
}

// ============================================================================
//  Shard main loop — pure userspace busy-poll (zero syscalls)
// ============================================================================
void MatchingEngineShard::run()
{
    std::printf("[SHARD-%u] Starting on core %d...\n",
                shard_id_, SHARD_CORES.shard_core(shard_id_));

    // ─── Pin to dedicated isolated core ─────────────────────────────
    pin_to_core(SHARD_CORES.shard_core(shard_id_));

    // ─── Bind memory policy to local NUMA node ─────────────────────
    numa_bind_thread(SHARD_CORES.shard_core(shard_id_));

    // ─── Create per-shard IPC queues (shard is the creator) ─────────
    ipc_ = init_shard_ipc(shard_id_, true);
    std::printf("[SHARD-%u] IPC queues ready: %s\n",
                shard_id_, shm_name_shard_ipc(shard_id_).c_str());

    // ─── Create per-shard MDP queue ─────────────────────────────────
    try {
        mdp_queue_ = init_shard_mdp(shard_id_, true);
        std::printf("[SHARD-%u] MDP queue ready: %s\n",
                    shard_id_, shm_name_shard_mdp(shard_id_).c_str());
    } catch (...) {
        std::fprintf(stderr, "[SHARD-%u] Failed to initialize MDP queue\n",
                     shard_id_);
    }

    // ─── Prefault order book memory ─────────────────────────────────
    for (uint32_t sym = 0; sym < MAX_SYMBOLS_TOTAL; ++sym) {
        if (books_[sym]) {
            books_[sym]->prefault_pool();
        }
    }

    running_ = true;
    std::printf("[SHARD-%u] Busy-polling on SPSC queue (core %d)...\n",
                shard_id_, get_current_core());

    // ─── Main event loop ────────────────────────────────────────────
    static constexpr int BATCH_SIZE = 64;
    alignas(CACHE_LINE_SIZE) IPCMessage ipc_msg{};

    while (running_) {
        int processed = 0;

        for (int b = 0; b < BATCH_SIZE; ++b) {
            if (!ipc_->gw_to_shard.try_pop(&ipc_msg)) [[likely]]
                break;

            const auto type = static_cast<MsgType>(ipc_msg.msg_type);
            const uint32_t sid = ipc_msg.session_id;

            switch (type) {
            case MsgType::NEW_ORDER:
                on_new_order(sid, *ipc_msg.as<NewOrder>());
                break;

            case MsgType::CANCEL_ORDER:
                on_cancel_order(sid, *ipc_msg.as<CancelOrder>());
                break;

            case MsgType::MODIFY_ORDER:
                on_modify_order(sid, *ipc_msg.as<ModifyOrder>());
                break;

            default:
                break;
            }

            ++processed;
        }

        if (processed == 0) {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
            _mm_pause();
#endif
        }
    }

    std::printf("[SHARD-%u] Stopped.\n", shard_id_);
}

// ============================================================================
//  Market Data Publication (per-shard)
// ============================================================================

void MatchingEngineShard::publish_trade(const TradeEvent& trade)
{
    if (!mdp_queue_) [[unlikely]] return;

    MDMessage msg{};
    msg.length = sizeof(TradeEvent);
    std::memcpy(msg.payload, &trade, sizeof(TradeEvent));
    mdp_queue_->try_push(msg);
}

void MatchingEngineShard::publish_book_update(const OrderBookUpdate& update)
{
    if (!mdp_queue_) [[unlikely]] return;

    MDMessage msg{};
    msg.length = sizeof(OrderBookUpdate);
    std::memcpy(msg.payload, &update, sizeof(OrderBookUpdate));
    mdp_queue_->try_push(msg);
}

} // namespace exchange
