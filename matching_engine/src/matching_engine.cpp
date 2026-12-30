// ============================================================================
//  matching_engine.cpp — Core engine orchestrator (Phase 2: SPSC IPC)
// ============================================================================
//
//  The engine runs a pure userspace busy-poll loop on SPSC queues:
//    1. Poll gw_to_engine queue for incoming orders
//    2. Dispatch to appropriate order book
//    3. Push execution reports to engine_to_gw queue
//    4. Push trade/book updates to MDP queue
//
//  Zero syscalls on the hot path. Zero heap allocations.
//
// ============================================================================

#include "matching_engine.h"
#include <serialization.h>
#include <timestamp.h>
#include <shm_utils.h>
#include <cpu_pinning.h>
#include <huge_pages.h>
#include <cstdio>
#include <cstring>

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#endif

namespace exchange {

MatchingEngine::MatchingEngine() {
    // Pre-create order book for symbol 1 (flat array, O(1) lookup)
    books_[1] = std::make_unique<OrderBook>(
        1,
        0,
        200'00000000LL,
        1'000000LL,
        2000000);
}

OrderBook& MatchingEngine::get_book(uint32_t symbol_id) {
    return *books_[symbol_id];
}

void MatchingEngine::on_new_order(uint32_t session_id, const NewOrder& msg)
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

    // Only publish book update if there were fills
    if (result.num_fills > 0) {
        publish_book_update(book.build_snapshot());
    }
}

void MatchingEngine::on_cancel_order(uint32_t session_id, const CancelOrder& msg)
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

void MatchingEngine::on_modify_order(uint32_t session_id, const ModifyOrder& msg)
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
//  Send exec report via SPSC queue (zero syscalls)
// ============================================================================
void MatchingEngine::send_exec_report(uint32_t session_id, const ExecutionReport& rpt)
{
    if (!ipc_) [[unlikely]] return;

    // Pack into IPC message — single copy of the exec report
    IPCMessage ipc_msg{};
    ipc_msg.set(MsgType::EXECUTION_REPORT, session_id, rpt);

    // Stamp header directly in the IPC payload (avoids mutating caller's struct)
    auto* payload_rpt = ipc_msg.as_mut<ExecutionReport>();
    payload_rpt->header.msg_type     = static_cast<uint16_t>(MsgType::EXECUTION_REPORT);
    payload_rpt->header.msg_len      = sizeof(ExecutionReport);
    payload_rpt->header.timestamp_ns = clock_ns();

    // Push to engine→gw queue (non-blocking)
    ipc_->engine_to_gw.try_push(ipc_msg);
}

// ============================================================================
//  Engine main loop — pure userspace busy-poll (zero syscalls)
// ============================================================================
void MatchingEngine::run()
{
    std::printf("[ENGINE] Initializing SPSC IPC queues...\n");

    // ─── Pin to isolated core (most critical thread) ────────────────
    pin_to_core(DEFAULT_CORES.matching_engine);

    // Create the shared memory IPC queues (engine is the creator)
    ipc_ = init_ipc_queues(true);
    std::printf("[ENGINE] IPC queues ready at %s\n", SHM_IPC_QUEUES);

    // Create MDP queue
    try {
        mdp_queue_ = init_shm<SPSCQueue<MDMessage, 1024>>("/mdp_queue", true);
        std::printf("[ENGINE] MDP queue ready\n");
    } catch (...) {
        std::fprintf(stderr, "[ENGINE] Failed to initialize MDP queue\n");
    }

    // ─── Prefault order book memory (avoid page faults on hot path) ──
    if (books_[1]) {
        std::printf("[ENGINE] Prefaulting order book memory...\n");
        // The order book pool is already allocated; touch pages to prefault
        books_[1]->prefault_pool();
    }

    running_ = true;
    std::printf("[ENGINE] Busy-polling on SPSC queue (zero syscalls, core %d)...\n",
                get_current_core());

    // ─── Main event loop: pure userspace, no kernel involvement ─────
    //     Batch processing: drain up to 64 messages per iteration
    //     for maximum throughput under load.
    //     Uses pointer-based try_pop to avoid std::optional overhead.
    static constexpr int BATCH_SIZE = 64;

    // Pre-allocated message buffer — avoids stack allocation per iteration
    alignas(CACHE_LINE_SIZE) IPCMessage ipc_msg{};

    while (running_) {

        int processed = 0;

        // ─── Batch drain SPSC queue (pointer-based, zero-copy) ──────
        for (int b = 0; b < BATCH_SIZE; ++b) {
            if (!ipc_->gw_to_engine.try_pop(&ipc_msg)) [[likely]]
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
            // No messages — spin-wait with CPU hint
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
            _mm_pause();  // ~10 cycle pause, reduces power waste
#endif
        }
    }

    std::printf("[ENGINE] Stopped.\n");
}

// ============================================================================
//  Market Data Publication
// ============================================================================

void MatchingEngine::publish_trade(const TradeEvent& trade)
{
    if (!mdp_queue_) [[unlikely]] return;

    MDMessage msg{};
    msg.length = sizeof(TradeEvent);
    // Direct copy into payload (single memcpy, unavoidable for MDMessage)
    std::memcpy(msg.payload, &trade, sizeof(TradeEvent));
    mdp_queue_->try_push(msg);
}

void MatchingEngine::publish_book_update(const OrderBookUpdate& update)
{
    if (!mdp_queue_) [[unlikely]] return;

    MDMessage msg{};
    msg.length = sizeof(OrderBookUpdate);
    std::memcpy(msg.payload, &update, sizeof(OrderBookUpdate));
    mdp_queue_->try_push(msg);
}

} // namespace exchange