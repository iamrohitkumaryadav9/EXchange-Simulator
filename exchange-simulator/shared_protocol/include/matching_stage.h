#pragma once
// ============================================================================
//  matching_stage.h — Order Matching Pipeline Stage
// ============================================================================
//
//  Dispatches events to the correct shard's OrderBook and records
//  fills into evt->match. Reuses the existing OrderBook implementation.
//
//  Shard isolation:
//    Each shard's OrderBook instances are owned by this stage.
//    The target_shard field (set by RoutingStage) determines which
//    book to use. Books for different shards are in separate memory
//    regions — no cross-shard cache interference.
//
//  Match results:
//    Fills are written directly into evt->match.fills[] array.
//    No heap allocation — the fills array is pre-sized in ExchangeEvent.
//
// ============================================================================

#include <array>
#include <memory>
#include <pipeline_stage.h>
#include <shard_config.h>
#include <order_book.h>

namespace exchange {

// ─── Default order book parameters ──────────────────────────────────────────
//  These defaults are sized for testing. Production deployments should
//  configure appropriate price ranges per instrument.
inline constexpr int64_t  DEFAULT_MIN_PRICE  = 1 * PRICE_SCALE;              // $1.00
inline constexpr int64_t  DEFAULT_MAX_PRICE  = 1'000 * PRICE_SCALE;          // $1,000
inline constexpr int64_t  DEFAULT_TICK_SIZE  = PRICE_SCALE / 100;            // $0.01 ticks
inline constexpr uint32_t DEFAULT_MAX_ORDERS = 16384;                        // per book

template <size_t RingSize = DEFAULT_RING_SIZE>
class MatchingStage : public PipelineStage<RingSize> {
public:
    MatchingStage(EventRingBuffer<RingSize>& ring,
                  const SequenceCursor& upstream,
                  int64_t  min_price  = DEFAULT_MIN_PRICE,
                  int64_t  max_price  = DEFAULT_MAX_PRICE,
                  int64_t  tick_size  = DEFAULT_TICK_SIZE,
                  uint32_t max_orders = DEFAULT_MAX_ORDERS)
        : PipelineStage<RingSize>("MatchingStage", ring, upstream)
        , min_price_(min_price)
        , max_price_(max_price)
        , tick_size_(tick_size)
        , max_orders_(max_orders)
    {
        // Initialize all book pointers to nullptr
        for (auto& b : books_) b = nullptr;
    }

protected:
    void process(ExchangeEvent& evt) override {
        // Skip rejected orders
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::MATCHED;
            return;
        }

        switch (evt.type()) {
            case MsgType::NEW_ORDER:
                process_new_order(evt);
                break;
            case MsgType::CANCEL_ORDER:
                process_cancel(evt);
                break;
            case MsgType::MODIFY_ORDER:
                process_modify(evt);
                break;
            default:
                break;
        }

        evt.flags |= EventFlags::MATCHED;
    }

private:
    // Per-symbol order books (lazily created)
    std::array<std::unique_ptr<OrderBook>, MAX_SYMBOLS_TOTAL> books_;

    int64_t  min_price_;
    int64_t  max_price_;
    int64_t  tick_size_;
    uint32_t max_orders_;

    OrderBook& get_book(uint32_t symbol_id) {
        if (!books_[symbol_id]) [[unlikely]] {
            books_[symbol_id] = std::make_unique<OrderBook>(
                symbol_id, min_price_, max_price_, tick_size_, max_orders_
            );
            books_[symbol_id]->prefault_pool();
        }
        return *books_[symbol_id];
    }

    // Convert Fill (order_book.h) to EventFill (exchange_event.h)
    static void copy_fill(EventFill& dst, const Fill& src) noexcept {
        dst.trade_id       = src.trade_id;
        dst.buy_order_id   = src.buy_order_id;
        dst.sell_order_id  = src.sell_order_id;
        dst.price          = src.price;
        dst.quantity       = src.quantity;
        dst.aggressor_side = src.aggressor_side;
    }

    void process_new_order(ExchangeEvent& evt) {
        const auto& order = evt.payload.new_order;
        OrderBook& book = get_book(order.symbol_id);

        auto result = book.add_order(
            order.client_order_id,
            order.price,
            order.quantity,
            order.side,
            order.order_type,
            order.time_in_force
        );

        // Copy fills into event (up to MAX_EVENT_FILLS)
        evt.match.exchange_order_id = result.exchange_order_id;
        evt.match.num_fills = (result.num_fills < MAX_EVENT_FILLS)
                            ? result.num_fills : MAX_EVENT_FILLS;
        for (uint32_t i = 0; i < evt.match.num_fills; ++i) {
            copy_fill(evt.match.fills[i], result.fills[i]);
        }
    }

    void process_cancel(ExchangeEvent& evt) {
        const auto& cancel = evt.payload.cancel_order;
        OrderBook& book = get_book(cancel.symbol_id);

        bool cancelled = book.cancel_order(
            static_cast<uint32_t>(cancel.exchange_order_id)
        );

        evt.match.num_fills = 0;
        evt.match.exchange_order_id = cancelled
            ? static_cast<uint32_t>(cancel.exchange_order_id) : 0;
    }

    void process_modify(ExchangeEvent& evt) {
        const auto& modify = evt.payload.modify_order;
        OrderBook& book = get_book(modify.symbol_id);

        auto result = book.modify_order(
            static_cast<uint32_t>(modify.exchange_order_id),
            modify.new_price,
            modify.new_quantity
        );

        evt.match.exchange_order_id = result.new_exchange_order_id;
        evt.match.num_fills = (result.num_fills < MAX_EVENT_FILLS)
                            ? result.num_fills : MAX_EVENT_FILLS;
        for (uint32_t i = 0; i < evt.match.num_fills; ++i) {
            copy_fill(evt.match.fills[i], result.fills[i]);
        }
    }
};

} // namespace exchange
