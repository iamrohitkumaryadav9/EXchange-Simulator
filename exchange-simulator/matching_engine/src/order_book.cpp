// ============================================================================
//  order_book.cpp — Intrusive limit order book implementation
// ============================================================================

#include "order_book.h"
#include <algorithm>
#include <cassert>
#include <cstdio>

namespace exchange {

OrderBook::OrderBook(uint32_t symbol_id, int64_t min_price, int64_t max_price,
                     int64_t tick_size, uint32_t max_orders)
    : symbol_id_(symbol_id)
    , min_price_(min_price)
    , max_price_(max_price)
    , tick_size_(tick_size)
    , pool_(max_orders)
{
    uint32_t num_levels = static_cast<uint32_t>(
        (max_price - min_price) / tick_size + 1);

    bids_.resize(num_levels);
    asks_.resize(num_levels);

    // Initialize best prices past their worst possible values
    best_bid_idx_ = 0;                 // Will move UP on first buy insertion
    best_ask_idx_ = num_levels - 1;    // Will move DOWN on first sell insertion
}

OrderBook::AddResult OrderBook::add_order(uint64_t client_id, int64_t price,
                                          uint32_t quantity, Side side,
                                          OrderType type, TimeInForce tif)
{
    AddResult result{};
    result.exchange_order_id = NULL_ORDER_IDX;
    result.num_fills = 0;

    // Clamp price bounds to prevent array overflow
    if (price < min_price_) price = min_price_;
    if (price > max_price_) price = max_price_;

    // Temporary stack object to hold incoming state during matching
    Order incoming{};
    incoming.client_order_id = client_id;
    incoming.price           = price;
    incoming.quantity         = quantity;
    incoming.filled_qty       = 0;
    incoming.side            = side;
    incoming.order_type      = type;
    incoming.time_in_force   = tif;

    result.num_fills = match_incoming(incoming, result.fills, MAX_FILLS_PER_ORDER);

    if (incoming.leaves_qty() == 0 || incoming.time_in_force != TimeInForce::GTC) {
        // Fully filled or IOC/FOK — do not rest
        return result;
    }

    // Needs to rest — allocate from O(1) pool
    uint32_t o_idx = pool_.allocate();
    if (o_idx == NULL_ORDER_IDX) [[unlikely]] {
        return result;
    }

    Order& o = pool_[o_idx];
    o.client_order_id = incoming.client_order_id;
    o.price           = incoming.price;
    o.quantity         = incoming.quantity;
    o.filled_qty       = incoming.filled_qty;
    o.side            = incoming.side;
    o.order_type      = incoming.order_type;
    o.time_in_force   = incoming.time_in_force;

    uint32_t level_idx = price_to_index(o.price);
    insert_to_level(o_idx, level_idx, o.side);
    update_best_prices(level_idx, o.side);

    result.exchange_order_id = o_idx;
    return result;
}

bool OrderBook::cancel_order(uint32_t exchange_order_idx) {
    if (!pool_.is_valid(exchange_order_idx)) return false;

    Order& o = pool_[exchange_order_idx];

    // If already fully filled / cancelled, cannot cancel
    if (o.leaves_qty() == 0) return false;

    uint32_t level_idx = price_to_index(o.price);
    unlink_from_level(exchange_order_idx, level_idx, o.side);

    o.filled_qty = o.quantity; // Mark as dead
    pool_.free(exchange_order_idx);

    loose_best_price(level_idx, o.side);

    return true;
}

OrderBook::ModifyResult OrderBook::modify_order(uint32_t exchange_order_idx,
                                                 int64_t new_price,
                                                 uint32_t new_quantity)
{
    ModifyResult result{};
    result.new_exchange_order_id = NULL_ORDER_IDX;
    result.num_fills = 0;

    if (!pool_.is_valid(exchange_order_idx)) return result;

    Order& o = pool_[exchange_order_idx];
    if (o.leaves_qty() == 0) return result;

    // Clamp price bounds
    if (new_price < min_price_) new_price = min_price_;
    if (new_price > max_price_) new_price = max_price_;

    // Fast path: retain priority if price is same and quantity is shrinking
    if (new_price == o.price && new_quantity <= o.quantity) {
        uint32_t level_idx = price_to_index(o.price);
        BookLevel& level = (o.side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];

        uint32_t qty_delta = o.quantity - new_quantity;
        level.total_quantity -= qty_delta;
        o.quantity = new_quantity;

        // If reduced to 0, completely remove it
        if (o.leaves_qty() == 0) {
            unlink_from_level(exchange_order_idx, level_idx, o.side);
            pool_.free(exchange_order_idx);
            loose_best_price(level_idx, o.side);
        }

        // Priority retained — exchange_order_id is unchanged
        result.new_exchange_order_id = exchange_order_idx;
        return result;
    }

    // Slow path: Cancel/Replace (lose priority)
    Side     s   = o.side;
    uint64_t cid = o.client_order_id;
    cancel_order(exchange_order_idx);

    // Re-add to the book as a completely new order
    auto add_result = add_order(cid, new_price, new_quantity, s,
                                OrderType::LIMIT, TimeInForce::GTC);
    result.new_exchange_order_id = add_result.exchange_order_id;
    result.num_fills = add_result.num_fills;
    std::memcpy(result.fills, add_result.fills, add_result.num_fills * sizeof(Fill));
    return result;
}

// ─── Internal Matching Engine Logic ─────────────────────────────────────────

uint32_t OrderBook::match_incoming(Order& incoming, Fill* fills, uint32_t max_fills) {
    uint32_t fill_count = 0;

    auto& contra_array = (incoming.side == Side::BUY) ? asks_ : bids_;
    uint32_t& best_contra_idx [[maybe_unused]] = (incoming.side == Side::BUY) ? best_ask_idx_ : best_bid_idx_;

    const int32_t step = (incoming.side == Side::BUY) ? 1 : -1;
    uint32_t current_idx = (incoming.side == Side::BUY) ? best_ask_idx_ : best_bid_idx_;

    while (incoming.leaves_qty() > 0 && fill_count < max_fills) {
        // Bounds check
        if (incoming.side == Side::BUY && current_idx >= contra_array.size()) break;
        if (incoming.side == Side::SELL && current_idx > contra_array.size()) break; // 0-1 underflow wrap

        BookLevel& level = contra_array[current_idx];

        if (level.head_order_idx != NULL_ORDER_IDX) {
            int64_t level_price = index_to_price(current_idx);

            // Crossing check
            if (incoming.side == Side::BUY && incoming.order_type == OrderType::LIMIT
                && incoming.price < level_price) break;

            if (incoming.side == Side::SELL && incoming.order_type == OrderType::LIMIT
                && incoming.price > level_price) break;

            // Walk the queue at this price level
            uint32_t resting_idx = level.head_order_idx;
            while (resting_idx != NULL_ORDER_IDX && incoming.leaves_qty() > 0 && fill_count < max_fills) {
                Order& resting = pool_[resting_idx];
                uint32_t next_resting_idx = resting.next_idx;

                uint32_t fill_qty = std::min(incoming.leaves_qty(), resting.leaves_qty());

                Fill& fill = fills[fill_count];
                fill.trade_id       = next_trade_id_++;
                fill.price          = level_price;
                fill.quantity       = fill_qty;
                fill.aggressor_side = incoming.side;

                if (incoming.side == Side::BUY) {
                    fill.buy_order_id  = incoming.client_order_id;
                    fill.sell_order_id = resting_idx; // Exchange ID is pool index
                } else {
                    fill.buy_order_id  = resting_idx;
                    fill.sell_order_id = incoming.client_order_id;
                }

                incoming.filled_qty += fill_qty;
                resting.filled_qty  += fill_qty;

                level.total_quantity -= fill_qty;
                fill_count++;

                if (resting.leaves_qty() == 0) {
                    unlink_from_level(resting_idx, current_idx, (incoming.side == Side::BUY ? Side::SELL : Side::BUY));
                    pool_.free(resting_idx);
                }

                resting_idx = next_resting_idx;
            }

            loose_best_price(current_idx, (incoming.side == Side::BUY ? Side::SELL : Side::BUY));
        }

        current_idx += step;
    }

    return fill_count;
}

void OrderBook::insert_to_level(uint32_t order_idx, uint32_t level_idx, Side side) {
    Order& o = pool_[order_idx];
    BookLevel& level = (side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];

    o.prev_idx = level.tail_order_idx;
    o.next_idx = NULL_ORDER_IDX;

    if (level.tail_order_idx != NULL_ORDER_IDX) {
        pool_[level.tail_order_idx].next_idx = order_idx;
    } else {
        level.head_order_idx = order_idx;
    }
    level.tail_order_idx = order_idx;
    level.total_quantity += o.leaves_qty();
    level.order_count++;
}

void OrderBook::unlink_from_level(uint32_t order_idx, uint32_t level_idx, Side side) {
    Order& o = pool_[order_idx];
    BookLevel& level = (side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];

    if (o.prev_idx != NULL_ORDER_IDX) {
        pool_[o.prev_idx].next_idx = o.next_idx;
    } else {
        level.head_order_idx = o.next_idx;
    }

    if (o.next_idx != NULL_ORDER_IDX) {
        pool_[o.next_idx].prev_idx = o.prev_idx;
    } else {
        level.tail_order_idx = o.prev_idx;
    }

    level.total_quantity -= o.leaves_qty();
    level.order_count--;
}

void OrderBook::update_best_prices(uint32_t inserted_level_idx, Side side) {
    if (side == Side::BUY) {
        if (inserted_level_idx > best_bid_idx_ || bids_[best_bid_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_bid_idx_ = inserted_level_idx;
        }
    } else {
        if (inserted_level_idx < best_ask_idx_ || asks_[best_ask_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_ask_idx_ = inserted_level_idx;
        }
    }
}

void OrderBook::loose_best_price(uint32_t removed_level_idx, Side side) {
    if (side == Side::BUY && removed_level_idx == best_bid_idx_) {
        while (best_bid_idx_ > 0 && bids_[best_bid_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_bid_idx_--;
        }
    } else if (side == Side::SELL && removed_level_idx == best_ask_idx_) {
        while (best_ask_idx_ < asks_.size() - 1 && asks_[best_ask_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_ask_idx_++;
        }
    }
}

// ─── External L2 Snapshot ───────────────────────────────────────────────────

OrderBookUpdate OrderBook::build_snapshot() const {
    OrderBookUpdate update{};
    update.symbol_id   = symbol_id_;
    update.is_snapshot  = 1;

    // Fill bids (from best_bid down)
    uint8_t bid_count = 0;
    for (uint32_t i = best_bid_idx_; i < bids_.size() /* overflow catches -1 */ && bid_count < 10 /*MAX_BOOK_DEPTH*/; --i) {
        if (bids_[i].head_order_idx != NULL_ORDER_IDX) {
            update.bids[bid_count].price       = index_to_price(i);
            update.bids[bid_count].quantity     = bids_[i].total_quantity;
            update.bids[bid_count].order_count  = static_cast<uint16_t>(bids_[i].order_count);
            // Ignore padding
            update.bids[bid_count]._pad0 = 0;
            bid_count++;
        }
    }
    update.num_bid_levels = bid_count;

    // Fill asks (from best_ask up)
    uint8_t ask_count = 0;
    for (uint32_t i = best_ask_idx_; i < asks_.size() && ask_count < 10 /*MAX_BOOK_DEPTH*/; ++i) {
        if (asks_[i].head_order_idx != NULL_ORDER_IDX) {
            update.asks[ask_count].price       = index_to_price(i);
            update.asks[ask_count].quantity     = asks_[i].total_quantity;
            update.asks[ask_count].order_count  = static_cast<uint16_t>(asks_[i].order_count);
            update.asks[ask_count]._pad0 = 0;
            ask_count++;
        }
    }
    update.num_ask_levels = ask_count;

    return update;
}

} // namespace exchange
