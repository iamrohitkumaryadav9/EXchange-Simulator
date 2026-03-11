// ============================================================================
//  order_book.cpp — Production-Grade Intrusive Limit Order Book
// ============================================================================
//
//  Performance-critical matching engine implementation.
//
//  Key optimizations applied:
//    1. Template-dispatched Side<BUY/SELL> — zero runtime branches for side
//    2. __builtin_prefetch on next resting order in matching inner loop
//    3. [[likely]]/[[unlikely]] on all conditional branches
//    4. Explicit active flag for O(1) alive/dead check
//    5. mmap-backed storage for pool + price levels (via AlignedArray)
//    6. Order struct hot-fields first for cache-line prefetch efficiency
//
// ============================================================================

#include "order_book.h"
#include <algorithm>
#include <cassert>
#include <cstdio>
#include <cstring>

namespace exchange {

// ============================================================================
//  Construction
// ============================================================================

OrderBook::OrderBook(uint32_t symbol_id, int64_t min_price, int64_t max_price,
                     int64_t tick_size, uint32_t max_orders)
    : symbol_id_(symbol_id)
    , min_price_(min_price)
    , max_price_(max_price)
    , tick_size_(tick_size)
    , pool_(max_orders)
    , bids_(static_cast<size_t>((max_price - min_price) / tick_size + 1))
    , asks_(static_cast<size_t>((max_price - min_price) / tick_size + 1))
{
    num_levels_ = static_cast<uint32_t>((max_price - min_price) / tick_size + 1);

    // Initialize BookLevel defaults (mmap gives us zeroed pages but
    // we need NULL_ORDER_IDX for head/tail, not 0)
    for (uint32_t i = 0; i < num_levels_; ++i) {
        bids_[i].head_order_idx = NULL_ORDER_IDX;
        bids_[i].tail_order_idx = NULL_ORDER_IDX;
        bids_[i].total_quantity = 0;
        bids_[i].order_count    = 0;

        asks_[i].head_order_idx = NULL_ORDER_IDX;
        asks_[i].tail_order_idx = NULL_ORDER_IDX;
        asks_[i].total_quantity = 0;
        asks_[i].order_count    = 0;
    }

    // Best prices start at worst possible values (converge on first insert)
    best_bid_idx_ = 0;                    // Will move UP on first buy insert
    best_ask_idx_ = num_levels_ - 1;      // Will move DOWN on first sell insert
}


// ============================================================================
//  add_order — Insert incoming order, match against contra side, rest remainder
// ============================================================================

OrderBook::AddResult OrderBook::add_order(uint64_t client_id, int64_t price,
                                          uint32_t quantity, Side side,
                                          OrderType type, TimeInForce tif)
{
    AddResult result{};
    result.exchange_order_id = NULL_ORDER_IDX;
    result.num_fills = 0;

    // Clamp price to valid range
    if (price < min_price_) [[unlikely]] price = min_price_;
    if (price > max_price_) [[unlikely]] price = max_price_;

    // Build temporary incoming order on the stack (no allocation)
    Order incoming{};
    incoming.price           = price;
    incoming.quantity         = quantity;
    incoming.filled_qty       = 0;
    incoming.client_order_id = client_id;
    incoming.side            = side;
    incoming.order_type      = type;
    incoming.time_in_force   = tif;
    incoming.active          = 0; // Not on book yet

    // ─── Matching: template-dispatch on side ────────────────────
    if (side == Side::BUY) {
        result.num_fills = match_incoming<Side::BUY>(incoming, result.fills, MAX_FILLS_PER_ORDER);
    } else {
        result.num_fills = match_incoming<Side::SELL>(incoming, result.fills, MAX_FILLS_PER_ORDER);
    }

    // Fully filled or non-GTC → do not rest
    if (incoming.leaves_qty() == 0 || tif != TimeInForce::GTC) [[likely]] {
        return result;
    }

    // ─── Rest remaining quantity ────────────────────────────────
    uint32_t o_idx = pool_.allocate();
    if (o_idx == NULL_ORDER_IDX) [[unlikely]] {
        return result;  // Pool exhausted
    }

    Order& o = pool_[o_idx];
    o.prev_idx        = NULL_ORDER_IDX;
    o.next_idx        = NULL_ORDER_IDX;
    o.price           = incoming.price;
    o.quantity         = incoming.quantity;
    o.filled_qty       = incoming.filled_qty;
    o.client_order_id = incoming.client_order_id;
    o.side            = incoming.side;
    o.order_type      = incoming.order_type;
    o.time_in_force   = incoming.time_in_force;
    o.active          = 1;

    uint32_t level_idx = price_to_index(o.price);

    if (side == Side::BUY) {
        insert_to_level<Side::BUY>(o_idx, level_idx);
        update_best_price<Side::BUY>(level_idx);
    } else {
        insert_to_level<Side::SELL>(o_idx, level_idx);
        update_best_price<Side::SELL>(level_idx);
    }

    result.exchange_order_id = o_idx;
    return result;
}


// ============================================================================
//  cancel_order — O(1) unlink from intrusive queue
// ============================================================================

bool OrderBook::cancel_order(uint32_t exchange_order_idx) {
    if (!pool_.is_valid(exchange_order_idx)) [[unlikely]] return false;

    Order& o = pool_[exchange_order_idx];

    // Guard against double-cancel or already-filled orders
    if (!o.active) [[unlikely]] return false;

    uint32_t level_idx = price_to_index(o.price);

    if (o.side == Side::BUY) {
        unlink_from_level<Side::BUY>(exchange_order_idx, level_idx);
        recede_best_price<Side::BUY>(level_idx);
    } else {
        unlink_from_level<Side::SELL>(exchange_order_idx, level_idx);
        recede_best_price<Side::SELL>(level_idx);
    }

    o.filled_qty = o.quantity;  // Mark fully consumed
    o.active = 0;
    pool_.free(exchange_order_idx);

    return true;
}


// ============================================================================
//  modify_order — Fast path retains queue priority; slow path cancel/replace
// ============================================================================

OrderBook::ModifyResult OrderBook::modify_order(uint32_t exchange_order_idx,
                                                 int64_t new_price,
                                                 uint32_t new_quantity)
{
    ModifyResult result{};
    result.new_exchange_order_id = NULL_ORDER_IDX;
    result.num_fills = 0;

    if (!pool_.is_valid(exchange_order_idx)) [[unlikely]] return result;

    Order& o = pool_[exchange_order_idx];
    if (!o.active) [[unlikely]] return result;

    // Clamp
    if (new_price < min_price_) [[unlikely]] new_price = min_price_;
    if (new_price > max_price_) [[unlikely]] new_price = max_price_;

    // ─── Fast path: same price, shrinking quantity → retain priority ──
    if (new_price == o.price && new_quantity <= o.quantity) [[likely]] {
        uint32_t level_idx = price_to_index(o.price);
        BookLevel& level = (o.side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];

        uint32_t qty_delta = o.quantity - new_quantity;
        level.total_quantity -= qty_delta;
        o.quantity = new_quantity;

        // Reduced to zero → remove entirely
        if (o.leaves_qty() == 0) [[unlikely]] {
            if (o.side == Side::BUY) {
                unlink_from_level<Side::BUY>(exchange_order_idx, level_idx);
                recede_best_price<Side::BUY>(level_idx);
            } else {
                unlink_from_level<Side::SELL>(exchange_order_idx, level_idx);
                recede_best_price<Side::SELL>(level_idx);
            }
            o.active = 0;
            pool_.free(exchange_order_idx);
        }

        result.new_exchange_order_id = exchange_order_idx;
        return result;
    }

    // ─── Slow path: Cancel/Replace (loses priority) ──────────────
    Side     s   = o.side;
    uint64_t cid = o.client_order_id;
    cancel_order(exchange_order_idx);

    auto add_result = add_order(cid, new_price, new_quantity, s,
                                OrderType::LIMIT, TimeInForce::GTC);
    result.new_exchange_order_id = add_result.exchange_order_id;
    result.num_fills = add_result.num_fills;
    std::memcpy(result.fills, add_result.fills,
                add_result.num_fills * sizeof(Fill));
    return result;
}


// ============================================================================
//  match_incoming<Side> — Templated matching with software prefetch
// ============================================================================
//
//  The compiler instantiates separate BUY and SELL versions.
//  All `if constexpr` branches are resolved at compile time → zero cost.
//  __builtin_prefetch pre-warms the next Order in the intrusive chain while
//  we process the current one.
//

template <Side S>
uint32_t OrderBook::match_incoming(Order& incoming, Fill* fills, uint32_t max_fills) {
    uint32_t fill_count = 0;

    // Select contra-side book and iteration direction
    // BUY sweeps asks (low → high); SELL sweeps bids (high → low)
    constexpr Side ContraSide = (S == Side::BUY) ? Side::SELL : Side::BUY;
    (void)ContraSide; // used in fill reporting below

    uint32_t current_idx;
    if constexpr (S == Side::BUY) {
        current_idx = best_ask_idx_;
    } else {
        current_idx = best_bid_idx_;
    }

    while (incoming.leaves_qty() > 0 && fill_count < max_fills) {
        // Bounds check
        if constexpr (S == Side::BUY) {
            if (current_idx >= num_levels_) [[unlikely]] break;
        } else {
            // Unsigned underflow wraps to >num_levels_
            if (current_idx >= num_levels_) [[unlikely]] break;
        }

        BookLevel& level = (S == Side::BUY) ? asks_[current_idx] : bids_[current_idx];

        if (level.head_order_idx != NULL_ORDER_IDX) [[likely]] {
            int64_t level_price = index_to_price(current_idx);

            // ─── Price crossing check ──────────────────────────
            if constexpr (S == Side::BUY) {
                if (incoming.order_type == OrderType::LIMIT &&
                    incoming.price < level_price) [[unlikely]]
                    break;
            } else {
                if (incoming.order_type == OrderType::LIMIT &&
                    incoming.price > level_price) [[unlikely]]
                    break;
            }

            // ─── Walk FIFO queue at this price level ───────────
            uint32_t resting_idx = level.head_order_idx;

            while (resting_idx != NULL_ORDER_IDX &&
                   incoming.leaves_qty() > 0 &&
                   fill_count < max_fills) {

                Order& resting = pool_[resting_idx];
                uint32_t next_resting_idx = resting.next_idx;

                // ─── PREFETCH: warm next order into L1 cache ───
                if (next_resting_idx != NULL_ORDER_IDX) [[likely]] {
                    __builtin_prefetch(&pool_[next_resting_idx], 0, 3);
                }

                uint32_t fill_qty = std::min(incoming.leaves_qty(),
                                             resting.leaves_qty());

                // Build fill report
                Fill& fill = fills[fill_count];
                fill.trade_id       = next_trade_id_++;
                fill.price          = level_price;
                fill.quantity       = fill_qty;
                fill.aggressor_side = S;

                if constexpr (S == Side::BUY) {
                    fill.buy_order_id  = incoming.client_order_id;
                    fill.sell_order_id = resting_idx;
                } else {
                    fill.buy_order_id  = resting_idx;
                    fill.sell_order_id = incoming.client_order_id;
                }

                incoming.filled_qty += fill_qty;
                resting.filled_qty  += fill_qty;
                level.total_quantity -= fill_qty;
                fill_count++;

                // Fully filled resting order → unlink + return to pool
                if (resting.leaves_qty() == 0) [[likely]] {
                    if constexpr (S == Side::BUY) {
                        unlink_from_level<Side::SELL>(resting_idx, current_idx);
                    } else {
                        unlink_from_level<Side::BUY>(resting_idx, current_idx);
                    }
                    resting.active = 0;
                    pool_.free(resting_idx);
                }

                resting_idx = next_resting_idx;
            }

            // Update best contra price after draining this level
            if constexpr (S == Side::BUY) {
                recede_best_price<Side::SELL>(current_idx);
            } else {
                recede_best_price<Side::BUY>(current_idx);
            }
        }

        // Advance to next price level
        if constexpr (S == Side::BUY) {
            current_idx++; // asks: move up in price
        } else {
            current_idx--; // bids: move down in price (wraps on underflow → breaks)
        }
    }

    return fill_count;
}

// Explicit template instantiations (prevent linker errors)
template uint32_t OrderBook::match_incoming<Side::BUY>(Order&, Fill*, uint32_t);
template uint32_t OrderBook::match_incoming<Side::SELL>(Order&, Fill*, uint32_t);


// ============================================================================
//  insert_to_level<Side> — Append order to tail of intrusive FIFO queue
// ============================================================================

template <Side S>
void OrderBook::insert_to_level(uint32_t order_idx, uint32_t level_idx) {
    Order& o = pool_[order_idx];
    BookLevel& level = get_level<S>(level_idx);

    o.prev_idx = level.tail_order_idx;
    o.next_idx = NULL_ORDER_IDX;

    if (level.tail_order_idx != NULL_ORDER_IDX) [[likely]] {
        pool_[level.tail_order_idx].next_idx = order_idx;
    } else {
        level.head_order_idx = order_idx;
    }

    level.tail_order_idx = order_idx;
    level.total_quantity += o.leaves_qty();
    level.order_count++;
}

template void OrderBook::insert_to_level<Side::BUY>(uint32_t, uint32_t);
template void OrderBook::insert_to_level<Side::SELL>(uint32_t, uint32_t);


// ============================================================================
//  unlink_from_level<Side> — Remove order from intrusive DLL in O(1)
// ============================================================================

template <Side S>
void OrderBook::unlink_from_level(uint32_t order_idx, uint32_t level_idx) {
    Order& o = pool_[order_idx];
    BookLevel& level = get_level<S>(level_idx);

    if (o.prev_idx != NULL_ORDER_IDX) [[likely]] {
        pool_[o.prev_idx].next_idx = o.next_idx;
    } else {
        level.head_order_idx = o.next_idx;
    }

    if (o.next_idx != NULL_ORDER_IDX) [[likely]] {
        pool_[o.next_idx].prev_idx = o.prev_idx;
    } else {
        level.tail_order_idx = o.prev_idx;
    }

    level.total_quantity -= o.leaves_qty();
    level.order_count--;
}

template void OrderBook::unlink_from_level<Side::BUY>(uint32_t, uint32_t);
template void OrderBook::unlink_from_level<Side::SELL>(uint32_t, uint32_t);


// ============================================================================
//  update_best_price<Side> — Tighten best price on insertion
// ============================================================================

template <Side S>
void OrderBook::update_best_price(uint32_t inserted_level_idx) {
    if constexpr (S == Side::BUY) {
        if (inserted_level_idx > best_bid_idx_ ||
            bids_[best_bid_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_bid_idx_ = inserted_level_idx;
        }
    } else {
        if (inserted_level_idx < best_ask_idx_ ||
            asks_[best_ask_idx_].head_order_idx == NULL_ORDER_IDX) {
            best_ask_idx_ = inserted_level_idx;
        }
    }
}

template void OrderBook::update_best_price<Side::BUY>(uint32_t);
template void OrderBook::update_best_price<Side::SELL>(uint32_t);


// ============================================================================
//  recede_best_price<Side> — Widen best price after removal/fill
// ============================================================================
//
//  This scans outward from the current best until it finds a non-empty
//  level. In practice, this is O(1) amortized because aggressive matching
//  sweeps contiguous levels.
//

template <Side S>
void OrderBook::recede_best_price(uint32_t removed_level_idx) {
    if constexpr (S == Side::BUY) {
        if (removed_level_idx == best_bid_idx_) {
            while (best_bid_idx_ > 0 &&
                   bids_[best_bid_idx_].head_order_idx == NULL_ORDER_IDX) {
                best_bid_idx_--;
            }
        }
    } else {
        if (removed_level_idx == best_ask_idx_) {
            while (best_ask_idx_ < num_levels_ - 1 &&
                   asks_[best_ask_idx_].head_order_idx == NULL_ORDER_IDX) {
                best_ask_idx_++;
            }
        }
    }
}

template void OrderBook::recede_best_price<Side::BUY>(uint32_t);
template void OrderBook::recede_best_price<Side::SELL>(uint32_t);


// ============================================================================
//  build_snapshot — L2 market data snapshot (top 10 levels per side)
// ============================================================================

OrderBookUpdate OrderBook::build_snapshot() const {
    OrderBookUpdate update{};
    update.symbol_id   = symbol_id_;
    update.is_snapshot  = 1;

    // ─── Bids: from best_bid down ──────────────────────────────
    uint8_t bid_count = 0;
    for (uint32_t i = best_bid_idx_;
         i < num_levels_ && bid_count < MAX_BOOK_DEPTH;
         --i)
    {
        if (bids_[i].head_order_idx != NULL_ORDER_IDX) [[likely]] {
            auto& lvl = update.bids[bid_count];
            lvl.price       = index_to_price(i);
            lvl.quantity     = bids_[i].total_quantity;
            lvl.order_count  = static_cast<uint16_t>(bids_[i].order_count);
            lvl._pad0        = 0;
            bid_count++;
        }
    }
    update.num_bid_levels = bid_count;

    // ─── Asks: from best_ask up ────────────────────────────────
    uint8_t ask_count = 0;
    for (uint32_t i = best_ask_idx_;
         i < num_levels_ && ask_count < MAX_BOOK_DEPTH;
         ++i)
    {
        if (asks_[i].head_order_idx != NULL_ORDER_IDX) [[likely]] {
            auto& lvl = update.asks[ask_count];
            lvl.price       = index_to_price(i);
            lvl.quantity     = asks_[i].total_quantity;
            lvl.order_count  = static_cast<uint16_t>(asks_[i].order_count);
            lvl._pad0        = 0;
            ask_count++;
        }
    }
    update.num_ask_levels = ask_count;

    return update;
}

} // namespace exchange
