#pragma once
// ============================================================================
//  order_book.h — High-Performance Price-Time Priority Limit Order Book
// ============================================================================
//
//  Design:
//    - Zero heap allocations on the hot path.
//    - Intrusive doubly-linked lists for O(1) queue additions and removals.
//    - Pre-allocated flat array OrderPool. index == exchange_order_id.
//    - Dense flat arrays for PriceLevels for O(1) lookup and perfect L1 cache.
//
// ============================================================================

#include <cstdint>
#include <vector>
#include <limits>
#include <optional>
#include <messages.h>

namespace exchange {

inline constexpr size_t MAX_FILLS_PER_ORDER = 64;

inline constexpr uint32_t NULL_ORDER_IDX = std::numeric_limits<uint32_t>::max();

// ============================================================================
//  Order Struct (Exact 64-byte alignment -> 1 Cache Line)
// ============================================================================
struct alignas(64) Order {
    uint64_t client_order_id; // 8
    int64_t  price;           // 8
    uint32_t quantity;        // 4
    uint32_t filled_qty;      // 4
    uint32_t next_idx;        // 4 (Intrusive list)
    uint32_t prev_idx;        // 4 (Intrusive list)
    Side     side;            // 1
    OrderType order_type;     // 1
    TimeInForce time_in_force;// 1
    uint8_t  _pad[29];        // 29 -> Total 64 bytes

    [[nodiscard]] uint32_t leaves_qty() const noexcept {
        return quantity - filled_qty;
    }
};
static_assert(sizeof(Order) == 64);

// ============================================================================
//  Book Level Struct
// ============================================================================
struct BookLevel {
    uint32_t head_order_idx = NULL_ORDER_IDX;
    uint32_t tail_order_idx = NULL_ORDER_IDX;
    uint32_t total_quantity = 0;
    uint32_t order_count    = 0;
};

// ============================================================================
//  Order Pool (O(1) continuous allocator)
// ============================================================================
class OrderPool {
public:
    explicit OrderPool(uint32_t capacity) : orders_(capacity) {
        free_head_ = 0;
        for (uint32_t i = 0; i < capacity - 1; ++i) {
            orders_[i].next_idx = i + 1;
        }
        orders_[capacity - 1].next_idx = NULL_ORDER_IDX;
    }

    [[nodiscard]] uint32_t allocate() noexcept {
        if (free_head_ == NULL_ORDER_IDX) return NULL_ORDER_IDX; // Full
        uint32_t idx = free_head_;
        free_head_ = orders_[idx].next_idx;
        return idx;
    }

    void free(uint32_t idx) noexcept {
        orders_[idx].next_idx = free_head_;
        free_head_ = idx;
    }

    Order& operator[](uint32_t idx) noexcept { return orders_[idx]; }
    const Order& operator[](uint32_t idx) const noexcept { return orders_[idx]; }

    [[nodiscard]] bool is_valid(uint32_t idx) const noexcept {
        return idx < orders_.size();
    }

    // Touch all pages to avoid page faults on hot path
    void prefault() noexcept {
        volatile char* p = reinterpret_cast<volatile char*>(orders_.data());
        size_t total = orders_.size() * sizeof(Order);
        for (size_t off = 0; off < total; off += 4096) {
            p[off] = p[off];  // Read+write to fault in the page
        }
    }

    size_t capacity() const noexcept { return orders_.size(); }

private:
    std::vector<Order> orders_;
    uint32_t free_head_;
};

// ============================================================================
//  Fill Reporting
// ============================================================================
struct Fill {
    uint64_t trade_id;
    uint64_t buy_order_id;
    uint64_t sell_order_id;
    int64_t  price;
    uint32_t quantity;
    Side     aggressor_side;
};

// ============================================================================
//  Intrusive Order Book
// ============================================================================
class OrderBook {
public:
    OrderBook(uint32_t symbol_id, int64_t min_price, int64_t max_price,
              int64_t tick_size, uint32_t max_orders);

    // Context used when adding an order to return allocated ID + fills
    struct AddResult {
        uint32_t exchange_order_id;
        uint32_t num_fills = 0;
        Fill fills[MAX_FILLS_PER_ORDER];
    };

    // Context used when modifying an order (cancel/replace returns new ID)
    struct ModifyResult {
        uint32_t new_exchange_order_id;  // NULL_ORDER_IDX if unchanged
        uint32_t num_fills = 0;
        Fill fills[MAX_FILLS_PER_ORDER];
    };

    // 1. Add order (executes crossing orders + rests remaining quantity)
    AddResult add_order(uint64_t client_id, int64_t price, uint32_t quantity,
                        Side side, OrderType type, TimeInForce tif);

    // 2. Cancel an existing resting order in O(1)
    bool cancel_order(uint32_t exchange_order_id);

    // 3. Modify an existing order. Retains queue priority if price matches
    //    and quantity decreases. Otherwise drops priority (Cancel/Replace).
    //    Returns the new exchange_order_id so the gateway can update its mapping.
    ModifyResult modify_order(uint32_t exchange_order_id,
                              int64_t new_price, uint32_t new_quantity);

    // ─── Accessors ──────────────────────────────────────────────────────
    [[nodiscard]] uint32_t symbol_id() const noexcept { return symbol_id_; }

    // Prefault the order pool memory (call at startup to avoid page faults)
    void prefault_pool() noexcept { pool_.prefault(); }

    [[nodiscard]] std::optional<int64_t> best_bid() const noexcept {
        return (best_bid_idx_ <= best_ask_idx_ /* valid bounds */ &&
                bids_[best_bid_idx_].head_order_idx != NULL_ORDER_IDX)
             ? std::optional(index_to_price(best_bid_idx_))
             : std::nullopt;
    }

    [[nodiscard]] std::optional<int64_t> best_ask() const noexcept {
        return (best_ask_idx_ < asks_.size() &&
                asks_[best_ask_idx_].head_order_idx != NULL_ORDER_IDX)
             ? std::optional(index_to_price(best_ask_idx_))
             : std::nullopt;
    }

    // Build L2 snapshot for market data
    OrderBookUpdate build_snapshot() const;

private:
    uint32_t  symbol_id_;
    int64_t   min_price_;
    int64_t   max_price_;
    int64_t   tick_size_;
    uint64_t  next_trade_id_ = 1;

    OrderPool pool_;

    // Dense arrays where index = (price - min_price) / tick_size
    std::vector<BookLevel> bids_;
    std::vector<BookLevel> asks_;

    // Track best prices for O(1) execution loops
    uint32_t best_bid_idx_;
    uint32_t best_ask_idx_;

    [[nodiscard]] inline uint32_t price_to_index(int64_t price) const noexcept {
        return static_cast<uint32_t>((price - min_price_) / tick_size_);
    }

    [[nodiscard]] inline int64_t index_to_price(uint32_t idx) const noexcept {
        return min_price_ + (static_cast<int64_t>(idx) * tick_size_);
    }

    // Matches incoming order against contra side
    uint32_t match_incoming(Order& incoming, Fill* fills, uint32_t max_fills);

    // Inserts resting order into intrusive queue
    void insert_to_level(uint32_t order_idx, uint32_t level_idx, Side side);

    // Unlinks order from intrusive queue
    void unlink_from_level(uint32_t order_idx, uint32_t level_idx, Side side);

    // Advance best bid down / best ask up if levels are emptied
    void update_best_prices(uint32_t inserted_level_idx, Side side);
    void loose_best_price(uint32_t removed_level_idx, Side side);
};

} // namespace exchange
