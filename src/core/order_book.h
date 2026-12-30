#pragma once
// Limit order book for one symbol, matching by price and then time.
//
// Storage: one array slot per price level, and one 64-byte Order per slot of a
// pre-allocated pool. Orders at a level form a linked list through pool indexes,
// so add, cancel and unlink are O(1) and nothing is allocated after construction.
//
// The book does not know about reports, risk or market data. It calls a Handler:
//
//   on_accept(order)                       the order is valid and has an id
//   on_fill(taker, maker, qty, price, id)  both quantities are already updated
//   on_rest(order)                         what is left now waits in the book
//   on_unlink(order)                       left the book (cancel or reprice)
//   on_reduce(order, by)                   quantity cut, queue position kept
//   on_modify(order)                       modify accepted
//   on_done(order, reason)                 the unfilled rest is cancelled

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>

#include "common/digest.h"
#include "common/huge_array.h"
#include "common/types.h"
#include "core/level_bitmap.h"

namespace exchange {

struct Order {
    uint64_t order_id;
    uint64_t client_order_id;
    uint32_t prev;
    uint32_t next;
    uint32_t level;
    uint32_t quantity;
    uint32_t filled;
    uint32_t account;
    Side side;
    bool live;
    uint8_t reserved[22];

    [[nodiscard]] uint32_t leaves() const noexcept { return quantity - filled; }
};
static_assert(sizeof(Order) == 64);

struct BookConfig {
    uint32_t symbol = 0;
    int64_t min_price = 1 * kPriceScale / 100;
    int64_t max_price = 1'000 * kPriceScale;
    int64_t tick = kPriceScale / 100;
    uint32_t max_orders = 1u << 16;
    bool prevent_self_trade = true;
};

class OrderBook {
public:
    static constexpr uint32_t kNil = UINT32_MAX;
    static constexpr uint32_t kSlotBits = 24;
    static constexpr uint32_t kSlotMask = (1u << kSlotBits) - 1;

    explicit OrderBook(const BookConfig& c)
        : cfg_(check(c)),
          levels_(static_cast<uint32_t>((c.max_price - c.min_price) / c.tick + 1)),
          pool_(c.max_orders),
          bids_(levels_),
          asks_(levels_) {
        for (uint32_t i = 0; i < c.max_orders; ++i) pool_[i].next = i + 1;
        pool_[c.max_orders - 1].next = kNil;
    }

    // ---- Prices ------------------------------------------------------------

    [[nodiscard]] bool valid_price(int64_t p) const noexcept {
        return p >= cfg_.min_price && p <= cfg_.max_price && (p - cfg_.min_price) % cfg_.tick == 0;
    }
    [[nodiscard]] int64_t price_of(uint32_t level) const noexcept {
        return cfg_.min_price + int64_t{level} * cfg_.tick;
    }
    [[nodiscard]] int64_t price_of(const Order& o) const noexcept { return price_of(o.level); }

    // ---- Commands ----------------------------------------------------------

    struct NewOrder {
        uint64_t client_order_id;
        uint32_t account;
        Side side;
        TimeInForce tif;
        int64_t limit;  // must be a valid price
        uint32_t quantity;
        bool can_rest;  // false for market orders
    };

    // Returns false, with no callbacks and no change, when the pool is full.
    template <typename Handler>
    bool add(const NewOrder& r, Handler& h) {
        if (free_ == kNil) [[unlikely]]
            return false;
        const uint32_t slot = free_;
        Order& o = pool_[slot];
        free_ = o.next;

        o.order_id = (++serial_ << kSlotBits) | slot;
        o.client_order_id = r.client_order_id;
        o.level = level_of(r.limit);
        o.quantity = r.quantity;
        o.filled = 0;
        o.account = r.account;
        o.side = r.side;
        o.live = false;
        h.on_accept(o);

        if (r.tif == TimeInForce::Fok && !fok_fillable(o)) {
            h.on_done(o, Reason::FokNotFillable);
            release(slot);
            return true;
        }
        const bool rests = r.can_rest && r.tif == TimeInForce::Gtc;
        execute(slot, rests, h);
        return true;
    }

    // The live order with this id, or nullptr. An id is never used twice, so an
    // old id cannot reach the order that later took over the same slot.
    [[nodiscard]] const Order* find(uint64_t order_id) const noexcept {
        const uint32_t slot = static_cast<uint32_t>(order_id) & kSlotMask;
        if (slot >= pool_.size()) return nullptr;
        const Order& o = pool_[slot];
        return o.live && o.order_id == order_id ? &o : nullptr;
    }

    template <typename Handler>
    void cancel(const Order& order, Reason why, Handler& h) {
        Order& o = pool_[slot_of(order)];
        unlink(o);
        h.on_unlink(o);
        h.on_done(o, why);
        release(slot_of(o));
    }

    // new_quantity is the new total, including what has already been filled.
    //  - not more than the filled quantity: nothing is left, so it is cancelled
    //  - same price and not larger: keeps its place in the queue
    //  - anything else: goes to the back of the queue, and may trade first
    // The order keeps its id in every case.
    template <typename Handler>
    void modify(const Order& order, int64_t new_price, uint32_t new_quantity, Handler& h) {
        Order& o = pool_[slot_of(order)];
        if (new_quantity <= o.filled) {
            cancel(o, Reason::UserRequested, h);
            return;
        }
        const uint32_t new_level = level_of(new_price);
        if (new_level == o.level && new_quantity <= o.quantity) {
            const uint32_t by = o.quantity - new_quantity;
            o.quantity = new_quantity;
            side_of(o.side).level[o.level].quantity -= by;
            h.on_modify(o);
            if (by) h.on_reduce(o, by);
            return;
        }
        unlink(o);
        h.on_unlink(o);
        o.quantity = new_quantity;
        o.level = new_level;
        h.on_modify(o);
        execute(slot_of(o), true, h);
    }

    // ---- Queries -----------------------------------------------------------

    [[nodiscard]] bool has_bid() const noexcept { return bids_.best != kNil; }
    [[nodiscard]] bool has_ask() const noexcept { return asks_.best != kNil; }
    [[nodiscard]] int64_t best_bid() const noexcept { return price_of(bids_.best); }
    [[nodiscard]] int64_t best_ask() const noexcept { return price_of(asks_.best); }
    [[nodiscard]] uint64_t depth_at(Side s, int64_t price) const noexcept {
        return valid_price(price) ? side_of(s).level[level_of(price)].quantity : 0;
    }
    [[nodiscard]] uint32_t open_orders() const noexcept { return open_; }
    [[nodiscard]] uint64_t last_trade_id() const noexcept { return trades_; }
    [[nodiscard]] const BookConfig& config() const noexcept { return cfg_; }

    // Visits live orders: bids then asks, best price first, oldest first.
    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (uint32_t l = bids_.best; l != kNil; l = bids_.active.next_below(l))
            for (uint32_t i = bids_.level[l].head; i != kNil; i = pool_[i].next) fn(pool_[i]);
        for (uint32_t l = asks_.best; l != kNil; l = asks_.active.next_above(l))
            for (uint32_t i = asks_.level[l].head; i != kNil; i = pool_[i].next) fn(pool_[i]);
    }

    // Covers every resting order in priority order. A market data client that
    // rebuilt this book gets the same value (see BookBuilder::digest).
    [[nodiscard]] uint64_t digest() const {
        Digest d;
        for_each([&](const Order& o) {
            d.add(o.order_id);
            d.add(static_cast<uint64_t>(price_of(o)));
            d.add((uint64_t{o.leaves()} << 1) | static_cast<uint64_t>(o.side));
        });
        return d.value();
    }

    // Internal state that digest() does not cover.
    [[nodiscard]] uint64_t serial() const noexcept { return serial_; }

    // Slow full check, for tests. Throws on the first broken rule.
    void check_invariants() const {
        require(!has_bid() || !has_ask() || bids_.best < asks_.best, "book is crossed");
        uint32_t live = 0;
        for (Side s : {Side::Buy, Side::Sell}) {
            const BookSide& b = side_of(s);
            uint32_t best = kNil;
            for (uint32_t l = 0; l < levels_; ++l) {
                uint64_t qty = 0;
                uint32_t count = 0, prev = kNil;
                for (uint32_t i = b.level[l].head; i != kNil; prev = i, i = pool_[i].next) {
                    const Order& o = pool_[i];
                    require(o.live && o.level == l && o.side == s, "order is in the wrong list");
                    require(o.prev == prev, "broken back link");
                    require(o.filled < o.quantity, "filled order is still resting");
                    qty += o.leaves();
                    ++count;
                }
                require(b.level[l].tail == prev, "wrong tail");
                require(b.level[l].quantity == qty, "level quantity does not match its orders");
                require(b.active.test(l) == (count > 0), "bitmap does not match the level");
                if (count > 0 && (s == Side::Buy || best == kNil)) best = l;
                live += count;
            }
            require(b.best == best, "wrong best price");
        }
        require(live == open_, "wrong open order count");
        uint32_t free = 0;
        for (uint32_t i = free_; i != kNil; i = pool_[i].next) {
            require(!pool_[i].live, "live order on the free list");
            ++free;
        }
        require(free + live == pool_.size(), "pool slot leaked");
    }

private:
    struct Level {
        uint64_t quantity = 0;
        uint32_t head = kNil;
        uint32_t tail = kNil;
    };
    struct BookSide {
        explicit BookSide(uint32_t n) : level(n), active(n) {}
        HugeArray<Level> level;
        LevelBitmap active;
        uint32_t best = kNil;
    };

    static const BookConfig& check(const BookConfig& c) {
        if (c.tick <= 0 || c.min_price <= 0 || c.max_price < c.min_price ||
            (c.max_price - c.min_price) % c.tick != 0 ||
            (c.max_price - c.min_price) / c.tick >= (int64_t{1} << 28))
            throw std::invalid_argument("bad price range or tick");
        if (c.max_orders == 0 || c.max_orders > kSlotMask)
            throw std::invalid_argument("bad max_orders");
        return c;
    }
    static void require(bool ok, const char* what) {
        if (!ok) throw std::logic_error(std::string("order book: ") + what);
    }

    static uint32_t slot_of(const Order& o) noexcept {
        return static_cast<uint32_t>(o.order_id) & kSlotMask;
    }
    uint32_t level_of(int64_t p) const noexcept {
        return static_cast<uint32_t>((p - cfg_.min_price) / cfg_.tick);
    }
    BookSide& side_of(Side s) noexcept { return s == Side::Buy ? bids_ : asks_; }
    const BookSide& side_of(Side s) const noexcept { return s == Side::Buy ? bids_ : asks_; }

    static bool crosses(Side taker, uint32_t limit, uint32_t maker_level) noexcept {
        return taker == Side::Buy ? maker_level <= limit : maker_level >= limit;
    }

    // Next level away from the best price on side s.
    static uint32_t next_level(const BookSide& b, Side s, uint32_t l) noexcept {
        return s == Side::Buy ? b.active.next_below(l) : b.active.next_above(l);
    }

    bool self_trade(const Order& taker, const Order& maker) const noexcept {
        return cfg_.prevent_self_trade && taker.account == maker.account;
    }

    // Matches the order in `slot`, then rests or cancels what is left.
    template <typename Handler>
    void execute(uint32_t slot, bool rests, Handler& h) {
        Order& o = pool_[slot];
        const Reason stop = o.side == Side::Buy ? match<Side::Buy>(o, h) : match<Side::Sell>(o, h);
        if (o.leaves() == 0) {
            release(slot);
        } else if (rests && stop == Reason::None) {
            link(slot);
            h.on_rest(o);
        } else {
            h.on_done(o, stop != Reason::None ? stop : Reason::NotFilledImmediately);
            release(slot);
        }
    }

    // There is no limit on the number of fills: the loop ends only when the
    // order is filled, the price no longer crosses, or it meets its own order.
    template <Side S, typename Handler>
    Reason match(Order& taker, Handler& h) {
        BookSide& book = side_of(opposite(S));
        while (book.best != kNil && crosses(S, taker.level, book.best)) {
            Level& level = book.level[book.best];
            const int64_t price = price_of(book.best);
            do {
                const uint32_t slot = level.head;
                Order& maker = pool_[slot];
                if (self_trade(taker, maker)) [[unlikely]]
                    return Reason::SelfTradePrevented;

                const uint32_t qty = std::min(taker.leaves(), maker.leaves());
                taker.filled += qty;
                maker.filled += qty;
                level.quantity -= qty;
                h.on_fill(taker, maker, qty, price, ++trades_);

                if (maker.leaves() == 0) {
                    pop_head(book, level);
                    release(slot);
                }
                if (taker.leaves() == 0) return Reason::None;
            } while (level.head != kNil);
            // The level emptied, so pop_head already moved book.best.
        }
        return Reason::None;
    }

    // Would a Fill-or-Kill order fill completely? It walks orders, not just level
    // totals, because it must stop where self-trade prevention would stop it.
    bool fok_fillable(const Order& taker) const noexcept {
        const Side maker_side = opposite(taker.side);
        const BookSide& book = side_of(maker_side);
        uint64_t available = 0;
        for (uint32_t l = book.best; l != kNil && crosses(taker.side, taker.level, l);
             l = next_level(book, maker_side, l)) {
            for (uint32_t i = book.level[l].head; i != kNil; i = pool_[i].next) {
                if (self_trade(taker, pool_[i])) return false;
                available += pool_[i].leaves();
                if (available >= taker.leaves()) return true;
            }
        }
        return false;
    }

    void link(uint32_t slot) noexcept {
        Order& o = pool_[slot];
        BookSide& b = side_of(o.side);
        Level& l = b.level[o.level];
        o.prev = l.tail;
        o.next = kNil;
        o.live = true;
        if (l.tail == kNil) {
            l.head = slot;
            b.active.set(o.level);
            if (b.best == kNil || (o.side == Side::Buy ? o.level > b.best : o.level < b.best))
                b.best = o.level;
        } else {
            pool_[l.tail].next = slot;
        }
        l.tail = slot;
        l.quantity += o.leaves();
        ++open_;
    }

    void unlink(Order& o) noexcept {
        BookSide& b = side_of(o.side);
        Level& l = b.level[o.level];
        (o.prev == kNil ? l.head : pool_[o.prev].next) = o.next;
        (o.next == kNil ? l.tail : pool_[o.next].prev) = o.prev;
        l.quantity -= o.leaves();
        o.live = false;
        --open_;
        if (l.head == kNil) level_emptied(b, o.side, o.level);
    }

    void pop_head(BookSide& b, Level& l) noexcept {
        Order& o = pool_[l.head];
        l.head = o.next;
        o.live = false;
        --open_;
        if (l.head == kNil) {
            l.tail = kNil;
            level_emptied(b, o.side, o.level);
        } else {
            pool_[l.head].prev = kNil;
            __builtin_prefetch(&pool_[l.head]);
        }
    }

    void level_emptied(BookSide& b, Side s, uint32_t level) noexcept {
        b.active.clear(level);
        if (level == b.best) b.best = next_level(b, s, level);
    }

    void release(uint32_t slot) noexcept {
        pool_[slot].live = false;
        pool_[slot].next = free_;
        free_ = slot;
    }

    BookConfig cfg_;
    uint32_t levels_;
    HugeArray<Order> pool_;
    BookSide bids_;
    BookSide asks_;
    uint32_t free_ = 0;
    uint32_t open_ = 0;
    uint64_t serial_ = 0;
    uint64_t trades_ = 0;
};

}  // namespace exchange
