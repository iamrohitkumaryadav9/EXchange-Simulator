// ============================================================================
//  test_order_book.cpp — Unit tests for the high-performance order book
// ============================================================================

#include "order_book.h"
#include <cstdio>
#include <cassert>

using namespace exchange;

static int tests_passed = 0;

#define TEST(name) \
    std::printf("  %-40s ", #name "..."); \
    test_##name(); \
    ++tests_passed; \
    std::printf("PASS\n");

// ─── Helper: create order book (Min $0, Max $200, Tick $0.01) ───────────────
static OrderBook make_book() {
    return OrderBook(1, 0, 200'00000000LL, 1'000000LL, 1000);
}

// ─── Test: add resting order (no match) ─────────────────────────────────────
void test_add_resting_order() {
    auto book = make_book();

    auto res = book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    assert(res.exchange_order_id != NULL_ORDER_IDX);
    assert(res.num_fills == 0);

    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
    assert(!book.best_ask().has_value());
}

// ─── Test: crossing order produces a fill ───────────────────────────────────
void test_crossing_order() {
    auto book = make_book();
    book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    auto res = book.add_order(2, 99'00000000LL, 5, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    // Sell fully fills → does not rest
    assert(res.exchange_order_id == NULL_ORDER_IDX);
    assert(res.num_fills == 1);
    assert(res.fills[0].quantity == 5);
    assert(res.fills[0].price   == 100'00000000LL);  // Resting price
}

// ─── Test: cancel order ─────────────────────────────────────────────────────
void test_cancel_order() {
    auto book = make_book();

    auto res = book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    assert(book.best_bid().has_value());

    bool ok = book.cancel_order(res.exchange_order_id);
    assert(ok);
    assert(!book.best_bid().has_value());
}

// ─── Test: cancel non-existent order ────────────────────────────────────────
void test_cancel_nonexistent() {
    auto book = make_book();
    bool ok = book.cancel_order(999);
    assert(!ok);
}

// ─── Test: double cancel returns false ──────────────────────────────────────
void test_double_cancel() {
    auto book = make_book();
    auto res = book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    assert(book.cancel_order(res.exchange_order_id));
    // Second cancel should fail (active flag is cleared)
    assert(!book.cancel_order(res.exchange_order_id));
}

// ─── Test: price-time priority (earlier order fills first) ──────────────────
void test_price_time_priority() {
    auto book = make_book();

    auto r1 = book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    auto r2 = book.add_order(2, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    (void)r1; (void)r2;

    auto res = book.add_order(3, 99'00000000LL, 10, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.num_fills == 1);
    // First resting order (pool index of order 1) should be the one that fills
    assert(res.fills[0].quantity == 10);

    // Second order should remain
    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
}

// ─── Test: partial fill ─────────────────────────────────────────────────────
void test_partial_fill() {
    auto book = make_book();

    book.add_order(1, 100'00000000LL, 20, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    auto res = book.add_order(2, 100'00000000LL, 5, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.num_fills == 1);
    assert(res.fills[0].quantity == 5);

    // Remaining 15 should still be on the book
    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
}

// ─── Test: L2 snapshot ──────────────────────────────────────────────────────
void test_l2_snapshot() {
    auto book = make_book();

    book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    book.add_order(2,  99'00000000LL, 20, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    book.add_order(3, 101'00000000LL, 15, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    auto snapshot = book.build_snapshot();
    assert(snapshot.symbol_id       == 1);
    assert(snapshot.is_snapshot     == 1);

    assert(snapshot.num_bid_levels  == 2);
    assert(snapshot.num_ask_levels  == 1);

    // Bids sorted highest first
    assert(snapshot.bids[0].price   == 100'00000000LL);
    assert(snapshot.bids[0].quantity == 10);
    assert(snapshot.bids[0].order_count == 1);

    assert(snapshot.bids[1].price   ==  99'00000000LL);
    assert(snapshot.bids[1].quantity == 20);

    // Asks sorted lowest first
    assert(snapshot.asks[0].price   == 101'00000000LL);
    assert(snapshot.asks[0].quantity == 15);
}

// ─── Test: multi-level sweep ────────────────────────────────────────────────
void test_multi_level_sweep() {
    auto book = make_book();

    // Resting Asks
    book.add_order(1, 100'01000000LL, 50, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    book.add_order(2, 100'02000000LL, 50, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    book.add_order(3, 100'03000000LL, 50, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    // Incoming Buy sweeps through 3 levels
    auto res = book.add_order(4, 100'03000000LL, 120, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.num_fills == 3);

    // 1st fill: 50 @ 100.01
    assert(res.fills[0].price == 100'01000000LL);
    assert(res.fills[0].quantity == 50);

    // 2nd fill: 50 @ 100.02
    assert(res.fills[1].price == 100'02000000LL);
    assert(res.fills[1].quantity == 50);

    // 3rd fill: 20 @ 100.03
    assert(res.fills[2].price == 100'03000000LL);
    assert(res.fills[2].quantity == 20);

    // Remaining 30 @ 100.03 should be on the ask side
    assert(book.best_ask().has_value());
    assert(*book.best_ask() == 100'03000000LL);
}

// ─── Test: modify order — priority retained (same price, qty shrink) ────────
void test_modify_retain_priority() {
    auto book = make_book();

    auto r1 = book.add_order(1, 100'00000000LL, 100, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    auto r2 = book.add_order(2, 100'00000000LL, 50, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    // Reduce qty of first order — should retain priority
    auto mod = book.modify_order(r1.exchange_order_id, 100'00000000LL, 80);
    assert(mod.new_exchange_order_id == r1.exchange_order_id);
    assert(mod.num_fills == 0);

    // Sell 80 should fill the first (modified) order, not the second
    auto sell = book.add_order(3, 99'00000000LL, 80, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    assert(sell.num_fills == 1);
    assert(sell.fills[0].quantity == 80);

    // Second order should still be on the book
    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
    (void)r2;
}

// ─── Test: modify order — cancel/replace (price change) ─────────────────────
void test_modify_cancel_replace() {
    auto book = make_book();

    auto r1 = book.add_order(1, 100'00000000LL, 50, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    // Change price → loses priority, gets new ID
    auto mod = book.modify_order(r1.exchange_order_id, 101'00000000LL, 50);
    assert(mod.new_exchange_order_id != NULL_ORDER_IDX);
    assert(mod.num_fills == 0);

    // Best bid should now be 101
    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 101'00000000LL);
}

// ─── Test: IOC order type ───────────────────────────────────────────────────
void test_ioc_order() {
    auto book = make_book();

    // Place resting bid
    book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    // IOC sell: matches partially, does NOT rest remainder
    auto res = book.add_order(2, 99'00000000LL, 5, Side::SELL, OrderType::LIMIT, TimeInForce::IOC);
    assert(res.num_fills == 1);
    assert(res.fills[0].quantity == 5);
    assert(res.exchange_order_id == NULL_ORDER_IDX); // Not rested

    // IOC with no match: priced above the remaining bid, so it must not trade or rest
    auto res2 = book.add_order(3, 101'00000000LL, 10, Side::SELL, OrderType::LIMIT, TimeInForce::IOC);
    assert(res2.num_fills == 0);
    assert(res2.exchange_order_id == NULL_ORDER_IDX);
    assert(!book.best_ask().has_value()); // Nothing rested on sell side
}

// ─── Test: stress — rapid insert/cancel cycle ───────────────────────────────
void test_stress_insert_cancel() {
    auto book = make_book();

    // Insert and cancel 500 orders rapidly
    for (uint32_t i = 0; i < 500; ++i) {
        int64_t price = 100'00000000LL + static_cast<int64_t>(i % 20) * 1'000000LL;
        auto res = book.add_order(i, price, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        assert(res.exchange_order_id != NULL_ORDER_IDX);
        assert(book.cancel_order(res.exchange_order_id));
    }

    // Book should be empty
    assert(!book.best_bid().has_value());

    // Pool should be fully available for reuse
    for (uint32_t i = 0; i < 500; ++i) {
        auto res = book.add_order(i, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
        assert(res.exchange_order_id != NULL_ORDER_IDX);
    }
}

// ─── Test: sell-side resting and buy aggressive ─────────────────────────────
void test_sell_side_resting() {
    auto book = make_book();

    auto r1 = book.add_order(1, 101'00000000LL, 10, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);
    assert(r1.exchange_order_id != NULL_ORDER_IDX);
    assert(r1.num_fills == 0);

    assert(book.best_ask().has_value());
    assert(*book.best_ask() == 101'00000000LL);

    // Aggressive buy sweeps the sell
    auto res = book.add_order(2, 102'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    assert(res.num_fills == 1);
    assert(res.fills[0].price == 101'00000000LL);
    assert(res.fills[0].quantity == 10);
}

// ─── Main ───────────────────────────────────────────────────────────────────
int main() {
    std::printf("Running order book tests:\n");

    TEST(add_resting_order)
    TEST(crossing_order)
    TEST(cancel_order)
    TEST(cancel_nonexistent)
    TEST(double_cancel)
    TEST(price_time_priority)
    TEST(partial_fill)
    TEST(l2_snapshot)
    TEST(multi_level_sweep)
    TEST(modify_retain_priority)
    TEST(modify_cancel_replace)
    TEST(ioc_order)
    TEST(stress_insert_cancel)
    TEST(sell_side_resting)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
