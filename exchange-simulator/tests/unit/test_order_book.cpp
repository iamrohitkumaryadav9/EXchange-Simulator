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
    assert(res.fills.empty());

    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
    assert(!book.best_ask().has_value());
}

// ─── Test: crossing order produces a fill ───────────────────────────────────
void test_crossing_order() {
    auto book = make_book();
    book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    auto res = book.add_order(2, 99'00000000LL, 5, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.exchange_order_id != NULL_ORDER_IDX); // Remaining 0 won't rest, but id could be returned or null. Actually since it fully fills, it returns NULL_ORDER_IDX
    assert(res.exchange_order_id == NULL_ORDER_IDX);
    assert(res.fills.size() == 1);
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

// ─── Test: price-time priority (earlier order fills first) ──────────────────
void test_price_time_priority() {
    auto book = make_book();

    auto r1 = book.add_order(1, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);
    auto r2 = book.add_order(2, 100'00000000LL, 10, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    auto res = book.add_order(3, 99'00000000LL, 10, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.fills.size() == 1);
    assert(res.fills[0].buy_order_id == 1);  // c_id=1 is mapped to ex_id later, but we know it's the first order
    assert(res.fills[0].sell_order_id == 3);
    assert(res.fills[0].quantity == 10);
    
    // First order was canceled/filled. Second should remain
    assert(book.best_bid().has_value());
    assert(*book.best_bid() == 100'00000000LL);
}

// ─── Test: partial fill ─────────────────────────────────────────────────────
void test_partial_fill() {
    auto book = make_book();

    book.add_order(1, 100'00000000LL, 20, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    auto res = book.add_order(2, 100'00000000LL, 5, Side::SELL, OrderType::LIMIT, TimeInForce::GTC);

    assert(res.fills.size() == 1);
    assert(res.fills[0].quantity == 5);

    // Remaining 15 should still be on the book
    assert(book.best_bid().has_value());
    assert(book.best_bid() == 100'00000000LL);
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
    
    // Bids should be sorted highest first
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

    // Incoming Buy Limit, sweeps 100.01, 100.02, and partially fills 100.03
    auto res = book.add_order(4, 100'03000000LL, 120, Side::BUY, OrderType::LIMIT, TimeInForce::GTC);

    // Assert Fills
    assert(res.fills.size() == 3);
    
    // 1st fill: 50 @ 100.01
    assert(res.fills[0].sell_order_id == 1);
    assert(res.fills[0].price == 100'01000000LL);
    assert(res.fills[0].quantity == 50);

    // 2nd fill: 50 @ 100.02
    assert(res.fills[1].sell_order_id == 2);
    assert(res.fills[1].price == 100'02000000LL);
    assert(res.fills[1].quantity == 50);

    // 3rd fill: 20 @ 100.03
    assert(res.fills[2].sell_order_id == 3);
    assert(res.fills[2].price == 100'03000000LL);
    assert(res.fills[2].quantity == 20);

    // Assert Best Ask correctly points to the remaining 30 qty @ 100.03
    assert(book.best_ask().has_value());
    assert(*book.best_ask() == 100'03000000LL);
}

// ─── Main ───────────────────────────────────────────────────────────────────
int main() {
    std::printf("Running order book tests:\n");

    TEST(add_resting_order)
    TEST(crossing_order)
    TEST(cancel_order)
    TEST(cancel_nonexistent)
    TEST(price_time_priority)
    TEST(partial_fill)
    TEST(l2_snapshot)
    TEST(multi_level_sweep)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
