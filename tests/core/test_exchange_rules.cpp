// What the exchange must do, one rule per test. Tests marked "Regression" cover
// a bug that existed in the first version of this project.

#include <gtest/gtest.h>

#include "helpers.h"

using namespace exchange;
using namespace exchange::test;

namespace {
constexpr uint32_t A = 1, B = 2, C = 3;
constexpr Side Buy = Side::Buy, Sell = Side::Sell;
}  // namespace

TEST(Matching, BestPriceFirstThenOldestFirst) {
    Exchange x;
    x.rest(A, Sell, 101 * kDollar, 10);
    const uint64_t first = x.rest(A, Sell, 100 * kDollar, 10);
    const uint64_t second = x.rest(C, Sell, 100 * kDollar, 10);
    const auto& r = x.order(B, Buy, 101 * kDollar, 25);
    ASSERT_EQ(r.size(), 7u);  // accepted, then maker and taker for each of 3 fills
    EXPECT_EQ(r[1].order_id, first);
    EXPECT_EQ(r[3].order_id, second);
    EXPECT_EQ(r[1].price, 100 * kDollar);
    EXPECT_EQ(r[5].price, 101 * kDollar);
    EXPECT_EQ(r[5].quantity, 5u);
    EXPECT_EQ(r[5].leaves_qty, 5u);
}

TEST(Matching, TradesAtTheRestingPrice) {
    Exchange x;
    x.rest(A, Buy, 105 * kDollar, 10);
    EXPECT_EQ(x.order(B, Sell, 90 * kDollar, 10).at(2).price, 105 * kDollar);
}

// Regression: the resting side was never told that it had traded.
TEST(Matching, BothSidesGetAReportWithLeavesAndCum) {
    Exchange x;
    x.rest(A, Buy, 100 * kDollar, 10);
    const auto& r = x.order(B, Sell, 100 * kDollar, 4);
    ASSERT_EQ(r.size(), 3u);
    EXPECT_EQ(r[1].account, A);
    EXPECT_EQ(r[1].exec_type, ExecType::PartialFill);
    EXPECT_EQ(r[1].leaves_qty, 6u);
    EXPECT_EQ(r[1].cum_qty, 4u);
    EXPECT_EQ(r[2].account, B);
    EXPECT_EQ(r[2].exec_type, ExecType::Fill);
    EXPECT_EQ(r[1].trade_id, r[2].trade_id);
}

// Regression: matching stopped after 64 fills and left a crossed book.
TEST(Matching, SweepHasNoFillLimit) {
    Exchange x;
    for (int i = 0; i < 1000; ++i) x.rest(A, Sell, 100 * kDollar, 1);
    x.order(B, Buy, 100 * kDollar, 1001);
    EXPECT_FALSE(x.book().has_ask());
    EXPECT_EQ(x.book().depth_at(Buy, 100 * kDollar), 1u);
}

TEST(TimeInForce, IocCancelsTheRest) {
    Exchange x;
    x.rest(A, Sell, 100 * kDollar, 5);
    const auto& r = x.order(B, Buy, 100 * kDollar, 8, TimeInForce::Ioc);
    EXPECT_EQ(r.back().exec_type, ExecType::Canceled);
    EXPECT_EQ(r.back().reason, Reason::NotFilledImmediately);
    EXPECT_EQ(r.back().cum_qty, 5u);
    EXPECT_EQ(x.book().open_orders(), 0u);
}

// Regression: Fill-or-Kill behaved like IOC.
TEST(TimeInForce, FokFillsCompletelyOrNotAtAll) {
    Exchange x;
    x.rest(A, Sell, 100 * kDollar, 5);
    x.rest(A, Sell, 101 * kDollar, 5);
    const auto& no = x.order(B, Buy, 100 * kDollar, 6, TimeInForce::Fok);
    ASSERT_EQ(no.size(), 2u);
    EXPECT_EQ(no[1].reason, Reason::FokNotFillable);
    EXPECT_EQ(x.book().depth_at(Sell, 100 * kDollar), 5u);
    EXPECT_EQ(x.order(B, Buy, 101 * kDollar, 10, TimeInForce::Fok).back().exec_type,
              ExecType::Fill);
}

// Regression: a market order rested in the book at price 0.
TEST(MarketOrder, NeverRests) {
    Exchange x;
    EXPECT_EQ(x.order(B, Buy, 0, 5, TimeInForce::Gtc, OrderType::Market).back().exec_type,
              ExecType::Canceled);
    x.rest(A, Sell, 199 * kDollar, 3);
    const auto& r = x.order(B, Buy, 0, 5, TimeInForce::Gtc, OrderType::Market);
    EXPECT_EQ(r.back().cum_qty, 3u);
    EXPECT_EQ(x.book().open_orders(), 0u);
}

// Regression: bad prices were silently changed to a valid one.
TEST(Validation, BadOrdersAreRejectedAndChangeNothing) {
    Exchange x;
    const uint64_t before = x.core.digest();
    EXPECT_EQ(x.order(A, Sell, 500 * kDollar, 1).at(0).reason, Reason::InvalidPrice);
    EXPECT_EQ(x.order(A, Sell, 100 * kDollar + 1, 1).at(0).reason, Reason::InvalidPrice);
    EXPECT_EQ(x.order(A, Sell, -5, 1).at(0).reason, Reason::InvalidPrice);
    EXPECT_EQ(x.order(A, Sell, INT64_MIN, 1).at(0).reason, Reason::InvalidPrice);
    EXPECT_EQ(x.order(A, Sell, 100 * kDollar, 0).at(0).reason, Reason::InvalidQuantity);
    EXPECT_EQ(x.order(99, Sell, 100 * kDollar, 1).at(0).reason, Reason::InvalidField);
    EXPECT_EQ(x.order(A, static_cast<Side>(7), 100 * kDollar, 1).at(0).reason,
              Reason::InvalidField);
    x.symbol = 1000;  // Regression: this crashed the engine
    EXPECT_EQ(x.order(A, Sell, 100 * kDollar, 1).at(0).reason, Reason::UnknownSymbol);
    EXPECT_EQ(x.core.digest(), before);
}

// Regression: a full pool still answered "accepted", with no order behind it.
TEST(Validation, FullBookRejectsAndRecovers) {
    CoreConfig c = small_config();
    c.book.max_orders = 3;
    Exchange x(c);
    uint64_t id = 0;
    for (int i = 0; i < 3; ++i) id = x.rest(A, Buy, 50 * kDollar, 1);
    EXPECT_EQ(x.order(A, Buy, 50 * kDollar, 1).at(0).reason, Reason::BookFull);
    x.cancel(A, id);
    EXPECT_EQ(x.order(A, Buy, 50 * kDollar, 1).at(0).exec_type, ExecType::New);
}

// Regression: anyone could cancel anyone's order.
TEST(Ownership, OnlyTheOwnerCanCancelOrModify) {
    Exchange x;
    const uint64_t id = x.rest(A, Buy, 100 * kDollar, 10);
    EXPECT_EQ(x.cancel(B, id).at(0).reason, Reason::UnknownOrder);
    EXPECT_EQ(x.modify(B, id, 100 * kDollar, 1).at(0).reason, Reason::UnknownOrder);
    EXPECT_EQ(x.book().depth_at(Buy, 100 * kDollar), 10u);
    EXPECT_EQ(x.cancel(A, id).at(0).exec_type, ExecType::Canceled);
}

// Regression: ids were reused at once, so a late cancel hit a stranger's order.
TEST(Ownership, StaleIdNeverReachesANewOrder) {
    Exchange x;
    const uint64_t old_id = x.rest(A, Buy, 100 * kDollar, 10);
    x.cancel(A, old_id);
    const uint64_t new_id = x.rest(A, Buy, 100 * kDollar, 10);
    EXPECT_NE(old_id, new_id);
    EXPECT_EQ(x.cancel(A, old_id).at(0).reason, Reason::UnknownOrder);
    EXPECT_EQ(x.book().open_orders(), 1u);
}

TEST(Modify, SmallerKeepsItsPlaceLargerLosesIt) {
    Exchange x;
    const uint64_t a = x.rest(A, Buy, 100 * kDollar, 10);
    const uint64_t c = x.rest(C, Buy, 100 * kDollar, 10);
    x.modify(A, a, 100 * kDollar, 5);
    EXPECT_EQ(x.order(B, Sell, 100 * kDollar, 1).at(1).order_id, a);
    x.modify(A, a, 100 * kDollar, 20);
    EXPECT_EQ(x.order(B, Sell, 100 * kDollar, 1).at(1).order_id, c);
}

TEST(Modify, RepriceIntoTheSpreadTrades) {
    Exchange x;
    x.rest(B, Sell, 101 * kDollar, 4);
    const uint64_t id = x.rest(A, Buy, 100 * kDollar, 10);
    const auto& r = x.modify(A, id, 102 * kDollar, 10);
    ASSERT_EQ(r.size(), 3u);
    EXPECT_EQ(r[0].exec_type, ExecType::Modified);
    EXPECT_EQ(r[1].price, 101 * kDollar);
    EXPECT_EQ(x.book().best_bid(), 102 * kDollar);
    EXPECT_EQ(x.cancel(A, id).at(0).exec_type, ExecType::Canceled);  // same id still works
}

// Regression: the remaining quantity wrapped around to about 4 billion.
TEST(Modify, ToNoMoreThanFilledCancelsTheRest) {
    Exchange x;
    const uint64_t id = x.rest(A, Buy, 100 * kDollar, 100);
    x.order(B, Sell, 100 * kDollar, 60);
    const auto& r = x.modify(A, id, 100 * kDollar, 50);
    ASSERT_EQ(r.size(), 1u);
    EXPECT_EQ(r[0].exec_type, ExecType::Canceled);
    EXPECT_EQ(r[0].cum_qty, 60u);
    EXPECT_FALSE(x.book().has_bid());
}

TEST(SelfTrade, IncomingOrderIsCancelledRestingOrderStays) {
    Exchange x;
    x.rest(B, Sell, 100 * kDollar, 5);
    x.rest(A, Sell, 101 * kDollar, 5);
    const auto& r = x.order(A, Buy, 101 * kDollar, 10);
    EXPECT_EQ(r.back().reason, Reason::SelfTradePrevented);
    EXPECT_EQ(r.back().cum_qty, 5u);
    EXPECT_EQ(x.book().depth_at(Sell, 101 * kDollar), 5u);
}

// Regression: limits were skipped for an account that had not traded before.
TEST(Risk, LimitsApplyFromTheFirstOrder) {
    CoreConfig c = small_config();
    c.risk.max_order_quantity = 100;
    c.risk.max_position = 150;
    Exchange x(c);
    EXPECT_EQ(x.order(A, Buy, 10 * kDollar, 101).at(0).reason, Reason::OrderTooLarge);
    x.rest(A, Buy, 10 * kDollar, 100);
    EXPECT_EQ(x.order(A, Buy, 10 * kDollar, 51).at(0).reason, Reason::PositionLimit);
    EXPECT_EQ(x.order(A, Buy, 10 * kDollar, 50).at(0).exec_type, ExecType::New);
    EXPECT_EQ(x.order(A, Sell, 11 * kDollar, 100).at(0).exec_type, ExecType::New);
}

TEST(Risk, PositionFollowsFillsAndModifies) {
    CoreConfig c = small_config();
    c.risk.max_position = 100;
    Exchange x(c);
    const uint64_t id = x.rest(A, Buy, 10 * kDollar, 60);
    x.order(B, Sell, 10 * kDollar, 40);
    EXPECT_EQ(x.core.position(A, 1), 40);
    EXPECT_EQ(x.core.position(B, 1), -40);
    EXPECT_EQ(x.modify(A, id, 10 * kDollar, 101).at(0).reason, Reason::PositionLimit);
    EXPECT_EQ(x.modify(A, id, 10 * kDollar, 100).at(0).exec_type, ExecType::Modified);
    x.cancel(A, id);
    EXPECT_EQ(x.order(A, Buy, 9 * kDollar, 61).at(0).reason, Reason::PositionLimit);
    EXPECT_EQ(x.order(A, Buy, 9 * kDollar, 60).at(0).exec_type, ExecType::New);
}

TEST(Risk, PriceBandFollowsTheLastTrade) {
    CoreConfig c = small_config();
    c.risk.price_band_bps = 1000;  // 10%
    Exchange x(c);
    x.rest(A, Sell, 100 * kDollar, 1);
    x.order(B, Buy, 100 * kDollar, 1);
    EXPECT_EQ(x.order(B, Buy, 111 * kDollar, 1).at(0).reason, Reason::PriceOutsideBand);
    x.rest(A, Sell, 110 * kDollar, 1);
    EXPECT_EQ(x.order(B, Buy, 0, 5, TimeInForce::Ioc, OrderType::Market).back().cum_qty, 1u);
}

// Regression: new resting orders never appeared in the feed.
TEST(MarketData, DescribesEveryBookChange) {
    Exchange x;
    const uint64_t id = x.rest(A, Buy, 100 * kDollar, 10);
    ASSERT_EQ(x.out.md.size(), 1u);
    EXPECT_EQ(x.out.md[0].type, MdType::Add);
    x.order(B, Sell, 100 * kDollar, 4);
    ASSERT_EQ(x.out.md.size(), 1u);
    EXPECT_EQ(x.out.md[0].type, MdType::Execute);
    EXPECT_EQ(x.out.md[0].order_id, id);
    x.modify(A, id, 100 * kDollar, 8);
    EXPECT_EQ(x.out.md.at(0).type, MdType::Reduce);
    x.modify(A, id, 99 * kDollar, 8);
    EXPECT_EQ(x.out.md.at(0).type, MdType::Delete);
    EXPECT_EQ(x.out.md.at(1).type, MdType::Add);
}
