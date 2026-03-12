// ============================================================================
//  test_risk_engine.cpp — Unit Tests for Risk Engine
// ============================================================================
//
//  Tests:
//    1. Struct sizes and alignment
//    2. Order passes when no limits set
//    3. Reject when qty > max_order_qty
//    4. Reject when position limit exceeded
//    5. Reject when notional limit exceeded
//    6. Fat-finger rejection
//    7. on_fill updates account state
//    8. on_cancel updates account state
//    9. Multiple accounts don't interfere
//
// ============================================================================

#include <risk_engine.h>
#include <cstdio>
#include <cassert>

using namespace exchange;

static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name) \
    std::printf("  TEST: %-50s ", #name); \
    if (test_##name()) { \
        std::printf("[PASS]\n"); tests_passed++; \
    } else { \
        std::printf("[FAIL]\n"); tests_failed++; \
    }

// ============================================================================
//  Tests
// ============================================================================

bool test_struct_sizes() {
    static_assert(sizeof(RiskLimits) == 64);
    static_assert(sizeof(AccountRiskState) == 64);
    static_assert(alignof(RiskLimits) == 64);
    static_assert(alignof(AccountRiskState) == 64);
    return true;
}

bool test_pass_no_limits() {
    RiskEngine risk(64);
    // No limits set (all disabled) → should pass
    auto result = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 100);
    return result == RiskRejectReason::NONE;
}

bool test_reject_max_qty() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = 1000;
    lim.max_position = UINT64_MAX;
    lim.max_notional = UINT64_MAX;
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Order with qty=500 should pass
    auto r1 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 500);
    if (r1 != RiskRejectReason::NONE) return false;

    // Order with qty=1001 should be rejected
    auto r2 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 1001);
    return r2 == RiskRejectReason::MAX_ORDER_QTY;
}

bool test_reject_position_limit() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = UINT64_MAX;
    lim.max_position = 1000;
    lim.max_notional = UINT64_MAX;
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Simulate fills to build position to 900
    risk.on_fill(1, 1, Side::BUY, 100'00000000LL, 900);

    // Order for 50 more should pass (total 950 < 1000)
    auto r1 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 50);
    if (r1 != RiskRejectReason::NONE) return false;

    // Order for 200 more should be rejected (total 1100 > 1000)
    auto r2 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 200);
    return r2 == RiskRejectReason::POSITION_LIMIT;
}

bool test_reject_notional_limit() {
    RiskEngine risk(64);

    int64_t price = 100'00000000LL;  // $100 in fixed-point

    RiskLimits lim{};
    lim.max_order_qty = UINT64_MAX;
    lim.max_position = UINT64_MAX;
    // Max notional = 100 shares × $100 = qty(100) × price(10,000,000,000)
    lim.max_notional = 100ULL * static_cast<uint64_t>(price);
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Fill 90 shares: accumulated notional = 90 × price
    risk.on_fill(1, 1, Side::BUY, price, 90);

    // check 5 more → projected = 95 × price < 100 × price → pass
    auto r1 = risk.check_order(1, 1, Side::BUY, price, 5);
    if (r1 != RiskRejectReason::NONE) return false;

    // check 20 more → projected = 110 × price > 100 × price → reject
    auto r2 = risk.check_order(1, 1, Side::BUY, price, 20);
    return r2 == RiskRejectReason::NOTIONAL_LIMIT;
}

bool test_reject_fat_finger() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = UINT64_MAX;
    lim.max_position = UINT64_MAX;
    lim.max_notional = UINT64_MAX;
    lim.reference_price = 100'00000000LL;       // $100.00
    lim.max_price_deviation = 10'00000000LL;    // $10.00 max deviation
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Price $105 → deviation $5 < $10 → pass
    auto r1 = risk.check_order(1, 1, Side::BUY, 105'00000000LL, 100);
    if (r1 != RiskRejectReason::NONE) return false;

    // Price $115 → deviation $15 > $10 → reject
    auto r2 = risk.check_order(1, 1, Side::BUY, 115'00000000LL, 100);
    if (r2 != RiskRejectReason::FAT_FINGER_PRICE) return false;

    // Price $85 → deviation $15 > $10 → reject (negative deviation)
    auto r3 = risk.check_order(1, 1, Side::BUY, 85'00000000LL, 100);
    return r3 == RiskRejectReason::FAT_FINGER_PRICE;
}

bool test_on_fill_updates_state() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = 1000;
    lim.max_position = 500;
    lim.max_notional = UINT64_MAX;
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Buy 200 shares
    risk.on_fill(1, 1, Side::BUY, 100'00000000LL, 200);

    // Account should now show position = 200
    auto& state = risk.account_state(1);
    if (state.net_position != 200) return false;

    // Buy 200 more → position 400, still under 500
    risk.on_fill(1, 1, Side::BUY, 100'00000000LL, 200);
    auto r1 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 50);
    if (r1 != RiskRejectReason::NONE) return false;

    // Try to buy 200 more → would be 600, over 500
    auto r2 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 200);
    return r2 == RiskRejectReason::POSITION_LIMIT;
}

bool test_on_cancel_updates_state() {
    RiskEngine risk(64);
    risk.on_new_order_accepted(1);
    risk.on_new_order_accepted(1);
    auto& state = risk.account_state(1);
    if (state.open_order_count != 2) return false;

    risk.on_cancel(1);
    if (state.open_order_count != 1) return false;

    risk.on_cancel(1);
    return state.open_order_count == 0;
}

bool test_multiple_accounts() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = UINT64_MAX;
    lim.max_position = 100;
    lim.max_notional = UINT64_MAX;
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Account 1 buys 90
    risk.on_fill(1, 1, Side::BUY, 100'00000000LL, 90);

    // Account 2 should be independent
    auto r1 = risk.check_order(2, 1, Side::BUY, 100'00000000LL, 90);
    if (r1 != RiskRejectReason::NONE) return false;

    // Account 1 can still buy 10 more
    auto r2 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 10);
    if (r2 != RiskRejectReason::NONE) return false;

    // Account 1 cannot buy 20 more
    auto r3 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 20);
    return r3 == RiskRejectReason::POSITION_LIMIT;
}

bool test_reset() {
    RiskEngine risk(64);

    RiskLimits lim{};
    lim.max_order_qty = UINT64_MAX;
    lim.max_position = 100;
    lim.max_notional = UINT64_MAX;
    lim.max_price_deviation = INT64_MAX;
    lim.enabled = 1;
    risk.set_limits(1, lim);

    // Build position
    risk.on_fill(1, 1, Side::BUY, 100'00000000LL, 90);
    auto r1 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 20);
    if (r1 != RiskRejectReason::POSITION_LIMIT) return false;

    // Reset all accounts
    risk.reset();

    // Should pass now
    auto r2 = risk.check_order(1, 1, Side::BUY, 100'00000000LL, 20);
    return r2 == RiskRejectReason::NONE;
}

// ============================================================================
//  Main
// ============================================================================

int main() {
    std::printf("\n╔══════════════════════════════════════════╗\n");
    std::printf("║   Risk Engine Unit Tests                  ║\n");
    std::printf("╠══════════════════════════════════════════╣\n");

    TEST(struct_sizes);
    TEST(pass_no_limits);
    TEST(reject_max_qty);
    TEST(reject_position_limit);
    TEST(reject_notional_limit);
    TEST(reject_fat_finger);
    TEST(on_fill_updates_state);
    TEST(on_cancel_updates_state);
    TEST(multiple_accounts);
    TEST(reset);

    std::printf("╠══════════════════════════════════════════╣\n");
    std::printf("║  Results: %d passed, %d failed              ║\n",
                tests_passed, tests_failed);
    std::printf("╚══════════════════════════════════════════╝\n\n");

    return tests_failed > 0 ? 1 : 0;
}
