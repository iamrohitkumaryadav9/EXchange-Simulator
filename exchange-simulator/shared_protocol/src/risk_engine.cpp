// ============================================================================
//  risk_engine.cpp — Lock-Free Pre-Trade Risk Validation Implementation
// ============================================================================
//
//  All risk checks are pure integer arithmetic on cache-line-aligned structs.
//  No locks, no atomics, no heap allocation. Designed for < 50ns latency.
//
// ============================================================================

#include <risk_engine.h>
#include <shard_config.h>
#include <cstdio>
#include <cstdlib>

namespace exchange {

// ============================================================================
//  Constructor — allocate mmap-backed arrays
// ============================================================================

RiskEngine::RiskEngine(uint32_t max_accounts)
    : max_accounts_(max_accounts)
    , accounts_(max_accounts)
    , limits_(MAX_SYMBOLS_TOTAL)
{
    // Prefault all pages to avoid page faults on hot path
    accounts_.prefault();
    limits_.prefault();

    // Initialize all accounts as inactive
    for (uint32_t i = 0; i < max_accounts; ++i) {
        accounts_[i].active = 0;
        accounts_[i].account_id = 0;
        accounts_[i].net_position = 0;
        accounts_[i].total_notional = 0;
        accounts_[i].open_order_count = 0;
    }

    // Initialize all limits as disabled
    for (uint32_t i = 0; i < MAX_SYMBOLS_TOTAL; ++i) {
        limits_[i].enabled = 0;
        limits_[i].max_order_qty = UINT64_MAX;
        limits_[i].max_position = UINT64_MAX;
        limits_[i].max_notional = UINT64_MAX;
        limits_[i].max_price_deviation = INT64_MAX;
        limits_[i].reference_price = 0;
    }

    std::printf("[RISK] Initialized risk engine (%u accounts, %u symbols)\n",
                max_accounts, MAX_SYMBOLS_TOTAL);
}

// ============================================================================
//  Hot path: check_order — < 50ns target
// ============================================================================
//
//  Check order:
//    1. Max order quantity
//    2. Fat-finger price check
//    3. Position limit
//    4. Notional exposure limit
//
//  Each check is a single integer comparison against cache-line-local data.
//

RiskRejectReason RiskEngine::check_order(
    uint32_t account_id,
    uint32_t symbol_id,
    Side     side,
    int64_t  price,
    uint32_t quantity) const noexcept
{
    // ─── 1. Symbol limits lookup (O(1) array access) ────────────────
    const auto& lim = limits_[symbol_id % MAX_SYMBOLS_TOTAL];

    // If risk checks disabled for this symbol, pass immediately
    if (!lim.enabled) [[unlikely]] {
        return RiskRejectReason::NONE;
    }

    // ─── 2. Max order quantity ──────────────────────────────────────
    if (static_cast<uint64_t>(quantity) > lim.max_order_qty) [[unlikely]] {
        return RiskRejectReason::MAX_ORDER_QTY;
    }

    // ─── 3. Fat-finger price check ─────────────────────────────────
    //
    // Reject if price deviates more than max_price_deviation from
    // the reference price. Uses absolute difference to handle both
    // buy and sell sides.
    //
    if (lim.reference_price > 0 && lim.max_price_deviation < INT64_MAX) {
        int64_t deviation = price - lim.reference_price;
        // Branchless absolute value
        int64_t abs_dev = (deviation ^ (deviation >> 63)) - (deviation >> 63);
        if (abs_dev > lim.max_price_deviation) [[unlikely]] {
            return RiskRejectReason::FAT_FINGER_PRICE;
        }
    }

    // ─── 4. Position limit ──────────────────────────────────────────
    const auto& acct = accounts_[account_id % max_accounts_];
    if (acct.active) {
        int64_t projected_position = acct.net_position;
        if (side == Side::BUY) {
            projected_position += static_cast<int64_t>(quantity);
        } else {
            projected_position -= static_cast<int64_t>(quantity);
        }

        // Check absolute position
        int64_t abs_pos = (projected_position ^ (projected_position >> 63))
                        - (projected_position >> 63);
        if (static_cast<uint64_t>(abs_pos) > lim.max_position) [[unlikely]] {
            return RiskRejectReason::POSITION_LIMIT;
        }

        // ─── 5. Notional exposure limit ────────────────────────────
        uint64_t order_notional =
            static_cast<uint64_t>(quantity) *
            static_cast<uint64_t>((price > 0) ? price : -price);

        uint64_t projected_notional = acct.total_notional + order_notional;
        if (projected_notional > lim.max_notional) [[unlikely]] {
            return RiskRejectReason::NOTIONAL_LIMIT;
        }
    }

    return RiskRejectReason::NONE;
}

// ============================================================================
//  State updates — called on execution reports
// ============================================================================

void RiskEngine::on_fill(uint32_t account_id, uint32_t symbol_id,
                          Side side, int64_t price,
                          uint32_t quantity) noexcept
{
    auto& acct = get_account(account_id);

    // Update position
    if (side == Side::BUY) {
        acct.net_position += static_cast<int64_t>(quantity);
    } else {
        acct.net_position -= static_cast<int64_t>(quantity);
    }

    // Update notional exposure
    uint64_t fill_notional =
        static_cast<uint64_t>(quantity) *
        static_cast<uint64_t>((price > 0) ? price : -price);
    acct.total_notional += fill_notional;

    // Update reference price for this symbol (last trade)
    limits_[symbol_id % MAX_SYMBOLS_TOTAL].reference_price = price;
}

void RiskEngine::on_new_order_accepted(uint32_t account_id) noexcept {
    auto& acct = get_account(account_id);
    acct.open_order_count++;
}

void RiskEngine::on_cancel(uint32_t account_id) noexcept {
    auto& acct = get_account(account_id);
    if (acct.open_order_count > 0) {
        acct.open_order_count--;
    }
}

// ============================================================================
//  Configuration
// ============================================================================

void RiskEngine::set_limits(uint32_t symbol_id,
                             const RiskLimits& limits) noexcept
{
    if (symbol_id < MAX_SYMBOLS_TOTAL) {
        limits_[symbol_id] = limits;
        std::printf("[RISK] Set limits for symbol %u: "
                    "max_qty=%lu, max_pos=%lu, max_notional=%lu\n",
                    symbol_id,
                    static_cast<unsigned long>(limits.max_order_qty),
                    static_cast<unsigned long>(limits.max_position),
                    static_cast<unsigned long>(limits.max_notional));
    }
}

void RiskEngine::set_reference_price(uint32_t symbol_id,
                                      int64_t price) noexcept
{
    if (symbol_id < MAX_SYMBOLS_TOTAL) {
        limits_[symbol_id].reference_price = price;
    }
}

void RiskEngine::set_default_limits(const RiskLimits& limits) noexcept {
    for (uint32_t i = 0; i < MAX_SYMBOLS_TOTAL; ++i) {
        limits_[i] = limits;
    }
    std::printf("[RISK] Set default limits for all %u symbols\n",
                MAX_SYMBOLS_TOTAL);
}

void RiskEngine::reset() noexcept {
    for (uint32_t i = 0; i < max_accounts_; ++i) {
        accounts_[i].active = 0;
        accounts_[i].net_position = 0;
        accounts_[i].total_notional = 0;
        accounts_[i].open_order_count = 0;
    }
}

AccountRiskState& RiskEngine::get_account(uint32_t account_id) noexcept {
    uint32_t idx = account_id % max_accounts_;
    auto& acct = accounts_[idx];
    if (!acct.active) {
        acct.active = 1;
        acct.account_id = account_id;
        acct.net_position = 0;
        acct.total_notional = 0;
        acct.open_order_count = 0;
    }
    return acct;
}

} // namespace exchange
