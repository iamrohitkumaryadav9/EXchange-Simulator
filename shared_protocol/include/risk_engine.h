#pragma once
// ============================================================================
//  risk_engine.h — Lock-Free Pre-Trade Risk Validation
// ============================================================================
//
//  Validates every incoming order against per-account and per-symbol risk
//  limits BEFORE the order reaches the matching engine. Rejected orders
//  never enter the SPSC queue, minimizing wasted matching engine cycles.
//
//  Design constraints:
//    • No locks (runs on the single-threaded gateway hot path)
//    • No heap allocation (all state in mmap-backed AlignedArrays)
//    • Per-account state is cache-line aligned (no false sharing)
//    • Target: < 50ns per risk check (4 integer comparisons + 1 lookup)
//
//  Risk checks performed:
//    1. Max order quantity     — reject single orders exceeding limit
//    2. Per-symbol position    — reject if would exceed position limit
//    3. Per-account notional   — reject if total exposure exceeds limit
//    4. Fat-finger protection  — reject if price deviates too far from ref
//
//  Architecture:
//    Gateway → JournalWriter → RiskEngine::check_order() → Shard Router
//
//  Consistency model:
//    The gateway thread is the SOLE writer and reader of account risk state.
//    - check_order():  reads account state (single thread)
//    - on_fill():      updates account state (single thread)
//    - on_cancel():    updates account state (single thread)
//    No locks are needed because there is only one thread accessing the data.
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <type_traits>
#include <new>
#include <messages.h>
#include <shard_config.h>

// mmap
#include <sys/mman.h>

namespace exchange {

// ============================================================================
//  RiskAlignedArray<T> — mmap-backed contiguous storage for risk state
// ============================================================================
//
//  Standalone version of AlignedArray (avoids circular dependency with
//  matching_engine's order_book.h). Same design: hugepage-aware, RAII,
//  zero heap metadata overhead.
//
template <typename T>
class RiskAlignedArray {
public:
    RiskAlignedArray() = default;

    explicit RiskAlignedArray(size_t count) : size_(count) {
        if (count == 0) return;
        size_t bytes = count * sizeof(T);
        constexpr size_t HUGE_PAGE = 2UL * 1024 * 1024;
        alloc_bytes_ = (bytes + HUGE_PAGE - 1) & ~(HUGE_PAGE - 1);

        void* ptr = ::mmap(nullptr, alloc_bytes_, PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB, -1, 0);
        if (ptr == MAP_FAILED) {
            ptr = ::mmap(nullptr, alloc_bytes_, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (ptr == MAP_FAILED) throw std::bad_alloc();
        }
        data_ = static_cast<T*>(ptr);
        for (size_t i = 0; i < count; ++i) new (&data_[i]) T{};
    }

    ~RiskAlignedArray() { if (data_) ::munmap(data_, alloc_bytes_); }

    RiskAlignedArray(RiskAlignedArray&& o) noexcept
        : data_(o.data_), size_(o.size_), alloc_bytes_(o.alloc_bytes_) {
        o.data_ = nullptr; o.size_ = 0; o.alloc_bytes_ = 0;
    }
    RiskAlignedArray& operator=(RiskAlignedArray&& o) noexcept {
        if (this != &o) {
            if (data_) ::munmap(data_, alloc_bytes_);
            data_ = o.data_; size_ = o.size_; alloc_bytes_ = o.alloc_bytes_;
            o.data_ = nullptr; o.size_ = 0; o.alloc_bytes_ = 0;
        }
        return *this;
    }
    RiskAlignedArray(const RiskAlignedArray&) = delete;
    RiskAlignedArray& operator=(const RiskAlignedArray&) = delete;

    T& operator[](size_t i) noexcept { return data_[i]; }
    const T& operator[](size_t i) const noexcept { return data_[i]; }
    [[nodiscard]] size_t size() const noexcept { return size_; }

    void prefault() noexcept {
        volatile char* p = reinterpret_cast<volatile char*>(data_);
        size_t total = size_ * sizeof(T);
        for (size_t off = 0; off < total; off += 4096) p[off] = p[off];
    }

private:
    T*     data_        = nullptr;
    size_t size_        = 0;
    size_t alloc_bytes_ = 0;
};

// ============================================================================
//  Risk Rejection Reasons
// ============================================================================

enum class RiskRejectReason : uint16_t {
    NONE                  = 0x0000,  // Passed all checks
    MAX_ORDER_QTY         = 0x0001,  // Single order too large
    POSITION_LIMIT        = 0x0002,  // Would exceed position limit
    NOTIONAL_LIMIT        = 0x0003,  // Would exceed notional exposure
    FAT_FINGER_PRICE      = 0x0004,  // Price deviates too far from reference
};

// ============================================================================
//  RiskLimits — Per-symbol risk configuration (loaded at startup)
// ============================================================================
//
//  One cache line per symbol. Read-only during normal trading.
//
struct alignas(64) RiskLimits {
    uint64_t max_order_qty;       //  0: [8] max single order quantity
    uint64_t max_position;        //  8: [8] max absolute net position
    uint64_t max_notional;        // 16: [8] max cumulative notional exposure
    int64_t  max_price_deviation; // 24: [8] max price deviation (fixed-point)
    int64_t  reference_price;     // 32: [8] last known fair price (fixed-point)
    uint8_t  enabled;             // 40: [1] 1=active, 0=bypass
    uint8_t  _pad[23];           // 41: [23]
};
static_assert(sizeof(RiskLimits) == 64, "RiskLimits must be 1 cache line");
static_assert(std::is_trivially_copyable_v<RiskLimits>);

// ============================================================================
//  AccountRiskState — Per-account live risk state
// ============================================================================
//
//  One cache line per account. Written by gateway thread only.
//  Cache-line alignment prevents false sharing between accounts.
//
struct alignas(64) AccountRiskState {
    int64_t  net_position;       //  0: [8] current net position (signed)
    uint64_t total_notional;     //  8: [8] cumulative notional exposure
    uint64_t open_order_count;   // 16: [8] number of live orders
    uint32_t account_id;         // 24: [4] account identifier
    uint8_t  active;             // 28: [1] 1=has state, 0=empty
    uint8_t  _pad[27];           // 29: [27]
};
static_assert(sizeof(AccountRiskState) == 64,
              "AccountRiskState must be 1 cache line");
static_assert(std::is_trivially_copyable_v<AccountRiskState>);


// ============================================================================
//  RiskEngine — Lock-free pre-trade risk validation
// ============================================================================
//
//  Usage:
//    RiskEngine risk(1024);  // max 1024 accounts
//    risk.set_limits(symbol_id, limits);
//    auto reject = risk.check_order(acct, sym, side, price, qty);
//    if (reject != RiskRejectReason::NONE) { ... send reject ... }
//
class RiskEngine {
public:
    explicit RiskEngine(uint32_t max_accounts);

    // Non-copyable
    RiskEngine(const RiskEngine&) = delete;
    RiskEngine& operator=(const RiskEngine&) = delete;

    // ─── Hot path: validate an incoming order ───────────────────────
    //
    // Checks all risk limits. Returns NONE if order passes.
    // Target: < 50ns (4 integer comparisons + 1 array access)
    //
    [[nodiscard]] RiskRejectReason check_order(
        uint32_t account_id,
        uint32_t symbol_id,
        Side     side,
        int64_t  price,
        uint32_t quantity) const noexcept;

    // ─── State updates (called on execution reports) ────────────────

    // Update after a fill: adjust position and notional
    void on_fill(uint32_t account_id, uint32_t symbol_id,
                 Side side, int64_t price, uint32_t quantity) noexcept;

    // Update after a new order is accepted (increment open count)
    void on_new_order_accepted(uint32_t account_id) noexcept;

    // Update after a cancel (decrement open order count)
    void on_cancel(uint32_t account_id) noexcept;

    // ─── Configuration ──────────────────────────────────────────────

    // Set risk limits for a symbol (called at startup or admin change)
    void set_limits(uint32_t symbol_id, const RiskLimits& limits) noexcept;

    // Update reference price for fat-finger check (called on trades)
    void set_reference_price(uint32_t symbol_id, int64_t price) noexcept;

    // Set default limits for all symbols
    void set_default_limits(const RiskLimits& limits) noexcept;

    // ─── Accessors ──────────────────────────────────────────────────

    [[nodiscard]] const AccountRiskState& account_state(
        uint32_t account_id) const noexcept {
        return accounts_[account_id % max_accounts_];
    }

    [[nodiscard]] const RiskLimits& symbol_limits(
        uint32_t symbol_id) const noexcept {
        return limits_[symbol_id % MAX_SYMBOLS_TOTAL];
    }

    // Reset all account states (for testing/recovery)
    void reset() noexcept;

private:
    uint32_t max_accounts_;

    // mmap-backed arrays for zero heap alloc
    RiskAlignedArray<AccountRiskState> accounts_;
    RiskAlignedArray<RiskLimits>       limits_;

    // Get mutable account state, initializing if needed
    AccountRiskState& get_account(uint32_t account_id) noexcept;
};

} // namespace exchange
