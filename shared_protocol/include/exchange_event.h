#pragma once
// ============================================================================
//  exchange_event.h — Unified Event for Disruptor-Style Pipeline
// ============================================================================
//
//  A single flat, cache-aligned struct that flows through every stage
//  of the event pipeline.  Each stage reads/writes specific fields in-place
//  — no copies, no heap allocations, no pointers.
//
//  Memory layout (fits in a small number of cache lines):
//    ┌─────────────────────────────────────────────────────────────────┐
//    │  sequence (8) │ timestamp_ns (8) │ msg_type (2) │ msg_len (2)  │
//    │  target_shard (4) │ flags (4)                                  │
//    ├─────────────────────────────────────────────────────────────────┤
//    │  Message payload (union: NewOrder / CancelOrder / ModifyOrder) │
//    ├─────────────────────────────────────────────────────────────────┤
//    │  RiskResult                                                    │
//    ├─────────────────────────────────────────────────────────────────┤
//    │  MatchResult (fills array)                                     │
//    └─────────────────────────────────────────────────────────────────┘
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <type_traits>
#include <messages.h>
#include <risk_engine.h>

namespace exchange {

// ============================================================================
//  Event flags — bit-packed status indicators set by pipeline stages
// ============================================================================
namespace EventFlags {
    inline constexpr uint32_t NONE           = 0x0000;
    inline constexpr uint32_t RISK_CHECKED   = 0x0001;  // RiskStage completed
    inline constexpr uint32_t RISK_REJECTED  = 0x0002;  // Order failed risk check
    inline constexpr uint32_t JOURNALED      = 0x0004;  // JournalStage completed
    inline constexpr uint32_t ROUTED         = 0x0008;  // RoutingStage completed
    inline constexpr uint32_t MATCHED        = 0x0010;  // MatchingStage completed
    inline constexpr uint32_t PUBLISHED      = 0x0020;  // MarketDataStage completed
}

// ============================================================================
//  RiskResult — Written by RiskStage, read by downstream stages
// ============================================================================
struct RiskResult {
    RiskRejectReason result = RiskRejectReason::NONE;
    uint16_t         _pad[3]{};
};
static_assert(sizeof(RiskResult) == 8, "RiskResult must be 8 bytes");
static_assert(std::is_trivially_copyable_v<RiskResult>);

// ============================================================================
//  EventFill — Lightweight fill record for the pipeline
// ============================================================================
//
//  Defined here (not in order_book.h) to keep exchange_event.h in
//  shared_protocol without depending on matching_engine headers.
//
struct EventFill {
    uint64_t trade_id;
    uint64_t buy_order_id;
    uint64_t sell_order_id;
    int64_t  price;
    uint32_t quantity;
    Side     aggressor_side;
    uint8_t  _pad[3]{};
};
static_assert(std::is_trivially_copyable_v<EventFill>);

// ============================================================================
//  MatchResult — Written by MatchingStage, read by MarketDataStage
// ============================================================================
inline constexpr uint32_t MAX_EVENT_FILLS = 8;

struct MatchResult {
    uint32_t  num_fills          = 0;
    uint32_t  exchange_order_id  = 0;
    EventFill fills[MAX_EVENT_FILLS]{};
};
static_assert(std::is_trivially_copyable_v<MatchResult>);

// ============================================================================
//  ExchangeEvent — The single event struct that flows through the pipeline
// ============================================================================
//
//  ALIGNED to 2 cache lines (128 bytes) for optimal prefetch.
//  The actual struct is larger than 128 bytes due to the fills array,
//  but the first 128 bytes contain all hot fields.
//
struct alignas(128) ExchangeEvent {
    // ─── Header (28 bytes, hot — written by producer, read by all) ────
    uint64_t sequence;          //  0: [8]  ring buffer sequence number
    uint64_t timestamp_ns;      //  8: [8]  CLOCK_MONOTONIC nanoseconds
    uint16_t msg_type;          // 16: [2]  MsgType enum
    uint16_t msg_len;           // 18: [2]  original message length
    uint32_t target_shard;      // 20: [4]  set by RoutingStage
    uint32_t flags;             // 24: [4]  EventFlags bitmask

    // ─── Message payload (union, zero-copy from wire) ─────────────────
    //  The gateway writes the incoming message directly here.
    //  Downstream stages read the appropriate union member.
    //
    union {
        NewOrder    new_order;      // 48 bytes
        CancelOrder cancel_order;   // 40 bytes
        ModifyOrder modify_order;   // 56 bytes
        uint8_t     raw[64];       // generic access
    } payload;

    // ─── Stage results (written in-place by each stage) ───────────────
    RiskResult  risk;            // set by RiskStage
    MatchResult match;           // set by MatchingStage

    // ─── Helpers ──────────────────────────────────────────────────────

    [[nodiscard]] bool is_rejected() const noexcept {
        return (flags & EventFlags::RISK_REJECTED) != 0;
    }

    [[nodiscard]] MsgType type() const noexcept {
        return static_cast<MsgType>(msg_type);
    }

    [[nodiscard]] uint32_t get_symbol_id() const noexcept {
        switch (type()) {
            case MsgType::NEW_ORDER:    return payload.new_order.symbol_id;
            case MsgType::CANCEL_ORDER: return payload.cancel_order.symbol_id;
            case MsgType::MODIFY_ORDER: return payload.modify_order.symbol_id;
            default:                    return 0;
        }
    }

    // Reset for reuse (when sequence wraps)
    void reset() noexcept {
        sequence      = 0;
        timestamp_ns  = 0;
        msg_type      = 0;
        msg_len       = 0;
        target_shard  = 0;
        flags         = EventFlags::NONE;
        risk.result   = RiskRejectReason::NONE;
        match.num_fills = 0;
        match.exchange_order_id = 0;
    }
};

static_assert(std::is_trivially_copyable_v<ExchangeEvent>);
static_assert(alignof(ExchangeEvent) == 128,
              "ExchangeEvent must be 128-byte aligned");

} // namespace exchange
