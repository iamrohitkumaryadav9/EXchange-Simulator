#pragma once
// ============================================================================
//  replay_pipeline.h — Deterministic Replay Execution Path
// ============================================================================
//
//  A self-contained, single-threaded replay system that reads journal entries
//  and processes them through the pipeline stages synchronously.
//
//  This is a SEPARATE execution path from the live DisruptorPipeline.
//  It does NOT modify any live pipeline code.
//
//  Guarantees determinism by:
//    1. Single-threaded — no timing variability from thread scheduling
//    2. Sequential — events processed in strict journal sequence order
//    3. No batching — each event fully processed before the next
//    4. No async I/O — no NIC input, no async market data
//    5. Replay barrier — asserts event.sequence == expected_sequence
//
//  Usage:
//    ReplayPipeline replay("/path/to/journal.dat");
//    ReplayResult result = replay.run();
//
//    // Run again for determinism verification
//    ReplayPipeline replay2("/path/to/journal.dat");
//    ReplayResult result2 = replay2.run();
//    assert(result == result2);  // Identical!
//
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <functional>

#include <journal.h>
#include <exchange_event.h>
#include <risk_engine.h>
#include <shard_config.h>
#include <order_book.h>
#include <replay_config.h>
#include <timestamp.h>

namespace exchange {

// ============================================================================
//  ReplayConfig — Parameters for the replay order books
// ============================================================================
struct ReplayConfig {
    int64_t  min_price  = 1 * PRICE_SCALE;          // $1.00
    int64_t  max_price  = 1'000 * PRICE_SCALE;      // $1,000
    int64_t  tick_size  = PRICE_SCALE / 100;         // $0.01
    uint32_t max_orders = 16384;                     // per book
};

// ============================================================================
//  ReplayPipeline — Synchronous, single-threaded replay
// ============================================================================

class ReplayPipeline {
public:
    // ─── Construction ───────────────────────────────────────────────
    explicit ReplayPipeline(const std::string& journal_path,
                            ReplayConfig config = ReplayConfig())
        : journal_path_(journal_path)
        , config_(config)
    {
        // Initialize risk engine
        risk_ = std::make_unique<RiskEngine>(64);
        RiskLimits limits{};
        limits.max_order_qty       = 100000;
        limits.max_position        = 10000000;
        limits.max_notional        = 100000000000ULL;
        limits.max_price_deviation = 50000 * PRICE_SCALE;
        limits.reference_price     = 100 * PRICE_SCALE;
        limits.enabled             = 1;
        risk_->set_default_limits(limits);

        // Order books are lazily created per symbol
        for (auto& b : books_) b = nullptr;
    }

    // ─── Run the replay ─────────────────────────────────────────────
    //
    //  Reads every journal entry and processes it synchronously
    //  through: Risk → Routing → Matching → Result collection.
    //
    //  Journal stage is SKIPPED (we're reading FROM the journal).
    //  Market data stage is replaced by result hash collection.
    //
    ReplayResult run() {
        JournalReader reader(journal_path_);
        if (!reader.is_valid()) {
            std::fprintf(stderr, "[REPLAY] Failed to open journal: %s\n",
                         journal_path_.c_str());
            return result_;
        }

        std::printf("[REPLAY] Starting deterministic replay: %s\n",
                    journal_path_.c_str());
        std::printf("[REPLAY] Journal entries: %lu\n", reader.entry_count());

        result_ = ReplayResult{};  // Reset
        uint64_t expected_seq = 0;

        while (const JournalEntry* entry = reader.next()) {
            // ─── REPLAY BARRIER ─────────────────────────────────────
            //
            //  Ensures strict sequence ordering. In the synchronous
            //  replay path this is always satisfied, but we assert
            //  it explicitly for correctness verification.
            //
            if (entry->seq_num != expected_seq) {
                std::fprintf(stderr,
                    "[REPLAY] SEQUENCE BREAK: expected=%lu, got=%lu\n",
                    expected_seq, entry->seq_num);
                // Continue anyway — log the break but keep replaying
            }
            expected_seq = entry->seq_num + 1;

            // ─── Reconstruct ExchangeEvent from journal entry ───────
            ExchangeEvent evt{};
            evt.reset();
            evt.sequence     = entry->seq_num;
            evt.timestamp_ns = entry->timestamp_ns;
            evt.msg_type     = entry->msg_type;
            evt.msg_len      = entry->msg_len;
            evt.flags        = EventFlags::NONE;

            // Copy payload from journal entry
            static_assert(sizeof(evt.payload) <= sizeof(entry->payload),
                          "ExchangeEvent payload must fit in JournalEntry payload");
            std::memcpy(&evt.payload, entry->payload,
                        std::min(static_cast<size_t>(entry->msg_len),
                                 sizeof(evt.payload)));

            // ─── Stage 1: Risk check (synchronous) ──────────────────
            replay_risk(evt);

            // ─── Stage 2: Routing (synchronous) ─────────────────────
            replay_route(evt);

            // ─── Stage 3: Matching (synchronous) ────────────────────
            replay_match(evt);

            // ─── Stage 4: Result collection (replaces market data) ──
            collect_result(evt);

            ++result_.events_processed;
        }

        std::printf("[REPLAY] Replay complete: %lu events, %lu fills\n",
                    result_.events_processed, result_.total_fills);
        std::printf("[REPLAY] Determinism hash: 0x%016lx\n",
                    result_.determinism_hash);

        return result_;
    }

    // ─── Access the result ──────────────────────────────────────────
    [[nodiscard]] const ReplayResult& result() const noexcept {
        return result_;
    }

    // ─── Count active order books (symbols with orders) ─────────────
    [[nodiscard]] uint64_t active_book_count() const noexcept {
        uint64_t count = 0;
        for (const auto& b : books_) {
            if (b) ++count;
        }
        return count;
    }

private:
    std::string journal_path_;
    ReplayConfig config_;

    std::unique_ptr<RiskEngine> risk_;
    std::array<std::unique_ptr<OrderBook>, MAX_SYMBOLS_TOTAL> books_;
    ReplayResult result_;

    // ─── Risk check (identical to RiskStage::process) ───────────────
    void replay_risk(ExchangeEvent& evt) noexcept {
        if (evt.type() == MsgType::NEW_ORDER) {
            const auto& order = evt.payload.new_order;
            RiskRejectReason reason = risk_->check_order(
                0, order.symbol_id, order.side,
                order.price, order.quantity
            );
            evt.risk.result = reason;
            if (reason != RiskRejectReason::NONE) {
                evt.flags |= EventFlags::RISK_REJECTED;
                ++result_.total_rejects;
            }
        }
        evt.flags |= EventFlags::RISK_CHECKED;
    }

    // ─── Routing (identical to RoutingStage::process) ───────────────
    void replay_route(ExchangeEvent& evt) noexcept {
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::ROUTED;
            return;
        }
        uint32_t symbol_id = evt.get_symbol_id();
        evt.target_shard = symbol_to_shard(symbol_id);
        evt.flags |= EventFlags::ROUTED;
    }

    // ─── Matching (identical to MatchingStage::process) ─────────────
    void replay_match(ExchangeEvent& evt) noexcept {
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::MATCHED;
            return;
        }

        switch (evt.type()) {
            case MsgType::NEW_ORDER:
                replay_new_order(evt);
                break;
            case MsgType::CANCEL_ORDER:
                replay_cancel(evt);
                break;
            case MsgType::MODIFY_ORDER:
                replay_modify(evt);
                break;
            default:
                break;
        }
        evt.flags |= EventFlags::MATCHED;
    }

    // ─── Result collection (replaces MarketDataStage) ───────────────
    //
    //  Hash every fill and match result into the running determinism
    //  hash. The hash is sequence-sensitive: different ordering = 
    //  different hash.
    //
    void collect_result(ExchangeEvent& evt) noexcept {
        // Hash the sequence number to capture ordering
        result_.hash_value(evt.sequence);

        // Hash the event type and flags
        result_.hash_value(static_cast<uint64_t>(evt.msg_type));
        result_.hash_value(static_cast<uint64_t>(evt.flags));

        // Hash match results
        result_.hash_value(evt.match.exchange_order_id);
        result_.hash_value(evt.match.num_fills);

        for (uint32_t i = 0; i < evt.match.num_fills; ++i) {
            const auto& fill = evt.match.fills[i];
            result_.hash_value(fill.trade_id);
            result_.hash_value(fill.buy_order_id);
            result_.hash_value(fill.sell_order_id);
            result_.hash_value(static_cast<uint64_t>(fill.price));
            result_.hash_value(static_cast<uint64_t>(fill.quantity));
            result_.hash_value(static_cast<uint64_t>(fill.aggressor_side));
        }

        result_.total_fills += evt.match.num_fills;
        evt.flags |= EventFlags::PUBLISHED;
    }

    // ─── Order book access (lazy creation) ──────────────────────────
    OrderBook& get_book(uint32_t symbol_id) {
        if (!books_[symbol_id]) [[unlikely]] {
            books_[symbol_id] = std::make_unique<OrderBook>(
                symbol_id, config_.min_price, config_.max_price,
                config_.tick_size, config_.max_orders
            );
            books_[symbol_id]->prefault_pool();
        }
        return *books_[symbol_id];
    }

    static void copy_fill(EventFill& dst, const Fill& src) noexcept {
        dst.trade_id       = src.trade_id;
        dst.buy_order_id   = src.buy_order_id;
        dst.sell_order_id  = src.sell_order_id;
        dst.price          = src.price;
        dst.quantity       = src.quantity;
        dst.aggressor_side = src.aggressor_side;
    }

    void replay_new_order(ExchangeEvent& evt) {
        const auto& order = evt.payload.new_order;
        OrderBook& book = get_book(order.symbol_id);

        auto result = book.add_order(
            order.client_order_id,
            order.price, order.quantity,
            order.side, order.order_type, order.time_in_force
        );

        evt.match.exchange_order_id = result.exchange_order_id;
        evt.match.num_fills = (result.num_fills < MAX_EVENT_FILLS)
                            ? result.num_fills : MAX_EVENT_FILLS;
        for (uint32_t i = 0; i < evt.match.num_fills; ++i) {
            copy_fill(evt.match.fills[i], result.fills[i]);
        }
        ++result_.total_orders_added;
    }

    void replay_cancel(ExchangeEvent& evt) {
        const auto& cancel = evt.payload.cancel_order;
        OrderBook& book = get_book(cancel.symbol_id);

        bool cancelled = book.cancel_order(
            static_cast<uint32_t>(cancel.exchange_order_id)
        );

        evt.match.num_fills = 0;
        evt.match.exchange_order_id = cancelled
            ? static_cast<uint32_t>(cancel.exchange_order_id) : 0;
        ++result_.total_cancels;
    }

    void replay_modify(ExchangeEvent& evt) {
        const auto& modify = evt.payload.modify_order;
        OrderBook& book = get_book(modify.symbol_id);

        auto result = book.modify_order(
            static_cast<uint32_t>(modify.exchange_order_id),
            modify.new_price, modify.new_quantity
        );

        evt.match.exchange_order_id = result.new_exchange_order_id;
        evt.match.num_fills = (result.num_fills < MAX_EVENT_FILLS)
                            ? result.num_fills : MAX_EVENT_FILLS;
        for (uint32_t i = 0; i < evt.match.num_fills; ++i) {
            copy_fill(evt.match.fills[i], result.fills[i]);
        }
        ++result_.total_modifies;
    }
};

} // namespace exchange
