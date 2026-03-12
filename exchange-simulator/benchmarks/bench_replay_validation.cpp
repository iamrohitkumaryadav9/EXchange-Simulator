// ============================================================================
//  bench_replay_validation.cpp — Deterministic Replay Verification
// ============================================================================
//
//  Validates that replaying a journal produces identical results every time.
//
//  Steps:
//    1. Create a journal with 1M synthetic orders
//    2. Replay the journal TWICE using ReplayPipeline
//    3. Compare results: hash, fill counts, order counts
//    4. Report PASS/FAIL
//
// ============================================================================

#include <cstdio>
#include <cstdint>
#include <cstring>
#include <chrono>
#include <string>

#include <journal.h>
#include <replay_pipeline.h>
#include <replay_config.h>
#include <timestamp.h>

using namespace exchange;

static constexpr const char* REPLAY_JOURNAL_PATH = "/tmp/bench_replay_journal.dat";

// ============================================================================
//  Phase 1: Generate a synthetic journal
// ============================================================================
static uint64_t generate_journal(int num_events) {
    std::printf("\n── Phase 1: Generating journal (%d events) ────────────\n",
                num_events);

    JournalWriter journal(REPLAY_JOURNAL_PATH);

    uint64_t entries_written = 0;

    for (int i = 0; i < num_events; ++i) {
        // Alternate between buy/sell across 16 symbols
        // Use deterministic prices that generate fills
        uint32_t symbol_id = static_cast<uint32_t>(i % 16);
        bool is_buy = (i % 2 == 0);

        // Price oscillates around $100 with small variations
        // Buy orders at slightly higher prices create fills with sells
        int64_t base_price = 100 * PRICE_SCALE;
        int64_t offset = ((i / 32) % 5) * (PRICE_SCALE / 100);
        int64_t price = is_buy ? (base_price + offset) : (base_price - offset);

        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.header.msg_len  = sizeof(NewOrder);
        order.client_order_id = static_cast<uint64_t>(i + 1);
        order.symbol_id       = symbol_id;
        order.price           = price;
        order.quantity         = 10 + static_cast<uint32_t>(i % 20);
        order.side            = is_buy ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        uint32_t shard = symbol_to_shard(symbol_id);
        (void)journal.append(MsgType::NEW_ORDER, shard,
                             &order, static_cast<uint16_t>(sizeof(NewOrder)));
        ++entries_written;
    }

    std::printf("  Written:     %lu entries\n", entries_written);
    std::printf("  Journal:     %s\n", REPLAY_JOURNAL_PATH);

    return entries_written;
}

// ============================================================================
//  Phase 2: Replay and verify
// ============================================================================
static void print_result(const char* label, const ReplayResult& r,
                         double duration_ms) {
    std::printf("  %-12s events=%lu  fills=%lu  orders=%lu  cancels=%lu  "
                "rejects=%lu  hash=0x%016lx  (%.1f ms)\n",
                label,
                r.events_processed, r.total_fills,
                r.total_orders_added, r.total_cancels,
                r.total_rejects, r.determinism_hash, duration_ms);
}

static bool replay_and_verify() {
    std::printf("\n── Phase 2: Replaying journal twice ──────────────────\n");

    // ─── Run 1 ──────────────────────────────────────────────────────
    ReplayPipeline replay1(REPLAY_JOURNAL_PATH);

    auto t0 = std::chrono::steady_clock::now();
    ReplayResult result1 = replay1.run();
    auto t1 = std::chrono::steady_clock::now();

    double dur1 = static_cast<double>(
        std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count()
    ) / 1000.0;

    // ─── Run 2 ──────────────────────────────────────────────────────
    ReplayPipeline replay2(REPLAY_JOURNAL_PATH);

    auto t2 = std::chrono::steady_clock::now();
    ReplayResult result2 = replay2.run();
    auto t3 = std::chrono::steady_clock::now();

    double dur2 = static_cast<double>(
        std::chrono::duration_cast<std::chrono::microseconds>(t3 - t2).count()
    ) / 1000.0;

    // ─── Compare ────────────────────────────────────────────────────
    std::printf("\n── Results ───────────────────────────────────────────\n");

    print_result("Run 1:", result1, dur1);
    print_result("Run 2:", result2, dur2);

    bool pass = (result1 == result2);

    std::printf("\n  ┌────────────────────────────────────────────────┐\n");
    if (pass) {
        std::printf("  │  ✅  Replay deterministic: PASS                │\n");
    } else {
        std::printf("  │  ❌  Replay deterministic: FAIL                │\n");
    }
    std::printf("  └────────────────────────────────────────────────┘\n");

    // Detailed comparison on failure
    if (!pass) {
        std::printf("\n  MISMATCH DETAILS:\n");
        if (result1.events_processed != result2.events_processed)
            std::printf("    events_processed: %lu vs %lu\n",
                        result1.events_processed, result2.events_processed);
        if (result1.total_fills != result2.total_fills)
            std::printf("    total_fills: %lu vs %lu\n",
                        result1.total_fills, result2.total_fills);
        if (result1.total_orders_added != result2.total_orders_added)
            std::printf("    total_orders: %lu vs %lu\n",
                        result1.total_orders_added, result2.total_orders_added);
        if (result1.determinism_hash != result2.determinism_hash)
            std::printf("    hash: 0x%016lx vs 0x%016lx\n",
                        result1.determinism_hash, result2.determinism_hash);
    }

    // ─── Performance stats ──────────────────────────────────────────
    double events_per_sec = static_cast<double>(result1.events_processed) /
                            (dur1 / 1000.0);

    std::printf("\n── Performance ───────────────────────────────────────\n");
    std::printf("  Replay speed:  %.2f M events/sec\n", events_per_sec / 1e6);
    std::printf("  Avg time:      %.0f ns/event\n",
                dur1 * 1e6 / static_cast<double>(result1.events_processed));

    // ─── Order book state comparison ────────────────────────────────
    uint64_t books1 = replay1.active_book_count();
    uint64_t books2 = replay2.active_book_count();

    std::printf("\n── Order Book State ──────────────────────────────────\n");
    std::printf("  Run 1 active books: %lu\n", books1);
    std::printf("  Run 2 active books: %lu\n", books2);
    std::printf("  State identical:    %s\n",
                (books1 == books2) ? "YES" : "NO");

    return pass;
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n╔══════════════════════════════════════════════════════════╗\n");
    std::printf("║       Deterministic Replay Validation Benchmark         ║\n");
    std::printf("╠══════════════════════════════════════════════════════════╣\n");
    std::printf("║  Mode:   REPLAY (single-threaded, no batching)          ║\n");
    std::printf("║  Events: 1,000,000                                      ║\n");
    std::printf("╚══════════════════════════════════════════════════════════╝\n");

    constexpr int NUM_EVENTS = 1000000;

    generate_journal(NUM_EVENTS);
    bool pass = replay_and_verify();

    // Cleanup
    std::remove(REPLAY_JOURNAL_PATH);

    std::printf("\n╠══════════════════════════════════════════════════════════╣\n");
    std::printf("║  Benchmark Complete                                      ║\n");
    std::printf("╚══════════════════════════════════════════════════════════╝\n\n");

    return pass ? 0 : 1;
}
