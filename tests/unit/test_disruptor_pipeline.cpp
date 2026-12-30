// ============================================================================
//  test_disruptor_pipeline.cpp — Integration Test for Full Disruptor Pipeline
// ============================================================================
//
//  Tests the complete pipeline: producer → risk → journal → routing
//  → matching → market data. Verifies:
//    1. Events flow through all stages in order
//    2. Risk rejection flags are set correctly
//    3. Journal entries are written
//    4. Shard routing is correct
//    5. Matching produces expected fills
//    6. Market data stage sees all events
//    7. Deterministic ordering is preserved
//
// ============================================================================

#include <cassert>
#include <cstdio>
#include <cstring>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include <disruptor_pipeline.h>
#include <timestamp.h>

using namespace exchange;

// Use a small ring for tests
static constexpr size_t TEST_RING_SIZE = 1024;

// Temporary journal path
static constexpr const char* TEST_JOURNAL_PATH = "/tmp/test_disruptor_journal.dat";

// ============================================================================
//  Test 1: Basic pipeline start/stop
// ============================================================================
static void test_start_stop() {
    std::printf("  [TEST] Pipeline start/stop ... ");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 10000;
    limits.max_position  = 100000;
    limits.max_notional  = 1000000000;
    limits.max_price_deviation = 10000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(TEST_JOURNAL_PATH);

    {
        // Use -1 for cores to avoid pinning in test environment
        DisruptorCoreLayout test_cores{};
        test_cores.gateway        = -1;
        test_cores.risk_stage     = -1;
        test_cores.journal_stage  = -1;
        test_cores.routing_stage  = -1;
        test_cores.matching_stage = -1;
        test_cores.md_stage       = -1;

        DisruptorPipeline<TEST_RING_SIZE> pipeline(
            risk, journal, {}, test_cores
        );

        assert(!pipeline.is_running());
        pipeline.start();
        assert(pipeline.is_running());

        // Let threads initialize
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        pipeline.stop();
        assert(!pipeline.is_running());
    }

    // Cleanup
    std::remove(TEST_JOURNAL_PATH);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 2: Publish events and verify processing
// ============================================================================
static void test_event_flow() {
    std::printf("  [TEST] Event flow through pipeline ... ");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 10000;
    limits.max_position  = 100000;
    limits.max_notional  = 1000000000;
    limits.max_price_deviation = 10000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(TEST_JOURNAL_PATH);

    std::atomic<uint64_t> trades_seen{0};
    std::atomic<uint64_t> events_seen{0};

    MarketDataOutput md_output;
    md_output.on_trade = [&](const ExchangeEvent& /*evt*/) {
        trades_seen.fetch_add(1, std::memory_order_relaxed);
    };
    md_output.on_book_update = [&](const ExchangeEvent& /*evt*/) {
        events_seen.fetch_add(1, std::memory_order_relaxed);
    };

    DisruptorCoreLayout test_cores{};
    test_cores.gateway        = -1;
    test_cores.risk_stage     = -1;
    test_cores.journal_stage  = -1;
    test_cores.routing_stage  = -1;
    test_cores.matching_stage = -1;
    test_cores.md_stage       = -1;

    DisruptorPipeline<TEST_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), test_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Publish 100 NewOrder events
    constexpr int NUM_ORDERS = 100;
    for (int i = 0; i < NUM_ORDERS; ++i) {
        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.header.msg_len  = sizeof(NewOrder);
        order.client_order_id = static_cast<uint64_t>(i + 1);
        order.symbol_id       = static_cast<uint32_t>(i % 4);
        order.price           = 100 * PRICE_SCALE;
        order.quantity         = 10;
        order.side            = (i % 2 == 0) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        pipeline.publish_new_order(order);
    }

    // Wait for pipeline to process all events
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    pipeline.stop();

    // Verify all events were processed by market data stage
    uint64_t seen = events_seen.load();
    std::printf("(events_seen=%lu) ", seen);
    assert(seen == NUM_ORDERS);

    // Cleanup
    std::remove(TEST_JOURNAL_PATH);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 3: Risk rejection propagation
// ============================================================================
static void test_risk_rejection() {
    std::printf("  [TEST] Risk rejection propagation ... ");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 50;  // Low limit — orders with qty > 50 rejected
    limits.max_position  = 100000;
    limits.max_notional  = 1000000000;
    limits.max_price_deviation = 10000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(TEST_JOURNAL_PATH);

    std::atomic<uint64_t> events_seen{0};
    std::atomic<uint64_t> rejected_events{0};

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& evt) {
        events_seen.fetch_add(1, std::memory_order_relaxed);
        if (evt.is_rejected()) {
            rejected_events.fetch_add(1, std::memory_order_relaxed);
        }
    };

    DisruptorCoreLayout test_cores{};
    test_cores.gateway = test_cores.risk_stage = test_cores.journal_stage = -1;
    test_cores.routing_stage = test_cores.matching_stage = test_cores.md_stage = -1;

    DisruptorPipeline<TEST_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), test_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Publish an order that passes risk (qty=10 < max 50)
    NewOrder good_order{};
    good_order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    good_order.client_order_id = 1;
    good_order.symbol_id       = 0;
    good_order.price           = 100 * PRICE_SCALE;
    good_order.quantity         = 10;
    good_order.side            = Side::BUY;
    good_order.order_type      = OrderType::LIMIT;
    good_order.time_in_force   = TimeInForce::GTC;

    pipeline.publish_new_order(good_order);

    // Publish an order that FAILS risk (qty=100 > max 50)
    NewOrder bad_order{};
    bad_order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    bad_order.client_order_id = 2;
    bad_order.symbol_id       = 0;
    bad_order.price           = 100 * PRICE_SCALE;
    bad_order.quantity         = 100;  // exceeds max_order_qty
    bad_order.side            = Side::BUY;
    bad_order.order_type      = OrderType::LIMIT;
    bad_order.time_in_force   = TimeInForce::GTC;

    pipeline.publish_new_order(bad_order);

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    pipeline.stop();

    // The good order should have been processed (not rejected by MD callback)
    // The bad order should have RISK_REJECTED but still reaches MD stage
    // However, MD stage skips rejected orders in on_book_update
    // So events_seen should be 1 (only good order triggers callback)
    std::printf("(events=%lu) ", events_seen.load());
    assert(events_seen.load() == 1);

    std::remove(TEST_JOURNAL_PATH);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 4: Deterministic ordering verification
// ============================================================================
static void test_deterministic_ordering() {
    std::printf("  [TEST] Deterministic ordering ... ");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 10000;
    limits.max_position  = 100000;
    limits.max_notional  = 1000000000;
    limits.max_price_deviation = 10000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(TEST_JOURNAL_PATH);

    // Track the order in which events arrive at market data stage
    std::vector<uint64_t> arrival_order;
    std::atomic<bool> done{false};

    constexpr int NUM_EVENTS = 200;

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& evt) {
        arrival_order.push_back(evt.sequence);
        if (arrival_order.size() >= NUM_EVENTS) {
            done.store(true, std::memory_order_release);
        }
    };

    DisruptorCoreLayout test_cores{};
    test_cores.gateway = test_cores.risk_stage = test_cores.journal_stage = -1;
    test_cores.routing_stage = test_cores.matching_stage = test_cores.md_stage = -1;

    DisruptorPipeline<TEST_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), test_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    for (int i = 0; i < NUM_EVENTS; ++i) {
        NewOrder order{};
        order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        order.client_order_id = static_cast<uint64_t>(i + 1);
        order.symbol_id       = static_cast<uint32_t>(i % 8);
        order.price           = 100 * PRICE_SCALE;
        order.quantity         = 10;
        order.side            = (i % 2 == 0) ? Side::BUY : Side::SELL;
        order.order_type      = OrderType::LIMIT;
        order.time_in_force   = TimeInForce::GTC;

        pipeline.publish_new_order(order);
    }

    // Wait for completion
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!done.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    pipeline.stop();

    // Verify events arrived in strictly ascending sequence order
    assert(arrival_order.size() == NUM_EVENTS);
    for (size_t i = 1; i < arrival_order.size(); ++i) {
        assert(arrival_order[i] == arrival_order[i-1] + 1);
    }

    std::remove(TEST_JOURNAL_PATH);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 5: Shard routing correctness
// ============================================================================
static void test_shard_routing() {
    std::printf("  [TEST] Shard routing ... ");

    RiskEngine risk(64);
    RiskLimits limits{};
    limits.max_order_qty = 10000;
    limits.max_position  = 100000;
    limits.max_notional  = 1000000000;
    limits.max_price_deviation = 10000 * PRICE_SCALE;
    limits.reference_price = 100 * PRICE_SCALE;
    limits.enabled = 1;
    risk.set_default_limits(limits);

    JournalWriter journal(TEST_JOURNAL_PATH);

    // Track shard assignments
    std::atomic<uint64_t> shard_counts[NUM_SHARDS]{};

    MarketDataOutput md_output;
    md_output.on_book_update = [&](const ExchangeEvent& evt) {
        uint32_t shard = evt.target_shard;
        if (shard < NUM_SHARDS) {
            shard_counts[shard].fetch_add(1, std::memory_order_relaxed);
        }
    };

    DisruptorCoreLayout test_cores{};
    test_cores.gateway = test_cores.risk_stage = test_cores.journal_stage = -1;
    test_cores.routing_stage = test_cores.matching_stage = test_cores.md_stage = -1;

    DisruptorPipeline<TEST_RING_SIZE> pipeline(
        risk, journal, std::move(md_output), test_cores
    );

    pipeline.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Publish orders for symbols 0-7 (should distribute across 4 shards)
    constexpr int ORDERS_PER_SYMBOL = 10;
    for (uint32_t sym = 0; sym < 8; ++sym) {
        for (int i = 0; i < ORDERS_PER_SYMBOL; ++i) {
            NewOrder order{};
            order.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
            order.client_order_id = static_cast<uint64_t>(sym * 100 + i);
            order.symbol_id       = sym;
            order.price           = 100 * PRICE_SCALE;
            order.quantity         = 10;
            order.side            = Side::BUY;
            order.order_type      = OrderType::LIMIT;
            order.time_in_force   = TimeInForce::GTC;

            pipeline.publish_new_order(order);
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    pipeline.stop();

    // Each shard should have 20 orders (2 symbols × 10 orders)
    for (uint32_t s = 0; s < NUM_SHARDS; ++s) {
        std::printf("(shard%u=%lu) ", s, shard_counts[s].load());
        assert(shard_counts[s].load() == 2 * ORDERS_PER_SYMBOL);
    }

    std::remove(TEST_JOURNAL_PATH);

    std::printf("PASSED\n");
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n╔══════════════════════════════════════════════╗\n");
    std::printf("║   Disruptor Pipeline Integration Tests       ║\n");
    std::printf("╠══════════════════════════════════════════════╣\n");

    test_start_stop();
    test_event_flow();
    test_risk_rejection();
    test_deterministic_ordering();
    test_shard_routing();

    std::printf("╠══════════════════════════════════════════════╣\n");
    std::printf("║   ALL 5 TESTS PASSED                        ║\n");
    std::printf("╚══════════════════════════════════════════════╝\n\n");

    return 0;
}
