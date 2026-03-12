// ============================================================================
//  test_event_ring_buffer.cpp — Unit Tests for Event Ring Buffer
// ============================================================================

#include <cassert>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>
#include <atomic>

#include <exchange_event.h>
#include <event_ring_buffer.h>
#include <sequence_barrier.h>
#include <gateway_producer.h>

using namespace exchange;

// ============================================================================
//  Test 1: Ring buffer bitmask indexing
// ============================================================================
static void test_bitmask_indexing() {
    std::printf("  [TEST] Bitmask indexing ... ");

    EventRingBuffer<256> ring;

    // Sequence N maps to slot N & 255
    for (uint64_t seq = 0; seq < 256; ++seq) {
        ExchangeEvent& evt = ring[seq];
        evt.sequence = seq;
        assert(ring[seq].sequence == seq);
    }

    // Wrap-around: seq 256 maps to slot 0
    ring[256].sequence = 256;
    assert(&ring[256] == &ring[0]);  // same slot
    assert(ring[256].sequence == 256);

    // seq 257 maps to slot 1
    ring[257].sequence = 257;
    assert(&ring[257] == &ring[1]);

    // Large sequences still work
    ring[1000000].sequence = 1000000;
    assert(&ring[1000000] == &ring[1000000 & 255]);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 2: Ring buffer capacity and mask
// ============================================================================
static void test_capacity() {
    std::printf("  [TEST] Capacity and mask ... ");

    auto ring64 = std::make_unique<EventRingBuffer<64>>();
    assert(ring64->capacity() == 64);
    assert(ring64->mask() == 63);

    auto ring1k = std::make_unique<EventRingBuffer<1024>>();
    assert(ring1k->capacity() == 1024);
    assert(ring1k->mask() == 1023);

    // Use a moderate size (not 65536 — too large for some environments)
    auto ring4k = std::make_unique<EventRingBuffer<4096>>();
    assert(ring4k->capacity() == 4096);
    assert(ring4k->mask() == 4095);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 3: ExchangeEvent struct layout
// ============================================================================
static void test_event_layout() {
    std::printf("  [TEST] ExchangeEvent layout ... ");

    // Must be trivially copyable (for memcpy, reinterpret_cast)
    static_assert(std::is_trivially_copyable_v<ExchangeEvent>);

    // Must be 128-byte aligned
    static_assert(alignof(ExchangeEvent) == 128);

    // Verify field offsets make sense
    ExchangeEvent evt{};
    evt.reset();
    assert(evt.sequence == 0);
    assert(evt.timestamp_ns == 0);
    assert(evt.msg_type == 0);
    assert(evt.flags == EventFlags::NONE);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 4: ExchangeEvent union payload
// ============================================================================
static void test_event_payload_union() {
    std::printf("  [TEST] Event payload union ... ");

    ExchangeEvent evt{};
    evt.reset();

    // Write a NewOrder through the union
    evt.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    evt.payload.new_order.symbol_id = 42;
    evt.payload.new_order.price = 10000 * PRICE_SCALE;
    evt.payload.new_order.quantity = 100;
    evt.payload.new_order.side = Side::BUY;
    evt.payload.new_order.client_order_id = 12345;

    assert(evt.get_symbol_id() == 42);
    assert(evt.type() == MsgType::NEW_ORDER);
    assert(evt.payload.new_order.price == 10000 * PRICE_SCALE);
    assert(evt.payload.new_order.quantity == 100);

    // Write a CancelOrder
    evt.reset();
    evt.msg_type = static_cast<uint16_t>(MsgType::CANCEL_ORDER);
    evt.payload.cancel_order.symbol_id = 7;
    evt.payload.cancel_order.exchange_order_id = 999;

    assert(evt.get_symbol_id() == 7);
    assert(evt.type() == MsgType::CANCEL_ORDER);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 5: Event flags
// ============================================================================
static void test_event_flags() {
    std::printf("  [TEST] Event flags ... ");

    ExchangeEvent evt{};
    evt.reset();

    assert(!evt.is_rejected());
    assert(evt.flags == EventFlags::NONE);

    evt.flags |= EventFlags::RISK_CHECKED;
    assert((evt.flags & EventFlags::RISK_CHECKED) != 0);
    assert(!evt.is_rejected());

    evt.flags |= EventFlags::RISK_REJECTED;
    assert(evt.is_rejected());

    evt.flags |= EventFlags::JOURNALED;
    assert((evt.flags & EventFlags::JOURNALED) != 0);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 6: Ring buffer prefetch and at()
// ============================================================================
static void test_prefetch_and_at() {
    std::printf("  [TEST] Prefetch and at() ... ");

    EventRingBuffer<128> ring;

    // at() returns same address as operator[]
    for (uint64_t i = 0; i < 128; ++i) {
        assert(ring.at(i) == &ring[i]);
    }

    // Prefetch should not crash
    ring.prefetch(0);
    ring.prefetch(127);
    ring.prefetch(128);  // wraps to 0

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 7: SequenceCursor cache line alignment
// ============================================================================
static void test_cursor_alignment() {
    std::printf("  [TEST] SequenceCursor alignment ... ");

    static_assert(sizeof(SequenceCursor) == 64,
                  "SequenceCursor must be 1 cache line");
    static_assert(alignof(SequenceCursor) == 64);

    SequenceCursor cursor;
    assert(cursor.load_acquire() == 0);

    cursor.publish(42);
    assert(cursor.load_acquire() == 42);

    cursor.publish(1000000);
    assert(cursor.load_relaxed() == 1000000);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 8: Wrap-around correctness with producer/consumer
// ============================================================================
static void test_wraparound() {
    std::printf("  [TEST] Ring wrap-around with producer ... ");

    constexpr size_t SMALL_RING = 16;
    EventRingBuffer<SMALL_RING> ring;
    SequenceCursor consumer_cursor;

    // Simulate consumer keeping up
    consumer_cursor.publish(0);

    GatewayProducer<SMALL_RING> producer(ring, consumer_cursor);

    // Publish 16 events (fill the ring)
    for (uint64_t i = 0; i < SMALL_RING; ++i) {
        ExchangeEvent* evt = producer.claim();
        evt->msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        evt->payload.new_order.symbol_id = static_cast<uint32_t>(i);
        producer.publish();

        // Simulate consumer processing
        consumer_cursor.publish(i + 1);
    }

    // Verify wrap-around: slot 0 should now contain symbol_id=0
    // (it was written when seq=0, then seq=16 hasn't been written yet)
    // Actually seq 0..15 written, consumer at 16, so ring is empty.
    // seq=16 would map to slot 0 again.

    ExchangeEvent* evt = producer.claim();
    evt->msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    evt->payload.new_order.symbol_id = 999;
    producer.publish();
    consumer_cursor.publish(SMALL_RING + 1);

    // Slot 0 (seq 16 & 15 = 0) should have symbol_id = 999
    assert(ring[16].payload.new_order.symbol_id == 999);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 9: Multi-threaded sequence barrier
// ============================================================================
static void test_sequence_barrier_threading() {
    std::printf("  [TEST] Multi-threaded sequence barrier ... ");

    SequenceCursor upstream;
    SequenceBarrier barrier(upstream);

    constexpr int NUM_EVENTS = 1000;
    std::atomic<bool> consumer_done{false};
    std::atomic<uint64_t> consumer_last_seq{0};

    // Consumer thread: waits on barrier, verifies ordering
    std::thread consumer([&]() {
        for (uint64_t seq = 0; seq < NUM_EVENTS; ++seq) {
            barrier.wait_for(seq);
        }
        consumer_last_seq.store(NUM_EVENTS, std::memory_order_release);
        consumer_done.store(true, std::memory_order_release);
    });

    // Producer thread: publishes events
    for (uint64_t seq = 0; seq < NUM_EVENTS; ++seq) {
        upstream.publish(seq + 1);
    }

    consumer.join();

    assert(consumer_done.load());
    assert(consumer_last_seq.load() == NUM_EVENTS);

    std::printf("PASSED\n");
}

// ============================================================================
//  Test 10: RiskResult and MatchResult layout
// ============================================================================
static void test_result_structs() {
    std::printf("  [TEST] RiskResult and MatchResult layout ... ");

    static_assert(sizeof(RiskResult) == 8);
    static_assert(std::is_trivially_copyable_v<RiskResult>);
    static_assert(std::is_trivially_copyable_v<MatchResult>);

    volatile RiskResult risk{};
    assert(risk.result == RiskRejectReason::NONE);

    volatile MatchResult match{};
    assert(match.num_fills == 0);
    assert(match.exchange_order_id == 0);

    std::printf("PASSED\n");
}

// ============================================================================
//  Main
// ============================================================================
int main() {
    std::printf("\n╔══════════════════════════════════════════════╗\n");
    std::printf("║   Event Ring Buffer & Barrier Tests          ║\n");
    std::printf("╠══════════════════════════════════════════════╣\n");

    test_bitmask_indexing();
    test_capacity();
    test_event_layout();
    test_event_payload_union();
    test_event_flags();
    test_prefetch_and_at();
    test_cursor_alignment();
    test_wraparound();
    test_sequence_barrier_threading();
    test_result_structs();

    std::printf("╠══════════════════════════════════════════════╣\n");
    std::printf("║   ALL 10 TESTS PASSED                       ║\n");
    std::printf("╚══════════════════════════════════════════════╝\n\n");

    return 0;
}
