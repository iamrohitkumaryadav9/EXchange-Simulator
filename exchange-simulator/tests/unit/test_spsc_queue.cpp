// ============================================================================
//  test_spsc_queue.cpp — Unit tests for lock-free SPSC ring buffer
// ============================================================================

#include <spsc_queue.h>
#include <cstdio>
#include <cassert>
#include <thread>

using namespace exchange;

static int tests_passed = 0;

#define TEST(name) \
    std::printf("  %-40s ", #name "..."); \
    test_##name(); \
    ++tests_passed; \
    std::printf("PASS\n");

// ─── Test: basic push/pop ───────────────────────────────────────────────────
void test_basic_push_pop() {
    SPSCQueue<int, 16> q;
    assert(q.empty());
    assert(q.size() == 0);

    assert(q.try_push(42));
    assert(!q.empty());
    assert(q.size() == 1);

    auto val = q.try_pop();
    assert(val.has_value());
    assert(*val == 42);
    assert(q.empty());
}

// ─── Test: queue full behavior ──────────────────────────────────────────────
void test_queue_full() {
    SPSCQueue<int, 4> q;  // Capacity 4, usable slots = 3

    assert(q.try_push(1));
    assert(q.try_push(2));
    assert(q.try_push(3));
    assert(!q.try_push(4));  // Should fail — full
}

// ─── Test: pop from empty returns nullopt ────────────────────────────────────
void test_pop_empty() {
    SPSCQueue<int, 8> q;
    auto val = q.try_pop();
    assert(!val.has_value());
}

// ─── Test: FIFO ordering ────────────────────────────────────────────────────
void test_fifo_ordering() {
    SPSCQueue<int, 32> q;
    for (int i = 0; i < 16; ++i) {
        assert(q.try_push(i));
    }
    for (int i = 0; i < 16; ++i) {
        auto val = q.try_pop();
        assert(val.has_value());
        assert(*val == i);
    }
}

// ─── Test: cross-thread producer/consumer ───────────────────────────────────
void test_cross_thread() {
    SPSCQueue<uint64_t, 1024> q;
    constexpr uint64_t N = 100'000;

    std::thread producer([&]() {
        for (uint64_t i = 0; i < N; ++i) {
            while (!q.try_push(i)) { /* spin */ }
        }
    });

    uint64_t expected = 0;
    uint64_t received = 0;

    std::thread consumer([&]() {
        while (received < N) {
            auto val = q.try_pop();
            if (val.has_value()) {
                assert(*val == expected);
                ++expected;
                ++received;
            }
        }
    });

    producer.join();
    consumer.join();

    assert(received == N);
}

// ─── Test: struct as element type ───────────────────────────────────────────
void test_struct_element() {
    struct Msg {
        uint64_t id;
        int64_t  price;
        uint32_t qty;
    };

    SPSCQueue<Msg, 64> q;
    Msg m{123, 100'00000000LL, 50};
    assert(q.try_push(m));

    auto result = q.try_pop();
    assert(result.has_value());
    assert(result->id    == 123);
    assert(result->price == 100'00000000LL);
    assert(result->qty   == 50);
}

// ─── Main ───────────────────────────────────────────────────────────────────
int main() {
    std::printf("Running SPSC queue tests:\n");

    TEST(basic_push_pop)
    TEST(queue_full)
    TEST(pop_empty)
    TEST(fifo_ordering)
    TEST(cross_thread)
    TEST(struct_element)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
