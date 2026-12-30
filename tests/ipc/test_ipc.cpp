#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <memory>
#include <thread>

#include "client/histogram.h"
#include "gateway/rate_limiter.h"
#include "ipc/channel.h"

using namespace exchange;

TEST(SpscQueue, UsesTheWholeCapacity) {
    SpscQueue<int, 8> q;
    for (int i = 0; i < 8; ++i) ASSERT_TRUE(q.try_push(i));
    EXPECT_FALSE(q.try_push(8));
    int out[16];
    EXPECT_EQ(q.pop_batch(out, 3), 3u);
    EXPECT_EQ(out[2], 2);
    EXPECT_TRUE(q.try_push(8));
    size_t got = 0;  // one call may return less than everything
    while (const size_t n = q.pop_batch(out + got, 16 - got)) got += n;
    EXPECT_EQ(got, 6u);
    EXPECT_EQ(out[5], 8);
    EXPECT_TRUE(q.empty());
}

// Each item is 64 bytes that must arrive together. Run it with ThreadSanitizer
// to check the memory ordering as well.
TEST(SpscQueue, TwoThreadsKeepOrderAndNeverTear) {
    struct Item {
        uint64_t v[8];
    };
    auto q = std::make_unique<SpscQueue<Item, 64>>();
    constexpr uint64_t kCount = 300'000;
    std::thread producer([&] {
        for (uint64_t i = 0; i < kCount;) {
            Item x;
            for (auto& v : x.v) v = i;
            if (q->try_push(x))
                ++i;
            else
                std::this_thread::yield();
        }
    });
    uint64_t next = 0, wrong = 0;
    Item batch[17];
    while (next < kCount) {
        const size_t n = q->pop_batch(batch, 17);
        if (n == 0) std::this_thread::yield();
        for (size_t i = 0; i < n; ++i, ++next)
            for (const uint64_t v : batch[i].v) wrong += v != next;
    }
    producer.join();
    EXPECT_EQ(wrong, 0u);
}

class Channel : public testing::Test {
protected:
    void SetUp() override { ::shm_unlink(name_.c_str()); }
    void TearDown() override { ::shm_unlink(name_.c_str()); }
    std::string name_ = "/exsim-test-" + std::to_string(::getpid());
};

TEST_F(Channel, IsReusedAfterARestartButNotForAnotherJournal) {
    EXPECT_FALSE(ChannelMap::attach(name_));
    ChannelMap a = ChannelMap::create(name_, 7, 2, 16);
    Command c;
    c.client_order_id = 42;
    ASSERT_TRUE(a.shard(1).commands.try_push(c));

    ChannelMap same = ChannelMap::create(name_, 7, 2, 16);
    Command out;
    ASSERT_EQ(same.shard(1).commands.pop_batch(&out, 1), 1u);
    EXPECT_EQ(out.client_order_id, 42u);

    ChannelMap other = ChannelMap::create(name_, 8, 2, 16);
    ASSERT_TRUE(a.shard(1).commands.try_push(c));
    EXPECT_TRUE(other.shard(1).commands.empty());
    EXPECT_EQ(ChannelMap::attach(name_).header().instance, 8u);
}

TEST(HeartbeatTest, StartsDeadAndExpires) {
    Heartbeat h;
    const uint64_t t = 5'000'000'000;
    EXPECT_FALSE(h.alive(t));
    h.beat(t);
    EXPECT_TRUE(h.alive(t + 900'000'000));
    EXPECT_FALSE(h.alive(t + 1'100'000'000));
}

// Regression: the old limiter threw away the time that did not make a whole token.
TEST(RateLimiterTest, AllowsTheConfiguredRate) {
    RateLimiter r(1000);
    uint64_t now = 1'000'000'000;
    int allowed = 0;
    for (int i = 0; i < 5000; ++i) allowed += r.allow(now);
    EXPECT_EQ(allowed, 1000);  // one second of burst
    allowed = 0;
    for (int i = 0; i < 100'000; ++i) allowed += r.allow(now += 100'000);  // 10 seconds
    EXPECT_NEAR(allowed, 10'000, 1);
}

TEST(HistogramTest, IsWithinOnePercentAndNeverTooLow) {
    Histogram h;
    for (uint64_t v = 1; v <= 100'000; ++v) h.record(v);
    for (const double q : {0.001, 0.5, 0.9, 0.99, 0.999}) {
        const double exact = q * 100'000;
        EXPECT_GE(static_cast<double>(h.quantile(q)), exact);
        EXPECT_LE(static_cast<double>(h.quantile(q)), exact * 1.01 + 1);
    }
    EXPECT_EQ(h.quantile(1.0), 100'000u);
}
