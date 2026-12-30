// A real exchange feeds a client through a network that loses, repeats and
// reorders packets. When the client says it is in sync, its books must be equal
// to the exchange's.

#include <gtest/gtest.h>

#include <deque>
#include <random>

#include "core/shard_core.h"
#include "marketdata/feed_handler.h"

using namespace exchange;

namespace {

constexpr const char* kSession = "0000000100";

CoreConfig config() {
    CoreConfig c;
    c.num_symbols = 3;
    c.max_accounts = 8;
    c.book.max_orders = 1 << 14;
    return c;
}

struct Venue {
    explicit Venue(uint32_t seed) : rng(seed), core(config()) {}

    void trade(int n) {
        for (int i = 0; i < n; ++i) {
            Command c;
            c.client_order_id = ++count;
            c.account = static_cast<uint32_t>(rng() % 8);
            c.symbol = static_cast<uint32_t>(rng() % 3);
            const uint64_t dice = rng() % 10;
            c.type = dice < 6 || ids.empty() ? CommandType::New
                     : dice < 8              ? CommandType::Cancel
                                             : CommandType::Modify;
            if (c.type != CommandType::New) {
                const auto& known = ids[rng() % ids.size()];
                c.account = known.account;
                c.symbol = known.symbol;
                c.order_id = known.order_id;
            }
            c.side = rng() % 2 ? Side::Buy : Side::Sell;
            c.price = (10'000 + static_cast<int64_t>(rng() % 31) - 15) * (kPriceScale / 100);
            c.quantity = 1 + static_cast<uint32_t>(rng() % 50);
            core.process(c, *this);
        }
    }
    void report(const ExecReport& r) {
        if (r.exec_type == ExecType::New) ids.push_back(r);
    }
    void market_data(const MdEvent& e) { log.push_back(e); }

    std::vector<uint8_t> packet(uint64_t first, size_t n) const {
        PacketBuilder p(kSession, first);
        for (uint64_t s = first; s < first + n && s <= log.size() && !p.full(); ++s)
            p.add(log[s - 1]);
        return p.finish();
    }

    // What the snapshot service would send now.
    struct Snapshot {
        SnapshotHeader header{};
        std::vector<MdEvent> orders;
    };
    Snapshot snapshot() {
        for (; snapshot_at < log.size(); ++snapshot_at) EXPECT_TRUE(server.apply(log[snapshot_at]));
        Snapshot s;
        std::memcpy(s.header.session, kSession, sizeof s.header.session);
        s.header.next_sequence = log.size() + 1;
        server.for_each([&](const MdEvent& e) { s.orders.push_back(e); });
        return s;
    }

    std::mt19937_64 rng;
    ShardCore core;
    BookBuilder server;
    size_t snapshot_at = 0;
    std::vector<ExecReport> ids;
    std::vector<MdEvent> log;  // log[i] has sequence number i + 1
    uint64_t count = 0;
};

void expect_same_books(const Venue& v, const FeedHandler& f) {
    ASSERT_EQ(f.next_sequence(), v.log.size() + 1);
    for (const auto& [symbol, digest] : f.books().digests())
        ASSERT_EQ(digest, v.core.book(symbol)->digest()) << "symbol " << symbol;
}

}  // namespace

TEST(Feed, RecoversFromLossDuplicatesAndReordering) {
    uint64_t snapshots = 0;
    for (uint32_t seed = 1; seed <= 20; ++seed) {
        Venue venue(seed);
        std::mt19937 net(seed);
        std::deque<std::vector<uint8_t>> wire;
        FeedHandler::Requests r;
        // The recovery service uses the same bad network.
        r.retransmit = [&](const std::string& s, uint64_t first, uint16_t n) {
            ASSERT_EQ(s, kSession);
            for (uint64_t q = first; q < first + n; q += kEventsPerPacket)
                if (net() % 4) wire.push_back(venue.packet(q, first + n - q));
        };
        bool want_snapshot = false;
        r.snapshot = [&] { want_snapshot = true; };
        FeedHandler feed(r);

        uint64_t now = 0, sent = 1;
        int compared = 0;
        for (int round = 0; round < 1500; ++round) {
            now += 30'000'000;
            if (round < 1000) venue.trade(5);
            while (sent <= venue.log.size()) {
                const size_t n = 1 + net() % 8;
                auto p = venue.packet(sent, n);
                sent += std::min<uint64_t>(n, venue.log.size() + 1 - sent);
                if (net() % 10 == 0) continue;           // lost
                if (net() % 10 == 0) wire.push_back(p);  // sent twice
                if (net() % 10 == 0)
                    wire.push_front(p);  // overtakes others
                else
                    wire.push_back(p);
            }
            if (net() % 3 == 0) wire.push_back(venue.packet(sent, 0));  // heartbeat
            for (size_t left = net() % 40; left-- && !wire.empty(); wire.pop_front()) {
                const auto p = wire.front();
                feed.on_packet(p.data(), p.size(), now);
            }
            feed.on_timer(now);
            if (want_snapshot) {
                const auto s = venue.snapshot();
                feed.on_snapshot(s.header, s.orders, now);
            }
            want_snapshot = false;
            if (feed.in_sync() && feed.next_sequence() == venue.log.size() + 1) {
                expect_same_books(venue, feed);
                ++compared;
            }
        }
        ASSERT_TRUE(feed.in_sync()) << "seed " << seed;
        expect_same_books(venue, feed);
        EXPECT_GT(feed.stats().gaps, 10u);
        EXPECT_GT(compared, 10);
        EXPECT_GT(feed.stats().retransmits, 10u);
        snapshots += feed.stats().snapshots;
    }
    EXPECT_GT(snapshots, 0u) << "the snapshot path was never used";
}

TEST(Feed, LateJoinerStartsFromASnapshot) {
    Venue venue(5);
    venue.trade(60'000);
    ASSERT_GT(venue.log.size(), 20'000u);
    bool asked = false;
    FeedHandler::Requests r;
    r.retransmit = [](const std::string&, uint64_t, uint16_t) { FAIL() << "too far behind"; };
    r.snapshot = [&] { asked = true; };
    FeedHandler feed(r);

    const auto beat = venue.packet(venue.log.size() + 1, 0);
    feed.on_packet(beat.data(), beat.size(), 1);
    ASSERT_TRUE(asked);
    EXPECT_FALSE(feed.in_sync());

    // Trading goes on while the snapshot travels.
    const auto snapshot = venue.snapshot();
    const uint64_t before = venue.log.size() + 1;
    venue.trade(5);
    const auto live = venue.packet(before, 100);
    feed.on_packet(live.data(), live.size(), 2);
    feed.on_snapshot(snapshot.header, snapshot.orders, 3);
    EXPECT_TRUE(feed.in_sync());
    expect_same_books(venue, feed);
}

TEST(Feed, ANewSessionStartsClean) {
    Venue venue(9);
    venue.trade(50);
    FeedHandler feed({[](const std::string&, uint64_t, uint16_t) {}, [] {}});
    auto p = venue.packet(1, 10);
    feed.on_packet(p.data(), p.size(), 1);
    EXPECT_EQ(feed.next_sequence(), 11u);
    p[0] = 'F';  // another session name
    feed.on_packet(p.data(), p.size(), 2);
    EXPECT_EQ(feed.next_sequence(), 11u);
    EXPECT_EQ(feed.stats().applied, 20u);
}

TEST(Feed, IgnoresMalformedPackets) {
    Venue venue(2);
    venue.trade(20);
    FeedHandler feed({[](const std::string&, uint64_t, uint16_t) {}, [] {}});
    const auto p = venue.packet(1, 5);
    for (size_t n = 0; n < p.size(); ++n) {
        const std::vector<uint8_t> cut(p.begin(), p.begin() + static_cast<ptrdiff_t>(n));
        feed.on_packet(cut.data(), cut.size(), 1);
    }
    EXPECT_EQ(feed.stats().applied, 0u);
    feed.on_packet(p.data(), p.size(), 1);
    EXPECT_EQ(feed.stats().applied, 5u);
}
