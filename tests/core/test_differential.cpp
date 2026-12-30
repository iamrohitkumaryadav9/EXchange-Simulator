// Random orders go to the real exchange and to the reference. Every report and
// the whole book must match after every message.

#include <gtest/gtest.h>

#include <cstdlib>
#include <cstring>
#include <random>
#include <unordered_map>

#include "helpers.h"
#include "reference_exchange.h"

using namespace exchange;
using namespace exchange::test;

namespace {

int env_int(const char* name, int fallback) {
    const char* v = std::getenv(name);
    return v ? std::atoi(v) : fallback;
}

void run_seed(uint32_t seed, int messages) {
    CoreConfig cfg = small_config();
    Exchange x(cfg);
    x.check_every = 50;
    ReferenceExchange ref(cfg.book.min_price, cfg.book.max_price, cfg.book.tick);
    std::mt19937 rng(seed);
    auto pick = [&](uint32_t n) { return static_cast<uint32_t>(rng() % n); };

    struct Known {
        uint32_t account;
        uint64_t cid, id;
    };
    std::vector<Known> known;  // includes orders that are already gone
    std::unordered_map<uint64_t, uint64_t> cid_of;

    for (int i = 0; i < messages; ++i) {
        // Seeds differ in how wide prices spread, from a tight book to a sparse one.
        const uint32_t spread = seed % 3 == 0 ? 5 : seed % 3 == 1 ? 40 : 9000;
        int64_t price = 100 * kDollar + (int64_t{pick(2 * spread + 1)} - spread) * kCent;
        if (pick(200) == 0) price += 1;              // off tick
        if (pick(200) == 0) price = 1000 * kDollar;  // out of range
        uint32_t qty = 1 + pick(20);
        if (pick(60) == 0) qty = 3000;  // a sweep through hundreds of orders
        if (pick(300) == 0) qty = 0;
        const uint32_t account = 1 + pick(6);
        const uint32_t op = pick(100);

        std::vector<Row> want;
        const std::vector<ExecReport>* got = nullptr;
        if (op < 62 || known.empty()) {
            const Side side = pick(2) ? Side::Buy : Side::Sell;
            const TimeInForce tif = op < 45   ? TimeInForce::Gtc
                                    : op < 52 ? TimeInForce::Ioc
                                              : TimeInForce::Fok;
            const OrderType type = pick(25) == 0 ? OrderType::Market : OrderType::Limit;
            got = &x.order(account, side, price, qty, tif, type);
            want = ref.submit(account, x.cid, side, type, tif, price, qty);
            if (got->at(0).exec_type == ExecType::New) {
                known.push_back({account, x.cid, got->at(0).order_id});
                cid_of[got->at(0).order_id] = x.cid;
            }
        } else {
            const Known k =
                known[known.size() - 1 -
                      pick(std::min<uint32_t>(400, static_cast<uint32_t>(known.size())))];
            const uint32_t who = pick(20) == 0 ? account : k.account;  // sometimes a stranger
            if (op < 82) {
                got = &x.cancel(who, k.id);
                want = ref.cancel(who, k.cid);
            } else if (qty != 0) {
                got = &x.modify(who, k.id, price, qty);
                want = ref.modify(who, k.cid, price, qty);
            } else {
                continue;
            }
        }

        std::vector<Row> rows;
        for (const ExecReport& r : *got)
            rows.emplace_back(r.account, r.client_order_id, r.exec_type, r.quantity, r.price,
                              r.leaves_qty, r.cum_qty, r.reason);
        ASSERT_EQ(rows, want) << "seed " << seed << " message " << i;

        std::vector<std::tuple<uint64_t, int64_t, uint32_t>> book;
        x.book().for_each([&](const Order& o) {
            book.emplace_back(o.client_order_id, x.book().price_of(o), o.leaves());
        });
        ASSERT_EQ(book, ref.snapshot()) << "seed " << seed << " message " << i;
    }
}

}  // namespace

// EXSIM_SEEDS and EXSIM_MESSAGES make it longer, for example a nightly run.
TEST(Differential, MatchesTheReferenceExchange) {
    const int seeds = env_int("EXSIM_SEEDS", 60), messages = env_int("EXSIM_MESSAGES", 3000);
    for (int s = 1; s <= seeds; ++s) {
        run_seed(static_cast<uint32_t>(s), messages);
        if (testing::Test::HasFatalFailure()) return;
    }
}

TEST(Determinism, SameCommandsGiveSameStateAndOutput) {
    std::mt19937 rng(7);
    std::vector<Command> log;
    Exchange live;
    size_t fills = 0;
    Recorder first;
    for (int i = 0; i < 20'000; ++i) {
        Command c;
        c.seq = static_cast<uint64_t>(i) + 1;
        c.timestamp_ns = rng();
        c.type = static_cast<CommandType>(1 + rng() % 3);
        c.client_order_id = c.seq;
        c.order_id =
            first.reports.empty() ? 0 : first.reports[rng() % first.reports.size()].order_id;
        c.account = static_cast<uint32_t>(rng() % 17);  // 16 is out of range
        c.symbol = static_cast<uint32_t>(rng() % 5);    // 4 is out of range
        c.side = rng() % 2 ? Side::Buy : Side::Sell;
        c.tif = static_cast<TimeInForce>(rng() % 3);
        c.price = (9'990 + static_cast<int64_t>(rng() % 20)) * kCent;
        c.quantity = static_cast<uint32_t>(rng() % 50);
        log.push_back(c);
        live.core.process(c, first);
    }
    for (const auto& r : first.reports) fills += r.trade_id != 0;
    ASSERT_GT(fills, 1000u) << "a replay test with no trades would prove nothing";

    ShardCore again(small_config());
    Recorder second;
    for (const Command& c : log) again.process(c, second);
    EXPECT_EQ(again.digest(), live.core.digest());
    ASSERT_EQ(second.reports.size(), first.reports.size());
    EXPECT_EQ(std::memcmp(second.reports.data(), first.reports.data(),
                          first.reports.size() * sizeof(ExecReport)),
              0);
    ASSERT_EQ(second.md.size(), first.md.size());
    EXPECT_EQ(std::memcmp(second.md.data(), first.md.data(), first.md.size() * sizeof(MdEvent)), 0);
}
