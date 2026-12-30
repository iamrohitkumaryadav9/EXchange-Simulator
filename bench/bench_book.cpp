// Time per operation on one order book, on one core and without any I/O.
//
// Each operation is timed on its own, so the tail is visible. The cost of reading
// the clock is included, and printed as the first line for comparison.

#include <cstdio>
#include <random>
#include <vector>

#include "client/histogram.h"
#include "common/system.h"
#include "core/order_book.h"

using namespace exchange;

namespace {

struct NoHandler {
    void on_accept(const Order& o) { id = o.order_id; }
    void on_fill(const Order&, const Order&, uint32_t, int64_t, uint64_t) {}
    void on_rest(const Order&) {}
    void on_unlink(const Order&) {}
    void on_reduce(const Order&, uint32_t) {}
    void on_modify(const Order&) {}
    void on_done(const Order&, Reason) {}
    uint64_t id = 0;
};

constexpr int kOps = 1'000'000;
constexpr int64_t kCent = kPriceScale / 100;

void print(const char* name, const Histogram& h) {
    std::printf("%-44s %7lu %7lu %7lu %7lu %9lu\n", name, h.quantile(0.5), h.quantile(0.9),
                h.quantile(0.99), h.quantile(0.999), h.max());
}

template <typename Fn>
void timed(Histogram& h, Fn&& fn) {
    const uint64_t t0 = mono_ns();
    fn();
    h.record(mono_ns() - t0);
}

BookConfig config() {
    BookConfig c;
    c.max_orders = 1 << 21;
    c.max_price = 200 * kPriceScale;
    return c;
}

OrderBook::NewOrder order(Side s, int64_t cents, uint32_t qty, uint32_t account = 1) {
    return {0, account, s, TimeInForce::Gtc, cents * kCent, qty, true};
}

}  // namespace

int main() {
    pin_thread(0, "bench");
    std::mt19937_64 rng(1);
    NoHandler h;
    std::printf("%-44s %7s %7s %7s %7s %9s\n", "nanoseconds", "p50", "p90", "p99", "p99.9", "max");
    {
        Histogram t;
        for (int i = 0; i < kOps; ++i) timed(t, [] {});
        print("(reading the clock)", t);
    }
    {
        OrderBook book(config());
        std::vector<uint64_t> ids;
        Histogram add, cancel;
        for (int i = 0; i < kOps; ++i) {
            const auto o = order(Side::Buy, 5'000 + static_cast<int64_t>(rng() % 1'000), 10);
            timed(add, [&] { book.add(o, h); });
            ids.push_back(h.id);
        }
        std::shuffle(ids.begin(), ids.end(), rng);
        for (const uint64_t id : ids)
            timed(cancel, [&] { book.cancel(*book.find(id), Reason::UserRequested, h); });
        print("add, 1M open orders on 1,000 levels", add);
        print("cancel in random order, 1M open orders", cancel);
    }
    {
        OrderBook book(config());
        Histogram t;
        for (int i = 0; i < kOps; ++i)
            book.add(order(Side::Sell, 10'000 + static_cast<int64_t>(rng() % 10), 10, 2), h);
        for (int i = 0; i < kOps; ++i) {
            const auto o = order(Side::Buy, 10'009, 10);
            timed(t, [&] { book.add(o, h); });
        }
        print("match one order against one", t);
    }
    {
        // The case that was slow before: the best level is emptied, and the next
        // one is far away.
        OrderBook book(config());
        book.add(order(Side::Sell, 20'000, 1, 2), h);
        Histogram t;
        for (int i = 0; i < 100'000; ++i) {
            book.add(order(Side::Sell, 5'000, 10, 2), h);
            const auto o = order(Side::Buy, 5'000, 10);
            timed(t, [&] { book.add(o, h); });
        }
        print("empty the best level, next is 15,000 away", t);
    }
    return 0;
}
