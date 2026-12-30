#pragma once
#include <vector>

#include "core/shard_core.h"

namespace exchange::test {

inline constexpr int64_t kDollar = kPriceScale;
inline constexpr int64_t kCent = kPriceScale / 100;

struct Recorder {
    std::vector<ExecReport> reports;
    std::vector<MdEvent> md;
    void report(const ExecReport& r) { reports.push_back(r); }
    void market_data(const MdEvent& e) { md.push_back(e); }
    void clear() {
        reports.clear();
        md.clear();
    }
};

inline CoreConfig small_config() {
    CoreConfig c;
    c.num_symbols = 4;
    c.max_accounts = 16;
    c.book.min_price = kCent;
    c.book.max_price = 200 * kDollar;
    c.book.tick = kCent;
    c.book.max_orders = 4096;
    return c;
}

// Drives a ShardCore the way a trader would.
struct Exchange {
    explicit Exchange(const CoreConfig& c = small_config()) : core(c) {}

    const std::vector<ExecReport>& send(Command c) {
        out.clear();
        c.seq = ++seq;
        c.timestamp_ns = seq;
        core.process(c, out);
        if (seq % check_every == 0) core.check_invariants();
        return out.reports;
    }
    const std::vector<ExecReport>& order(uint32_t account, Side side, int64_t price, uint32_t qty,
                                         TimeInForce tif = TimeInForce::Gtc,
                                         OrderType type = OrderType::Limit) {
        Command c;
        c.type = CommandType::New;
        c.client_order_id = ++cid;
        c.account = account;
        c.symbol = symbol;
        c.side = side;
        c.price = price;
        c.quantity = qty;
        c.tif = tif;
        c.order_type = type;
        return send(c);
    }
    // Places an order and returns its exchange id.
    uint64_t rest(uint32_t account, Side side, int64_t price, uint32_t qty) {
        return order(account, side, price, qty).at(0).order_id;
    }
    const std::vector<ExecReport>& cancel(uint32_t account, uint64_t id) {
        Command c;
        c.type = CommandType::Cancel;
        c.account = account;
        c.symbol = symbol;
        c.order_id = id;
        return send(c);
    }
    const std::vector<ExecReport>& modify(uint32_t account, uint64_t id, int64_t price,
                                          uint32_t qty) {
        Command c;
        c.type = CommandType::Modify;
        c.account = account;
        c.symbol = symbol;
        c.order_id = id;
        c.price = price;
        c.quantity = qty;
        return send(c);
    }
    const OrderBook& book() const { return *core.book(symbol); }

    ShardCore core;
    Recorder out;
    uint32_t symbol = 1;
    uint64_t seq = 0, cid = 0;
    uint64_t check_every = 1;  // the full check is slow, so long runs do it less often
};

}  // namespace exchange::test
