#pragma once
// A deliberately simple exchange used to check the real one. It keeps orders in
// a sorted map of lists, looks orders up by scanning, and shares no code with
// src/core. Slow, but easy to check by reading.

#include <algorithm>
#include <cstdint>
#include <list>
#include <map>
#include <tuple>
#include <vector>

#include "common/types.h"

namespace exchange::test {

// The parts of an ExecReport that both sides can be compared on.
using Row = std::tuple<uint32_t /*account*/, uint64_t /*client id*/, ExecType, uint32_t /*qty*/,
                       int64_t /*price*/, uint32_t /*leaves*/, uint32_t /*cum*/, Reason>;

class ReferenceExchange {
public:
    ReferenceExchange(int64_t min, int64_t max, int64_t tick) : min_(min), max_(max), tick_(tick) {}

    std::vector<Row> submit(uint32_t account, uint64_t cid, Side side, OrderType type,
                            TimeInForce tif, int64_t price, uint32_t qty) {
        rows_.clear();
        const bool market = type == OrderType::Market;
        if (qty == 0) return fail(account, cid, qty, price, Reason::InvalidQuantity);
        if (market) price = side == Side::Buy ? max_ : min_;
        O o{account, cid, side, price, qty, 0};
        if (price < min_ || price > max_ || (price - min_) % tick_)
            return fail(account, cid, qty, price, Reason::InvalidPrice);
        row(o, ExecType::New, qty, price, qty);
        if (tif == TimeInForce::Fok && !can_fill(o)) {
            row(o, ExecType::Canceled, qty, price, 0, Reason::FokNotFillable);
            return rows_;
        }
        run(o, !market && tif == TimeInForce::Gtc);
        return rows_;
    }

    std::vector<Row> cancel(uint32_t account, uint64_t cid) {
        rows_.clear();
        O o;
        if (!take(account, cid, o)) return fail(account, 0, 0, 0, Reason::UnknownOrder);
        row(o, ExecType::Canceled, o.qty, o.price, 0, Reason::UserRequested);
        return rows_;
    }

    std::vector<Row> modify(uint32_t account, uint64_t cid, int64_t price, uint32_t qty) {
        rows_.clear();
        O* p = find(account, cid);
        if (!p) return fail(account, 0, qty, price, Reason::UnknownOrder);
        if (price < min_ || price > max_ || (price - min_) % tick_)
            return fail(account, 0, qty, price, Reason::InvalidPrice);
        if (qty <= p->filled) return cancel(account, cid);
        if (price == p->price && qty <= p->qty) {
            p->qty = qty;
            row(*p, ExecType::Modified, qty, price, p->left());
            return rows_;
        }
        O o;
        take(account, cid, o);
        o.price = price;
        o.qty = qty;
        row(o, ExecType::Modified, qty, price, o.left());
        run(o, true);
        return rows_;
    }

    // (client id, price, remaining) in priority order: bids, then asks.
    std::vector<std::tuple<uint64_t, int64_t, uint32_t>> snapshot() const {
        std::vector<std::tuple<uint64_t, int64_t, uint32_t>> v;
        for (auto it = bids_.rbegin(); it != bids_.rend(); ++it)
            for (const O& o : it->second) v.emplace_back(o.cid, o.price, o.left());
        for (const auto& [p, q] : asks_)
            for (const O& o : q) v.emplace_back(o.cid, o.price, o.left());
        return v;
    }

private:
    struct O {
        uint32_t account = 0;
        uint64_t cid = 0;
        Side side = Side::Buy;
        int64_t price = 0;
        uint32_t qty = 0;
        uint32_t filled = 0;
        uint32_t left() const { return qty - filled; }
    };
    using Book = std::map<int64_t, std::list<O>>;

    void row(const O& o, ExecType t, uint32_t qty, int64_t price, uint32_t leaves,
             Reason r = Reason::None) {
        rows_.emplace_back(o.account, o.cid, t, qty, price, leaves, o.filled, r);
    }
    std::vector<Row> fail(uint32_t a, uint64_t cid, uint32_t qty, int64_t price, Reason r) {
        return {Row{a, cid, ExecType::Rejected, qty, price, 0, 0, r}};
    }

    // Every order the taker could meet, best price first, oldest first.
    std::vector<O*> opponents(const O& t) {
        std::vector<O*> v;
        auto add = [&](std::list<O>& q) {
            for (O& o : q) v.push_back(&o);
        };
        if (t.side == Side::Buy) {
            for (auto& [p, q] : asks_)
                if (p <= t.price) add(q);
        } else {
            for (auto it = bids_.rbegin(); it != bids_.rend(); ++it)
                if (it->first >= t.price) add(it->second);
        }
        return v;
    }

    bool can_fill(const O& t) {
        uint64_t have = 0;
        for (O* m : opponents(t)) {
            if (m->account == t.account) return false;
            have += m->left();
            if (have >= t.left()) return true;
        }
        return false;
    }

    void run(O t, bool rests) {
        Reason stop = Reason::None;
        for (O* m : opponents(t)) {
            if (t.left() == 0) break;
            if (m->account == t.account) {
                stop = Reason::SelfTradePrevented;
                break;
            }
            const uint32_t q = std::min(t.left(), m->left());
            m->filled += q;
            t.filled += q;
            row(*m, m->left() ? ExecType::PartialFill : ExecType::Fill, q, m->price, m->left());
            row(t, t.left() ? ExecType::PartialFill : ExecType::Fill, q, m->price, t.left());
        }
        for (Book* b : {&bids_, &asks_})
            for (auto it = b->begin(); it != b->end();) {
                it->second.remove_if([](const O& o) { return o.left() == 0; });
                it = it->second.empty() ? b->erase(it) : std::next(it);
            }
        if (t.left() == 0) return;
        if (rests && stop == Reason::None)
            (t.side == Side::Buy ? bids_ : asks_)[t.price].push_back(t);
        else
            row(t, ExecType::Canceled, t.qty, t.price, 0,
                stop != Reason::None ? stop : Reason::NotFilledImmediately);
    }

    O* find(uint32_t account, uint64_t cid) {
        for (Book* b : {&bids_, &asks_})
            for (auto& [p, q] : *b)
                for (O& o : q)
                    if (o.cid == cid && o.account == account) return &o;
        return nullptr;
    }
    bool take(uint32_t account, uint64_t cid, O& out) {
        O* p = find(account, cid);
        if (!p) return false;
        out = *p;
        Book& b = out.side == Side::Buy ? bids_ : asks_;
        auto level = b.find(out.price);
        level->second.remove_if([&](const O& o) { return o.cid == cid; });
        if (level->second.empty()) b.erase(level);
        return true;
    }

    int64_t min_, max_, tick_;
    Book bids_, asks_;
    std::vector<Row> rows_;
};

}  // namespace exchange::test
