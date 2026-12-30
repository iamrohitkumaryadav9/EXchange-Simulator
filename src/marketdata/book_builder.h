#pragma once
// Rebuilds the books of one shard from its market data. The publisher uses it to
// answer snapshot requests, and clients use it to follow the market.
//
// It uses standard containers and shares no code with the matching engine's book,
// so equal digests mean that two separate implementations agree.

#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <unordered_map>

#include "common/digest.h"
#include "marketdata/md_event.h"

namespace exchange {

class BookBuilder {
public:
    // Returns false if the event does not fit the book. That means events were
    // lost, and the book must not be trusted any more.
    [[nodiscard]] bool apply(const MdEvent& e) {
        Book& b = books_[e.symbol];
        if (e.type == MdType::Add) {
            if (e.quantity == 0 || b.where.contains(e.order_id)) return false;
            Queue& q = b.side[static_cast<int>(e.side)][e.price];
            q.push_back({e.order_id, e.quantity});
            b.where[e.order_id] = {e.side, e.price, std::prev(q.end())};
            return true;
        }
        const auto it = b.where.find(e.order_id);
        if (it == b.where.end()) return false;
        uint32_t& left = it->second.at->quantity;
        switch (e.type) {
            case MdType::Execute:
                if (e.quantity > left) return false;
                left -= e.quantity;
                break;
            case MdType::Reduce:
                if (e.quantity >= left) return false;
                left -= e.quantity;
                break;
            case MdType::Delete:
                left = 0;
                break;
            default:
                return false;
        }
        if (left == 0) erase(b, it);
        return true;
    }

    // Visits orders as Add events: bids then asks, best price first, oldest first.
    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (const auto& [symbol, b] : books_) {
            const auto visit = [&](Side s, const auto& level) {
                for (const Resting& r : level.second) {
                    MdEvent e;
                    e.order_id = r.order_id;
                    e.price = level.first;
                    e.symbol = symbol;
                    e.quantity = r.quantity;
                    e.side = s;
                    fn(e);
                }
            };
            const auto& bids = b.side[static_cast<int>(Side::Buy)];
            for (auto it = bids.rbegin(); it != bids.rend(); ++it) visit(Side::Buy, *it);
            for (const auto& level : b.side[static_cast<int>(Side::Sell)]) visit(Side::Sell, level);
        }
    }

    // symbol -> digest. Equal to OrderBook::digest() for the same book.
    [[nodiscard]] std::map<uint32_t, uint64_t> digests() const {
        std::map<uint32_t, Digest> d;
        for (const auto& [symbol, b] : books_) d[symbol];
        for_each([&](const MdEvent& e) {
            Digest& x = d[e.symbol];
            x.add(e.order_id);
            x.add(static_cast<uint64_t>(e.price));
            x.add((uint64_t{e.quantity} << 1) | static_cast<uint64_t>(e.side));
        });
        std::map<uint32_t, uint64_t> out;
        for (const auto& [symbol, x] : d) out[symbol] = x.value();
        return out;
    }

    [[nodiscard]] size_t open_orders() const {
        size_t n = 0;
        for (const auto& [symbol, b] : books_) n += b.where.size();
        return n;
    }
    void clear() { books_.clear(); }

private:
    struct Resting {
        uint64_t order_id;
        uint32_t quantity;
    };
    using Queue = std::list<Resting>;
    struct Place {
        Side side;
        int64_t price;
        Queue::iterator at;
    };
    struct Book {
        std::map<int64_t, Queue> side[2];
        std::unordered_map<uint64_t, Place> where;
    };

    static void erase(Book& b, std::unordered_map<uint64_t, Place>::iterator it) {
        auto& levels = b.side[static_cast<int>(it->second.side)];
        const auto level = levels.find(it->second.price);
        level->second.erase(it->second.at);
        if (level->second.empty()) levels.erase(level);
        b.where.erase(it);
    }

    std::map<uint32_t, Book> books_;
};

}  // namespace exchange
