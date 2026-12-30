#pragma once
// ShardCore: every rule of the exchange for one shard's symbols, and no I/O.
//
// process(command, sink) is deterministic. Given the same commands in the same
// order, it makes the same state, the same reports and the same market data. It
// reads no clock, uses no randomness and starts no thread. Live trading, crash
// recovery and the tests all run this same code.
//
// The sink needs two functions:
//   void report(const ExecReport&);
//   void market_data(const MdEvent&);

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <vector>

#include "common/digest.h"
#include "common/huge_array.h"
#include "common/types.h"
#include "core/order_book.h"
#include "marketdata/md_event.h"

namespace exchange {

struct RiskLimits {
    uint32_t max_order_quantity = 1'000'000;
    // Largest long or short position per account and symbol, counting open
    // orders as if they had already filled.
    int64_t max_position = 100'000'000;
    // How far a price may be from the last trade, in basis points. 0 = no band.
    // It starts to apply after the first trade.
    uint32_t price_band_bps = 0;
};

struct CoreConfig {
    uint32_t shard = 0;
    uint32_t num_shards = 1;
    uint32_t num_symbols = 16;  // symbols are 0 .. num_symbols-1
    uint32_t max_accounts = 1024;
    BookConfig book;  // .symbol is filled in per book
    RiskLimits risk;

    // The one place that decides which shard owns a symbol.
    [[nodiscard]] static uint32_t shard_of(uint32_t symbol, uint32_t num_shards) noexcept {
        return symbol % num_shards;
    }

    // Changes whenever a setting that affects results changes. The journal stores
    // it, so a journal cannot be replayed under different rules by mistake.
    [[nodiscard]] uint64_t fingerprint() const noexcept {
        Digest d;
        for (uint64_t v :
             {uint64_t{1} /* version of the rules */, uint64_t{shard}, uint64_t{num_shards},
              uint64_t{num_symbols}, uint64_t{max_accounts}, static_cast<uint64_t>(book.min_price),
              static_cast<uint64_t>(book.max_price), static_cast<uint64_t>(book.tick),
              uint64_t{book.max_orders}, uint64_t{book.prevent_self_trade},
              uint64_t{risk.max_order_quantity}, static_cast<uint64_t>(risk.max_position),
              uint64_t{risk.price_band_bps}})
            d.add(v);
        return d.value();
    }
};

class ShardCore {
public:
    explicit ShardCore(const CoreConfig& cfg)
        : cfg_(cfg),
          books_(cfg.num_symbols),
          last_price_(cfg.num_symbols, 0),
          exposure_(size_t{cfg.num_symbols} * cfg.max_accounts) {
        if (cfg.num_shards == 0 || cfg.shard >= cfg.num_shards)
            throw std::invalid_argument("bad shard number");
        for (uint32_t s = 0; s < cfg.num_symbols; ++s) {
            if (CoreConfig::shard_of(s, cfg.num_shards) != cfg.shard) continue;
            BookConfig b = cfg.book;
            b.symbol = s;
            books_[s] = std::make_unique<OrderBook>(b);
        }
    }

    template <typename Sink>
    void process(const Command& c, Sink& sink) {
        if (c.symbol >= cfg_.num_symbols || !books_[c.symbol]) [[unlikely]]
            return reject(c, Reason::UnknownSymbol, sink);
        if (c.account >= cfg_.max_accounts) [[unlikely]]
            return reject(c, Reason::InvalidField, sink);
        switch (c.type) {
            case CommandType::New:
                return on_new(c, sink);
            case CommandType::Cancel:
                return on_cancel(c, sink);
            case CommandType::Modify:
                return on_modify(c, sink);
        }
        reject(c, Reason::InvalidField, sink);
    }

    // The report that tells a client its command was refused.
    [[nodiscard]] static ExecReport rejection(const Command& c, Reason why) noexcept {
        ExecReport r;
        r.client_order_id = c.client_order_id;
        r.order_id = c.order_id;
        r.timestamp_ns = c.timestamp_ns;
        r.price = c.price;
        r.account = c.account;
        r.symbol = c.symbol;
        r.quantity = c.quantity;
        r.exec_type = ExecType::Rejected;
        r.side = c.side;
        r.reason = why;
        return r;
    }

    [[nodiscard]] const OrderBook* book(uint32_t symbol) const noexcept {
        return symbol < books_.size() ? books_[symbol].get() : nullptr;
    }
    [[nodiscard]] int64_t position(uint32_t account, uint32_t symbol) const noexcept {
        return exposure_[index(account, symbol)].position;
    }
    [[nodiscard]] const CoreConfig& config() const noexcept { return cfg_; }

    // Covers all state that can affect a future result.
    [[nodiscard]] uint64_t digest() const {
        Digest d;
        for (uint32_t s = 0; s < cfg_.num_symbols; ++s) {
            if (!books_[s]) continue;
            d.add(books_[s]->digest());
            d.add(books_[s]->serial());
            d.add(books_[s]->last_trade_id());
            d.add(static_cast<uint64_t>(last_price_[s]));
        }
        for (size_t i = 0; i < exposure_.size(); ++i) {
            const Exposure& e = exposure_[i];
            if (!e.position && !e.open_buy && !e.open_sell) continue;
            d.add(i);
            d.add(static_cast<uint64_t>(e.position));
            d.add(static_cast<uint64_t>(e.open_buy));
            d.add(static_cast<uint64_t>(e.open_sell));
        }
        return d.value();
    }

    void check_invariants() const {
        std::vector<Exposure> open(exposure_.size());
        for (const auto& b : books_) {
            if (!b) continue;
            b->check_invariants();
            b->for_each([&](const Order& o) {
                Exposure& e = open[index(o.account, b->config().symbol)];
                (o.side == Side::Buy ? e.open_buy : e.open_sell) += o.leaves();
            });
        }
        for (size_t i = 0; i < open.size(); ++i)
            if (open[i].open_buy != exposure_[i].open_buy ||
                open[i].open_sell != exposure_[i].open_sell)
                throw std::logic_error("risk: open quantity does not match the book");
    }

private:
    struct Exposure {
        int64_t position = 0;
        int64_t open_buy = 0;
        int64_t open_sell = 0;
    };

    size_t index(uint32_t account, uint32_t symbol) const noexcept {
        return size_t{symbol} * cfg_.max_accounts + account;
    }

    // Turns book callbacks into reports, market data and risk updates.
    template <typename Sink>
    struct Handler {
        ShardCore& core;
        const Command& cmd;
        const OrderBook& book;
        Sink& sink;

        Exposure& exposure(const Order& o) {
            return core.exposure_[core.index(o.account, cmd.symbol)];
        }
        void add_open(const Order& o, int64_t qty) {
            Exposure& e = exposure(o);
            (o.side == Side::Buy ? e.open_buy : e.open_sell) += qty;
        }
        void report(const Order& o, ExecType t, uint32_t qty, int64_t price, uint32_t leaves,
                    Reason why = Reason::None, uint64_t trade = 0) {
            ExecReport r;
            r.client_order_id = o.client_order_id;
            r.order_id = o.order_id;
            r.trade_id = trade;
            r.timestamp_ns = cmd.timestamp_ns;
            r.price = price;
            r.account = o.account;
            r.symbol = cmd.symbol;
            r.quantity = qty;
            r.leaves_qty = leaves;
            r.cum_qty = o.filled;
            r.exec_type = t;
            r.side = o.side;
            r.reason = why;
            sink.report(r);
        }
        void publish(MdType t, const Order& o, uint32_t qty, int64_t price = 0,
                     uint64_t trade = 0) {
            MdEvent e;
            e.order_id = o.order_id;
            e.price = price;
            e.trade_id = trade;
            e.timestamp_ns = cmd.timestamp_ns;
            e.symbol = cmd.symbol;
            e.quantity = qty;
            e.type = t;
            e.side = o.side;
            sink.market_data(e);
        }

        void on_accept(const Order& o) {
            add_open(o, o.quantity);
            report(o, ExecType::New, o.quantity, book.price_of(o), o.leaves());
        }
        void on_fill(const Order& taker, const Order& maker, uint32_t qty, int64_t price,
                     uint64_t trade) {
            // Both sides are told, the resting side first.
            for (const Order* o : {&maker, &taker}) {
                Exposure& e = exposure(*o);
                (o->side == Side::Buy ? e.open_buy : e.open_sell) -= qty;
                e.position += o->side == Side::Buy ? int64_t{qty} : -int64_t{qty};
                report(*o, o->leaves() ? ExecType::PartialFill : ExecType::Fill, qty, price,
                       o->leaves(), Reason::None, trade);
            }
            publish(MdType::Execute, maker, qty, 0, trade);
            core.last_price_[cmd.symbol] = price;
        }
        void on_rest(const Order& o) { publish(MdType::Add, o, o.leaves(), book.price_of(o)); }
        void on_unlink(const Order& o) { publish(MdType::Delete, o, 0); }
        void on_reduce(const Order& o, uint32_t by) { publish(MdType::Reduce, o, by); }
        void on_modify(const Order& o) {
            report(o, ExecType::Modified, o.quantity, book.price_of(o), o.leaves());
        }
        void on_done(const Order& o, Reason why) {
            add_open(o, -int64_t{o.leaves()});
            report(o, ExecType::Canceled, o.quantity, book.price_of(o), 0, why);
        }
    };

    template <typename Sink>
    void reject(const Command& c, Reason why, Sink& sink) {
        sink.report(rejection(c, why));
    }

    static bool known_enums(const Command& c) noexcept {
        return c.side <= Side::Sell && c.order_type <= OrderType::Market &&
               c.tif <= TimeInForce::Fok;
    }

    // Lowest and highest price allowed by the band.
    struct Band {
        int64_t low, high;
    };
    Band band(uint32_t symbol) const noexcept {
        const int64_t last = last_price_[symbol];
        if (cfg_.risk.price_band_bps == 0 || last == 0) return {INT64_MIN, INT64_MAX};
        const int64_t width = last / 10'000 * cfg_.risk.price_band_bps;
        return {last - width, last + width};
    }

    // Would `extra` more open quantity on this side break the position limit?
    bool over_limit(uint32_t account, uint32_t symbol, Side side, int64_t extra) const noexcept {
        const Exposure& e = exposure_[index(account, symbol)];
        const int64_t worst =
            side == Side::Buy ? e.position + e.open_buy + extra : -e.position + e.open_sell + extra;
        return worst > cfg_.risk.max_position;
    }

    template <typename Sink>
    void on_new(const Command& c, Sink& sink) {
        OrderBook& book = *books_[c.symbol];
        if (!known_enums(c)) return reject(c, Reason::InvalidField, sink);
        if (c.quantity == 0) return reject(c, Reason::InvalidQuantity, sink);
        if (c.quantity > cfg_.risk.max_order_quantity)
            return reject(c, Reason::OrderTooLarge, sink);

        const Band b = band(c.symbol);
        int64_t limit = c.price;
        if (c.order_type == OrderType::Market) {
            limit = protection_price(book.config(), c.side, b);
        } else {
            if (!book.valid_price(c.price)) return reject(c, Reason::InvalidPrice, sink);
            if (c.price < b.low || c.price > b.high)
                return reject(c, Reason::PriceOutsideBand, sink);
        }
        if (over_limit(c.account, c.symbol, c.side, c.quantity))
            return reject(c, Reason::PositionLimit, sink);

        Handler<Sink> h{*this, c, book, sink};
        if (!book.add({c.client_order_id, c.account, c.side, c.tif, limit, c.quantity,
                       c.order_type == OrderType::Limit},
                      h))
            reject(c, Reason::BookFull, sink);
    }

    // A market order is a limit order at the worst price it may trade at.
    static int64_t protection_price(const BookConfig& k, Side side, const Band& b) noexcept {
        if (side == Side::Buy) {
            const int64_t high = std::min(b.high, k.max_price);
            return high - (high - k.min_price) % k.tick;
        }
        const int64_t low = std::max(b.low, k.min_price);
        const int64_t past = (low - k.min_price) % k.tick;
        return past ? low + k.tick - past : low;
    }

    template <typename Sink>
    void on_cancel(const Command& c, Sink& sink) {
        OrderBook& book = *books_[c.symbol];
        const Order* o = book.find(c.order_id);
        // The same answer for "no such order" and "not yours", so nobody can use
        // cancels to find out which ids are live.
        if (!o || o->account != c.account) return reject(c, Reason::UnknownOrder, sink);
        Handler<Sink> h{*this, c, book, sink};
        book.cancel(*o, Reason::UserRequested, h);
    }

    template <typename Sink>
    void on_modify(const Command& c, Sink& sink) {
        OrderBook& book = *books_[c.symbol];
        const Order* o = book.find(c.order_id);
        if (!o || o->account != c.account) return reject(c, Reason::UnknownOrder, sink);
        if (c.quantity == 0) return reject(c, Reason::InvalidQuantity, sink);
        if (c.quantity > cfg_.risk.max_order_quantity)
            return reject(c, Reason::OrderTooLarge, sink);
        if (!book.valid_price(c.price)) return reject(c, Reason::InvalidPrice, sink);
        const bool reprice = c.price != book.price_of(*o);
        const Band b = band(c.symbol);
        if (reprice && (c.price < b.low || c.price > b.high))
            return reject(c, Reason::PriceOutsideBand, sink);
        const int64_t extra = int64_t{c.quantity} - int64_t{o->quantity};
        if (extra > 0 && over_limit(c.account, c.symbol, o->side, extra))
            return reject(c, Reason::PositionLimit, sink);

        if (c.quantity > o->filled) {  // otherwise it becomes a cancel, see OrderBook::modify
            Exposure& e = exposure_[index(o->account, c.symbol)];
            (o->side == Side::Buy ? e.open_buy : e.open_sell) += extra;
        }
        Handler<Sink> h{*this, c, book, sink};
        book.modify(*o, c.price, c.quantity, h);
    }

    CoreConfig cfg_;
    std::vector<std::unique_ptr<OrderBook>> books_;
    std::vector<int64_t> last_price_;
    HugeArray<Exposure> exposure_;
};

}  // namespace exchange
