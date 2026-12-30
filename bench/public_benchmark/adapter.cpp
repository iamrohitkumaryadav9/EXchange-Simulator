// Lets github.com/flash1-dev/matching-engine-benchmark drive our OrderBook.
//
// The harness names orders by its own ids, so this keeps a table from its ids to
// ours. Everything else comes from the book itself, including the answers to the
// audit queries.

#include <vector>

#include "core/order_book.h"
#include "matching_engine_api.h"

using namespace exchange;

namespace {

// Harness prices are ticks from 0. Ours start at 1.
constexpr int64_t kShift = 1;
constexpr uint32_t kMaxOrders = 1u << 21;

const me_transport_t* g_transport;
void* g_sink;
OrderBook* g_book;
std::vector<uint64_t> g_our_id;  // by harness order id, 0 = never seen

struct Reporter {
    uint64_t seq;

    void send(uint8_t type, const Order& o, int64_t price, uint32_t qty) {
        me_report_t r{};
        r.type = type;
        r.side = static_cast<uint8_t>(o.side);
        r.sequence_number = seq;
        r.order_id = o.client_order_id;
        r.price_ticks = price - kShift;
        r.quantity = qty;
        push(r);
    }
    static void push(const me_report_t& r) {
        while (!g_transport->push(g_sink, &r)) __builtin_ia32_pause();
    }

    void on_accept(const Order& o) {
        g_our_id[o.client_order_id] = o.order_id;
        send(ME_ORDER_ACK, o, g_book->price_of(o), o.quantity);
    }
    void on_fill(const Order& taker, const Order& maker, uint32_t qty, int64_t price, uint64_t) {
        me_report_t r{};
        r.type = ME_TRADE;
        r.sequence_number = seq;
        r.order_id = maker.client_order_id;
        r.price_ticks = price - kShift;
        r.quantity = qty;
        r.maker_order_id = maker.client_order_id;
        r.taker_order_id = taker.client_order_id;
        push(r);
    }
    void on_rest(const Order&) {}
    void on_unlink(const Order&) {}
    void on_reduce(const Order&, uint32_t) {}
    void on_modify(const Order& o) {
        // The harness counts what is left. We count the total, filled part included.
        send(ME_MODIFY_ACK, o, g_book->price_of(o), o.leaves());
    }
    void on_done(const Order& o, Reason) {
        send(ME_CANCEL_ACK, o, g_book->price_of(o), o.leaves());
    }
};

const Order* find(uint64_t harness_id) {
    return harness_id < g_our_id.size() ? g_book->find(g_our_id[harness_id]) : nullptr;
}

void reject(uint8_t type, uint64_t seq, uint64_t id) {
    me_report_t r{};
    r.type = type;
    r.sequence_number = seq;
    r.order_id = id;
    Reporter::push(r);
}

}  // namespace

extern "C" {

void engine_init(uint64_t, const me_transport_t* transport, void* sink) {
    g_transport = transport;
    g_sink = sink;
    BookConfig c;
    c.tick = 1;
    c.min_price = kShift;
    c.max_price = kShift + (1 << 20);
    c.max_orders = kMaxOrders;
    c.prevent_self_trade = false;  // the workload has no accounts
    g_book = new OrderBook(c);
    g_our_id.assign(1 << 22, 0);
}
void engine_shutdown(void) {
    delete g_book;
}

void engine_on_new_order(const new_order_t* m) {
    if (m->order_id >= g_our_id.size()) g_our_id.resize(m->order_id * 2);
    Reporter r{m->sequence_number};
    g_book->add(
        {m->order_id, 0, static_cast<Side>(m->side), m->ioc ? TimeInForce::Ioc : TimeInForce::Gtc,
         m->price_ticks + kShift, m->quantity, true},
        r);
}
void engine_on_cancel(const cancel_t* m) {
    const Order* o = find(m->order_id);
    if (!o) return reject(ME_CANCEL_REJECT, m->sequence_number, m->order_id);
    Reporter r{m->sequence_number};
    g_book->cancel(*o, Reason::UserRequested, r);
}
void engine_on_modify(const modify_t* m) {
    const Order* o = find(m->order_id);
    if (!o) return reject(ME_MODIFY_REJECT, m->sequence_number, m->order_id);
    Reporter r{m->sequence_number};
    g_book->modify(*o, m->new_price_ticks + kShift, m->new_quantity + o->filled, r);
}
void engine_flush(void) {}

int64_t engine_query_best_bid(void) {
    return g_book->has_bid() ? g_book->best_bid() - kShift : INT64_MIN;
}
int64_t engine_query_best_ask(void) {
    return g_book->has_ask() ? g_book->best_ask() - kShift : INT64_MAX;
}
uint64_t engine_query_depth_at(int64_t price, uint8_t side) {
    return g_book->depth_at(static_cast<Side>(side), price + kShift);
}

}  // extern "C"
