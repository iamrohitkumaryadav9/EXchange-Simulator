// Load generator that sends at a fixed rate (open loop).
//
// Request number i is due at start + i / rate, whatever the exchange is doing. Its
// latency counts from the time it was due, not from the time it was really sent.
// So if the exchange stalls for 10 ms, every request that should have gone out in
// those 10 ms is measured as slow. A client that waits for each answer before it
// sends the next would record only one slow request (coordinated omission).
//
// Only answered requests count as throughput.

#include <sys/epoll.h>

#include <cinttypes>
#include <map>
#include <random>
#include <vector>

#include "client/histogram.h"
#include "common/net.h"
#include "common/system.h"
#include "protocol/wire.h"

using namespace exchange;

namespace {

constexpr const char* kUsage = R"(load_gen [options]
  --host IP          (default: 127.0.0.1)
  --port N           (default: 9001)
  --rate N           requests per second (default: 10000)
  --seconds N        (default: 5)
  --clients N        connections, each with its own account (default: 4)
  --first-account N  (default: 0)
  --symbols N        use symbols 0..N-1 (default: 1)
  --seed N           (default: 1)
  --csv              print one CSV line: offered,answered/s,p50,p90,p99,p99.9,max (us)
)";

struct OrderState {
    uint64_t due_ns = 0;  // when the request now in flight was due, 0 = none
    uint64_t order_id = 0;
    uint32_t symbol = 0;
    bool open = false;
};

struct Client {
    net::Socket socket;
    std::vector<uint8_t> out, in = std::vector<uint8_t>(1 << 18);
    size_t in_used = 0;
    std::vector<OrderState> orders;     // by client_order_id
    std::vector<uint64_t> cancellable;  // client_order_ids that were accepted
};

class LoadGen {
public:
    LoadGen(uint64_t seed, uint32_t symbols) : rng_(seed), symbols_(symbols) {}

    void connect(const std::string& host, uint16_t port, uint32_t clients, uint32_t account) {
        epoll_ = net::Socket(::epoll_create1(EPOLL_CLOEXEC));
        net::check(epoll_.fd() >= 0, "epoll_create1");
        for (uint32_t i = 0; i < clients; ++i) {
            Client& c = clients_.emplace_back();
            c.socket = net::tcp_connect(host, port);
            auto logon = wire::make<wire::Logon>(wire::Type::Logon);
            logon.account = account + i;
            net::check(::send(c.socket.fd(), &logon, sizeof logon, 0) == sizeof logon, "send");
            wire::LogonAck ack;
            net::check(::recv(c.socket.fd(), &ack, sizeof ack, MSG_WAITALL) == sizeof ack, "recv");
            if (!ack.accepted)
                throw std::runtime_error("logon refused, reason " +
                                         std::to_string(static_cast<int>(ack.reason)));
            net::set_nonblocking(c.socket);
            epoll_event e{};
            e.events = EPOLLIN;
            e.data.u32 = i;
            net::check(::epoll_ctl(epoll_.fd(), EPOLL_CTL_ADD, c.socket.fd(), &e) == 0, "epoll");
        }
    }

    void run(uint64_t rate, uint64_t seconds) {
        const uint64_t total = rate * seconds;
        const uint64_t start = mono_ns() + 10'000'000;
        const auto due = [&](uint64_t i) {
            return start + i / rate * 1'000'000'000 + i % rate * 1'000'000'000 / rate;
        };
        while (sent_ < total) {
            const uint64_t now = mono_ns();
            for (int burst = 0; burst < 64 && sent_ < total && due(sent_) <= now; ++burst) {
                request(clients_[sent_ % clients_.size()], due(sent_));
                ++sent_;
            }
            flush_all();
            receive();
        }
        const uint64_t give_up = mono_ns() + 5'000'000'000;
        while (in_flight_ > 0 && mono_ns() < give_up) {
            flush_all();
            receive();
        }
        elapsed_s_ = static_cast<double>(last_answer_ns_ - start) / 1e9;
    }

    void print(uint64_t rate, bool csv) const {
        const auto us = [&](double q) { return static_cast<double>(latency_.quantile(q)) / 1e3; };
        const double max = static_cast<double>(latency_.max()) / 1e3;
        const double per_s = static_cast<double>(latency_.total()) / elapsed_s_;
        if (csv) {
            std::printf("%" PRIu64 ",%.0f,%.1f,%.1f,%.1f,%.1f,%.1f\n", rate, per_s, us(0.5),
                        us(0.9), us(0.99), us(0.999), max);
            return;
        }
        std::printf("offered    %" PRIu64 " requests/s\n", rate);
        std::printf("sent       %" PRIu64 "\n", sent_);
        std::printf("answered   %" PRIu64 " (%.0f/s), not answered %" PRIu64 "\n", latency_.total(),
                    per_s, in_flight_);
        std::printf("fills      %" PRIu64 "\n", fills_);
        for (const auto& [reason, n] : rejects_)
            std::printf("rejected   %" PRIu64 " with reason %d\n", n, static_cast<int>(reason));
        std::printf("latency us p50 %.1f  p90 %.1f  p99 %.1f  p99.9 %.1f  max %.1f\n", us(0.5),
                    us(0.9), us(0.99), us(0.999), max);
    }
    [[nodiscard]] bool all_answered() const noexcept { return in_flight_ == 0; }

private:
    // Half new orders, the rest mostly cancels: open orders stay roughly stable.
    void request(Client& c, uint64_t due_ns) {
        const uint64_t dice = rng_() % 100;
        if (dice < 50 || c.cancellable.empty()) {
            auto m = wire::make<wire::New>(wire::Type::New);
            m.client_order_id = c.orders.size();
            m.symbol = static_cast<uint32_t>(rng_() % symbols_);
            m.side = rng_() % 2 ? Side::Buy : Side::Sell;
            const int64_t away = static_cast<int64_t>(rng_() % 50) - 5;  // some of them trade
            m.price = (10'000 + (m.side == Side::Buy ? -away : away)) * (kPriceScale / 100);
            m.quantity = 1 + static_cast<uint32_t>(rng_() % 100);
            m.tif = rng_() % 10 == 0 ? TimeInForce::Ioc : TimeInForce::Gtc;
            c.orders.push_back({due_ns, 0, m.symbol, false});
            put(c, m);
        } else {
            const size_t pick = rng_() % c.cancellable.size();
            const uint64_t id = c.cancellable[pick];
            OrderState& o = c.orders[id];
            c.cancellable[pick] = c.cancellable.back();
            c.cancellable.pop_back();
            if (o.due_ns != 0 || !o.open) return request(c, due_ns);
            o.due_ns = due_ns;
            if (dice < 90) {
                auto m = wire::make<wire::Cancel>(wire::Type::Cancel);
                m.symbol = o.symbol;
                m.client_order_id = id;
                m.order_id = o.order_id;
                put(c, m);
            } else {
                auto m = wire::make<wire::Modify>(wire::Type::Modify);
                m.symbol = o.symbol;
                m.client_order_id = id;
                m.order_id = o.order_id;
                m.price = (9'980 + static_cast<int64_t>(rng_() % 40)) * (kPriceScale / 100);
                m.quantity = 1 + static_cast<uint32_t>(rng_() % 100);
                put(c, m);
            }
        }
        ++in_flight_;
    }

    template <typename M>
    static void put(Client& c, const M& m) {
        const auto* b = reinterpret_cast<const uint8_t*>(&m);
        c.out.insert(c.out.end(), b, b + sizeof m);
    }

    void flush_all() {
        for (Client& c : clients_) {
            if (c.out.empty()) continue;
            const ssize_t n = ::send(c.socket.fd(), c.out.data(), c.out.size(), MSG_NOSIGNAL);
            if (n < 0 && errno != EAGAIN) net::check(false, "send");
            if (n > 0) c.out.erase(c.out.begin(), c.out.begin() + n);
        }
    }

    void receive() {
        epoll_event events[16];
        const int n = ::epoll_wait(epoll_.fd(), events, 16, 0);
        for (int i = 0; i < n; ++i) {
            Client& c = clients_[events[i].data.u32];
            const ssize_t got =
                ::recv(c.socket.fd(), c.in.data() + c.in_used, c.in.size() - c.in_used, 0);
            if (got == 0) throw std::runtime_error("the gateway closed the connection");
            if (got < 0) continue;
            const uint64_t now = mono_ns();
            c.in_used += static_cast<size_t>(got);
            size_t at = 0;
            for (; c.in_used - at >= sizeof(wire::Exec); at += sizeof(wire::Exec)) {
                wire::Exec m;
                std::memcpy(&m, &c.in[at], sizeof m);
                on_report(c, m.report, now);
            }
            std::memmove(c.in.data(), c.in.data() + at, c.in_used - at);
            c.in_used -= at;
        }
    }

    void on_report(Client& c, const ExecReport& r, uint64_t now) {
        OrderState& o = c.orders.at(r.client_order_id);
        if (r.exec_type == ExecType::Fill || r.exec_type == ExecType::PartialFill) {
            ++fills_;
            if (r.exec_type == ExecType::Fill) o.open = false;
            return;
        }
        if (r.exec_type == ExecType::Rejected) ++rejects_[r.reason];
        if (r.exec_type == ExecType::Canceled) o.open = false;
        if (r.exec_type == ExecType::New || r.exec_type == ExecType::Modified) {
            o.open = true;
            o.order_id = r.order_id;
            c.cancellable.push_back(r.client_order_id);
        }
        if (o.due_ns == 0) return;  // not an answer, for example the end of an IOC order
        latency_.record(now - o.due_ns);
        o.due_ns = 0;
        --in_flight_;
        last_answer_ns_ = now;
    }

    std::mt19937_64 rng_;
    uint32_t symbols_;
    net::Socket epoll_;
    std::vector<Client> clients_;
    uint64_t sent_ = 0, in_flight_ = 0, fills_ = 0, last_answer_ns_ = 0;
    double elapsed_s_ = 0;
    std::map<Reason, uint64_t> rejects_;
    Histogram latency_;
};

}  // namespace

int main(int argc, char** argv) try {
    Args args(argc, argv, kUsage);
    const std::string host = args.str("host", "127.0.0.1");
    const auto port = static_cast<uint16_t>(args.num("port", 9001, 1, 65'535));
    const auto rate = static_cast<uint64_t>(args.num("rate", 10'000, 1, 100'000'000));
    const auto seconds = static_cast<uint64_t>(args.num("seconds", 5, 1, 3600));
    const auto clients = static_cast<uint32_t>(args.num("clients", 4, 1, 1024));
    const auto account = static_cast<uint32_t>(args.num("first-account", 0, 0, UINT32_MAX));
    const auto symbols = static_cast<uint32_t>(args.num("symbols", 1, 1, 4096));
    const auto seed = static_cast<uint64_t>(args.num("seed", 1, 0, INT64_MAX));
    const bool csv = args.flag("csv");
    args.done();

    LoadGen gen(seed, symbols);
    gen.connect(host, port, clients, account);
    gen.run(rate, seconds);
    gen.print(rate, csv);
    return gen.all_answered() ? 0 : 1;
} catch (const std::exception& e) {
    std::fprintf(stderr, "load_gen: %s\n", e.what());
    return 1;
}
