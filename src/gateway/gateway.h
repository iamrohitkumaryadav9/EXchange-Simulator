#pragma once
// The order gateway. One thread, one epoll loop, all client connections.
//
// It checks the framing, knows which account each connection belongs to, limits
// message rates, and moves messages between TCP and shared memory. Everything that
// decides about an order (valid price, risk, ownership) is in ShardCore, so it is
// journaled and replayed like the rest.

#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "common/net.h"
#include "gateway/rate_limiter.h"
#include "ipc/channel.h"
#include "protocol/wire.h"

namespace exchange {

struct GatewayConfig {
    std::string instance = "/exsim";
    std::string listen_ip = "127.0.0.1";
    uint16_t port = 9001;
    uint32_t orders_per_second = 50'000;  // per connection, 0 = no limit
    int core = -1;
    bool spin = false;
};

class Gateway {
public:
    explicit Gateway(GatewayConfig cfg);
    void run(const std::atomic<bool>& stop);

    struct Stats {
        uint64_t commands = 0;
        uint64_t rejected = 0;  // by the gateway itself
        uint64_t reports = 0;
        uint64_t undelivered = 0;  // the owner was not connected
        uint64_t slow_clients = 0;
        uint64_t protocol_errors = 0;
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }

private:
    struct Session {
        explicit Session(net::Socket s, uint32_t rate) : socket(std::move(s)), limiter(rate) {}
        net::Socket socket;
        RateLimiter limiter;
        bool logged_on = false;
        uint32_t account = 0;
        std::vector<uint8_t> in = std::vector<uint8_t>(1 << 16);
        size_t in_used = 0;
        std::vector<uint8_t> out;
        size_t out_sent = 0;
        bool dirty = false;            // has output that was not tried yet
        bool waiting_for_out = false;  // EPOLLOUT is on
    };

    void accept_clients();
    void on_readable(Session& s);
    bool on_message(Session& s, const uint8_t* p, wire::Header h);  // false: disconnect
    bool on_logon(Session& s, uint32_t account);
    void forward(Session& s, const Command& c);
    bool poll_reports();
    void queue(Session& s, const void* data, size_t n);
    void flush_dirty();
    void flush(Session& s);
    void close(Session& s);
    void attach_engine(uint64_t now);

    GatewayConfig cfg_;
    net::Socket listener_;
    net::Socket epoll_;
    ChannelMap channel_;
    uint64_t next_attach_ns_ = 0;
    std::vector<std::unique_ptr<Session>> sessions_;  // by file descriptor
    std::vector<Session*> by_account_;
    std::vector<int> dirty_;
    Stats stats_;
};

}  // namespace exchange
