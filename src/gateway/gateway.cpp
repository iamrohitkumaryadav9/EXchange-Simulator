#include "gateway/gateway.h"

#include <sys/epoll.h>

#include <algorithm>
#include <cstdio>

#include "core/shard_core.h"

namespace exchange {

namespace {
// A client that is this far behind is disconnected, so it cannot use up memory.
constexpr size_t kMaxOutput = 16 << 20;
}  // namespace

Gateway::Gateway(GatewayConfig cfg)
    : cfg_(std::move(cfg)),
      listener_(net::tcp_listen(cfg_.listen_ip, cfg_.port)),
      epoll_(::epoll_create1(EPOLL_CLOEXEC)) {
    net::check(epoll_.fd() >= 0, "epoll_create1");
    epoll_event e{};
    e.events = EPOLLIN;
    e.data.fd = listener_.fd();
    net::check(::epoll_ctl(epoll_.fd(), EPOLL_CTL_ADD, listener_.fd(), &e) == 0, "epoll_ctl");
}

void Gateway::run(const std::atomic<bool>& stop) {
    pin_thread(cfg_.core, "gateway");
    Idle idle(cfg_.spin);
    while (!stop.load(std::memory_order_acquire)) {
        const uint64_t now = mono_ns();
        if (channel_) channel_.header().gateway.beat(now);
        if (now >= next_attach_ns_) attach_engine(now);

        epoll_event events[64];
        const int n = ::epoll_wait(epoll_.fd(), events, 64, 0);
        for (int i = 0; i < n; ++i) {
            const int fd = events[i].data.fd;
            if (fd == listener_.fd()) {
                accept_clients();
                continue;
            }
            // An earlier event in this batch may have closed this one.
            if (events[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR))
                if (Session* s = sessions_[static_cast<size_t>(fd)].get()) on_readable(*s);
            if (events[i].events & EPOLLOUT)
                if (Session* s = sessions_[static_cast<size_t>(fd)].get()) flush(*s);
        }
        const bool reports = channel_ && poll_reports();
        flush_dirty();
        if (n > 0 || reports)
            idle.reset();
        else
            idle.wait();
    }
    if (channel_) channel_.header().gateway.beat(0);
}

// Looks for the engine's shared memory. When the engine is not alive, it also
// checks for a new segment, in case the engine came back with another journal.
void Gateway::attach_engine(uint64_t now) {
    next_attach_ns_ = now + 100'000'000;
    if (channel_ && channel_.shard(0).engine.alive(now)) return;
    ChannelMap fresh = ChannelMap::attach(cfg_.instance);
    if (!fresh || (channel_ && fresh.header().instance == channel_.header().instance)) return;
    const uint32_t accounts = fresh.header().max_accounts;
    for (auto& s : sessions_)
        if (s && s->logged_on && s->account >= accounts) close(*s);
    by_account_.resize(accounts, nullptr);
    channel_ = std::move(fresh);
    channel_.header().gateway.beat(now);
    std::printf("connected to the engine: %u shards\n", channel_.header().num_shards);
    std::fflush(stdout);
}

void Gateway::accept_clients() {
    for (;;) {
        net::Socket c(::accept4(listener_.fd(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
        if (c.fd() < 0) return;
        net::set_option(c, IPPROTO_TCP, TCP_NODELAY, 1);
        const auto fd = static_cast<size_t>(c.fd());
        epoll_event e{};
        e.events = EPOLLIN;
        e.data.fd = c.fd();
        if (::epoll_ctl(epoll_.fd(), EPOLL_CTL_ADD, c.fd(), &e) != 0) continue;
        if (sessions_.size() <= fd) sessions_.resize(fd + 1);
        sessions_[fd] = std::make_unique<Session>(std::move(c), cfg_.orders_per_second);
    }
}

void Gateway::on_readable(Session& s) {
    const ssize_t n = ::recv(s.socket.fd(), s.in.data() + s.in_used, s.in.size() - s.in_used, 0);
    if (n < 0 && (errno == EAGAIN || errno == EINTR)) return;
    if (n <= 0) return close(s);
    s.in_used += static_cast<size_t>(n);

    size_t at = 0;
    while (s.in_used - at >= sizeof(wire::Header)) {
        wire::Header h;
        std::memcpy(&h, &s.in[at], sizeof h);
        const size_t want = wire::client_message_size(h.type);
        if (want == 0 || h.length != want || h.version != wire::kVersion) {
            ++stats_.protocol_errors;
            return close(s);
        }
        if (s.in_used - at < want) break;
        if (!on_message(s, &s.in[at], h)) {
            const auto fd = static_cast<size_t>(s.socket.fd());
            flush(s);  // so the client can still see why. This may close the session.
            if (sessions_[fd]) close(*sessions_[fd]);
            return;
        }
        at += want;
    }
    // Keep the incomplete message. It is always smaller than the buffer.
    std::memmove(s.in.data(), s.in.data() + at, s.in_used - at);
    s.in_used -= at;
}

bool Gateway::on_message(Session& s, const uint8_t* p, wire::Header h) {
    const auto read = [p]<typename M>(M& m) { std::memcpy(&m, p, sizeof m); };
    if (h.type == wire::Type::Logon) {
        wire::Logon m;
        read(m);
        return on_logon(s, m.account);
    }
    if (!s.logged_on) {
        auto ack = wire::make<wire::LogonAck>(wire::Type::LogonAck);
        ack.reason = Reason::NotLoggedOn;
        queue(s, &ack, sizeof ack);
        return false;
    }
    Command c;
    c.timestamp_ns = wall_ns();
    c.account = s.account;  // from the logon, never from the message
    switch (h.type) {
        case wire::Type::New: {
            wire::New m;
            read(m);
            c.type = CommandType::New;
            c.symbol = m.symbol;
            c.client_order_id = m.client_order_id;
            c.price = m.price;
            c.quantity = m.quantity;
            c.side = m.side;
            c.order_type = m.order_type;
            c.tif = m.tif;
            break;
        }
        case wire::Type::Cancel: {
            wire::Cancel m;
            read(m);
            c.type = CommandType::Cancel;
            c.symbol = m.symbol;
            c.client_order_id = m.client_order_id;
            c.order_id = m.order_id;
            break;
        }
        case wire::Type::Modify: {
            wire::Modify m;
            read(m);
            c.type = CommandType::Modify;
            c.symbol = m.symbol;
            c.client_order_id = m.client_order_id;
            c.order_id = m.order_id;
            c.price = m.price;
            c.quantity = m.quantity;
            break;
        }
        default:
            return false;
    }
    forward(s, c);
    return true;
}

bool Gateway::on_logon(Session& s, uint32_t account) {
    auto ack = wire::make<wire::LogonAck>(wire::Type::LogonAck);
    if (!channel_)
        ack.reason = Reason::EngineDown;
    else if (account >= by_account_.size() || s.logged_on)
        ack.reason = Reason::InvalidField;
    else if (by_account_[account])
        ack.reason = Reason::Busy;  // this account is already connected
    ack.accepted = ack.reason == Reason::None;
    queue(s, &ack, sizeof ack);
    if (!ack.accepted) return false;
    s.logged_on = true;
    s.account = account;
    by_account_[account] = &s;
    return true;
}

// Every command gets exactly one of two answers: the shard takes it, or the
// client is told why not.
void Gateway::forward(Session& s, const Command& c) {
    const uint64_t now = mono_ns();
    Reason why = Reason::None;
    // Cancels are never limited: a trader must always be able to get out.
    if (c.type != CommandType::Cancel && !s.limiter.allow(now)) {
        why = Reason::RateLimited;
    } else {
        ShardChannel& shard =
            channel_.shard(CoreConfig::shard_of(c.symbol, channel_.header().num_shards));
        if (!shard.engine.alive(now))
            why = Reason::EngineDown;
        else if (!shard.commands.try_push(c))
            why = Reason::Busy;
    }
    if (why == Reason::None) {
        ++stats_.commands;
        return;
    }
    ++stats_.rejected;
    auto m = wire::make<wire::Exec>(wire::Type::Exec);
    m.report = ShardCore::rejection(c, why);
    queue(s, &m, sizeof m);
}

bool Gateway::poll_reports() {
    bool any = false;
    ExecReport batch[256];
    for (uint32_t i = 0; i < channel_.header().num_shards; ++i) {
        const size_t n = channel_.shard(i).reports.pop_batch(batch, 256);
        any |= n > 0;
        for (size_t k = 0; k < n; ++k) {
            const ExecReport& r = batch[k];
            Session* s = r.account < by_account_.size() ? by_account_[r.account] : nullptr;
            if (!s) {
                ++stats_.undelivered;
                continue;
            }
            auto m = wire::make<wire::Exec>(wire::Type::Exec);
            m.report = r;
            queue(*s, &m, sizeof m);
            ++stats_.reports;
        }
    }
    return any;
}

void Gateway::queue(Session& s, const void* data, size_t n) {
    const auto* b = static_cast<const uint8_t*>(data);
    s.out.insert(s.out.end(), b, b + n);
    if (!s.dirty) {
        s.dirty = true;
        dirty_.push_back(s.socket.fd());
    }
}

// One write per client and turn, however many reports it got.
void Gateway::flush_dirty() {
    for (size_t i = 0; i < dirty_.size(); ++i)
        if (Session* s = sessions_[static_cast<size_t>(dirty_[i])].get(); s && s->dirty) flush(*s);
    dirty_.clear();
}

void Gateway::flush(Session& s) {
    s.dirty = false;
    while (s.out_sent < s.out.size()) {
        const ssize_t n = ::send(s.socket.fd(), s.out.data() + s.out_sent,
                                 s.out.size() - s.out_sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && errno != EAGAIN) return close(s);
        if (n < 0) break;
        s.out_sent += static_cast<size_t>(n);
    }
    const bool waiting = s.out_sent < s.out.size();
    if (!waiting) {
        s.out.clear();
        s.out_sent = 0;
    } else if (s.out.size() - s.out_sent > kMaxOutput) {
        ++stats_.slow_clients;
        return close(s);
    } else if (s.out_sent > (1 << 20)) {
        s.out.erase(s.out.begin(), s.out.begin() + static_cast<ptrdiff_t>(s.out_sent));
        s.out_sent = 0;
    }
    // Ask epoll about writing only while there is something left to write.
    if (waiting != s.waiting_for_out) {
        epoll_event e{};
        e.events = EPOLLIN | (waiting ? uint32_t{EPOLLOUT} : 0u);
        e.data.fd = s.socket.fd();
        ::epoll_ctl(epoll_.fd(), EPOLL_CTL_MOD, s.socket.fd(), &e);
        s.waiting_for_out = waiting;
    }
}

void Gateway::close(Session& s) {
    if (s.logged_on) by_account_[s.account] = nullptr;
    sessions_[static_cast<size_t>(s.socket.fd())].reset();  // closing also leaves epoll
}

}  // namespace exchange
