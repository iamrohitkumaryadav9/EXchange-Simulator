#include "marketdata/publisher.h"

#include <algorithm>
#include <cstdio>

namespace exchange {

namespace {
constexpr uint64_t kHeartbeatNs = 100'000'000;
constexpr uint64_t kSnapshotTimeoutNs = 5'000'000'000;
constexpr size_t kMaxSnapshotClients = 64;
}  // namespace

Publisher::Publisher(PublisherConfig cfg, std::vector<std::string> sessions,
                     std::vector<MdQueue*> queues)
    : cfg_(std::move(cfg)),
      multicast_(net::udp_bound("0.0.0.0", 0)),
      requests_(net::udp_bound(cfg_.interface_ip, cfg_.recovery_port)),
      snapshots_(net::tcp_listen(cfg_.interface_ip, cfg_.recovery_port)) {
    net::multicast_from(multicast_, cfg_.interface_ip);
    for (size_t i = 0; i < queues.size(); ++i) {
        Stream& s = streams_.emplace_back();
        s.session = sessions[i];
        s.queue = queues[i];
        s.to = net::address(cfg_.group, static_cast<uint16_t>(cfg_.multicast_port + i));
        s.history.resize(cfg_.history);
    }
}

void Publisher::run(const std::atomic<bool>& stop) {
    pin_thread(cfg_.core, "md-publisher");
    Idle idle(cfg_.spin);
    for (uint32_t turn = 0;; ++turn) {
        const bool stopping = stop.load(std::memory_order_acquire);
        bool busy = false;
        for (Stream& s : streams_) busy |= drain(s);
        // Under load, look at the recovery sockets only now and then.
        if (!busy || turn % 64 == 0) {
            const uint64_t now = mono_ns();
            for (Stream& s : streams_) {
                if (now - s.last_sent_ns < kHeartbeatNs) continue;
                PacketBuilder heartbeat(s.session, s.next);
                send(s, heartbeat, s.to);
                s.last_sent_ns = now;
            }
            busy |= serve_retransmits();
            serve_snapshots(now);
        }
        if (busy) {
            idle.reset();
        } else {
            if (stopping) return;
            idle.wait();
        }
    }
}

bool Publisher::drain(Stream& s) {
    QueuedEvent batch[kEventsPerPacket];
    const size_t n = s.queue->pop_batch(batch, kEventsPerPacket);
    if (n == 0) return false;
    PacketBuilder packet(s.session, s.next);
    for (size_t i = 0; i < n; ++i) {
        const MdEvent& e = batch[i].event;
        if (!s.books.apply(e)) {
            // The engine produced a feed that contradicts itself. Never hide that.
            std::fprintf(stderr, "publisher: event %lu of %s does not fit the book\n", s.next,
                         s.session.c_str());
            std::abort();
        }
        s.history[s.next % s.history.size()] = e;
        ++s.next;
        if (batch[i].recovered)
            packet = PacketBuilder(s.session, s.next);
        else
            packet.add(e);
    }
    if (packet.count() > 0) {
        send(s, packet, s.to);
        s.last_sent_ns = mono_ns();
    }
    return true;
}

void Publisher::send(const Stream&, PacketBuilder& p, const sockaddr_in& to) {
    const auto& bytes = p.finish();
    // A failed send is the same as a lost packet, and clients recover from those.
    (void)::sendto(multicast_.fd(), bytes.data(), bytes.size(), 0,
                   reinterpret_cast<const sockaddr*>(&to), sizeof to);
}

bool Publisher::serve_retransmits() {
    bool any = false;
    for (int i = 0; i < 16; ++i) {
        PacketHeader h;
        sockaddr_in from{};
        socklen_t from_len = sizeof from;
        const ssize_t n = ::recvfrom(requests_.fd(), &h, sizeof h, MSG_TRUNC,
                                     reinterpret_cast<sockaddr*>(&from), &from_len);
        if (n < 0) return any;
        any = true;
        if (n != static_cast<ssize_t>(sizeof h)) continue;
        const std::string session(h.session, sizeof h.session);
        const auto s = std::find_if(streams_.begin(), streams_.end(),
                                    [&](const Stream& x) { return x.session == session; });
        if (s == streams_.end()) continue;
        const uint64_t oldest = s->next > s->history.size() ? s->next - s->history.size() : 1;
        const uint64_t first = h.sequence();
        if (first < oldest || first >= s->next) continue;  // the client falls back to a snapshot
        const uint64_t end =
            std::min<uint64_t>(s->next, first + std::min(h.count(), kMaxRetransmit));
        for (uint64_t q = first; q < end;) {
            PacketBuilder p(s->session, q);
            while (q < end && !p.full()) p.add(s->history[q++ % s->history.size()]);
            send(*s, p, from);
        }
    }
    return any;
}

void Publisher::serve_snapshots(uint64_t now) {
    for (;;) {
        net::Socket c(::accept4(snapshots_.fd(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
        if (c.fd() < 0) break;
        if (clients_.size() < kMaxSnapshotClients) {
            clients_.push_back({});
            clients_.back().socket = std::move(c);
            clients_.back().since_ns = now;
        }
    }
    std::erase_if(clients_, [&](SnapshotClient& c) {
        return !advance(c) || now - c.since_ns > kSnapshotTimeoutNs;
    });
}

// Moves one snapshot client forward. Returns false when it is finished or gone.
bool Publisher::advance(SnapshotClient& c) {
    if (c.out.empty()) {
        const ssize_t n = ::recv(c.socket.fd(), reinterpret_cast<char*>(&c.shard) + c.received,
                                 sizeof c.shard - c.received, 0);
        if (n == 0 || (n < 0 && errno != EAGAIN)) return false;
        if (n < 0) return true;
        c.received += static_cast<size_t>(n);
        if (c.received < sizeof c.shard) return true;
        if (c.shard >= streams_.size()) return false;

        const Stream& s = streams_[c.shard];
        SnapshotHeader h{};
        std::memcpy(h.session, s.session.data(), sizeof h.session);
        h.orders = static_cast<uint32_t>(s.books.open_orders());
        h.next_sequence = s.next;
        c.out.reserve(sizeof h + h.orders * sizeof(MdEvent));
        const auto put = [&](const void* p, size_t size) {
            const auto* b = static_cast<const uint8_t*>(p);
            c.out.insert(c.out.end(), b, b + size);
        };
        put(&h, sizeof h);
        s.books.for_each([&](const MdEvent& e) { put(&e, sizeof e); });
    }
    while (c.sent < c.out.size()) {
        const ssize_t n =
            ::send(c.socket.fd(), c.out.data() + c.sent, c.out.size() - c.sent, MSG_NOSIGNAL);
        if (n < 0) return errno == EAGAIN;
        c.sent += static_cast<size_t>(n);
    }
    return false;
}

}  // namespace exchange
