// Follows the feed, rebuilds the books, and prints a digest of each one. The
// digest can be compared with the one the engine prints when it stops.
// --drop throws away part of the multicast packets, to show that recovery works.

#include <poll.h>
#include <signal.h>

#include <atomic>
#include <cinttypes>
#include <memory>
#include <random>
#include <vector>

#include "common/net.h"
#include "common/system.h"
#include "marketdata/feed_handler.h"

using namespace exchange;

namespace {

constexpr const char* kUsage = R"(md_client [options]
  --interface IP     (default: 127.0.0.1)
  --group IP         (default: 239.1.1.1)
  --port N           shard i is on port N+i (default: 9100)
  --recovery-port N  (default: 9200)
  --shards N         (default: 1)
  --drop N           lose N percent of the multicast packets (default: 0)
  --quiet-ms N       stop after N ms without news, 0 = run until Ctrl+C (default: 0)
)";

std::atomic<bool> g_stop{false};

void fetch_snapshot(const std::string& ip, uint16_t port, uint32_t shard, FeedHandler& feed) {
    const net::Socket s = net::tcp_connect(ip, port);
    net::check(::send(s.fd(), &shard, sizeof shard, MSG_NOSIGNAL) == sizeof shard, "send");
    const auto read_all = [&](void* p, size_t n) {
        return n == 0 || ::recv(s.fd(), p, n, MSG_WAITALL) == static_cast<ssize_t>(n);
    };
    SnapshotHeader h;
    if (!read_all(&h, sizeof h)) return;  // the feed handler will ask again
    std::vector<MdEvent> orders(h.orders);
    if (!read_all(orders.data(), orders.size() * sizeof(MdEvent))) return;
    feed.on_snapshot(h, orders, mono_ns());
}

}  // namespace

int main(int argc, char** argv) try {
    Args args(argc, argv, kUsage);
    const std::string ip = args.str("interface", "127.0.0.1");
    const std::string group = args.str("group", "239.1.1.1");
    const auto port = static_cast<uint16_t>(args.num("port", 9100, 1, 65'000));
    const auto recovery = static_cast<uint16_t>(args.num("recovery-port", 9200, 1, 65'535));
    const auto shards = static_cast<uint32_t>(args.num("shards", 1, 1, 64));
    const auto drop = static_cast<uint32_t>(args.num("drop", 0, 0, 99));
    const auto quiet_ns = static_cast<uint64_t>(args.num("quiet-ms", 0, 0, 3'600'000)) * 1'000'000;
    args.done();
    ::signal(SIGINT, [](int) { g_stop = true; });
    ::signal(SIGTERM, [](int) { g_stop = true; });

    const net::Socket ask = net::udp_bound(ip, 0);
    const sockaddr_in server = net::address(ip, recovery);
    std::vector<net::Socket> sockets;
    std::vector<std::unique_ptr<FeedHandler>> feeds;
    std::vector<bool> want_snapshot(shards, false);
    std::vector<pollfd> polls;
    for (uint32_t i = 0; i < shards; ++i) {
        sockets.push_back(net::multicast_join(group, static_cast<uint16_t>(port + i), ip));
        polls.push_back({sockets.back().fd(), POLLIN, 0});
        FeedHandler::Requests r;
        r.snapshot = [&want_snapshot, i] { want_snapshot[i] = true; };
        r.retransmit = [&](const std::string& session, uint64_t first, uint16_t count) {
            PacketHeader h;
            std::memcpy(h.session, session.data(), sizeof h.session);
            h.sequence_be = htobe64(first);
            h.count_be = htobe16(count);
            (void)::sendto(ask.fd(), &h, sizeof h, 0, reinterpret_cast<const sockaddr*>(&server),
                           sizeof server);
        };
        feeds.push_back(std::make_unique<FeedHandler>(std::move(r)));
    }
    polls.push_back({ask.fd(), POLLIN, 0});
    std::printf("listening\n");
    std::fflush(stdout);

    std::mt19937 rng(1);
    uint8_t buf[2048];
    uint64_t packets = 0, dropped = 0;
    uint64_t last_news = mono_ns(), last_next = 0;
    while (!g_stop) {
        ::poll(polls.data(), polls.size(), 5);
        for (uint32_t i = 0; i < shards; ++i)
            for (ssize_t n; (n = ::recv(sockets[i].fd(), buf, sizeof buf, 0)) > 0;) {
                ++packets;
                if (rng() % 100 < drop)
                    ++dropped;
                else
                    feeds[i]->on_packet(buf, static_cast<size_t>(n), mono_ns());
            }
        // Answers to our requests. Give each to the shard that it belongs to: the
        // last two characters of the session are the shard number.
        for (ssize_t n; (n = ::recv(ask.fd(), buf, sizeof buf, 0)) > 0;) {
            if (static_cast<size_t>(n) < sizeof(PacketHeader)) continue;
            const auto i = static_cast<uint32_t>((buf[8] - '0') * 10 + (buf[9] - '0'));
            if (i < shards) feeds[i]->on_packet(buf, static_cast<size_t>(n), mono_ns());
        }
        const uint64_t now = mono_ns();
        uint64_t next = 0;
        bool in_sync = true;
        for (uint32_t i = 0; i < shards; ++i) {
            feeds[i]->on_timer(now);
            if (want_snapshot[i]) {
                want_snapshot[i] = false;
                fetch_snapshot(ip, recovery, i, *feeds[i]);
            }
            next += feeds[i]->next_sequence();
            in_sync &= feeds[i]->in_sync();
        }
        if (next != last_next || !in_sync) last_news = now;
        last_next = next;
        if (quiet_ns && now - last_news > quiet_ns) break;
    }

    std::printf("packets %" PRIu64 ", dropped on purpose %" PRIu64 "\n", packets, dropped);
    for (uint32_t i = 0; i < shards; ++i) {
        const auto& s = feeds[i]->stats();
        std::printf("shard %u: events %" PRIu64 ", gaps %" PRIu64 ", retransmit requests %" PRIu64
                    ", snapshots %" PRIu64 ", in sync %s\n",
                    i, s.applied, s.gaps, s.retransmits, s.snapshots,
                    feeds[i]->in_sync() ? "yes" : "no");
        for (const auto& [symbol, digest] : feeds[i]->books().digests())
            std::printf("book shard=%u next=%" PRIu64 " symbol=%u digest=%016" PRIx64 "\n", i,
                        feeds[i]->next_sequence(), symbol, digest);
    }
    return 0;
} catch (const std::exception& e) {
    std::fprintf(stderr, "md_client: %s\n", e.what());
    return 1;
}
