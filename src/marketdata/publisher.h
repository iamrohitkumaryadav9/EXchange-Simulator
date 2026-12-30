#pragma once
// Sends market data to the world. It runs on one thread inside the engine process.
//
// For every shard it takes events from that shard's queue, numbers them,
// multicasts them, and remembers the latest ones. It also keeps its own copy of
// the books, so it can answer retransmit and snapshot requests without ever
// disturbing a matching thread.
//
// After a restart the shards replay their journals, and this makes the same
// events again. They come in marked "recovered": the publisher learns them but
// does not multicast them. The next heartbeat shows clients what they missed.

#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "common/net.h"
#include "common/system.h"
#include "ipc/spsc_queue.h"
#include "marketdata/book_builder.h"
#include "marketdata/feed_protocol.h"

namespace exchange {

struct QueuedEvent {
    MdEvent event;
    bool recovered = false;
};
using MdQueue = SpscQueue<QueuedEvent, 1 << 16>;

struct PublisherConfig {
    std::string interface_ip = "127.0.0.1";
    std::string group = "239.1.1.1";
    uint16_t multicast_port = 9100;  // shard i uses multicast_port + i
    uint16_t recovery_port = 9200;   // UDP for retransmits, TCP for snapshots
    size_t history = 1 << 18;        // events kept per shard for retransmits
    int core = -1;
    bool spin = false;
};

class Publisher {
public:
    Publisher(PublisherConfig cfg, std::vector<std::string> sessions, std::vector<MdQueue*> queues);

    // Runs until stop is set and every queue is empty.
    void run(const std::atomic<bool>& stop);

private:
    struct Stream {
        std::string session;
        MdQueue* queue = nullptr;
        sockaddr_in to{};
        uint64_t next = 1;
        uint64_t last_sent_ns = 0;
        std::vector<MdEvent> history;  // a ring, indexed by sequence number
        BookBuilder books;
    };
    struct SnapshotClient {
        net::Socket socket;
        uint32_t shard = 0;
        size_t received = 0;
        std::vector<uint8_t> out;
        size_t sent = 0;
        uint64_t since_ns = 0;
    };

    bool drain(Stream& s);
    void send(const Stream& s, PacketBuilder& p, const sockaddr_in& to);
    bool serve_retransmits();
    void serve_snapshots(uint64_t now);
    bool advance(SnapshotClient& c);

    PublisherConfig cfg_;
    std::vector<Stream> streams_;
    net::Socket multicast_;
    net::Socket requests_;
    net::Socket snapshots_;
    std::vector<SnapshotClient> clients_;
};

}  // namespace exchange
