#pragma once
// How market data travels. The framing follows Nasdaq's MoldUDP64: each packet
// has a session name, the sequence number of its first message, and a count, so a
// receiver can see exactly what it missed. Header numbers are big-endian. The
// message bodies are MdEvent structs (little-endian), which are our own format.
//
//   Multicast    packets as they happen. A packet with count 0 is a heartbeat:
//                its sequence number is the next one that will be sent, so losing
//                the very last message is noticed too.
//   Retransmit   a client sends a bare header (first sequence, count) by UDP and
//                gets normal packets back.
//   Snapshot     a client connects by TCP and sends the shard number. It gets a
//                SnapshotHeader and then every open order as an Add event.

#include <endian.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "marketdata/md_event.h"

namespace exchange {

struct __attribute__((packed)) PacketHeader {
    char session[10];
    uint64_t sequence_be;
    uint16_t count_be;

    [[nodiscard]] uint64_t sequence() const noexcept { return be64toh(sequence_be); }
    [[nodiscard]] uint16_t count() const noexcept { return be16toh(count_be); }
};
static_assert(sizeof(PacketHeader) == 20);

inline constexpr size_t kMessageBytes = 2 + sizeof(MdEvent);
// Keeps a packet below a normal 1500-byte Ethernet frame.
inline constexpr size_t kEventsPerPacket = (1400 - sizeof(PacketHeader)) / kMessageBytes;
inline constexpr uint16_t kMaxRetransmit = 1024;

struct __attribute__((packed)) SnapshotHeader {
    char session[10];
    uint16_t reserved;
    uint32_t orders;
    uint64_t next_sequence;  // the snapshot includes everything before this
};
static_assert(sizeof(SnapshotHeader) == 24);

// Ten characters, unique for each journal and shard.
inline std::string session_name(uint64_t created_ns, uint32_t shard) {
    char s[16];
    std::snprintf(s, sizeof s, "%08X%02u", static_cast<uint32_t>(created_ns / 1'000'000'000),
                  shard % 100);
    return {s, 10};
}

class PacketBuilder {
public:
    PacketBuilder(const std::string& session, uint64_t first_sequence) {
        std::memcpy(header_.session, session.data(), sizeof header_.session);
        header_.sequence_be = htobe64(first_sequence);
        bytes_.resize(sizeof header_);
    }
    void add(const MdEvent& e) {
        const uint16_t len = htobe16(sizeof(MdEvent));
        const size_t at = bytes_.size();
        bytes_.resize(at + kMessageBytes);
        std::memcpy(&bytes_[at], &len, 2);
        std::memcpy(&bytes_[at + 2], &e, sizeof e);
        ++count_;
    }
    [[nodiscard]] bool full() const noexcept { return count_ == kEventsPerPacket; }
    [[nodiscard]] uint16_t count() const noexcept { return count_; }
    const std::vector<uint8_t>& finish() {
        header_.count_be = htobe16(count_);
        std::memcpy(bytes_.data(), &header_, sizeof header_);
        return bytes_;
    }

private:
    PacketHeader header_{};
    std::vector<uint8_t> bytes_;
    uint16_t count_ = 0;
};

// Checks a packet and splits it. Returns false for anything malformed.
inline bool parse_packet(const uint8_t* data, size_t n, PacketHeader& h,
                         std::vector<MdEvent>& events) {
    events.clear();
    if (n < sizeof h) return false;
    std::memcpy(&h, data, sizeof h);
    if (n != sizeof h + size_t{h.count()} * kMessageBytes) return false;
    for (const uint8_t* p = data + sizeof h; p != data + n; p += kMessageBytes) {
        uint16_t len;
        std::memcpy(&len, p, 2);
        if (be16toh(len) != sizeof(MdEvent)) return false;
        std::memcpy(&events.emplace_back(), p + 2, sizeof(MdEvent));
    }
    return true;
}

}  // namespace exchange
