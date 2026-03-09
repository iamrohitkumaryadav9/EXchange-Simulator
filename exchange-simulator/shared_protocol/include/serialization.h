#pragma once
// ============================================================================
//  serialization.h — Zero-copy serialization & parsing for exchange protocol
// ============================================================================
//
//  STRATEGY:
//    • All message structs are trivially_copyable and #pragma pack(1).
//    • Serialization  = stamp header fields, then memcpy struct → wire buffer.
//    • Parsing        = read 4-byte header prefix (type+len), validate,
//                       then reinterpret_cast or memcpy into target struct.
//    • ZERO heap allocations — everything operates on caller-owned buffers.
//    • Works with both TCP (length-prefixed stream) and shared memory (SPSC).
//
// ============================================================================

#include "messages.h"

#include <cstring>
#include <cstdint>
#include <cassert>
#include <optional>
#include <span>
#include <chrono>
#include <type_traits>

namespace exchange {

// ============================================================================
//  Timestamp helper — monotonic nanosecond clock
// ============================================================================

[[nodiscard]] inline uint64_t now_ns() noexcept {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

// ============================================================================
//  Serializer — stamps header and writes struct into a flat buffer
// ============================================================================
//
//  Usage:
//      uint8_t buf[512];
//      NewOrder msg{};
//      msg.client_order_id = 42;
//      msg.symbol_id       = 1;
//      msg.price           = 150'00000000LL;  // $150.00
//      msg.quantity         = 100;
//      msg.side             = Side::BUY;
//      msg.order_type       = OrderType::LIMIT;
//      msg.time_in_force    = TimeInForce::GTC;
//
//      size_t written = Serializer::serialize(buf, sizeof(buf), msg,
//                                            MsgType::NEW_ORDER, seq++);
//      send(fd, buf, written, 0);
//

struct Serializer {

    // Serialize any message struct into a byte buffer.
    // Returns bytes written, or 0 if buffer is too small.
    template <typename MsgT>
    [[nodiscard]] static size_t serialize(
            void*     dst_buf,
            size_t    dst_capacity,
            MsgT&     msg,
            MsgType   type,
            uint64_t  seq_num) noexcept
    {
        static_assert(std::is_trivially_copyable_v<MsgT>,
                      "Message must be trivially copyable");

        constexpr size_t sz = sizeof(MsgT);
        if (dst_capacity < sz) [[unlikely]] return 0;

        // Stamp the header in-place
        msg.header.msg_type     = static_cast<uint16_t>(type);
        msg.header.msg_len      = static_cast<uint16_t>(sz);
        msg.header.sequence_num = seq_num;
        msg.header.timestamp_ns = now_ns();

        // Flat copy to wire buffer (single memcpy)
        std::memcpy(dst_buf, &msg, sz);
        return sz;
    }

    // Convenience: serialize directly into a std::span
    template <typename MsgT>
    [[nodiscard]] static size_t serialize(
            std::span<uint8_t>  dst,
            MsgT&               msg,
            MsgType             type,
            uint64_t            seq_num) noexcept
    {
        return serialize(dst.data(), dst.size(), msg, type, seq_num);
    }
};

// ============================================================================
//  Parser — zero-copy + validated message extraction from byte buffers
// ============================================================================
//
//  TCP stream parsing loop:
//
//      while (ring.readable() >= sizeof(MessageHeader)) {
//          auto [hdr, ok] = Parser::peek_header(ring.read_ptr());
//          if (!ok || ring.readable() < hdr.msg_len) break;  // incomplete
//
//          switch (static_cast<MsgType>(hdr.msg_type)) {
//          case MsgType::NEW_ORDER: {
//              auto order = Parser::parse<NewOrder>(ring.read_ptr(), ring.readable());
//              if (order) handle_new_order(*order);
//              break;
//          }
//          // ... other cases
//          }
//          ring.advance(hdr.msg_len);
//      }
//

struct Parser {

    // Result of peeking at a header.
    struct HeaderPeek {
        MessageHeader header;
        bool          valid;
    };

    // Peek at the first 20 bytes to extract the header without consuming.
    // Returns {header, true} on success, {{}, false} if buffer too small.
    [[nodiscard]] static HeaderPeek peek_header(
            const void* buf,
            size_t      buf_len) noexcept
    {
        if (buf_len < sizeof(MessageHeader)) [[unlikely]]
            return {{}, false};

        MessageHeader hdr;
        std::memcpy(&hdr, buf, sizeof(MessageHeader));
        return {hdr, true};
    }

    // Parse a specific message type from a buffer.
    // Validates that buf_len >= sizeof(MsgT) and msg_len matches.
    // Returns the parsed message or std::nullopt on failure.
    template <typename MsgT>
    [[nodiscard]] static std::optional<MsgT> parse(
            const void* buf,
            size_t      buf_len) noexcept
    {
        static_assert(std::is_trivially_copyable_v<MsgT>,
                      "Message must be trivially copyable");

        constexpr size_t sz = sizeof(MsgT);
        if (buf_len < sz) [[unlikely]]
            return std::nullopt;

        MsgT msg;
        std::memcpy(&msg, buf, sz);

        // Validate msg_len field matches expected struct size
        if (msg.header.msg_len != sz) [[unlikely]]
            return std::nullopt;

        return msg;
    }

    // Zero-copy parse: returns a const pointer into the existing buffer.
    // SAFETY: caller must ensure buf remains valid for the pointer's lifetime,
    //         and that the buffer is suitably aligned (which it will be on
    //         cache-line-aligned ring buffer slots).
    template <typename MsgT>
    [[nodiscard]] static const MsgT* parse_zero_copy(
            const void* buf,
            size_t      buf_len) noexcept
    {
        static_assert(std::is_trivially_copyable_v<MsgT>);

        if (buf_len < sizeof(MsgT)) [[unlikely]]
            return nullptr;

        // Alignment check for safety on strict-alignment architectures
        if (reinterpret_cast<uintptr_t>(buf) % alignof(MsgT) != 0) [[unlikely]]
            return nullptr;

        return reinterpret_cast<const MsgT*>(buf);
    }
};

// ============================================================================
//  TCP Receive Buffer — handles stream reassembly for length-prefixed messages
// ============================================================================
//
//  Accumulates bytes from recv() and yields complete messages.
//  Fixed-size, no heap allocation after construction.
//

class TcpRecvBuffer {
public:
    static constexpr size_t DEFAULT_CAPACITY = 64 * 1024;  // 64 KB

    explicit TcpRecvBuffer(size_t capacity = DEFAULT_CAPACITY)
        : capacity_(capacity), size_(0)
    {
        // Aligned allocation for zero-copy parsing
        buf_ = static_cast<uint8_t*>(
            std::aligned_alloc(64, capacity));  // cache-line aligned
    }

    ~TcpRecvBuffer() { std::free(buf_); }

    // Non-copyable, movable
    TcpRecvBuffer(const TcpRecvBuffer&)            = delete;
    TcpRecvBuffer& operator=(const TcpRecvBuffer&) = delete;
    TcpRecvBuffer(TcpRecvBuffer&& o) noexcept
        : buf_(o.buf_), capacity_(o.capacity_), size_(o.size_)
    { o.buf_ = nullptr; o.size_ = 0; }

    TcpRecvBuffer& operator=(TcpRecvBuffer&& o) noexcept {
        if (this != &o) {
            std::free(buf_);
            buf_      = o.buf_;
            capacity_ = o.capacity_;
            size_     = o.size_;
            o.buf_    = nullptr;
            o.size_   = 0;
        }
        return *this;
    }

    // Pointer to the writable region (for recv())
    [[nodiscard]] uint8_t* write_ptr() noexcept { return buf_ + size_; }
    [[nodiscard]] size_t   write_avail() const noexcept { return capacity_ - size_; }

    // Call after recv() returns N bytes
    void commit(size_t n) noexcept { size_ += n; }

    // Pointer to readable data
    [[nodiscard]] const uint8_t* read_ptr() const noexcept { return buf_; }
    [[nodiscard]] size_t         readable() const noexcept { return size_; }

    // Advance past a consumed message, compact remaining data
    void consume(size_t n) noexcept {
        assert(n <= size_);
        size_ -= n;
        if (size_ > 0) [[likely]]
            std::memmove(buf_, buf_ + n, size_);
    }

    // Maximum allowed message size (largest struct in our protocol)
    static constexpr size_t MAX_MESSAGE_SIZE = 1024;

    // Check if a complete message is available.
    // Returns the message length, or 0 if incomplete.
    // Returns SIZE_MAX if the stream is corrupted (caller should close connection).
    [[nodiscard]] size_t next_msg_len() const noexcept {
        if (size_ < sizeof(MessageHeader)) return 0;
        // Read msg_len from bytes [2..3] of the header
        uint16_t len;
        std::memcpy(&len, buf_ + offsetof(MessageHeader, msg_len),
                    sizeof(uint16_t));

        // DEFENSE: reject malformed lengths that would corrupt the stream
        if (len < sizeof(MessageHeader) || len > MAX_MESSAGE_SIZE) [[unlikely]]
            return SIZE_MAX;  // Signal protocol violation

        return (size_ >= len) ? len : 0;
    }

private:
    uint8_t* buf_;
    size_t   capacity_;
    size_t   size_;
};

// ============================================================================
//  Message factory helpers — construct pre-stamped messages
// ============================================================================
namespace msg {

[[nodiscard]] inline NewOrder make_new_order(
        uint64_t    client_order_id,
        uint32_t    symbol_id,
        int64_t     price,
        uint32_t    quantity,
        Side        side,
        OrderType   order_type   = OrderType::LIMIT,
        TimeInForce tif          = TimeInForce::GTC) noexcept
{
    NewOrder m{};
    m.client_order_id = client_order_id;
    m.symbol_id       = symbol_id;
    m.price           = price;
    m.quantity         = quantity;
    m.side            = side;
    m.order_type      = order_type;
    m.time_in_force   = tif;
    return m;
}

[[nodiscard]] inline CancelOrder make_cancel_order(
        uint64_t client_order_id,
        uint64_t exchange_order_id,
        uint32_t symbol_id) noexcept
{
    CancelOrder m{};
    m.client_order_id   = client_order_id;
    m.exchange_order_id = exchange_order_id;
    m.symbol_id         = symbol_id;
    return m;
}

[[nodiscard]] inline ModifyOrder make_modify_order(
        uint64_t client_order_id,
        uint64_t exchange_order_id,
        uint32_t symbol_id,
        int64_t  new_price,
        uint32_t new_quantity,
        Side     side) noexcept
{
    ModifyOrder m{};
    m.client_order_id   = client_order_id;
    m.exchange_order_id = exchange_order_id;
    m.symbol_id         = symbol_id;
    m.new_price         = new_price;
    m.new_quantity      = new_quantity;
    m.side              = side;
    return m;
}

[[nodiscard]] inline TradeEvent make_trade_event(
        uint64_t trade_id,
        uint32_t symbol_id,
        int64_t  price,
        uint32_t quantity,
        uint64_t buy_order_id,
        uint64_t sell_order_id,
        Side     aggressor_side) noexcept
{
    TradeEvent m{};
    m.trade_id        = trade_id;
    m.symbol_id       = symbol_id;
    m.price           = price;
    m.quantity         = quantity;
    m.buy_order_id    = buy_order_id;
    m.sell_order_id   = sell_order_id;
    m.aggressor_side  = aggressor_side;
    return m;
}

[[nodiscard]] inline Heartbeat make_heartbeat() noexcept {
    return Heartbeat{};
}

} // namespace msg
} // namespace exchange
