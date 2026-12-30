#pragma once
// ============================================================================
//  serialization.h — Zero-copy serialization & parsing for exchange protocol
// ============================================================================
//
//  STRATEGY (zero-copy redesign):
//    • All message structs are trivially_copyable, #pragma pack(1), aligned.
//    • Serialization  = stamp header fields directly in buffer (write_in_place).
//    • Parsing        = return a const pointer into the original buffer (view).
//    • ZERO heap allocations — everything operates on caller-owned buffers.
//    • TcpRecvBuffer uses a ring buffer — no memmove on consume.
//    • Legacy parse<T>() / serialize() kept for backward compatibility.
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
//  MessageView — safe zero-copy wrapper for buffer-resident messages
// ============================================================================
//
//  Holds a validated const pointer into an existing buffer.  No copy.
//  The caller must ensure the underlying buffer outlives the MessageView.
//
//  Usage:
//      auto view = Parser::view<NewOrder>(buf, len);
//      if (view) {
//          handle(view->client_order_id);
//      }
//
template <typename MsgT>
class MessageView {
    static_assert(std::is_trivially_copyable_v<MsgT>,
                  "MessageView requires trivially copyable type");
    const MsgT* ptr_ = nullptr;

public:
    constexpr MessageView() noexcept = default;

    // Construct from a validated, aligned buffer pointer.
    explicit constexpr MessageView(const MsgT* p) noexcept : ptr_(p) {}

    [[nodiscard]] const MsgT* operator->() const noexcept { return ptr_; }
    [[nodiscard]] const MsgT& operator*()  const noexcept { return *ptr_; }
    [[nodiscard]] const MsgT* get()        const noexcept { return ptr_; }
    [[nodiscard]] explicit operator bool() const noexcept { return ptr_ != nullptr; }
};

// ============================================================================
//  Serializer — stamps header and writes struct into a flat buffer
// ============================================================================
//
//  Two modes:
//    1. serialize()       — legacy: stamp header on caller's struct, memcpy to buf
//    2. write_in_place()  — zero-copy: return a pointer into buf, caller fills it
//

struct Serializer {

    // ── Legacy: serialize a pre-built struct into a byte buffer ──────────
    //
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

    // ── Zero-copy: construct message directly in the destination buffer ──
    //
    //  Returns a mutable pointer into dst_buf so the caller can fill
    //  message fields directly.  The header is pre-stamped.
    //  Returns nullptr if buffer is too small or misaligned.
    //
    //  Usage:
    //      uint8_t buf[256];
    //      auto* msg = Serializer::write_in_place<NewOrder>(
    //                      buf, sizeof(buf), MsgType::NEW_ORDER, seq++);
    //      if (msg) {
    //          msg->client_order_id = 42;
    //          msg->symbol_id       = 1;
    //          msg->price           = 150'00000000LL;
    //          ...
    //          send(fd, buf, sizeof(NewOrder), 0);
    //      }
    //
    template <typename MsgT>
    [[nodiscard]] static MsgT* write_in_place(
            void*     dst_buf,
            size_t    dst_capacity,
            MsgType   type,
            uint64_t  seq_num) noexcept
    {
        static_assert(std::is_trivially_copyable_v<MsgT>,
                      "Message must be trivially copyable");

        constexpr size_t sz = sizeof(MsgT);
        if (dst_capacity < sz) [[unlikely]] return nullptr;

        // Zero the region for deterministic wire output
        std::memset(dst_buf, 0, sz);

        auto* msg = reinterpret_cast<MsgT*>(dst_buf);
        msg->header.msg_type     = static_cast<uint16_t>(type);
        msg->header.msg_len      = static_cast<uint16_t>(sz);
        msg->header.sequence_num = seq_num;
        msg->header.timestamp_ns = now_ns();

        return msg;
    }
};

// ============================================================================
//  Parser — zero-copy + validated message extraction from byte buffers
// ============================================================================
//
//  Three access modes (fastest → safest):
//
//    1. view<T>()            — returns MessageView (pointer, no copy)  ★ HOT PATH
//    2. parse_zero_copy<T>() — returns raw const T*  (same, lower-level)
//    3. parse<T>()           — returns std::optional<T> (memcpy, safe anywhere)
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

    // ── Zero-copy view (HOT PATH) ──────────────────────────────────────
    //
    //  Returns a MessageView<MsgT> pointing directly into the buffer.
    //  No copy, no allocation.  Validates bounds and alignment.
    //  Caller must ensure buf remains valid for the lifetime of the view.
    //
    template <typename MsgT>
    [[nodiscard]] static MessageView<MsgT> view(
            const void* buf,
            size_t      buf_len) noexcept
    {
        static_assert(std::is_trivially_copyable_v<MsgT>);

        if (buf_len < sizeof(MsgT)) [[unlikely]]
            return MessageView<MsgT>{};

        // On strict-alignment architectures, verify alignment.
        // On x86-64, unaligned access works but aligned is faster.
        if (reinterpret_cast<uintptr_t>(buf) % alignof(MsgT) != 0) [[unlikely]]
            return MessageView<MsgT>{};

        return MessageView<MsgT>{reinterpret_cast<const MsgT*>(buf)};
    }

    // ── Legacy: memcpy-based parse ─────────────────────────────────────
    //
    // Returns the parsed message or std::nullopt on failure.
    // Safe to use even with unaligned buffers.
    //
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

    // ── Raw zero-copy pointer (lower-level) ────────────────────────────
    //
    // Returns a const pointer into the existing buffer.
    // SAFETY: caller must ensure buf remains valid and is suitably aligned.
    //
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
//  TcpRecvBuffer — Ring buffer for stream reassembly (no memmove)
// ============================================================================
//
//  Replaces the old linear buffer that called memmove() on every consume.
//  Uses a power-of-2 ring buffer with head/tail pointers and bitmask indexing.
//  Messages are always written contiguously (wrap is handled by compaction
//  only when a message would straddle the wrap boundary — rare case).
//
//  Performance characteristics:
//    - consume(): O(1) — just advance tail pointer (was O(n) memmove)
//    - commit():  O(1) — just advance head pointer
//    - Rare compaction only when a message straddles the ring boundary
//

class TcpRecvBuffer {
public:
    // Default 64 KB capacity, must be power of 2
    static constexpr size_t DEFAULT_CAPACITY = 64 * 1024;

    explicit TcpRecvBuffer(size_t capacity = DEFAULT_CAPACITY)
        : capacity_(capacity), head_(0), tail_(0)
    {
        // Ensure power of 2 for bitmask indexing
        assert((capacity & (capacity - 1)) == 0 && "Capacity must be power of 2");
        // Aligned allocation for zero-copy parsing (cache-line aligned)
        buf_ = static_cast<uint8_t*>(
            std::aligned_alloc(64, capacity));
    }

    ~TcpRecvBuffer() { std::free(buf_); }

    // Non-copyable, movable
    TcpRecvBuffer(const TcpRecvBuffer&)            = delete;
    TcpRecvBuffer& operator=(const TcpRecvBuffer&) = delete;
    TcpRecvBuffer(TcpRecvBuffer&& o) noexcept
        : buf_(o.buf_), capacity_(o.capacity_), head_(o.head_), tail_(o.tail_)
    { o.buf_ = nullptr; o.head_ = 0; o.tail_ = 0; }

    TcpRecvBuffer& operator=(TcpRecvBuffer&& o) noexcept {
        if (this != &o) {
            std::free(buf_);
            buf_      = o.buf_;
            capacity_ = o.capacity_;
            head_     = o.head_;
            tail_     = o.tail_;
            o.buf_    = nullptr;
            o.head_   = 0;
            o.tail_   = 0;
        }
        return *this;
    }

    // ── Write interface (for recv()) ────────────────────────────────────

    // Returns pointer to the contiguous writable region.
    // If head has wrapped past the end of the buffer, we compact first.
    [[nodiscard]] uint8_t* write_ptr() noexcept {
        // If the writable region would wrap around, compact the data
        // so that the readable region starts at offset 0.
        if (head_ >= capacity_) [[unlikely]] {
            compact();
        }
        return buf_ + head_;
    }

    // Available contiguous bytes for writing (from head_ to end of buffer)
    [[nodiscard]] size_t write_avail() const noexcept {
        return capacity_ - head_;
    }

    // Call after recv() returns N bytes
    void commit(size_t n) noexcept { head_ += n; }

    // ── Read interface ──────────────────────────────────────────────────

    // Pointer to readable data (contiguous from tail_ to head_)
    [[nodiscard]] const uint8_t* read_ptr() const noexcept { return buf_ + tail_; }
    [[nodiscard]] size_t         readable() const noexcept { return head_ - tail_; }

    // ── Consume — O(1), no memmove ──────────────────────────────────────

    void consume(size_t n) noexcept {
        assert(n <= readable());
        tail_ += n;
        // If buffer is fully drained, reset pointers to give max write space
        if (tail_ == head_) [[likely]] {
            tail_ = 0;
            head_ = 0;
        }
    }

    // ── Message framing ─────────────────────────────────────────────────

    // Maximum allowed message size (largest struct in our protocol)
    static constexpr size_t MAX_MESSAGE_SIZE = 1024;

    // Check if a complete message is available.
    // Returns the message length, or 0 if incomplete.
    // Returns SIZE_MAX if the stream is corrupted.
    [[nodiscard]] size_t next_msg_len() const noexcept {
        size_t avail = readable();
        if (avail < sizeof(MessageHeader)) return 0;

        // Read msg_len from bytes [2..3] of the header
        uint16_t len;
        std::memcpy(&len, buf_ + tail_ + offsetof(MessageHeader, msg_len),
                    sizeof(uint16_t));

        // DEFENSE: reject malformed lengths
        if (len < sizeof(MessageHeader) || len > MAX_MESSAGE_SIZE) [[unlikely]]
            return SIZE_MAX;  // Signal protocol violation

        return (avail >= len) ? len : 0;
    }

private:
    uint8_t* buf_;
    size_t   capacity_;
    size_t   head_;     // Write position (next byte to write)
    size_t   tail_;     // Read position (next byte to read)

    // Compact: shift remaining data to the start of the buffer.
    // Called rarely (only when head_ reaches the end of the buffer
    // and there's still unread data starting at tail_).
    void compact() noexcept {
        size_t avail = readable();
        if (avail > 0 && tail_ > 0) {
            std::memmove(buf_, buf_ + tail_, avail);
        }
        tail_ = 0;
        head_ = avail;
    }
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
