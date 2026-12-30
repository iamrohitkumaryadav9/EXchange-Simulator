#pragma once
// The order entry protocol between a trader and the gateway, over TCP.
//
// Every message starts with a 4-byte header. All numbers are little-endian, and
// all messages have a fixed size. The first message must be Logon. The gateway
// answers with LogonAck, and after that sends one ExecMessage per report.

#include <cstdint>
#include <cstring>
#include <type_traits>

#include "common/types.h"

namespace exchange::wire {

inline constexpr uint8_t kVersion = 2;

enum class Type : uint8_t { Logon = 1, New = 2, Cancel = 3, Modify = 4, LogonAck = 11, Exec = 12 };

struct Header {
    uint16_t length;  // of the whole message, header included
    Type type;
    uint8_t version;
};

struct Logon {
    Header header;
    uint32_t account;
};
struct New {
    Header header;
    uint32_t symbol;
    uint64_t client_order_id;
    int64_t price;
    uint32_t quantity;
    Side side;
    OrderType order_type;
    TimeInForce tif;
    uint8_t reserved;
};
struct Cancel {
    Header header;
    uint32_t symbol;
    uint64_t client_order_id;
    uint64_t order_id;
};
struct Modify {
    Header header;
    uint32_t symbol;
    uint64_t client_order_id;
    uint64_t order_id;
    int64_t price;
    uint32_t quantity;
    uint32_t reserved;
};
struct LogonAck {
    Header header;
    uint16_t accepted;
    Reason reason;
};
struct Exec {
    Header header;
    uint32_t reserved;
    ExecReport report;
};

static_assert(sizeof(Header) == 4 && sizeof(Logon) == 8 && sizeof(New) == 32);
static_assert(sizeof(Cancel) == 24 && sizeof(Modify) == 40);
static_assert(sizeof(LogonAck) == 8 && sizeof(Exec) == 72);

inline constexpr size_t kMaxClientMessage = sizeof(Modify);

template <typename M>
[[nodiscard]] M make(Type t) noexcept {
    static_assert(std::is_trivially_copyable_v<M>);
    M m{};
    m.header = {sizeof(M), t, kVersion};
    return m;
}

// The size a message of this type must have, or 0 if clients may not send it.
[[nodiscard]] constexpr size_t client_message_size(Type t) noexcept {
    switch (t) {
        case Type::Logon:
            return sizeof(Logon);
        case Type::New:
            return sizeof(New);
        case Type::Cancel:
            return sizeof(Cancel);
        case Type::Modify:
            return sizeof(Modify);
        default:
            return 0;
    }
}

}  // namespace exchange::wire
