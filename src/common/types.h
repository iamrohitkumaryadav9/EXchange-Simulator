#pragma once
// Types shared by every component. Everything here is fixed-size and trivially
// copyable, because Command goes through shared memory and onto disk as is.

#include <cstdint>
#include <type_traits>

namespace exchange {

// Prices are integers: real price x 10^8. No floating point anywhere.
inline constexpr int64_t kPriceScale = 100'000'000;

enum class Side : uint8_t { Buy = 0, Sell = 1 };
enum class OrderType : uint8_t { Limit = 0, Market = 1 };
enum class TimeInForce : uint8_t {
    Gtc = 0,  // rest until filled or cancelled
    Ioc = 1,  // fill what is possible now, cancel the rest
    Fok = 2,  // fill everything now, or nothing at all
};

[[nodiscard]] constexpr Side opposite(Side s) noexcept {
    return s == Side::Buy ? Side::Sell : Side::Buy;
}

enum class CommandType : uint8_t { New = 1, Cancel = 2, Modify = 3 };

// One instruction to a matching shard. The journal is a list of these, and a
// shard's whole state is a pure function of that list.
struct Command {
    uint64_t seq = 0;           // assigned by the shard when it accepts the command
    uint64_t timestamp_ns = 0;  // stamped by the gateway, never re-read on replay
    uint64_t client_order_id = 0;
    uint64_t order_id = 0;  // Cancel and Modify: which order
    int64_t price = 0;
    uint32_t account = 0;
    uint32_t symbol = 0;
    uint32_t quantity = 0;  // Modify: the new total quantity, including filled
    CommandType type = CommandType::New;
    Side side = Side::Buy;
    OrderType order_type = OrderType::Limit;
    TimeInForce tif = TimeInForce::Gtc;
    uint32_t reserved = 0;
    uint32_t crc = 0;  // journal checksum over the 60 bytes before it
};
static_assert(sizeof(Command) == 64 && std::is_trivially_copyable_v<Command>);

enum class ExecType : uint8_t {
    New = 0,
    PartialFill = 1,
    Fill = 2,
    Canceled = 3,
    Rejected = 4,
    Modified = 5,
};

enum class Reason : uint16_t {
    None = 0,
    // Request is malformed
    UnknownSymbol = 1,
    InvalidPrice = 2,
    InvalidQuantity = 3,
    InvalidField = 4,
    // Request is fine, but cannot be done
    UnknownOrder = 10,  // also returned for someone else's order
    BookFull = 11,
    // Risk
    OrderTooLarge = 20,
    PriceOutsideBand = 21,
    PositionLimit = 22,
    // Why the rest of an order was cancelled
    UserRequested = 30,
    NotFilledImmediately = 31,
    FokNotFillable = 32,
    SelfTradePrevented = 33,
    // Raised by the gateway
    RateLimited = 40,
    Busy = 41,
    EngineDown = 42,
    NotLoggedOn = 43,
};

// What a shard tells the owner of an order.
struct ExecReport {
    uint64_t client_order_id = 0;
    uint64_t order_id = 0;
    uint64_t trade_id = 0;
    uint64_t timestamp_ns = 0;  // timestamp of the command that caused it
    int64_t price = 0;          // fills: trade price. otherwise: order price
    uint32_t account = 0;
    uint32_t symbol = 0;
    uint32_t quantity = 0;  // fills: this fill. otherwise: order quantity
    uint32_t leaves_qty = 0;
    uint32_t cum_qty = 0;
    ExecType exec_type = ExecType::New;
    Side side = Side::Buy;
    Reason reason = Reason::None;
};
static_assert(sizeof(ExecReport) == 64 && std::is_trivially_copyable_v<ExecReport>);

}  // namespace exchange
