#pragma once
// ============================================================================
//  messages.h — Compact Binary Network Protocol for Exchange Simulator
// ============================================================================
//
//  DESIGN PRINCIPLES:
//    1. Fixed-size, flat structs — no pointers, no variable-length fields
//    2. #pragma pack(push,1) — wire-exact layout, no compiler padding
//    3. Prices as int64_t fixed-point (value × 10^8) — no floating-point
//    4. static_assert on every struct size — catches layout drift at compile time
//    5. Trivially copyable — memcpy for serialization, reinterpret_cast for parse
//    6. Cache-line considerations — hot fields first, cold fields last
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <type_traits>

// ============================================================================
//  Constants
// ============================================================================
namespace exchange {

// Fixed-point price multiplier: real_price = price_raw / PRICE_SCALE
inline constexpr int64_t  PRICE_SCALE        = 100'000'000LL;   // 10^8
inline constexpr uint32_t MAX_SYMBOL_LEN      = 8;
inline constexpr uint32_t MAX_BOOK_DEPTH      = 10;
inline constexpr uint16_t PROTOCOL_VERSION     = 1;

// ============================================================================
//  Alignment requirement for zero-copy message access
// ============================================================================
//  All message structs use alignas(8) so that reinterpret_cast from
//  8-byte-aligned SPSC queue slots and recv buffers is always safe.
//  Combined with #pragma pack(1) for wire-exact internal layout.
inline constexpr size_t MSG_ALIGN = 8;

// ============================================================================
//  Enumerations (uint8_t to minimize wire size)
// ============================================================================

enum class MsgType : uint16_t {
    // ---- Client → Gateway ----
    NEW_ORDER           = 0x0001,
    CANCEL_ORDER        = 0x0002,
    MODIFY_ORDER        = 0x0003,

    // ---- Gateway → Client ----
    EXECUTION_REPORT    = 0x0101,
    CANCEL_ACK          = 0x0102,
    CANCEL_REJECT       = 0x0103,
    MODIFY_ACK          = 0x0104,
    MODIFY_REJECT       = 0x0105,
    ORDER_REJECT        = 0x0106,

    // ---- Internal: Gateway ↔ Engine ----
    INTERNAL_NEW_ORDER  = 0x0201,
    INTERNAL_CANCEL     = 0x0202,
    INTERNAL_MODIFY     = 0x0203,
    INTERNAL_EXEC_RPT   = 0x0204,

    // ---- Engine → Market Data Publisher ----
    TRADE_EVENT         = 0x0301,
    ORDER_BOOK_UPDATE   = 0x0302,

    // ---- Session Management ----
    HEARTBEAT           = 0xFF01,
    LOGON               = 0xFF02,
    LOGOUT              = 0xFF03,
};

enum class Side : uint8_t {
    BUY  = 0,
    SELL = 1,
};

enum class OrderType : uint8_t {
    LIMIT  = 0,
    MARKET = 1,
};

enum class TimeInForce : uint8_t {
    GTC = 0,    // Good-Till-Cancel
    IOC = 1,    // Immediate-Or-Cancel
    FOK = 2,    // Fill-Or-Kill
};

enum class ExecType : uint8_t {
    NEW          = 0,
    PARTIAL_FILL = 1,
    FILL         = 2,
    CANCELED     = 3,
    REJECTED     = 4,
    MODIFIED     = 5,
};

enum class RejectReason : uint16_t {
    NONE                = 0x0000,
    UNKNOWN_SYMBOL      = 0x0001,
    INVALID_PRICE       = 0x0002,
    INVALID_QUANTITY     = 0x0003,
    DUPLICATE_ORDER_ID  = 0x0004,
    UNKNOWN_ORDER_ID    = 0x0005,
    RATE_LIMIT_EXCEEDED = 0x0006,
    MARKET_CLOSED       = 0x0007,
    INSUFFICIENT_QTY    = 0x0008,
    PRICE_OUT_OF_BAND   = 0x0009,
    INTERNAL_ERROR      = 0xFFFF,
};

// ============================================================================
//  Message Header (common prefix on EVERY message)
// ============================================================================
//
//  Wire layout (20 bytes):
//  ┌──────────┬──────────┬───────────────┬───────────────┐
//  │ msg_type │ msg_len  │ sequence_num  │ timestamp_ns  │
//  │ 2 bytes  │ 2 bytes  │ 8 bytes       │ 8 bytes       │
//  └──────────┴──────────┴───────────────┴───────────────┘
//
#pragma pack(push, 1)

struct alignas(MSG_ALIGN) MessageHeader {
    uint16_t msg_type;       // MsgType enum
    uint16_t msg_len;        // Total message length including this header
    uint64_t sequence_num;   // Per-session monotonic sequence number
    uint64_t timestamp_ns;   // CLOCK_MONOTONIC nanosecond timestamp
};
static_assert(sizeof(MessageHeader) == 20);
static_assert(std::is_trivially_copyable_v<MessageHeader>);
static_assert(alignof(MessageHeader) >= MSG_ALIGN);

// ============================================================================
//  NEW_ORDER — Client submits a new order
// ============================================================================
//
//  Wire layout (48 bytes):
//  ┌──────────────────────┬──────────────────┬───────────┬───────────┐
//  │ header (20 B)        │ client_order_id  │ symbol_id │ price     │
//  │                      │ 8 bytes          │ 4 bytes   │ 8 bytes   │
//  ├──────────┬───────────┼──────────────────┴───────────┴───────────┤
//  │ quantity │ side      │ order_type │ time_in_force │ _pad        │
//  │ 4 bytes  │ 1 byte   │ 1 byte     │ 1 byte        │ 1 byte      │
//  └──────────┴───────────┴────────────┴───────────────┴─────────────┘
//
struct alignas(MSG_ALIGN) NewOrder {
    MessageHeader header;           //  0: [20]
    uint64_t      client_order_id;  // 20: [8]  client-assigned unique ID
    uint32_t      symbol_id;        // 28: [4]  numeric symbol identifier
    int64_t       price;            // 32: [8]  fixed-point: price × PRICE_SCALE
    uint32_t      quantity;         // 40: [4]  number of shares/contracts
    Side          side;             // 44: [1]  BUY or SELL
    OrderType     order_type;       // 45: [1]  LIMIT or MARKET
    TimeInForce   time_in_force;    // 46: [1]  GTC, IOC, FOK
    uint8_t       _pad0;            // 47: [1]  explicit padding for 48B total
};
static_assert(sizeof(NewOrder) == 48);
static_assert(std::is_trivially_copyable_v<NewOrder>);
static_assert(alignof(NewOrder) >= MSG_ALIGN);

// ============================================================================
//  CANCEL_ORDER — Client requests cancellation of a resting order
// ============================================================================
//
//  Wire layout (40 bytes):
//  ┌──────────────────────┬──────────────────┬──────────────────────┐
//  │ header (20 B)        │ client_order_id  │ exchange_order_id    │
//  │                      │ 8 bytes          │ 8 bytes              │
//  ├──────────────────────┴──────────────────┴──────────────────────┤
//  │ symbol_id (4 B)                                                │
//  └────────────────────────────────────────────────────────────────┘
//
struct alignas(MSG_ALIGN) CancelOrder {
    MessageHeader header;              //  0: [20]
    uint64_t      client_order_id;     // 20: [8]  client's original order ID
    uint64_t      exchange_order_id;   // 28: [8]  exchange-assigned order ID
    uint32_t      symbol_id;           // 36: [4]  for routing to correct engine
};
static_assert(sizeof(CancelOrder) == 40);
static_assert(std::is_trivially_copyable_v<CancelOrder>);
static_assert(alignof(CancelOrder) >= MSG_ALIGN);

// ============================================================================
//  MODIFY_ORDER — Client changes price or quantity of a resting order
// ============================================================================
//
//  Wire layout (56 bytes):
//  ┌──────────────────────┬──────────────────┬──────────────────────┐
//  │ header (20 B)        │ client_order_id  │ exchange_order_id    │
//  │                      │ 8 bytes          │ 8 bytes              │
//  ├──────────────────────┼──────────┬───────┼──────────────┬───────┤
//  │ symbol_id (4 B)      │ new_price (8 B)  │ new_quantity (4 B)   │
//  ├──────────────────────┼──────────┴───────┴──────────────┴───────┤
//  │ side (1) │ _pad (3)  │                                         │
//  └──────────┴────────────┘                                        │
//
struct alignas(MSG_ALIGN) ModifyOrder {
    MessageHeader header;              //  0: [20]
    uint64_t      client_order_id;     // 20: [8]  new client order ID for modify
    uint64_t      exchange_order_id;   // 28: [8]  original exchange order ID
    uint32_t      symbol_id;           // 36: [4]  for routing
    int64_t       new_price;           // 40: [8]  updated price (fixed-point)
    uint32_t      new_quantity;        // 48: [4]  updated quantity
    Side          side;                // 52: [1]  must match original side
    uint8_t       _pad0;               // 53: [1]
    uint16_t      _pad1;               // 54: [2]
};
static_assert(sizeof(ModifyOrder) == 56);
static_assert(std::is_trivially_copyable_v<ModifyOrder>);
static_assert(alignof(ModifyOrder) >= MSG_ALIGN);

// ============================================================================
//  TRADE_EVENT — Engine reports a trade (sent to Market Data Publisher)
// ============================================================================
//
//  Wire layout (56 bytes):
//  ┌──────────────────────┬──────────────────┬──────────────────────┐
//  │ header (20 B)        │ trade_id         │ symbol_id            │
//  │                      │ 8 bytes          │ 4 bytes              │
//  ├──────────────────────┼──────────────────┼──────────────────────┤
//  │ price (8 B)          │ quantity (4 B)   │ buy_order_id (8 B)   │
//  ├──────────────────────┼──────────────────┼─────┬────────────────┤
//  │ sell_order_id (8 B)  │ aggressor_side   │ pad │                │
//  │                      │ (1 B)            │(3 B)│                │
//  └──────────────────────┴──────────────────┴─────┴────────────────┘
//
struct alignas(MSG_ALIGN) TradeEvent {
    MessageHeader header;              //  0: [20]
    uint64_t      trade_id;            // 20: [8]  exchange-assigned trade ID
    uint32_t      symbol_id;           // 28: [4]  traded symbol
    int64_t       price;               // 32: [8]  trade price (fixed-point)
    uint32_t      quantity;            // 40: [4]  traded quantity
    uint64_t      buy_order_id;        // 44: [8]  buyer's exchange order ID
    uint64_t      sell_order_id;       // 52: [8]  seller's exchange order ID
    Side          aggressor_side;      // 60: [1]  who initiated the trade
    uint8_t       _pad0;               // 61: [1]
    uint16_t      _pad1;               // 62: [2]
};
static_assert(sizeof(TradeEvent) == 64);
static_assert(std::is_trivially_copyable_v<TradeEvent>);
static_assert(alignof(TradeEvent) >= MSG_ALIGN);

// ============================================================================
//  ORDER_BOOK_UPDATE — Aggregated book level change (sent to MDP)
// ============================================================================
//
//  Contains up to MAX_BOOK_DEPTH levels per side.
//  Sent as a full-depth snapshot or incremental delta (flag-controlled).
//

struct PriceLevel {
    int64_t  price;         // [8]  price at this level (fixed-point)
    uint32_t quantity;       // [4]  aggregate quantity
    uint16_t order_count;   // [2]  number of orders at this level
    uint16_t _pad0;          // [2]  padding
};
static_assert(sizeof(PriceLevel) == 16);

struct alignas(MSG_ALIGN) OrderBookUpdate {
    MessageHeader header;                         //   0: [20]
    uint32_t      symbol_id;                      //  20: [4]
    uint8_t       num_bid_levels;                  //  24: [1]  populated bid levels
    uint8_t       num_ask_levels;                  //  25: [1]  populated ask levels
    uint8_t       is_snapshot;                     //  26: [1]  1=full snapshot, 0=delta
    uint8_t       _pad0;                           //  27: [1]
    PriceLevel    bids[MAX_BOOK_DEPTH];            //  28: [160] (10 × 16 bytes)
    PriceLevel    asks[MAX_BOOK_DEPTH];            // 188: [160]
};
static_assert(sizeof(OrderBookUpdate) == 348);
static_assert(std::is_trivially_copyable_v<OrderBookUpdate>);
static_assert(alignof(OrderBookUpdate) >= MSG_ALIGN);

// ============================================================================
//  MDMessage — Generic IPC container for SPSC queue to Market Data Publisher
// ============================================================================
//
//  Wire layout (360 bytes):
//  Supports up to the size of OrderBookUpdate.
//
#pragma pack(push, 1)
struct MDMessage {
    uint64_t seq_num;
    uint16_t length;
    uint8_t  payload[350]; // Size of OrderBookUpdate (348) + 2 for alignment
};
static_assert(sizeof(MDMessage) == 360);
static_assert(std::is_trivially_copyable_v<MDMessage>);
#pragma pack(pop)

// ============================================================================
//  EXECUTION_REPORT — Engine response routed through Gateway to Client
// ============================================================================

struct alignas(MSG_ALIGN) ExecutionReport {
    MessageHeader header;              //  0: [20]
    uint64_t      client_order_id;     // 20: [8]
    uint64_t      exchange_order_id;   // 28: [8]
    uint32_t      symbol_id;           // 36: [4]
    int64_t       exec_price;          // 40: [8]  fill price (fixed-point)
    uint32_t      exec_qty;            // 48: [4]  fill quantity this exec
    uint32_t      leaves_qty;          // 52: [4]  remaining qty on book
    uint32_t      cum_qty;             // 56: [4]  cumulative filled qty
    ExecType      exec_type;           // 60: [1]  NEW/FILL/PARTIAL/CANCEL/REJECT
    Side          side;                // 61: [1]
    RejectReason  reject_reason;       // 62: [2]  0 if accepted
};
static_assert(sizeof(ExecutionReport) == 64);
static_assert(std::is_trivially_copyable_v<ExecutionReport>);
static_assert(alignof(ExecutionReport) >= MSG_ALIGN);

// ============================================================================
//  Session messages
// ============================================================================

struct alignas(MSG_ALIGN) Heartbeat {
    MessageHeader header;    //  0: [20]
};
static_assert(sizeof(Heartbeat) == 20);

struct alignas(MSG_ALIGN) Logon {
    MessageHeader header;             //  0: [20]
    uint32_t      client_id;          // 20: [4]  unique trader identifier
    uint16_t      protocol_version;   // 24: [2]  must match PROTOCOL_VERSION
    uint16_t      _pad0;              // 26: [2]
};
static_assert(sizeof(Logon) == 28);

struct alignas(MSG_ALIGN) Logout {
    MessageHeader header;             //  0: [20]
    uint16_t      reason_code;        // 20: [2]  0=normal, 1=error, 2=timeout
    uint16_t      _pad0;              // 22: [2]
};
static_assert(sizeof(Logout) == 24);

#pragma pack(pop)

// ============================================================================
//  Maximum message size across all types (for buffer sizing)
// ============================================================================
inline constexpr size_t MAX_MSG_SIZE = sizeof(OrderBookUpdate);  // 348B

// ============================================================================
//  Compile-time message trait — maps MsgType → struct & expected size
// ============================================================================

template <MsgType T> struct MessageTrait;

#define DEFINE_MSG_TRAIT(ENUM_VAL, STRUCT_TYPE)          \
    template <> struct MessageTrait<MsgType::ENUM_VAL> { \
        using type = STRUCT_TYPE;                        \
        static constexpr uint16_t wire_size =            \
            static_cast<uint16_t>(sizeof(STRUCT_TYPE));  \
    };

DEFINE_MSG_TRAIT(NEW_ORDER,         NewOrder)
DEFINE_MSG_TRAIT(CANCEL_ORDER,      CancelOrder)
DEFINE_MSG_TRAIT(MODIFY_ORDER,      ModifyOrder)
DEFINE_MSG_TRAIT(TRADE_EVENT,       TradeEvent)
DEFINE_MSG_TRAIT(ORDER_BOOK_UPDATE, OrderBookUpdate)
DEFINE_MSG_TRAIT(EXECUTION_REPORT,  ExecutionReport)
DEFINE_MSG_TRAIT(HEARTBEAT,         Heartbeat)
DEFINE_MSG_TRAIT(LOGON,             Logon)
DEFINE_MSG_TRAIT(LOGOUT,            Logout)

#undef DEFINE_MSG_TRAIT

// ============================================================================
//  Runtime message size lookup (for dispatch loops)
// ============================================================================

[[nodiscard]] inline constexpr uint16_t
msg_wire_size(MsgType t) noexcept {
    switch (t) {
        case MsgType::NEW_ORDER:         return sizeof(NewOrder);
        case MsgType::CANCEL_ORDER:      return sizeof(CancelOrder);
        case MsgType::MODIFY_ORDER:      return sizeof(ModifyOrder);
        case MsgType::TRADE_EVENT:       return sizeof(TradeEvent);
        case MsgType::ORDER_BOOK_UPDATE: return sizeof(OrderBookUpdate);
        case MsgType::EXECUTION_REPORT:  return sizeof(ExecutionReport);
        case MsgType::HEARTBEAT:         return sizeof(Heartbeat);
        case MsgType::LOGON:             return sizeof(Logon);
        case MsgType::LOGOUT:            return sizeof(Logout);
        default:                         return 0;
    }
}

} // namespace exchange
