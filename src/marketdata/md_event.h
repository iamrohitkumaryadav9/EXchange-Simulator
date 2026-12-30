#pragma once
// Market data events: order by order, in the style of Nasdaq ITCH.
//
// They let a client rebuild the book exactly, including queue order:
//   Add      a new order now rests at the back of its price level
//   Execute  part or all of a resting order traded, at that order's price
//   Reduce   a resting order lost quantity but kept its place
//   Delete   a resting order left the book
// A reprice is a Delete and then an Add with the same order id.

#include <cstdint>
#include <type_traits>

#include "common/types.h"

namespace exchange {

enum class MdType : uint8_t { Add = 'A', Execute = 'E', Reduce = 'X', Delete = 'D' };

struct MdEvent {
    uint64_t order_id = 0;
    int64_t price = 0;      // Add only
    uint64_t trade_id = 0;  // Execute only
    uint64_t timestamp_ns = 0;
    uint32_t symbol = 0;
    uint32_t quantity = 0;  // Add: resting size. Execute, Reduce: how much
    MdType type = MdType::Add;
    Side side = Side::Buy;  // Add only
    uint8_t reserved[6] = {};
};
static_assert(sizeof(MdEvent) == 48 && std::is_trivially_copyable_v<MdEvent>);

}  // namespace exchange
