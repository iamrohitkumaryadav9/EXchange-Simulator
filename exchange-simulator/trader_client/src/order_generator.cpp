// ============================================================================
//  order_generator.cpp — Stochastic market behavior simulation
// ============================================================================

#include "order_generator.h"

namespace exchange {

OrderGenerator::OrderGenerator(uint32_t symbol_id, int64_t mid_price, uint32_t seed)
    : symbol_id_(symbol_id),
      mid_price_(mid_price),
      rng_(seed),
      action_dist_(0.0, 1.0),
      price_dist_(static_cast<double>(mid_price), static_cast<double>(mid_price) * 0.002), // 0.2% variance
      qty_dist_(10, 1000),
      side_dist_(0, 1)
{}

ActionType OrderGenerator::next_action() {
    double p = action_dist_(rng_);
    if (p < 0.70) return ActionType::NEW;
    if (p < 0.90) return ActionType::CANCEL;
    return ActionType::MODIFY;
}

NewOrder OrderGenerator::generate_new_order(uint64_t client_order_id) {
    NewOrder msg{};
    msg.header.msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    // msg_len and timestamp_ns are set by Serializer

    msg.client_order_id = client_order_id;
    msg.symbol_id       = symbol_id_;
    
    // Nearest cent
    double raw_price = price_dist_(rng_);
    // Truncate to $0.01 ticks assuming PRICE_SCALE = 1e8
    msg.price = static_cast<int64_t>(raw_price / 1'000'000.0) * 1'000'000LL;
    if (msg.price <= 0) msg.price = 1'000'000LL;

    msg.quantity        = qty_dist_(rng_);
    msg.side            = generate_side();
    msg.order_type      = OrderType::LIMIT;
    msg.time_in_force   = TimeInForce::GTC;

    return msg;
}

Side OrderGenerator::generate_side() {
    return side_dist_(rng_) == 0 ? Side::BUY : Side::SELL;
}

} // namespace exchange
