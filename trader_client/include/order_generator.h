#pragma once
// ============================================================================
//  order_generator.h — Stochastic market behavior simulation
// ============================================================================

#include <messages.h>
#include <random>
#include <cstdint>

namespace exchange {

enum class ActionType {
    NEW,
    CANCEL,
    MODIFY
};

class OrderGenerator {
public:
    OrderGenerator(uint32_t symbol_id, int64_t mid_price, uint32_t seed);

    // Roll the dice to decide next action (70/20/10)
    ActionType next_action();

    // Generate a new limit order around mid price
    NewOrder generate_new_order(uint64_t client_order_id);

    // Pick a side uniformly
    Side generate_side();

private:
    uint32_t symbol_id_;
    int64_t  mid_price_;

    std::mt19937 rng_;
    std::uniform_real_distribution<double> action_dist_;
    std::normal_distribution<double>       price_dist_;
    std::uniform_int_distribution<uint32_t> qty_dist_;
    std::uniform_int_distribution<int>      side_dist_;
};

} // namespace exchange
