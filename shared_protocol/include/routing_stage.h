#pragma once
// ============================================================================
//  routing_stage.h — Symbol-to-Shard Routing Pipeline Stage
// ============================================================================
//
//  Computes the target shard for each event using the existing
//  symbol_to_shard() bitmask function and sets evt->target_shard.
//
//  This is the simplest stage — a single AND instruction per event.
//  It exists as a separate stage for pipeline symmetry and to allow
//  future routing strategies (e.g., load-balanced, affinity-based).
//
// ============================================================================

#include <pipeline_stage.h>
#include <shard_config.h>

namespace exchange {

template <size_t RingSize = DEFAULT_RING_SIZE>
class RoutingStage : public PipelineStage<RingSize> {
public:
    RoutingStage(EventRingBuffer<RingSize>& ring,
                 const SequenceCursor& upstream)
        : PipelineStage<RingSize>("RoutingStage", ring, upstream)
    {}

protected:
    void process(ExchangeEvent& evt) override {
        // Skip rejected orders
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::ROUTED;
            return;
        }

        // Compute shard using existing bitmask routing
        uint32_t symbol_id = evt.get_symbol_id();
        evt.target_shard = symbol_to_shard(symbol_id);

        evt.flags |= EventFlags::ROUTED;
    }
};

} // namespace exchange
