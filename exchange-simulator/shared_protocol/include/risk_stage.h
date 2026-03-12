#pragma once
// ============================================================================
//  risk_stage.h — Risk Validation Pipeline Stage
// ============================================================================
//
//  Wraps the existing RiskEngine::check_order() into a pipeline stage.
//  Sets evt->risk.result and evt->flags |= RISK_CHECKED.
//  Rejected orders get the RISK_REJECTED flag — downstream stages skip them.
//
// ============================================================================

#include <pipeline_stage.h>
#include <risk_engine.h>

namespace exchange {

template <size_t RingSize = DEFAULT_RING_SIZE>
class RiskStage : public PipelineStage<RingSize> {
public:
    RiskStage(EventRingBuffer<RingSize>& ring,
              const SequenceCursor& upstream,
              RiskEngine& risk_engine)
        : PipelineStage<RingSize>("RiskStage", ring, upstream)
        , risk_engine_(risk_engine)
    {}

protected:
    void process(ExchangeEvent& evt) override {
        // Only risk-check order messages
        if (evt.type() == MsgType::NEW_ORDER) {
            const auto& order = evt.payload.new_order;
            RiskRejectReason result = risk_engine_.check_order(
                0,  // account_id (derived from session in production)
                order.symbol_id,
                order.side,
                order.price,
                order.quantity
            );

            evt.risk.result = result;
            if (result != RiskRejectReason::NONE) {
                evt.flags |= EventFlags::RISK_REJECTED;
            }
        }

        evt.flags |= EventFlags::RISK_CHECKED;
    }

private:
    RiskEngine& risk_engine_;
};

} // namespace exchange
