#pragma once
// ============================================================================
//  market_data_stage.h — Market Data Publication Pipeline Stage
// ============================================================================
//
//  Final stage in the pipeline. Reads match results from events and
//  generates trade events and book updates for downstream consumers.
//
//  Output modes:
//    1. Callback-based (default): user provides a callback function
//    2. SPSC queue: pushes to existing MDMessage SPSC queue
//
// ============================================================================

#include <functional>
#include <pipeline_stage.h>

namespace exchange {

// ============================================================================
//  MarketDataOutput — Trade and book update callbacks
// ============================================================================
struct MarketDataOutput {
    std::function<void(const ExchangeEvent&)> on_trade;
    std::function<void(const ExchangeEvent&)> on_book_update;
};

template <size_t RingSize = DEFAULT_RING_SIZE>
class MarketDataStage : public PipelineStage<RingSize> {
public:
    MarketDataStage(EventRingBuffer<RingSize>& ring,
                    const SequenceCursor& upstream,
                    MarketDataOutput output = {})
        : PipelineStage<RingSize>("MarketDataStage", ring, upstream)
        , output_(std::move(output))
    {}

    // Statistics
    [[nodiscard]] uint64_t trades_published() const noexcept {
        return trades_published_;
    }
    [[nodiscard]] uint64_t events_processed() const noexcept {
        return events_processed_;
    }

protected:
    void process(ExchangeEvent& evt) override {
        ++events_processed_;

        // Skip rejected orders
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::PUBLISHED;
            return;
        }

        // Publish trades for events with fills
        if (evt.match.num_fills > 0 && output_.on_trade) {
            output_.on_trade(evt);
            trades_published_ += evt.match.num_fills;
        }

        // Publish book updates for order events
        if (evt.type() == MsgType::NEW_ORDER ||
            evt.type() == MsgType::CANCEL_ORDER ||
            evt.type() == MsgType::MODIFY_ORDER) {
            if (output_.on_book_update) {
                output_.on_book_update(evt);
            }
        }

        evt.flags |= EventFlags::PUBLISHED;
    }

private:
    MarketDataOutput output_;
    uint64_t trades_published_ = 0;
    uint64_t events_processed_ = 0;
};

} // namespace exchange
