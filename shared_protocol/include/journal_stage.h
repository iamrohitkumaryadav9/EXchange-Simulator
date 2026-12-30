#pragma once
// ============================================================================
//  journal_stage.h — Write-Ahead Journal Pipeline Stage
// ============================================================================
//
//  Wraps the existing JournalWriter::append() into a pipeline stage.
//  Journals every non-rejected event before it reaches the matching engine.
//  Rejected orders are skipped (no need to journal them).
//
// ============================================================================

#include <pipeline_stage.h>
#include <journal.h>

namespace exchange {

template <size_t RingSize = DEFAULT_RING_SIZE>
class JournalStage : public PipelineStage<RingSize> {
public:
    JournalStage(EventRingBuffer<RingSize>& ring,
                 const SequenceCursor& upstream,
                 JournalWriter& journal)
        : PipelineStage<RingSize>("JournalStage", ring, upstream)
        , journal_(journal)
    {}

protected:
    void process(ExchangeEvent& evt) override {
        // Skip rejected orders — don't pollute journal
        if (evt.is_rejected()) {
            evt.flags |= EventFlags::JOURNALED;
            return;
        }

        // Determine payload pointer and length based on message type
        const void* payload = nullptr;
        uint16_t    payload_len = 0;

        switch (evt.type()) {
            case MsgType::NEW_ORDER:
                payload     = &evt.payload.new_order;
                payload_len = static_cast<uint16_t>(sizeof(NewOrder));
                break;
            case MsgType::CANCEL_ORDER:
                payload     = &evt.payload.cancel_order;
                payload_len = static_cast<uint16_t>(sizeof(CancelOrder));
                break;
            case MsgType::MODIFY_ORDER:
                payload     = &evt.payload.modify_order;
                payload_len = static_cast<uint16_t>(sizeof(ModifyOrder));
                break;
            default:
                // Non-order messages: still journal them
                payload     = evt.payload.raw;
                payload_len = evt.msg_len;
                break;
        }

        if (payload && payload_len > 0) {
            (void)journal_.append(
                evt.type(),
                evt.target_shard,   // shard_id (may be 0 if not yet routed)
                payload,
                payload_len
            );
        }

        evt.flags |= EventFlags::JOURNALED;
    }

private:
    JournalWriter& journal_;
};

} // namespace exchange
