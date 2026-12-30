#pragma once
// ============================================================================
//  gateway_producer.h — Single Producer for the Event Ring Buffer
// ============================================================================
//
//  The gateway is the SOLE writer into the EventRingBuffer.
//  This guarantees:
//    • No contention — only one thread writes
//    • No CAS operations — no atomic read-modify-write
//    • No mutex — cursor advance is a plain store
//
//  The producer claims a slot by incrementing its sequence counter,
//  writes the event data into the slot, then publishes via release store.
//
//  Backpressure:
//    If the ring is full (producer has lapped the slowest consumer),
//    the producer spins until the consumer advances. This is the
//    Disruptor's explicit backpressure mechanism.
//
// ============================================================================

#include <cstdint>
#include <atomic>
#include <sequence_barrier.h>
#include <event_ring_buffer.h>
#include <timestamp.h>

namespace exchange {

template <size_t RingSize = DEFAULT_RING_SIZE>
class GatewayProducer {
public:
    // consumer_cursor: the SLOWEST consumer in the pipeline
    // (typically the last stage's cursor, or the slowest if fan-out)
    explicit GatewayProducer(EventRingBuffer<RingSize>& ring,
                              const SequenceCursor& consumer_cursor)
        : ring_(ring)
        , consumer_cursor_(consumer_cursor)
        , cached_consumer_(0)
    {
        cursor_.value.store(0, std::memory_order_relaxed);
        next_seq_ = 0;
    }

    // Non-copyable
    GatewayProducer(const GatewayProducer&) = delete;
    GatewayProducer& operator=(const GatewayProducer&) = delete;

    // ─── Claim a slot in the ring buffer ────────────────────────────
    //
    //  Returns a pointer to the event slot. The caller must populate
    //  the event and then call publish() to make it visible.
    //
    //  This two-phase approach lets the caller write directly into
    //  the ring slot — zero-copy from network buffer to ring.
    //
    [[nodiscard]] ExchangeEvent* claim() noexcept {
        uint64_t seq = next_seq_;

        // Backpressure: check if we've lapped the consumer (ring full)
        // Only applies after we've written at least RingSize events.
        // Before that, the ring can't be full.
        if (seq >= RingSize) [[likely]] {
            uint64_t wrap_point = seq - RingSize;
            if (wrap_point >= cached_consumer_) [[unlikely]] {
                // Spin until consumer advances past wrap_point
                while (wrap_point >= (cached_consumer_ = consumer_cursor_.load_acquire())) {
                    _mm_pause();
                }
            }
        }

        ExchangeEvent* evt = ring_.at(seq);
        evt->reset();
        evt->sequence = seq;
        evt->timestamp_ns = clock_ns();
        return evt;
    }

    // ─── Publish the claimed event to downstream stages ─────────────
    //
    //  Must be called after claim() + populating the event.
    //  The release store ensures all event writes are visible before
    //  the cursor advance is visible to consumers.
    //
    void publish() noexcept {
        ++next_seq_;
        cursor_.publish(next_seq_);
    }

    // ─── Convenience: claim + populate NewOrder + publish ────────────
    void publish_new_order(const NewOrder& order) noexcept {
        ExchangeEvent* evt = claim();
        evt->msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(NewOrder));
        evt->payload.new_order = order;
        publish();
    }

    void publish_cancel_order(const CancelOrder& cancel) noexcept {
        ExchangeEvent* evt = claim();
        evt->msg_type = static_cast<uint16_t>(MsgType::CANCEL_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(CancelOrder));
        evt->payload.cancel_order = cancel;
        publish();
    }

    void publish_modify_order(const ModifyOrder& modify) noexcept {
        ExchangeEvent* evt = claim();
        evt->msg_type = static_cast<uint16_t>(MsgType::MODIFY_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(ModifyOrder));
        evt->payload.modify_order = modify;
        publish();
    }

    // ─── Access producer cursor (used as upstream by first stage) ────
    [[nodiscard]] const SequenceCursor& cursor() const noexcept {
        return cursor_;
    }

    [[nodiscard]] SequenceCursor& cursor() noexcept {
        return cursor_;
    }

    [[nodiscard]] uint64_t next_sequence() const noexcept {
        return next_seq_;
    }

private:
    EventRingBuffer<RingSize>& ring_;
    const SequenceCursor&      consumer_cursor_;
    SequenceCursor             cursor_;
    uint64_t                   next_seq_;
    uint64_t                   cached_consumer_;
};

} // namespace exchange
