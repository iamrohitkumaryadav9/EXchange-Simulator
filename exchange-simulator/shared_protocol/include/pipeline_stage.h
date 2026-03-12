#pragma once
// ============================================================================
//  pipeline_stage.h — Base Class for Disruptor Pipeline Stages
// ============================================================================
//
//  Each stage in the pipeline inherits from PipelineStage and implements
//  the process() method. The base class provides:
//
//    • Sequence barrier wait loop (spin on upstream cursor)
//    • Cursor advancement (publish progress to downstream)
//    • Running flag for graceful shutdown
//    • Prefetch of next event while processing current one
//
//  Processing loop:
//    while (running) {
//        available = barrier.wait_for(next_seq);
//        // batch: process all events up to available
//        for (seq = next_seq; seq < available; ++seq) {
//            prefetch(seq + 1);
//            process(ring[seq]);
//            cursor.publish(seq + 1);
//        }
//        next_seq = available;
//    }
//
//  This batching loop is critical for throughput: when the upstream is
//  faster than this stage, we process burst-available events without
//  re-checking the barrier on every event.
//
// ============================================================================

#include <cstdint>
#include <atomic>
#include <string>
#include <sequence_barrier.h>
#include <event_ring_buffer.h>
#include <cpu_pinning.h>

namespace exchange {

// ============================================================================
//  PipelineStage — Abstract base for all disruptor stages
// ============================================================================

template <size_t RingSize = DEFAULT_RING_SIZE>
class PipelineStage {
public:
    PipelineStage(const std::string& name,
                  EventRingBuffer<RingSize>& ring,
                  const SequenceCursor& upstream)
        : name_(name)
        , ring_(ring)
        , barrier_(upstream)
    {
        cursor_.value.store(0, std::memory_order_relaxed);
    }

    virtual ~PipelineStage() = default;

    // Non-copyable
    PipelineStage(const PipelineStage&) = delete;
    PipelineStage& operator=(const PipelineStage&) = delete;

    // ─── Main event processing loop ─────────────────────────────────
    //
    //  Call this from the stage's dedicated thread.
    //  Optionally pins to a specific CPU core first.
    //
    void run(int core_id = -1) {
        if (core_id >= 0) {
            pin_to_core(core_id);
        }

        running_.store(true, std::memory_order_release);
        uint64_t next_seq = 0;

        while (running_.load(std::memory_order_relaxed)) [[likely]] {
            // Wait for upstream to advance past our next sequence
            uint64_t available = barrier_.wait_for(next_seq);

            // Process all available events in a batch
            while (next_seq < available) {
                // Prefetch next event into L1 cache while processing current
                if (next_seq + 1 < available) [[likely]] {
                    ring_.prefetch(next_seq + 1);
                }

                // Process this event
                ExchangeEvent& evt = ring_[next_seq];
                process(evt);

                // Publish our progress to downstream stages
                // Release semantics ensure process() writes are visible
                cursor_.publish(next_seq + 1);
                ++next_seq;
            }
        }
    }

    // ─── Stop the stage gracefully ──────────────────────────────────
    void stop() noexcept {
        running_.store(false, std::memory_order_release);
    }

    // ─── Access this stage's cursor (for downstream barrier) ────────
    [[nodiscard]] const SequenceCursor& cursor() const noexcept {
        return cursor_;
    }

    [[nodiscard]] SequenceCursor& cursor() noexcept {
        return cursor_;
    }

    // ─── Stage identity ─────────────────────────────────────────────
    [[nodiscard]] const std::string& name() const noexcept { return name_; }

    [[nodiscard]] bool is_running() const noexcept {
        return running_.load(std::memory_order_relaxed);
    }

protected:
    // ─── Override this: stage-specific event processing ─────────────
    //
    //  The event is passed by reference — modify it in-place.
    //  Stages should set their specific fields (risk result, shard id, etc.)
    //  and set the corresponding EventFlags bit.
    //
    virtual void process(ExchangeEvent& evt) = 0;

    std::string                 name_;
    EventRingBuffer<RingSize>&  ring_;
    SequenceBarrier             barrier_;
    SequenceCursor              cursor_;
    std::atomic<bool>           running_{false};
};

} // namespace exchange
