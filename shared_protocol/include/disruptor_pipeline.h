#pragma once
// ============================================================================
//  disruptor_pipeline.h — Full Pipeline Orchestrator
// ============================================================================
//
//  Creates and manages the complete Disruptor-style event pipeline:
//
//    GatewayProducer → RiskStage → JournalStage → RoutingStage
//                   → MatchingStage → MarketDataStage
//
//  Each stage runs on a dedicated thread pinned to a specific CPU core.
//  Stages are connected via SequenceCursor/SequenceBarrier chain.
//
//  Lifecycle:
//    1. DisruptorPipeline(config)  — creates ring buffer + stages
//    2. start()                    — launches threads, pins cores
//    3. producer()                 — get producer for publishing events
//    4. stop()                     — signals all stages, joins threads
//
//  Barrier chain wiring:
//    producer_cursor_ → RiskStage → JournalStage → RoutingStage
//                     → MatchingStage → MarketDataStage
//    md_stage.cursor → GatewayProducer (backpressure)
//
//  Construction order:
//    1. Ring buffer
//    2. Shared producer_cursor_ (the gateway publishes to this)
//    3. All stages (each gets upstream cursor ref)
//    4. GatewayProducer (gets md_stage cursor for backpressure)
//
// ============================================================================

#include <memory>
#include <thread>
#include <vector>
#include <cstdio>

#include <pipeline_config.h>
#include <gateway_producer.h>
#include <risk_stage.h>
#include <journal_stage.h>
#include <routing_stage.h>
#include <matching_stage.h>
#include <market_data_stage.h>
#include <numa_allocator.h>

namespace exchange {

// ============================================================================
//  DisruptorPipeline — Full pipeline lifecycle manager
// ============================================================================

template <size_t RingSize = PIPELINE_RING_SIZE>
class DisruptorPipeline {
public:
    // ─── Construction ───────────────────────────────────────────────
    DisruptorPipeline(RiskEngine& risk_engine,
                      JournalWriter& journal,
                      MarketDataOutput md_output = {},
                      DisruptorCoreLayout cores = DISRUPTOR_CORES)
        : cores_(cores)
    {
        // ── 1. Create ring buffer on gateway's NUMA node ─────────────
        {
            constexpr size_t ring_bytes = sizeof(EventRingBuffer<RingSize>);
            void* ring_mem = numa_alloc_local(ring_bytes, cores_.gateway);
            auto* ring_ptr = new (ring_mem) EventRingBuffer<RingSize>();
            ring_ = std::unique_ptr<EventRingBuffer<RingSize>,
                                    NumaRingDeleter<RingSize>>(
                ring_ptr, NumaRingDeleter<RingSize>{ring_bytes});
        }
        ring_->prefault();

        // ── 2. producer_cursor_ is a member — it lives here ─────────
        //    The producer will publish to this cursor.
        //    RiskStage will read from it as its upstream barrier.

        // ── 3. Create pipeline stages (barrier chain) ───────────────
        risk_stage_ = std::make_unique<RiskStage<RingSize>>(
            *ring_, producer_cursor_, risk_engine
        );

        journal_stage_ = std::make_unique<JournalStage<RingSize>>(
            *ring_, risk_stage_->cursor(), journal
        );

        routing_stage_ = std::make_unique<RoutingStage<RingSize>>(
            *ring_, journal_stage_->cursor()
        );

        matching_stage_ = std::make_unique<MatchingStage<RingSize>>(
            *ring_, routing_stage_->cursor()
        );

        md_stage_ = std::make_unique<MarketDataStage<RingSize>>(
            *ring_, matching_stage_->cursor(), std::move(md_output)
        );

        // ── 4. Create producer with backpressure ────────────────────
        //    The producer checks md_stage cursor to prevent overwriting
        //    events that haven't been fully processed.
        producer_ = std::make_unique<GatewayProducer<RingSize>>(
            *ring_, md_stage_->cursor()
        );

        std::printf("[DISRUPTOR] Pipeline created: ring_size=%zu\n", RingSize);
    }

    ~DisruptorPipeline() {
        stop();
    }

    // Non-copyable, non-movable
    DisruptorPipeline(const DisruptorPipeline&) = delete;
    DisruptorPipeline& operator=(const DisruptorPipeline&) = delete;

    // ─── Start all stage threads ────────────────────────────────────
    void start() {
        if (running_) return;
        running_ = true;

        std::printf("[DISRUPTOR] Starting pipeline stages...\n");

        // Launch consumers first (reverse order) so they're ready
        // before producer starts publishing
        threads_.emplace_back([this]() {
            md_stage_->run(cores_.md_stage);
        });

        threads_.emplace_back([this]() {
            matching_stage_->run(cores_.matching_stage);
        });

        threads_.emplace_back([this]() {
            routing_stage_->run(cores_.routing_stage);
        });

        threads_.emplace_back([this]() {
            journal_stage_->run(cores_.journal_stage);
        });

        threads_.emplace_back([this]() {
            risk_stage_->run(cores_.risk_stage);
        });

        std::printf("[DISRUPTOR] All %zu stage threads launched.\n",
                    threads_.size());
    }

    // ─── Stop all stages and join threads ───────────────────────────
    void stop() {
        if (!running_) return;
        running_ = false;

        std::printf("[DISRUPTOR] Stopping pipeline...\n");

        // Signal all stages to stop
        risk_stage_->stop();
        journal_stage_->stop();
        routing_stage_->stop();
        matching_stage_->stop();
        md_stage_->stop();

        // Unblock any stages stuck in wait_for()
        // by advancing all cursors past current position
        uint64_t wake_seq = producer_->next_sequence() + 2;
        producer_cursor_.publish(wake_seq);
        risk_stage_->cursor().publish(wake_seq);
        journal_stage_->cursor().publish(wake_seq);
        routing_stage_->cursor().publish(wake_seq);
        matching_stage_->cursor().publish(wake_seq);

        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
        threads_.clear();

        std::printf("[DISRUPTOR] Pipeline stopped.\n");
    }

    // ─── Publish an event (two-phase: claim + populate + publish) ───
    //
    //  The caller uses claim() to get a slot, populates it, then
    //  calls publish_event() to make it visible to the pipeline.
    //
    ExchangeEvent* claim_event() noexcept {
        return producer_->claim();
    }

    void publish_event() noexcept {
        // Advance producer cursor AFTER GatewayProducer publishes
        uint64_t seq = producer_->next_sequence();
        producer_->publish();
        producer_cursor_.publish(seq + 1);
    }

    // ─── Convenience: publish a NewOrder in one call ────────────────
    void publish_new_order(const NewOrder& order) noexcept {
        ExchangeEvent* evt = claim_event();
        evt->msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(NewOrder));
        evt->payload.new_order = order;
        publish_event();
    }

    void publish_cancel_order(const CancelOrder& cancel) noexcept {
        ExchangeEvent* evt = claim_event();
        evt->msg_type = static_cast<uint16_t>(MsgType::CANCEL_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(CancelOrder));
        evt->payload.cancel_order = cancel;
        publish_event();
    }

    void publish_modify_order(const ModifyOrder& modify) noexcept {
        ExchangeEvent* evt = claim_event();
        evt->msg_type = static_cast<uint16_t>(MsgType::MODIFY_ORDER);
        evt->msg_len  = static_cast<uint16_t>(sizeof(ModifyOrder));
        evt->payload.modify_order = modify;
        publish_event();
    }

    // ─── Accessors ──────────────────────────────────────────────────
    [[nodiscard]] GatewayProducer<RingSize>& producer() noexcept {
        return *producer_;
    }

    [[nodiscard]] const MarketDataStage<RingSize>& md_stage() const noexcept {
        return *md_stage_;
    }

    [[nodiscard]] const SequenceCursor& producer_cursor() const noexcept {
        return producer_cursor_;
    }

    [[nodiscard]] bool is_running() const noexcept { return running_; }

    [[nodiscard]] EventRingBuffer<RingSize>& ring() noexcept {
        return *ring_;
    }

private:
    // ── NUMA-aware ring buffer deleter ───────────────────────────
    template <size_t RS>
    struct NumaRingDeleter {
        size_t alloc_size = 0;
        void operator()(EventRingBuffer<RS>* ptr) const noexcept {
            if (ptr) {
                ptr->~EventRingBuffer<RS>();
                numa_free_local(ptr, alloc_size);
            }
        }
    };

    DisruptorCoreLayout cores_;
    bool running_ = false;

    // Producer cursor — owned by the pipeline, published by
    // publish_event(). RiskStage reads this as its upstream barrier.
    SequenceCursor producer_cursor_;

    // Ring buffer (NUMA-allocated on gateway's node)
    std::unique_ptr<EventRingBuffer<RingSize>,
                    NumaRingDeleter<RingSize>> ring_;

    // Producer (writes into ring, checks md_stage for backpressure)
    std::unique_ptr<GatewayProducer<RingSize>> producer_;

    // Pipeline stages (in processing order)
    std::unique_ptr<RiskStage<RingSize>>       risk_stage_;
    std::unique_ptr<JournalStage<RingSize>>    journal_stage_;
    std::unique_ptr<RoutingStage<RingSize>>    routing_stage_;
    std::unique_ptr<MatchingStage<RingSize>>   matching_stage_;
    std::unique_ptr<MarketDataStage<RingSize>> md_stage_;

    // Stage threads
    std::vector<std::thread> threads_;
};

} // namespace exchange
