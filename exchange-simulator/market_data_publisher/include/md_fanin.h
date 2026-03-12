#pragma once
// ============================================================================
//  md_fanin.h — Market Data Fan-In: Merge N Shard MDP Queues into One
// ============================================================================
//
//  Each matching engine shard writes trade events and book updates to its
//  own per-shard MDP SPSC queue. The MDFanIn thread reads from ALL shard
//  MDP queues (round-robin) and pushes into a single consolidated output
//  queue that the MarketDataPublisher consumes.
//
//  Architecture:
//    Shard[0] MDP queue ─┐
//    Shard[1] MDP queue ──┤  MDFanIn  ──→  /mdp_queue  ──→  Publisher
//    Shard[2] MDP queue ──┤  (merge)       (unified)       (multicast)
//    Shard[3] MDP queue ─┘
//
//  The fan-in stamps a global monotonic sequence number on each merged
//  message, providing a total ordering across all shards.
//
//  This thread runs on a dedicated core (SHARD_CORES.md_fanin) to avoid
//  interfering with either the shard matching loops or the publisher.
//
// ============================================================================

#include <cstdint>
#include <array>
#include <messages.h>
#include <spsc_queue.h>
#include <sharded_ipc.h>
#include <shard_config.h>
#include <shm_utils.h>
#include <cpu_pinning.h>
#include <cstdio>
#include <cstring>

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#endif

namespace exchange {

class MDFanIn {
public:
    explicit MDFanIn(uint32_t num_shards = NUM_SHARDS)
        : num_shards_(num_shards) {}

    void run() {
        std::printf("[MD_FANIN] Starting market data fan-in (%u shards)\n",
                    num_shards_);

        // Pin to dedicated core
        pin_to_core(SHARD_CORES.md_fanin);

        // ─── Attach to all per-shard MDP queues ─────────────────────
        std::printf("[MD_FANIN] Waiting for shard MDP queues...\n");
        bool all_attached = false;
        while (!all_attached && running_) {
            all_attached = true;
            for (uint32_t i = 0; i < num_shards_; ++i) {
                if (shard_mdp_[i]) continue;
                try {
                    shard_mdp_[i] = init_shard_mdp(i, false);
                    if (shard_mdp_[i]) {
                        std::printf("[MD_FANIN]   Attached to shard %u MDP queue\n", i);
                    } else {
                        all_attached = false;
                    }
                } catch (...) {
                    all_attached = false;
                }
            }
            if (!all_attached) usleep(100'000);
        }

        // ─── Create the merged output queue ─────────────────────────
        try {
            merged_queue_ = init_shm<SPSCQueue<MDMessage, 4096>>(
                SHM_LEGACY_MDP, true);
            std::printf("[MD_FANIN] Merged MDP queue ready: %s\n", SHM_LEGACY_MDP);
        } catch (...) {
            std::fprintf(stderr, "[MD_FANIN] Failed to create merged MDP queue\n");
            return;
        }

        running_ = true;
        std::printf("[MD_FANIN] Fan-in running on core %d...\n",
                    get_current_core());

        // ─── Main loop: round-robin poll all shard MDP queues ───────
        MDMessage msg{};
        while (running_) {
            bool any_activity = false;

            for (uint32_t shard = 0; shard < num_shards_; ++shard) {
                if (!shard_mdp_[shard]) continue;

                // Drain up to 8 messages per shard per cycle
                for (int batch = 0; batch < 8; ++batch) {
                    if (!shard_mdp_[shard]->try_pop(&msg)) break;

                    // Stamp global sequence number for total ordering
                    msg.seq_num = global_seq_++;

                    merged_queue_->try_push(msg);
                    any_activity = true;
                }
            }

            if (!any_activity) {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                _mm_pause();
#endif
            }
        }

        std::printf("[MD_FANIN] Stopped.\n");
    }

    void stop() noexcept { running_ = false; }

private:
    uint32_t num_shards_;
    bool running_ = true;
    uint64_t global_seq_ = 1;

    // Per-shard MDP input queues (consumer side)
    std::array<ShardMDPQueue*, NUM_SHARDS> shard_mdp_{};

    // Merged output queue (producer side → consumed by Publisher)
    SPSCQueue<MDMessage, 4096>* merged_queue_ = nullptr;
};

} // namespace exchange
