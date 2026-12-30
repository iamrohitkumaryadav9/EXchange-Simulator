#pragma once
// One matching shard: a thread that owns some symbols and their journal.
//
//   take a batch -> write it to the journal -> match it -> send the results
//
// While one batch is being flushed to disk, new commands collect in the queue and
// form the next batch. So a slower disk makes larger batches, not a longer line of
// single flushes (group commit).

#include <atomic>
#include <cstdint>
#include <string>

#include "core/shard_core.h"
#include "ipc/channel.h"
#include "journal/journal.h"
#include "marketdata/publisher.h"

namespace exchange {

class Shard {
public:
    struct Stats {
        uint64_t recovered = 0;
        uint64_t commands = 0;
        uint64_t batches = 0;
        uint64_t market_data = 0;
        uint64_t undelivered_reports = 0;  // there was no gateway to take them
    };

    Shard(const CoreConfig& cfg, const std::string& journal_path, Durability durability)
        : core_(cfg), journal_(journal_path, cfg.fingerprint(), durability) {}

    // Rebuilds the state from the journal. Market data is made again too, so the
    // publisher ends up with the same books and the same sequence numbers.
    void recover(MdQueue& md) {
        RecoverySink sink{*this, md};
        journal_.replay([&](const Command& c) {
            core_.process(c, sink);
            ++stats_.recovered;
        });
    }

    void run(ShardChannel& channel, const ChannelHeader& header, MdQueue& md,
             const std::atomic<bool>& stop, int core, bool spin) {
        pin_thread(core, ("shard-" + std::to_string(core_.config().shard)).c_str());
        LiveSink sink{*this, channel, header, md};
        Idle idle(spin);
        Command batch[Journal::kMaxBatch];
        refuse_backlog(channel, sink, batch);
        uint64_t last_beat = 0;
        while (true) {
            const bool stopping = stop.load(std::memory_order_acquire);
            const uint64_t now = mono_ns();
            if (now - last_beat > 1'000'000) {
                channel.engine.beat(now);
                last_beat = now;
            }
            const size_t n = channel.commands.pop_batch(batch, Journal::kMaxBatch);
            if (n == 0) {
                if (stopping) break;
                idle.wait();
                continue;
            }
            idle.reset();
            journal_.append({batch, n});  // from here on, these commands are accepted
            for (size_t i = 0; i < n; ++i) core_.process(batch[i], sink);
            stats_.commands += n;
            ++stats_.batches;
        }
        channel.engine.beat(0);  // tells the gateway at once that we are gone
    }

    [[nodiscard]] const ShardCore& core() const noexcept { return core_; }
    [[nodiscard]] const Journal& journal() const noexcept { return journal_; }
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }

private:
    struct RecoverySink {
        Shard& self;
        MdQueue& md;
        void report(const ExecReport&) {}  // the owner may have seen it before the crash
        void market_data(const MdEvent& e) {
            while (!md.try_push({e, true})) cpu_relax();
            ++self.stats_.market_data;
        }
    };

    // Nothing is dropped quietly. If a queue is full, the shard waits, and because
    // commands then back up, the gateway starts to answer "busy" to new orders.
    struct LiveSink {
        Shard& self;
        ShardChannel& channel;
        const ChannelHeader& header;
        MdQueue& md;

        void report(const ExecReport& r) {
            while (!channel.reports.try_push(r)) {
                const uint64_t now = mono_ns();
                channel.engine.beat(now);
                if (!header.gateway.alive(now)) {
                    ++self.stats_.undelivered_reports;
                    return;
                }
                cpu_relax();
            }
        }
        void market_data(const MdEvent& e) {
            // The publisher is a thread of this process, so it cannot die alone.
            while (!md.try_push({e, false})) {
                channel.engine.beat(mono_ns());
                cpu_relax();
            }
            ++self.stats_.market_data;
        }
    };

    // Commands that were waiting when the last engine died. They were never
    // accepted, and running them now, maybe minutes late, could hurt the trader.
    // So they get an answer instead. The gateway sends nothing new until the
    // first heartbeat, which comes after this.
    void refuse_backlog(ShardChannel& channel, LiveSink& sink, Command* batch) {
        while (const size_t n = channel.commands.pop_batch(batch, Journal::kMaxBatch))
            for (size_t i = 0; i < n; ++i)
                sink.report(ShardCore::rejection(batch[i], Reason::EngineDown));
    }

    ShardCore core_;
    Journal journal_;
    Stats stats_;
};

}  // namespace exchange
