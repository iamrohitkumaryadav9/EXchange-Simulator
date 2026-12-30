// The queue between two cores: round trip time, and throughput.

#include <atomic>
#include <cstdio>
#include <memory>
#include <thread>

#include "client/histogram.h"
#include "common/system.h"
#include "common/types.h"
#include "ipc/spsc_queue.h"

using namespace exchange;

int main() {
    using Queue = SpscQueue<Command, 1 << 16>;
    auto there = std::make_unique<Queue>(), back = std::make_unique<Queue>();
    constexpr uint64_t kTrips = 1'000'000, kItems = 50'000'000;
    pin_thread(0, "bench");
    std::thread other([&] {
        pin_thread(1, "echo");
        Command c;
        for (uint64_t i = 0; i < kTrips;)
            if (there->pop_batch(&c, 1)) {
                while (!back->try_push(c)) cpu_relax();
                ++i;
            }
        Command batch[64];
        for (uint64_t n = 0; n < kItems;) n += there->pop_batch(batch, 64);
        while (!back->try_push(c)) cpu_relax();
    });
    Command c;
    Histogram h;
    for (uint64_t i = 0; i < kTrips; ++i) {
        const uint64_t t0 = mono_ns();
        while (!there->try_push(c)) cpu_relax();
        while (!back->pop_batch(&c, 1)) {
        }
        h.record(mono_ns() - t0);
    }
    std::printf("round trip ns: p50 %lu  p99 %lu  p99.9 %lu\n", h.quantile(0.5), h.quantile(0.99),
                h.quantile(0.999));
    const uint64_t t0 = mono_ns();
    for (uint64_t i = 0; i < kItems;) i += there->try_push(c);
    while (!back->pop_batch(&c, 1)) {
    }
    std::printf("throughput: %.1f M commands/s (64 bytes each)\n",
                static_cast<double>(kItems) * 1e3 / static_cast<double>(mono_ns() - t0));
    other.join();
    return 0;
}
