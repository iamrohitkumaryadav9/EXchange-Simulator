// What an accepted command costs, for several batch sizes, with and without
// fdatasync. The result depends on the disk, so run it on your own machine.

#include <cstdio>
#include <filesystem>
#include <vector>

#include "client/histogram.h"
#include "common/system.h"
#include "journal/journal.h"

using namespace exchange;

int main(int argc, char** argv) {
    const std::string path = std::string(argc > 1 ? argv[1] : ".") + "/bench.journal";
    std::printf("%-6s %6s %14s %10s %10s %10s\n", "mode", "batch", "commands/s", "p50 us", "p99 us",
                "max us");
    for (const Durability d : {Durability::Sync, Durability::Async}) {
        for (const size_t batch : {1, 16, 256}) {
            std::filesystem::remove(path);
            Journal j(path, 1, d);
            std::vector<Command> commands(batch);
            Histogram h;
            const uint64_t start = mono_ns();
            uint64_t n = 0;
            while (mono_ns() - start < 2'000'000'000) {
                const uint64_t t0 = mono_ns();
                j.append(commands);
                h.record(mono_ns() - t0);
                n += batch;
            }
            const double s = static_cast<double>(mono_ns() - start) / 1e9;
            const auto us = [](uint64_t ns) { return static_cast<double>(ns) / 1e3; };
            std::printf("%-6s %6zu %14.0f %10.1f %10.1f %10.1f\n",
                        d == Durability::Sync ? "sync" : "async", batch, static_cast<double>(n) / s,
                        us(h.quantile(0.5)), us(h.quantile(0.99)), us(h.max()));
        }
    }
    std::filesystem::remove(path);
    return 0;
}
