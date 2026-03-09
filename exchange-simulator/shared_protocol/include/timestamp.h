#pragma once
// ============================================================================
//  timestamp.h — High-resolution monotonic clock utilities
// ============================================================================

#include <cstdint>
#include <ctime>
#include <cstdio>

namespace exchange {

// ─── Nanosecond monotonic timestamp ─────────────────────────────────────────
[[nodiscard]] inline uint64_t clock_ns() noexcept {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

// ─── Microsecond monotonic timestamp ────────────────────────────────────────
[[nodiscard]] inline uint64_t clock_us() noexcept {
    return clock_ns() / 1'000ULL;
}

// ─── Wall-clock timestamp (for logging only — not for latency measurement) ──
[[nodiscard]] inline uint64_t wall_clock_ns() noexcept {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL
         + static_cast<uint64_t>(ts.tv_nsec);
}

// ─── Format nanoseconds to human-readable string ────────────────────────────
inline void format_ns(char* buf, size_t buf_len, uint64_t ns) noexcept {
    if (ns < 1'000ULL)
        std::snprintf(buf, buf_len, "%lu ns", ns);
    else if (ns < 1'000'000ULL)
        std::snprintf(buf, buf_len, "%.2f µs",
                      static_cast<double>(ns) / 1'000.0);
    else if (ns < 1'000'000'000ULL)
        std::snprintf(buf, buf_len, "%.2f ms",
                      static_cast<double>(ns) / 1'000'000.0);
    else
        std::snprintf(buf, buf_len, "%.3f s",
                      static_cast<double>(ns) / 1'000'000'000.0);
}

} // namespace exchange
